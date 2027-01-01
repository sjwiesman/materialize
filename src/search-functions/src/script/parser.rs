// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads Painless. Names of variables, fields, types and functions are resolved here, so that a
//! script that uses anything unknown does not compile.

use std::collections::BTreeMap;

use serde_json::Value;

use super::ast::{ANY, Base, Expr, Function, Name, Op, Program, Stmt, Target, Type};
use super::lexer::{Token, tokens};
use super::value::{V, failure};
use super::{methods, scoring, statics};

type Result<T> = std::result::Result<T, String>;

/// Of blocks and expressions in each other.
const MAX_DEPTH: usize = 100;
/// Of the operators in an expression in each other, where `a + b + c` counts as two.
const MAX_TREE: usize = 200;

/// Variables that OpenSearch gives to scripts in some places.
const VARIABLES: &[&str] = &["_value", "values", "state", "states"];

struct Scope {
    blocks: Vec<Vec<(Name, usize, Type)>>,
    locals: usize,
    /// The local of the function around this, and the own.
    captures: Vec<(usize, usize)>,
    is_lambda: bool,
}

/// An expression with what is known about it.
struct Tree {
    expr: Expr,
    depth: usize,
    /// Only if it is certain.
    typ: Option<Type>,
}

struct Parser<'a> {
    tokens: Vec<Token>,
    at: usize,
    depth: usize,
    scopes: Vec<Scope>,
    program: Program,
    /// The number and the count of parameters of each function of the script.
    own: BTreeMap<Name, (usize, usize)>,
    params: &'a Value,
}

pub fn parse(source: &str, params: &Value) -> Result<Program> {
    let mut parser = Parser {
        tokens: tokens(source, false)?,
        at: 0,
        depth: 0,
        scopes: Vec::new(),
        program: Program {
            functions: vec![Function::default()],
            fields: Vec::new(),
            vectors: Vec::new(),
            uses_score: false,
        },
        own: BTreeMap::new(),
        params,
    };
    parser.functions()?;
    parser.scopes.push(Scope::new(false));
    let mut body = Vec::new();
    while *parser.token() != Token::End {
        body.push(parser.statement()?);
    }
    if body.is_empty() {
        return Err("Cannot generate an empty script.".to_owned());
    }
    returning(&mut body);
    parser.program.functions[0].body = body;
    parser.program.functions[0].locals = parser.scopes[0].locals;
    Ok(parser.program)
}

/// Makes the last expression of a body its result.
fn returning(body: &mut [Stmt]) {
    match body.last_mut() {
        Some(last @ Stmt::Expr(_)) => {
            let Stmt::Expr(expr) = std::mem::replace(last, Stmt::Break) else {
                return;
            };
            *last = Stmt::Return(Some(expr));
        }
        Some(Stmt::If(_, yes, no)) => {
            returning(yes);
            returning(no);
        }
        Some(Stmt::Try(body, catches)) => {
            returning(body);
            catches.iter_mut().for_each(|(_, _, body)| returning(body));
        }
        Some(Stmt::Block(body)) => returning(body),
        _ => {}
    }
}

impl Scope {
    fn new(is_lambda: bool) -> Scope {
        Scope {
            blocks: vec![Vec::new()],
            locals: 0,
            captures: Vec::new(),
            is_lambda,
        }
    }
}

fn describe(token: &Token) -> String {
    match token {
        Token::Const(V::Text(text)) => format!("'{text}'"),
        Token::Const(value) | Token::Least(value) => match value.number() {
            Some(n) => n.to_string(),
            None => "constant".to_owned(),
        },
        Token::Word(word) => word.to_string(),
        Token::Symbol(symbol) => (*symbol).to_owned(),
        Token::End => "<EOF>".to_owned(),
    }
}

impl Parser<'_> {
    fn token(&self) -> &Token {
        self.ahead(0)
    }

    fn ahead(&self, count: usize) -> &Token {
        self.tokens.get(self.at + count).unwrap_or(&Token::End)
    }

    fn next(&mut self) -> Token {
        let token = self.token().clone();
        self.at += 1;
        token
    }

    fn is(&self, symbol: &str) -> bool {
        self.symbol_at(0, symbol)
    }

    fn symbol_at(&self, count: usize, symbol: &str) -> bool {
        matches!(self.ahead(count), Token::Symbol(found) if *found == symbol)
    }

    fn eat(&mut self, symbol: &str) -> bool {
        let found = self.is(symbol);
        self.at += usize::from(found);
        found
    }

    fn word(&self, count: usize) -> Option<&str> {
        match self.ahead(count) {
            Token::Word(word) => Some(word),
            _ => None,
        }
    }

    fn eat_word(&mut self, word: &str) -> bool {
        let found = self.word(0) == Some(word);
        self.at += usize::from(found);
        found
    }

    fn unexpected<T>(&self) -> Result<T> {
        Err(format!("unexpected token ['{}']", describe(self.token())))
    }

    fn expect(&mut self, symbol: &str) -> Result<()> {
        if self.eat(symbol) {
            return Ok(());
        }
        let found = describe(self.token());
        Err(format!(
            "unexpected token ['{found}'] was expecting one of ['{symbol}']"
        ))
    }

    fn name(&mut self) -> Result<Name> {
        match self.token().clone() {
            Token::Word(name) => {
                self.at += 1;
                Ok(name)
            }
            _ => self.unexpected(),
        }
    }

    fn deeper<T>(&mut self, parse: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.depth >= MAX_DEPTH {
            return Err(format!("the script has more than {MAX_DEPTH} levels"));
        }
        self.depth += 1;
        let result = parse(self);
        self.depth -= 1;
        result
    }

    fn scope(&mut self) -> &mut Scope {
        self.scopes.last_mut().expect("the script is a scope")
    }

    fn declare(&mut self, name: Name, typ: Type) -> Result<usize> {
        if self.find(&name).is_some() {
            return Err(format!("variable [{name}] is already defined"));
        }
        if typ.base == Base::Void {
            return Err(format!("variable [{name}] cannot be void"));
        }
        let scope = self.scope();
        let local = scope.locals;
        scope.locals += 1;
        let block = scope.blocks.last_mut().expect("a scope has a block");
        block.push((name, local, typ));
        Ok(local)
    }

    fn block<T>(&mut self, parse: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.scope().blocks.push(Vec::new());
        let result = parse(self);
        self.scope().blocks.pop();
        result
    }

    /// The scope and the local of a variable.
    fn find(&self, name: &str) -> Option<(usize, usize, Type)> {
        for (depth, scope) in self.scopes.iter().enumerate().rev() {
            let mut variables = scope.blocks.iter().flatten().rev();
            if let Some((_, local, typ)) = variables.find(|(own, ..)| **own == *name) {
                return Some((depth, *local, *typ));
            }
            if !scope.is_lambda {
                return None;
            }
        }
        None
    }

    /// The local for a variable, which lambdas capture if it is from around them. The flag says
    /// whether they did.
    fn local(&mut self, name: &Name) -> Option<(usize, Type, bool)> {
        let (found, mut local, typ) = self.find(name)?;
        let captured = found + 1 < self.scopes.len();
        for scope in &mut self.scopes[found + 1..] {
            let own = scope.locals;
            scope.locals += 1;
            scope.captures.push((local, own));
            scope.blocks[0].push((Name::clone(name), own, typ));
            local = own;
        }
        Some((local, typ, captured))
    }

    /// The end of a type that starts after some tokens.
    fn type_end(&self, start: usize) -> Option<(Type, usize)> {
        let mut at = start;
        if matches!(self.word(at), Some("java" | "org")) {
            // The packages before the name of a class.
            while self.word(at)?.starts_with(|c: char| c.is_lowercase()) {
                if !self.symbol_at(at + 1, ".") {
                    return None;
                }
                at += 2;
            }
        }
        let name = self.word(at)?;
        let mut typ = Type::named(name);
        at += 1;
        if self.symbol_at(at, ".") {
            let inner = self.word(at + 1);
            let nested = inner.and_then(|inner| Type::named(&format!("{name}.{inner}")));
            if nested.is_some() {
                typ = nested;
                at += 2;
            }
        }
        let mut typ = typ?;
        while self.symbol_at(at, "[") && self.symbol_at(at + 1, "]") {
            typ.dims = typ.dims.checked_add(1)?;
            at += 2;
        }
        Some((typ, at))
    }

    fn typ(&mut self) -> Result<Type> {
        match self.type_end(0) {
            Some((typ, end)) => {
                self.at += end;
                Ok(typ)
            }
            None => Err(format!("cannot resolve type [{}]", describe(self.token()))),
        }
    }

    /// Reads the functions that a script starts with. They can call the ones after them.
    fn functions(&mut self) -> Result<()> {
        let start = self.at;
        let mut found = Vec::new();
        while let Some((returns, end)) = self.type_end(0) {
            if self.word(end).is_none() || !self.symbol_at(end + 1, "(") {
                break;
            }
            self.at += end;
            let name = self.name()?;
            let params = self.parameters()?;
            let number = found.len() + 1;
            let known = self.own.insert(Name::clone(&name), (number, params.len()));
            if known.is_some() {
                return Err(format!("Duplicate functions with name [{name}]"));
            }
            found.push((name, params, returns, self.at));
            let mut open = 0;
            loop {
                match self.next() {
                    Token::Symbol("{") => open += 1,
                    Token::Symbol("}") => open -= 1,
                    Token::End => return Err("a function does not end".to_owned()),
                    _ => {}
                }
                if open == 0 {
                    break;
                }
            }
        }
        if found.is_empty() {
            self.at = start;
            return Ok(());
        }
        let end = self.at;
        let functions = &mut self.program.functions;
        functions.resize(found.len() + 1, Function::default());
        for (i, (_, params, returns, body)) in found.into_iter().enumerate() {
            self.at = body;
            self.scopes.push(Scope::new(false));
            let types = params.iter().map(|(_, typ)| *typ).collect();
            for (name, typ) in params {
                self.declare(name, typ)?;
            }
            let mut body = self.braces()?;
            if returns.base != Base::Void {
                returning(&mut body);
            }
            let scope = self.scopes.pop().expect("pushed above");
            self.program.functions[i + 1] = Function {
                params: types,
                captures: Vec::new(),
                locals: scope.locals,
                returns: Some(returns),
                body,
            };
        }
        self.at = end;
        Ok(())
    }

    fn parameters(&mut self) -> Result<Vec<(Name, Type)>> {
        self.expect("(")?;
        let mut params = Vec::new();
        while !self.eat(")") {
            if !params.is_empty() {
                self.expect(",")?;
            }
            let typ = match self.type_end(0) {
                Some((typ, end)) if self.word(end).is_some() => {
                    self.at += end;
                    typ
                }
                _ => ANY,
            };
            params.push((self.name()?, typ));
        }
        Ok(params)
    }

    fn braces(&mut self) -> Result<Vec<Stmt>> {
        self.expect("{")?;
        self.block(|own| {
            let mut body = Vec::new();
            while !own.eat("}") {
                body.push(own.statement()?);
            }
            Ok(body)
        })
    }

    /// A block or a single statement.
    fn body(&mut self) -> Result<Vec<Stmt>> {
        if self.is("{") {
            return self.braces();
        }
        self.block(|own| Ok(vec![own.statement()?]))
    }

    fn statement(&mut self) -> Result<Stmt> {
        self.deeper(Self::statement_here)
    }

    fn statement_here(&mut self) -> Result<Stmt> {
        if self.is("{") {
            return Ok(Stmt::Block(self.braces()?));
        }
        if self.eat_word("if") {
            let test = self.test()?;
            let yes = self.body()?;
            let no = match self.eat_word("else") {
                true => self.body()?,
                false => Vec::new(),
            };
            return Ok(Stmt::If(test, yes, no));
        }
        if self.eat_word("while") {
            let test = Some(self.test()?);
            let body = match self.eat(";") {
                true => Vec::new(),
                false => self.body()?,
            };
            return Ok(Stmt::Loop {
                test,
                step: Vec::new(),
                body,
                test_last: false,
            });
        }
        if self.eat_word("for") {
            return self.block(Self::for_loop);
        }
        if self.eat_word("try") {
            let body = self.braces()?;
            let mut catches = Vec::new();
            while self.eat_word("catch") {
                catches.push(self.block(|own| {
                    own.expect("(")?;
                    let class = own.name()?;
                    if failure(&class).is_none() {
                        return Err(format!("cannot resolve type [{class}]"));
                    }
                    let name = own.name()?;
                    let local = own.declare(name, Type::of(Base::Failure))?;
                    own.expect(")")?;
                    Ok((class, local, own.braces()?))
                })?);
            }
            if catches.is_empty() {
                return Err("a try needs a catch".to_owned());
            }
            return Ok(Stmt::Try(body, catches));
        }
        let statement = if self.eat_word("do") {
            let body = self.body()?;
            if !self.eat_word("while") {
                return self.unexpected();
            }
            Stmt::Loop {
                test: Some(self.test()?),
                step: Vec::new(),
                body,
                test_last: true,
            }
        } else if self.eat_word("continue") {
            Stmt::Continue
        } else if self.eat_word("break") {
            Stmt::Break
        } else if self.eat_word("return") {
            match self.ends() {
                true => Stmt::Return(None),
                false => Stmt::Return(Some(self.expr()?.expr)),
            }
        } else if self.eat_word("throw") {
            Stmt::Throw(self.expr()?.expr)
        } else if self.declares() {
            let typ = self.typ()?;
            let mut variables = Vec::new();
            loop {
                variables.push(self.declaration(typ)?);
                if !self.eat(",") {
                    break;
                }
            }
            match variables.len() {
                1 => variables.remove(0),
                _ => return self.ended(Stmt::Block(variables)),
            }
        } else {
            Stmt::Expr(self.expr()?.expr)
        };
        self.ended(statement)
    }

    fn ends(&self) -> bool {
        self.is(";") || self.is("}") || *self.token() == Token::End
    }

    fn ended(&mut self, statement: Stmt) -> Result<Stmt> {
        if self.eat(";") || self.ends() {
            return Ok(statement);
        }
        self.unexpected()
    }

    /// Whether a declaration of variables is next.
    fn declares(&self) -> bool {
        let name = self.type_end(0).map(|(_, end)| self.word(end));
        name.flatten().is_some_and(|name| name != "instanceof")
    }

    fn declaration(&mut self, typ: Type) -> Result<Stmt> {
        let name = self.name()?;
        let value = match self.eat("=") {
            // The variable is not visible in its own value.
            true => Some(self.expr()?),
            false => None,
        };
        let value = value.map(|value| fitting(value, typ)).transpose()?;
        let local = self.declare(name, typ)?;
        Ok(Stmt::Let(local, typ, value.map(|value| value.expr)))
    }

    fn test(&mut self) -> Result<Expr> {
        self.expect("(")?;
        let test = self.expr()?;
        self.expect(")")?;
        Ok(test.expr)
    }

    fn for_loop(&mut self) -> Result<Stmt> {
        self.expect("(")?;
        let declared = self
            .type_end(0)
            .filter(|(_, end)| self.word(*end).is_some());
        let (typ, end) = declared.unwrap_or((ANY, 0));
        let each = self.word(end).is_some()
            && (self.symbol_at(end + 1, ":") || self.word(end + 1) == Some("in"));
        if each {
            self.at += end;
            let name = self.name()?;
            self.at += 1;
            let of = self.expr()?.expr;
            self.expect(")")?;
            let local = self.declare(name, typ)?;
            let body = self.body()?;
            return Ok(Stmt::Each {
                local,
                typ,
                of,
                body,
            });
        }
        let mut statements = Vec::new();
        if !self.eat(";") {
            if self.declares() {
                let typ = self.typ()?;
                loop {
                    statements.push(self.declaration(typ)?);
                    if !self.eat(",") {
                        break;
                    }
                }
            } else {
                statements.push(Stmt::Expr(self.expr()?.expr));
            }
            self.expect(";")?;
        }
        let test = match self.is(";") {
            true => None,
            false => Some(self.expr()?.expr),
        };
        self.expect(";")?;
        let mut step = Vec::new();
        while !self.eat(")") {
            if !step.is_empty() {
                self.expect(",")?;
            }
            step.push(self.expr()?.expr);
        }
        let body = match self.eat(";") {
            true => Vec::new(),
            false => self.body()?,
        };
        statements.push(Stmt::Loop {
            test,
            step,
            body,
            test_last: false,
        });
        Ok(Stmt::Block(statements))
    }

    fn expr(&mut self) -> Result<Tree> {
        self.deeper(Self::assignment)
    }

    fn assignment(&mut self) -> Result<Tree> {
        let left = self.conditional()?;
        let op = match self.token() {
            Token::Symbol("=") => None,
            Token::Symbol("+=") => Some(Op::Add),
            Token::Symbol("-=") => Some(Op::Sub),
            Token::Symbol("*=") => Some(Op::Mul),
            Token::Symbol("/=") => Some(Op::Div),
            Token::Symbol("%=") => Some(Op::Rem),
            Token::Symbol("&=") => Some(Op::And),
            Token::Symbol("|=") => Some(Op::Or),
            Token::Symbol("^=") => Some(Op::Xor),
            Token::Symbol("<<=") => Some(Op::Shl),
            Token::Symbol(">>=") => Some(Op::Shr),
            Token::Symbol(">>>=") => Some(Op::UnsignedShr),
            _ => return Ok(left),
        };
        self.at += 1;
        let value = self.expr()?;
        self.assign(left, op, value, false)
    }

    fn assign(&self, left: Tree, op: Option<Op>, mut value: Tree, before: bool) -> Result<Tree> {
        let to = match left.expr {
            Expr::Local(local) => {
                let scope = self.scopes.last().expect("the script is a scope");
                if scope.captures.iter().any(|(_, own)| *own == local) {
                    return Err("a lambda cannot assign to a variable from around it".to_owned());
                }
                let mut variables = scope.blocks.iter().flatten();
                let found = variables.find(|(_, own, _)| *own == local);
                let typ = found.map_or(ANY, |(_, _, typ)| *typ);
                if op.is_none() {
                    value = fitting(value, typ)?;
                }
                Target::Local(local, typ)
            }
            Expr::Get { of, name, safe } if !safe => match *of {
                Expr::Params | Expr::Doc(_) => {
                    return Err("Cannot assign a value to parameters or doc values".to_owned());
                }
                of => Target::Field(of, name),
            },
            Expr::Index(both) => match *both {
                (Expr::Params | Expr::Doc(_), _) => {
                    return Err("Cannot assign a value to parameters or doc values".to_owned());
                }
                (of, key) => Target::Index(of, key),
            },
            _ => return Err("Left-hand side cannot be assigned a value.".to_owned()),
        };
        let expr = Expr::Assign {
            to: Box::new(to),
            op,
            value: Box::new(value.expr),
            before,
        };
        tree(expr, &[left.depth, value.depth], left.typ)
    }

    fn conditional(&mut self) -> Result<Tree> {
        let test = self.binary(0)?;
        if self.eat("?") {
            let yes = self.expr()?;
            self.expect(":")?;
            let no = self.expr()?;
            let depths = [test.depth, yes.depth + 1, no.depth + 1];
            let both = yes
                .typ
                .zip(no.typ)
                .filter(|(a, b)| a.is_number() && b.is_number());
            let (yes, no, typ) = match both {
                Some((a, b)) if a.base != b.base => {
                    let typ = a.promoted(b);
                    let cast = |expr| Expr::Cast(typ, Box::new(expr));
                    (cast(yes.expr), cast(no.expr), Some(typ))
                }
                both => (yes.expr, no.expr, both.map(|(a, _)| a)),
            };
            return tree(Expr::If(Box::new((test.expr, yes, no))), &depths, typ);
        }
        if self.eat("?:") {
            if matches!(test.expr, Expr::Const(V::Null)) {
                return Err("Extraneous elvis operator. LHS is null.".to_owned());
            }
            let other = self.deeper(Self::conditional)?;
            let depths = [test.depth, other.depth];
            return tree(
                Expr::Elvis(Box::new((test.expr, other.expr))),
                &depths,
                None,
            );
        }
        Ok(test)
    }

    /// Operators from a level of precedence up.
    fn binary(&mut self, least: u8) -> Result<Tree> {
        let mut left = self.unary()?;
        loop {
            if self.word(0) == Some("instanceof") && least <= 7 {
                self.at += 1;
                let typ = self.typ()?;
                let expr = Expr::InstanceOf(Box::new(left.expr), typ);
                left = tree(expr, &[left.depth], Some(Type::of(Base::Bool)))?;
                continue;
            }
            let Token::Symbol(symbol) = *self.token() else {
                return Ok(left);
            };
            let (level, op) = match symbol {
                "||" => (0, None),
                "&&" => (1, None),
                "|" => (2, Some(Op::Or)),
                "^" => (3, Some(Op::Xor)),
                "&" => (4, Some(Op::And)),
                "==" => (5, Some(Op::Eq)),
                "!=" => (5, Some(Op::Ne)),
                "===" => (5, Some(Op::Same)),
                "!==" => (5, Some(Op::NotSame)),
                "<" => (7, Some(Op::Lt)),
                "<=" => (7, Some(Op::Le)),
                ">" => (7, Some(Op::Gt)),
                ">=" => (7, Some(Op::Ge)),
                "<<" => (8, Some(Op::Shl)),
                ">>" => (8, Some(Op::Shr)),
                ">>>" => (8, Some(Op::UnsignedShr)),
                "+" => (9, Some(Op::Add)),
                "-" => (9, Some(Op::Sub)),
                "*" => (10, Some(Op::Mul)),
                "/" => (10, Some(Op::Div)),
                "%" => (10, Some(Op::Rem)),
                _ => return Ok(left),
            };
            if level < least {
                return Ok(left);
            }
            self.at += 1;
            let right = self.binary(level + 1)?;
            let depths = [left.depth, right.depth];
            let typ = match op {
                None
                | Some(
                    Op::Eq | Op::Ne | Op::Same | Op::NotSame | Op::Lt | Op::Le | Op::Gt | Op::Ge,
                ) => Some(Type::of(Base::Bool)),
                Some(op) => result_type(op, left.typ, right.typ),
            };
            let both = Box::new((left.expr, right.expr));
            let expr = match (op, symbol) {
                (Some(op), _) => Expr::Binary(op, both),
                (None, "&&") => Expr::And(both),
                (None, _) => Expr::Or(both),
            };
            left = tree(expr, &depths, typ)?;
        }
    }

    fn unary(&mut self) -> Result<Tree> {
        self.deeper(Self::unary_here)
    }

    fn unary_here(&mut self) -> Result<Tree> {
        let one = || Tree {
            expr: Expr::Const(V::Int(1)),
            depth: 1,
            typ: None,
        };
        for (symbol, op) in [("++", Op::Add), ("--", Op::Sub)] {
            if self.eat(symbol) {
                let of = self.unary()?;
                return self.assign(of, Some(op), one(), false);
            }
        }
        if self.eat("-") {
            // The smallest numbers have no positive counterpart.
            if let Token::Least(value) = self.token().clone() {
                self.at += 1;
                return Ok(constant(value));
            }
            let of = self.unary()?;
            let typ = of.typ.map(|typ| typ.promoted(typ));
            return tree(Expr::Negate(Box::new(of.expr)), &[of.depth], typ);
        }
        if self.eat("+") {
            let of = self.unary()?;
            return tree(Expr::Plus(Box::new(of.expr)), &[of.depth], of.typ);
        }
        if self.eat("!") {
            let of = self.unary()?;
            let typ = Some(Type::of(Base::Bool));
            return tree(Expr::Not(Box::new(of.expr)), &[of.depth], typ);
        }
        if self.eat("~") {
            let of = self.unary()?;
            return tree(Expr::Complement(Box::new(of.expr)), &[of.depth], of.typ);
        }
        if let Some(typ) = self.cast() {
            let of = self.unary()?;
            let known = typ.is_number().then_some(typ);
            return tree(Expr::Cast(typ, Box::new(of.expr)), &[of.depth], known);
        }
        let of = self.postfix()?;
        for (symbol, op) in [("++", Op::Add), ("--", Op::Sub)] {
            if self.eat(symbol) {
                return self.assign(of, Some(op), one(), true);
            }
        }
        Ok(of)
    }

    /// Takes the type of a cast if one is next.
    fn cast(&mut self) -> Option<Type> {
        if !self.is("(") {
            return None;
        }
        let (typ, end) = self.type_end(1)?;
        if !self.symbol_at(end, ")") {
            return None;
        }
        let follows = match self.ahead(end + 1) {
            Token::Const(_) => true,
            Token::Word(word) => **word != *"instanceof" && **word != *"in",
            Token::Symbol("(" | "[" | "!" | "~") => true,
            Token::Symbol("+" | "-" | "++" | "--") => typ.is_primitive() || typ == ANY,
            _ => false,
        };
        if !follows {
            return None;
        }
        self.at += end + 1;
        Some(typ)
    }

    fn arguments(&mut self) -> Result<(Vec<Expr>, usize)> {
        self.expect("(")?;
        self.list(")")
    }

    /// Expressions up to a symbol, and the depth of the deepest.
    fn list(&mut self, end: &str) -> Result<(Vec<Expr>, usize)> {
        let mut list = Vec::new();
        let mut depth = 0;
        while !self.eat(end) {
            if !list.is_empty() {
                self.expect(",")?;
            }
            let item = self.expr()?;
            depth = depth.max(item.depth);
            list.push(item.expr);
        }
        Ok((list, depth))
    }

    fn postfix(&mut self) -> Result<Tree> {
        let mut of = self.primary()?;
        loop {
            let safe = self.is("?.");
            if safe || self.is(".") {
                self.at += 1;
                let name = self.name()?;
                of = if self.is("(") {
                    self.call(of, name, safe)?
                } else {
                    let expr = Expr::Get {
                        of: Box::new(of.expr),
                        name,
                        safe,
                    };
                    tree(expr, &[of.depth], None)?
                };
            } else if self.eat("[") {
                let key = self.expr()?;
                self.expect("]")?;
                let expr = Expr::Index(Box::new((of.expr, key.expr)));
                of = tree(expr, &[of.depth, key.depth], None)?;
            } else if self.eat("::") {
                let name = self.method()?;
                of = tree(Expr::Bound(Box::new(of.expr), name), &[of.depth], None)?;
            } else {
                return Ok(of);
            }
        }
    }

    /// The name of a method that exists for some type.
    fn method(&mut self) -> Result<Name> {
        let name = self.name()?;
        if !methods::NAMES.contains(&&*name) {
            return Err(format!("the method [{name}] is not supported"));
        }
        Ok(name)
    }

    fn call(&mut self, of: Tree, name: Name, safe: bool) -> Result<Tree> {
        if !methods::NAMES.contains(&&*name) {
            return Err(format!("the method [{name}] is not supported"));
        }
        let (args, depth) = self.arguments()?;
        let expr = Expr::Call {
            of: Box::new(of.expr),
            name,
            args,
            safe,
        };
        tree(expr, &[of.depth, depth], None)
    }

    fn primary(&mut self) -> Result<Tree> {
        if self.is("(") {
            if self.lambda_follows() {
                return self.lambda();
            }
            self.at += 1;
            let inner = self.expr()?;
            self.expect(")")?;
            return Ok(inner);
        }
        if self.eat("[") {
            return self.brackets();
        }
        match self.token().clone() {
            Token::Const(value) => {
                self.at += 1;
                Ok(constant(value))
            }
            Token::Word(word) => self.named(word),
            _ => self.unexpected(),
        }
    }

    /// The rest of a list or a map.
    fn brackets(&mut self) -> Result<Tree> {
        if self.eat(":") {
            self.expect("]")?;
            return tree(Expr::Map(Vec::new()), &[], None);
        }
        if self.eat("]") {
            return tree(Expr::List(Vec::new()), &[], None);
        }
        let first = self.expr()?;
        if !self.eat(":") {
            let mut list = vec![first.expr];
            let mut depth = first.depth;
            if self.eat(",") {
                let (rest, deepest) = self.list("]")?;
                if rest.is_empty() {
                    return self.unexpected();
                }
                list.extend(rest);
                depth = depth.max(deepest);
            } else {
                self.expect("]")?;
            }
            return tree(Expr::List(list), &[depth], None);
        }
        let value = self.expr()?;
        let mut depth = first.depth.max(value.depth);
        let mut entries = vec![(first.expr, value.expr)];
        while !self.eat("]") {
            self.expect(",")?;
            let key = self.expr()?;
            self.expect(":")?;
            let value = self.expr()?;
            depth = depth.max(key.depth).max(value.depth);
            entries.push((key.expr, value.expr));
        }
        tree(Expr::Map(entries), &[depth], None)
    }

    fn lambda_follows(&self) -> bool {
        if self.word(0).is_some() {
            return self.symbol_at(1, "->");
        }
        let mut open = 0;
        for at in 0.. {
            match self.ahead(at) {
                Token::Symbol("(") => open += 1,
                Token::Symbol(")") => open -= 1,
                Token::Word(_) | Token::Symbol("," | "." | "[" | "]") => {}
                _ => return false,
            }
            if open == 0 {
                return self.symbol_at(at + 1, "->");
            }
        }
        false
    }

    fn lambda(&mut self) -> Result<Tree> {
        let params = match self.is("(") {
            true => self.parameters()?,
            false => vec![(self.name()?, ANY)],
        };
        self.expect("->")?;
        self.scopes.push(Scope::new(true));
        let types = params.iter().map(|(_, typ)| *typ).collect();
        for (name, typ) in params {
            self.declare(name, typ)?;
        }
        let mut body = match self.is("{") {
            true => self.deeper(Self::braces)?,
            false => vec![Stmt::Expr(self.expr()?.expr)],
        };
        returning(&mut body);
        let scope = self.scopes.pop().expect("pushed above");
        let (outer, captures) = scope.captures.into_iter().unzip();
        self.program.functions.push(Function {
            params: types,
            captures,
            locals: scope.locals,
            returns: None,
            body,
        });
        let number = self.program.functions.len() - 1;
        tree(Expr::Lambda(number, outer), &[], None)
    }

    fn named(&mut self, word: Name) -> Result<Tree> {
        if self.symbol_at(1, "->") {
            return self.lambda();
        }
        match &*word {
            "true" | "false" => {
                self.at += 1;
                return Ok(constant(V::Bool(*word == *"true")));
            }
            "null" => {
                self.at += 1;
                return Ok(constant(V::Null));
            }
            "new" => {
                self.at += 1;
                return self.construct();
            }
            "this" if self.symbol_at(1, "::") => {
                self.at += 2;
                let name = self.name()?;
                let own = self.own.get(&name).copied();
                let (number, _) = own.ok_or_else(|| format!("Unknown function [{name}]"))?;
                return tree(Expr::Lambda(number, Vec::new()), &[], None);
            }
            _ => {}
        }
        if let Some((local, typ, _)) = self.local(&word) {
            self.at += 1;
            let known = typ.is_number() || typ == Type::of(Base::Text);
            return tree(Expr::Local(local), &[], known.then_some(typ));
        }
        if self.symbol_at(1, "(") {
            self.at += 1;
            return self.function(word);
        }
        match &*word {
            "doc" => {
                self.at += 1;
                return self.doc();
            }
            "params" => {
                self.at += 1;
                return tree(Expr::Params, &[], None);
            }
            "_score" => {
                self.at += 1;
                self.program.uses_score = true;
                return tree(Expr::Score, &[], Some(Type::of(Base::Double)));
            }
            _ => {}
        }
        if VARIABLES.contains(&&*word) {
            self.at += 1;
            return tree(Expr::Variable(word), &[], None);
        }
        self.class()
    }

    /// The constant that an expression is, if it is text.
    fn constant_text(&self, expr: &Expr) -> Option<Name> {
        let param = |name: &str| self.params.get(name)?.as_str().map(Name::from);
        match expr {
            Expr::Const(V::Text(name)) => Some(Name::clone(name)),
            Expr::Get { of, name, .. } if matches!(**of, Expr::Params) => param(name),
            Expr::Index(both) => match &**both {
                (Expr::Params, Expr::Const(V::Text(name))) => param(name),
                _ => None,
            },
            _ => None,
        }
    }

    fn field(&mut self, name: Name) -> usize {
        let fields = &mut self.program.fields;
        let number = fields.iter().position(|own| *own == name);
        number.unwrap_or_else(|| {
            fields.push(name);
            fields.len() - 1
        })
    }

    fn doc(&mut self) -> Result<Tree> {
        let index = self.eat("[");
        if !index {
            self.expect(".")?;
        }
        let call = match (index, self.word(0)) {
            (false, Some(word)) if self.symbol_at(1, "(") => {
                let word = word.to_owned();
                if word != "get" && word != "containsKey" {
                    return Err(format!("the method [{word}] of [doc] is not supported"));
                }
                self.at += 2;
                Some(word)
            }
            _ => None,
        };
        let field = if index || call.is_some() {
            let field = self.expr()?;
            self.expect(if index { "]" } else { ")" })?;
            self.constant_text(&field.expr).ok_or(
                "[doc] needs the name of a field as a constant or a parameter of the script, not \
                 one that the script computes",
            )?
        } else {
            self.name()?
        };
        let number = self.field(field);
        if call.as_deref() == Some("containsKey") {
            return Ok(constant(V::Bool(true)));
        }
        tree(Expr::Doc(number), &[], None)
    }

    /// A call without anything before the name.
    fn function(&mut self, name: Name) -> Result<Tree> {
        let (mut args, depth) = self.arguments()?;
        let count = args.len();
        if let Some((number, params)) = self.own.get(&name) {
            if *params != count {
                return Err(format!("Unknown call [{name}] with [{count}] arguments."));
            }
            return tree(Expr::Own(*number, args), &[depth], None);
        }
        if let ("randomScore", [_, field]) = (&*name, &mut args[..]) {
            let own = self.constant_text(field);
            let own = own.ok_or("[randomScore] needs the name of a field as a constant")?;
            *field = Expr::Doc(self.field(own));
        }
        if scoring::takes_vector(&name) {
            for arg in &args {
                if let Expr::Doc(field) = arg {
                    let field = Name::clone(&self.program.fields[*field]);
                    self.program.vectors.push(field);
                }
            }
        }
        match scoring::arguments(&name) {
            Some(counts) if counts.contains(&count) => {
                tree(Expr::Global(name, args), &[depth], None)
            }
            _ => Err(format!("Unknown call [{name}] with [{count}] arguments.")),
        }
    }

    /// Something of a class.
    fn class(&mut self) -> Result<Tree> {
        let start = self.at;
        if matches!(self.word(0), Some("java" | "org")) {
            while self
                .word(0)
                .is_some_and(|w| w.starts_with(|c: char| c.is_lowercase()))
                && self.symbol_at(1, ".")
            {
                self.at += 2;
            }
        }
        let mut class = self.name()?;
        if *class == *"Map" && self.is(".") && self.word(1) == Some("Entry") {
            self.at += 2;
            class = "Map.Entry".into();
        }
        if !statics::CLASSES.contains(&&*class) && Type::named(&class).is_none() {
            let name = describe(&self.tokens[start]);
            return Err(format!("cannot resolve symbol [{name}]"));
        }
        if self.eat("::") {
            let name = self.name()?;
            let known = *name == *"new"
                || statics::has_function(&class, &name)
                || methods::NAMES.contains(&&*name);
            if !known {
                return Err(format!(
                    "function reference [{class}::{name}] is not supported"
                ));
            }
            return tree(Expr::Reference(class, name), &[], None);
        }
        self.expect(".")?;
        let name = self.name()?;
        if !self.is("(") {
            let value = statics::constant(&class, &name);
            let value = value.ok_or_else(|| format!("static field [{class}, {name}] not found"))?;
            return Ok(constant(value));
        }
        let (args, depth) = self.arguments()?;
        if !statics::has_function(&class, &name) {
            return Err(format!(
                "static method [{class}, {name}/{}] not found",
                args.len()
            ));
        }
        let typ = (*class == *"Math").then(|| match &*name {
            "round" => Type::of(Base::Long),
            _ => Type::of(Base::Double),
        });
        tree(Expr::Static { class, name, args }, &[depth], typ)
    }

    fn construct(&mut self) -> Result<Tree> {
        let class = self.name()?;
        if !self.is("[") {
            let (args, depth) = self.arguments()?;
            if !statics::CONSTRUCTORS.contains(&&*class) && failure(&class).is_none() {
                return Err(format!("constructor [{class}, <init>] is not supported"));
            }
            return tree(Expr::New(class, args), &[depth], None);
        }
        let typ = Type::named(&class);
        let typ = typ.ok_or_else(|| format!("cannot resolve type [{class}]"))?;
        let mut sizes = Vec::new();
        let mut depth = 0;
        let mut dims = 0;
        while self.eat("[") {
            dims += 1;
            if self.eat("]") {
                continue;
            }
            if sizes.len() + 1 < dims {
                return self.unexpected();
            }
            let size = self.expr()?;
            depth = depth.max(size.depth);
            sizes.push(size.expr);
            self.expect("]")?;
        }
        if dims > 4 {
            return Err("an array has more than 4 dimensions".to_owned());
        }
        if sizes.is_empty() {
            self.expect("{")?;
            let (items, depth) = self.list("}")?;
            let dims = u8::try_from(dims - 1).unwrap_or(0);
            return tree(Expr::Array(Type { dims, ..typ }, items), &[depth], None);
        }
        if sizes.len() < dims {
            return Err("an array needs all of its sizes".to_owned());
        }
        tree(Expr::NewArray(typ, sizes), &[depth], None)
    }
}

fn tree(expr: Expr, inner: &[usize], typ: Option<Type>) -> Result<Tree> {
    let depth = inner.iter().max().unwrap_or(&0) + 1;
    if depth > MAX_TREE {
        return Err(format!(
            "an expression has more than {MAX_TREE} operators in each other"
        ));
    }
    Ok(Tree { expr, depth, typ })
}

fn constant(value: V) -> Tree {
    let base = match value {
        V::Int(_) => Some(Base::Int),
        V::Long(_) => Some(Base::Long),
        V::Float(_) => Some(Base::Float),
        V::Double(_) => Some(Base::Double),
        V::Text(_) => Some(Base::Text),
        _ => None,
    };
    Tree {
        expr: Expr::Const(value),
        depth: 1,
        typ: base.map(Type::of),
    }
}

fn result_type(op: Op, left: Option<Type>, right: Option<Type>) -> Option<Type> {
    let text = Some(Type::of(Base::Text));
    if op == Op::Add && (left == text || right == text) {
        return text;
    }
    let (left, right) = (left?, right?);
    if !left.is_number() || !right.is_number() {
        return None;
    }
    match op {
        Op::Shl | Op::Shr | Op::UnsignedShr => Some(left.promoted(left)),
        _ => Some(left.promoted(right)),
    }
}

/// Refuses a value that a variable cannot have, as far as that is known.
fn fitting(value: Tree, typ: Type) -> Result<Tree> {
    let rank = |typ: Type| match typ.base {
        Base::Byte | Base::Short | Base::Char | Base::Int => 0,
        Base::Long => 1,
        Base::Float => 2,
        _ => 3,
    };
    let name = |typ: Type| format!("{:?}", typ.base).to_lowercase();
    if let Some(own) = value.typ {
        if own.is_number() && typ.is_number() && rank(own) > rank(typ) {
            return Err(format!(
                "Cannot cast from [{}] to [{}].",
                name(own),
                name(typ)
            ));
        }
    }
    Ok(value)
}
