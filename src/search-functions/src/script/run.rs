// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Evaluates a parsed script.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde_json::Value;

use super::ast::{ANY, Base, Expr, Name, Op, Program, Stmt, Target, Type};
use super::time::{self, Moment, UTC};
use super::value::{
    ARITHMETIC, CAST, Comparator, Fail, Function, Growth, INDEX, Key, Kind, LIMIT, NULL, Object,
    Result, STATE, Sort, Table, UNSUPPORTED, V, double_text, fail, float_text, hash,
};
use super::{Env, Val, methods, scoring, statics};

/// Every expression, iteration, and element of a list or character that is copied counts. What a
/// run allocates is bounded by it too.
const MAX_STEPS: usize = 2_000_000;

/// Of expressions, calls and nested values in each other.
const MAX_DEPTH: usize = 500;

const LOOP: &str =
    "The maximum number of statements that can be executed in a loop has been reached.";

const MISSING: &str = "A document doesn't have a value for a field! Use doc[<field>].size()==0 to \
                       check if a document is missing a field!";

pub struct Run<'a> {
    pub program: &'a Program,
    pub env: &'a Env<'a>,
    params: &'a Value,
    /// The doc values of the fields of the program.
    fields: Vec<&'a [Val]>,
    /// What the values refer to. All of it goes away at the end of the run, so that values that
    /// contain themselves do not leak and deep ones do not overflow the stack when dropped.
    heap: Vec<Object>,
    locals: Vec<V>,
    /// Where the locals of the current function start.
    base: usize,
    steps: usize,
    depth: usize,
    /// The parameters that were read, since reading one again has to give the same object.
    known: BTreeMap<Name, V>,
    all_params: Option<V>,
}

enum Flow {
    Next,
    Break,
    Continue,
    Return(V),
}

pub fn index<T>(index: impl std::fmt::Display, len: usize) -> Result<T> {
    fail(
        INDEX,
        format!("Index {index} out of bounds for length {len}"),
    )
}

pub fn null<T>(what: &str) -> Result<T> {
    fail(
        NULL,
        format!("Cannot invoke \"{what}\" because the value is null"),
    )
}

impl<'a> Run<'a> {
    pub fn new(program: &'a Program, params: &'a Value, env: &'a Env<'a>) -> Run<'a> {
        let field = |name: &Name| env.fields.get(&**name).copied().unwrap_or_default();
        Run {
            program,
            env,
            params,
            fields: program.fields.iter().map(field).collect(),
            heap: Vec::new(),
            locals: Vec::new(),
            base: 0,
            steps: 0,
            depth: 0,
            known: BTreeMap::new(),
            all_params: None,
        }
    }

    /// The result of the script, or none if it ended without one.
    pub fn script(&mut self) -> Result<Option<V>> {
        let main = &self.program.functions[0];
        self.locals = vec![V::Null; main.locals];
        match self.block(&main.body)? {
            Flow::Return(value) => Ok(Some(value)),
            _ => Ok(None),
        }
    }

    pub fn charge(&mut self, steps: usize) -> Result<()> {
        self.steps = self.steps.saturating_add(steps);
        if self.steps > MAX_STEPS {
            return fail(LIMIT, LOOP);
        }
        Ok(())
    }

    pub fn nested<T>(&mut self, of: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.charge(1)?;
        if self.depth >= MAX_DEPTH {
            return fail(LIMIT, "calls or values are nested too deeply");
        }
        self.depth += 1;
        let result = of(self);
        self.depth -= 1;
        result
    }

    pub fn allocate(&mut self, object: Object) -> Result {
        self.charge(match &object {
            Object::List(items, _) | Object::Iterator(items, _) | Object::Stream(items, _) => {
                items.len() + 1
            }
            Object::Map(table) | Object::Set(table) => table.len() + 1,
            Object::Builder(text) => text.len() / 8 + 1,
            _ => 1,
        })?;
        self.heap.push(object);
        Ok(V::Ref(self.heap.len() - 1))
    }

    pub fn list(&mut self, items: Vec<V>) -> Result {
        self.allocate(Object::List(items, Growth::Free))
    }

    /// Text that the script makes.
    pub fn text(&mut self, text: impl AsRef<str>) -> Result {
        self.charge(text.as_ref().len() / 8 + 1)?;
        Ok(V::text(text))
    }

    pub fn object(&self, number: usize) -> &Object {
        &self.heap[number]
    }

    pub fn object_mut(&mut self, number: usize) -> &mut Object {
        &mut self.heap[number]
    }

    fn block(&mut self, body: &'a [Stmt]) -> Result<Flow> {
        for statement in body {
            match self.statement(statement)? {
                Flow::Next => {}
                flow => return Ok(flow),
            }
        }
        Ok(Flow::Next)
    }

    fn set(&mut self, local: usize, value: V) {
        self.locals[self.base + local] = value;
    }

    fn statement(&mut self, statement: &'a Stmt) -> Result<Flow> {
        self.nested(|run| run.statement_here(statement))
    }

    fn statement_here(&mut self, statement: &'a Stmt) -> Result<Flow> {
        match statement {
            Stmt::Let(local, typ, value) => {
                let value = match value {
                    Some(value) => {
                        let value = self.eval(value)?;
                        self.convert(value, *typ, false)?
                    }
                    None => zero(*typ),
                };
                self.set(*local, value);
            }
            Stmt::Expr(expr) => {
                self.eval(expr)?;
            }
            Stmt::If(test, yes, no) => {
                let body = if self.test(test)? { yes } else { no };
                return self.block(body);
            }
            Stmt::Loop {
                test,
                step,
                body,
                test_last,
            } => {
                let mut first = *test_last;
                loop {
                    self.charge(1)?;
                    if let (Some(test), false) = (test, first) {
                        if !self.test(test)? {
                            break;
                        }
                    }
                    first = false;
                    match self.block(body)? {
                        Flow::Break => break,
                        Flow::Next | Flow::Continue => {}
                        flow => return Ok(flow),
                    }
                    for step in step {
                        self.eval(step)?;
                    }
                }
            }
            Stmt::Each {
                local,
                typ,
                of,
                body,
            } => {
                let of = self.eval(of)?;
                for item in self.items(&of)? {
                    self.charge(1)?;
                    let item = self.convert(item, *typ, false)?;
                    self.set(*local, item);
                    match self.block(body)? {
                        Flow::Break => break,
                        Flow::Next | Flow::Continue => {}
                        flow => return Ok(flow),
                    }
                }
            }
            Stmt::Block(body) => return self.block(body),
            Stmt::Break => return Ok(Flow::Break),
            Stmt::Continue => return Ok(Flow::Continue),
            Stmt::Return(value) => {
                let value = value
                    .as_ref()
                    .map_or(Ok(V::Null), |value| self.eval(value))?;
                return Ok(Flow::Return(value));
            }
            Stmt::Throw(value) => {
                return match self.eval(value)? {
                    V::Failure(failure) => Err(Box::new(Fail::clone(&failure))),
                    V::Null => null("throw"),
                    value => fail(
                        CAST,
                        format!("Cannot cast {} to Throwable", self.class(&value)),
                    ),
                };
            }
            Stmt::Try(body, catches) => {
                let (depth, base, locals) = (self.depth, self.base, self.locals.len());
                let failure = match self.block(body) {
                    Err(failure) if failure.class != LIMIT => failure,
                    result => return result,
                };
                (self.depth, self.base) = (depth, base);
                self.locals.truncate(locals);
                for (class, local, body) in catches {
                    if failure.is_a(class) {
                        self.set(*local, V::Failure((*failure).into()));
                        return self.block(body);
                    }
                }
                return Err(failure);
            }
        }
        Ok(Flow::Next)
    }

    fn test(&mut self, test: &'a Expr) -> Result<bool> {
        let value = self.eval(test)?;
        self.truth(&value)
    }

    pub fn truth(&self, value: &V) -> Result<bool> {
        match value {
            V::Bool(value) => Ok(*value),
            V::Null => null("booleanValue()"),
            value => fail(
                CAST,
                format!("Cannot cast {} to java.lang.Boolean", self.class(value)),
            ),
        }
    }

    fn all(&mut self, exprs: &'a [Expr]) -> Result<Vec<V>> {
        exprs.iter().map(|expr| self.eval(expr)).collect()
    }

    pub fn eval(&mut self, expr: &'a Expr) -> Result {
        match expr {
            Expr::Const(value) => Ok(value.clone()),
            Expr::Local(local) => Ok(self.locals[self.base + local].clone()),
            Expr::Score => Ok(V::Double(self.env.score)),
            Expr::Doc(field) => Ok(V::Doc(*field)),
            Expr::Params => Ok(V::Params),
            expr => self.nested(|run| run.eval_here(expr)),
        }
    }

    fn eval_here(&mut self, expr: &'a Expr) -> Result {
        match expr {
            Expr::Binary(op, both) => {
                let left = self.eval(&both.0)?;
                let right = self.eval(&both.1)?;
                self.binary(*op, &left, &right)
            }
            Expr::And(both) => Ok(V::Bool(self.test(&both.0)? && self.test(&both.1)?)),
            Expr::Or(both) => Ok(V::Bool(self.test(&both.0)? || self.test(&both.1)?)),
            Expr::Not(of) => Ok(V::Bool(!self.test(of)?)),
            Expr::If(parts) => match self.test(&parts.0)? {
                true => self.eval(&parts.1),
                false => self.eval(&parts.2),
            },
            Expr::Elvis(both) => match self.eval(&both.0)? {
                V::Null => self.eval(&both.1),
                value => Ok(value),
            },
            Expr::Get { of, name, safe } => match self.eval(of)? {
                V::Null if *safe => Ok(V::Null),
                of => self.get(&of, name),
            },
            Expr::Call {
                of,
                name,
                args,
                safe,
            } => match self.eval(of)? {
                V::Null if *safe => Ok(V::Null),
                of => {
                    let args = self.all(args)?;
                    methods::call(self, &of, name, args)
                }
            },
            expr => self.eval_rarer(expr),
        }
    }

    /// Apart from the others, since the size of the stack frame counts for those.
    #[inline(never)]
    fn eval_rarer(&mut self, expr: &'a Expr) -> Result {
        match expr {
            Expr::Variable(name) => match self.env.variables.get(&**name) {
                Some(value) => self.import(value),
                None => fail(
                    super::value::ARGUMENT,
                    format!("cannot resolve symbol [{name}]"),
                ),
            },
            Expr::Negate(of) => match self.eval(of)? {
                V::Long(n) => Ok(V::Long(n.wrapping_neg())),
                V::Float(n) => Ok(V::Float(-n)),
                V::Double(n) => Ok(V::Double(-n)),
                V::Int(n) => Ok(V::Int(n.wrapping_neg())),
                V::Char(n) => Ok(V::Int(-i32::from(n))),
                value => self.inapplicable("-", &value),
            },
            Expr::Plus(of) => match self.eval(of)? {
                V::Char(n) => Ok(V::Int(i32::from(n))),
                value if value.number().is_some() => Ok(value),
                value => self.inapplicable("+", &value),
            },
            Expr::Complement(of) => match self.eval(of)? {
                V::Int(n) => Ok(V::Int(!n)),
                V::Long(n) => Ok(V::Long(!n)),
                V::Char(n) => Ok(V::Int(!i32::from(n))),
                value => self.inapplicable("~", &value),
            },
            Expr::Cast(typ, of) => {
                let value = self.eval(of)?;
                self.convert(value, *typ, true)
            }
            Expr::InstanceOf(of, typ) => {
                let value = self.eval(of)?;
                Ok(V::Bool(value != V::Null && self.is(&value, *typ)))
            }
            Expr::List(items) => {
                let items = self.all(items)?;
                self.list(items)
            }
            Expr::Map(entries) => {
                let mut table = Table::new(Sort::Hash);
                for (key, value) in entries {
                    let (key, value) = (self.eval(key)?, self.eval(value)?);
                    table.put(self.key(&key)?, key, value);
                }
                self.allocate(Object::Map(table))
            }
            Expr::Array(typ, items) => {
                let mut array = Vec::with_capacity(items.len());
                for item in items {
                    let item = self.eval(item)?;
                    array.push(self.convert(item, *typ, false)?);
                }
                self.allocate(Object::List(array, Growth::Fixed(*typ)))
            }
            Expr::NewArray(typ, sizes) => {
                let sizes = self.all(sizes)?;
                self.array(*typ, &sizes)
            }
            Expr::New(class, args) => {
                let args = self.all(args)?;
                statics::construct(self, class, args)
            }
            Expr::Index(both) => {
                let of = self.eval(&both.0)?;
                let key = self.eval(&both.1)?;
                self.at(&of, &key)
            }
            Expr::Static { class, name, args } => {
                let args = self.all(args)?;
                statics::call(self, class, name, args)
            }
            Expr::Global(name, args) => {
                let args = self.all(args)?;
                scoring::call(self, name, &args)
            }
            Expr::Own(number, args) => {
                let args = self.all(args)?;
                self.invoke(*number, &[], args)
            }
            Expr::Lambda(number, captured) => {
                let locals = &self.locals[self.base..];
                let captured = captured.iter().map(|local| locals[*local].clone());
                let function = Function::Lambda(*number, captured.collect());
                self.allocate(Object::Function(function))
            }
            Expr::Reference(class, name) => {
                let function = Function::Reference(Name::clone(class), Name::clone(name));
                self.allocate(Object::Function(function))
            }
            Expr::Bound(of, name) => {
                let of = self.eval(of)?;
                self.allocate(Object::Function(Function::Bound(of, Name::clone(name))))
            }
            Expr::Assign {
                to,
                op,
                value,
                before,
            } => self.assign(to, *op, value, *before),
            // The others are in the functions above.
            _ => fail(UNSUPPORTED, "an unexpected expression"),
        }
    }

    fn array(&mut self, typ: Type, sizes: &[V]) -> Result {
        let Some((size, rest)) = sizes.split_first() else {
            return Ok(zero(typ));
        };
        let len = self.int(size)?;
        let Ok(len) = usize::try_from(len) else {
            return fail("RuntimeException", len.to_string());
        };
        self.charge(len)?;
        let mut items = Vec::with_capacity(len);
        for _ in 0..len {
            items.push(self.array(typ, rest)?);
        }
        let dims = u8::try_from(rest.len()).unwrap_or(0);
        let of = Type {
            dims: typ.dims + dims,
            ..typ
        };
        self.allocate(Object::List(items, Growth::Fixed(of)))
    }

    #[inline(never)]
    fn assign(&mut self, to: &'a Target, op: Option<Op>, value: &'a Expr, before: bool) -> Result {
        // Evaluates what the target needs once, before the value.
        let (of, key) = match to {
            Target::Local(..) => (V::Null, V::Null),
            Target::Field(of, name) => (self.eval(of)?, V::Text(Name::clone(name))),
            Target::Index(of, key) => (self.eval(of)?, self.eval(key)?),
        };
        let old = match (op, to) {
            (None, _) => V::Null,
            (_, Target::Local(local, _)) => self.locals[self.base + local].clone(),
            (_, Target::Field(_, name)) => self.get(&of, name)?,
            (_, Target::Index(..)) => self.at(&of, &key)?,
        };
        let mut new = self.eval(value)?;
        if let Some(op) = op {
            new = self.binary(op, &old, &new)?;
            // The result has the type of what was there, as if by a cast.
            let base = match (&old, new.number()) {
                (V::Char(_), Some(_)) => Base::Char,
                (V::Int(_), Some(_)) => Base::Int,
                (V::Long(_), Some(_)) => Base::Long,
                (V::Float(_), Some(_)) => Base::Float,
                (V::Double(_), Some(_)) => Base::Double,
                _ => Base::Any,
            };
            new = self.convert(new, Type::of(base), true)?;
        }
        match to {
            Target::Local(local, typ) => {
                new = self.convert(new, *typ, op.is_some())?;
                self.set(*local, new.clone());
            }
            Target::Field(_, name) => self.put_field(&of, name, new.clone())?,
            Target::Index(..) => self.put(&of, &key, new.clone())?,
        }
        Ok(if before { old } else { new })
    }

    /// Calls a function of the script or a lambda.
    pub fn invoke(&mut self, number: usize, captured: &[V], args: Vec<V>) -> Result {
        let function = &self.program.functions[number];
        if args.len() != function.params.len() {
            return fail(
                super::value::ARGUMENT,
                format!(
                    "Incorrect number of parameters: expected {} but got {}",
                    function.params.len(),
                    args.len()
                ),
            );
        }
        self.charge(function.locals + 1)?;
        let base = self.locals.len();
        let mut locals = vec![V::Null; function.locals];
        for (i, (arg, typ)) in args.into_iter().zip(&function.params).enumerate() {
            locals[i] = self.convert(arg, *typ, false)?;
        }
        for (local, value) in function.captures.iter().zip(captured) {
            locals[*local] = value.clone();
        }
        self.locals.extend(locals);
        let before = std::mem::replace(&mut self.base, base);
        let result = self.nested(|run| run.block(&function.body));
        self.base = before;
        self.locals.truncate(base);
        let value = match result? {
            Flow::Return(value) => value,
            _ => V::Null,
        };
        match function.returns {
            Some(typ) if typ.base == Base::Void => Ok(V::Null),
            Some(typ) => self.convert(value, typ, false),
            None => Ok(value),
        }
    }

    /// Calls a value that is a function or a comparator.
    pub fn apply(&mut self, function: &V, args: &[V]) -> Result {
        let V::Ref(number) = function else {
            return fail(CAST, format!("{} is not a function", self.class(function)));
        };
        match self.object(*number).clone() {
            Object::Function(Function::Lambda(number, captured)) => {
                self.invoke(number, &captured, args.to_vec())
            }
            Object::Function(Function::Bound(of, name)) => {
                self.nested(|run| methods::call(run, &of, &name, args.to_vec()))
            }
            Object::Function(Function::Reference(class, name)) => self.nested(|run| {
                if *name == *"new" {
                    return statics::construct(run, &class, args.to_vec());
                }
                match args.split_first() {
                    Some((of, rest)) if !statics::has_function(&class, &name) => {
                        methods::call(run, of, &name, rest.to_vec())
                    }
                    _ => statics::call(run, &class, &name, args.to_vec()),
                }
            }),
            Object::Comparator(_) => match args {
                [a, b] => Ok(V::Int(match self.order(function, a, b)? {
                    Ordering::Less => -1,
                    Ordering::Equal => 0,
                    Ordering::Greater => 1,
                })),
                _ => fail(super::value::ARGUMENT, "a comparator needs two values"),
            },
            _ => fail(CAST, format!("{} is not a function", self.class(function))),
        }
    }

    /// Compares with a comparator, where null stands for the natural order.
    pub fn order(&mut self, comparator: &V, a: &V, b: &V) -> Result<Ordering> {
        self.nested(|run| {
            let found = match comparator {
                V::Null => Comparator::Natural,
                V::Ref(number) => match run.object(*number) {
                    Object::Comparator(comparator) => comparator.clone(),
                    _ => {
                        let order = run.apply(comparator, &[a.clone(), b.clone()])?;
                        return Ok(run.int(&order)?.cmp(&0));
                    }
                },
                other => {
                    let class = run.class(other);
                    return fail(CAST, format!("{class} is not a comparator"));
                }
            };
            match found {
                Comparator::Natural => run.compare(a, b),
                Comparator::Reversed(inner) => run.order(&inner, b, a),
                Comparator::By(key, inner) => {
                    let a = run.apply(&key, std::slice::from_ref(a))?;
                    let b = run.apply(&key, std::slice::from_ref(b))?;
                    run.order(&inner.unwrap_or(V::Null), &a, &b)
                }
                Comparator::Then(first, second) => match run.order(&first, a, b)? {
                    Ordering::Equal => run.order(&second, a, b),
                    order => Ok(order),
                },
                Comparator::Nulls(first, inner) => match (a, b) {
                    (V::Null, V::Null) => Ok(Ordering::Equal),
                    (V::Null, _) if first => Ok(Ordering::Less),
                    (V::Null, _) => Ok(Ordering::Greater),
                    (_, V::Null) if first => Ok(Ordering::Greater),
                    (_, V::Null) => Ok(Ordering::Less),
                    _ => run.order(&inner, a, b),
                },
                Comparator::Entry(by_key, inner) => {
                    let name = if by_key { "getKey" } else { "getValue" };
                    let a = methods::call(run, a, name, Vec::new())?;
                    let b = methods::call(run, b, name, Vec::new())?;
                    run.order(&inner.unwrap_or(V::Null), &a, &b)
                }
            }
        })
    }

    /// Sorts without changing the order of equal ones. No order that a script makes up can make
    /// this panic, unlike the sort of the standard library.
    pub fn sort(&mut self, mut items: Vec<V>, comparator: &V) -> Result<Vec<V>> {
        let mut width = 1;
        while width < items.len() {
            self.charge(items.len())?;
            let mut sorted = Vec::with_capacity(items.len());
            for pair in items.chunks(2 * width) {
                let (left, right) = pair.split_at(width.min(pair.len()));
                let (mut left, mut right) = (left.iter().peekable(), right.iter().peekable());
                while let (Some(a), Some(b)) = (left.peek(), right.peek()) {
                    let next = match self.order(comparator, a, b)? {
                        Ordering::Greater => right.next(),
                        _ => left.next(),
                    };
                    sorted.extend(next.cloned());
                }
                sorted.extend(left.cloned());
                sorted.extend(right.cloned());
            }
            items = sorted;
            width *= 2;
        }
        Ok(items)
    }

    /// `compareTo`
    pub fn compare(&self, a: &V, b: &V) -> Result<Ordering> {
        Ok(match (a, b) {
            (V::Int(a), V::Int(b)) => a.cmp(b),
            (V::Long(a), V::Long(b)) => a.cmp(b),
            (V::Double(a), V::Double(b)) => order(*a, *b),
            (V::Float(a), V::Float(b)) => order(f64::from(*a), f64::from(*b)),
            (V::Char(a), V::Char(b)) => a.cmp(b),
            (V::Bool(a), V::Bool(b)) => a.cmp(b),
            (V::Text(a), V::Text(b)) => a.encode_utf16().cmp(b.encode_utf16()),
            (V::Date(a, _), V::Date(b, _)) | (V::Instant(a), V::Instant(b)) => a.cmp(b),
            (V::Duration(a), V::Duration(b)) => a.cmp(b),
            (V::Month(a), V::Month(b)) | (V::Weekday(a), V::Weekday(b)) => a.cmp(b),
            (V::Unit(a), V::Unit(b)) => a.cmp(b),
            (V::Null, _) | (_, V::Null) => return null("compareTo(Object)"),
            _ => {
                let (a, b) = (self.class(a), self.class(b));
                return fail(CAST, format!("class {b} cannot be cast to class {a}"));
            }
        })
    }

    fn inapplicable<T>(&self, symbol: &str, value: &V) -> Result<T> {
        if *value == V::Null {
            return null(symbol);
        }
        let class = self.class(value);
        fail(
            CAST,
            format!("Cannot apply [{symbol}] operation to type [{class}]"),
        )
    }

    pub fn binary(&mut self, op: Op, a: &V, b: &V) -> Result {
        if let (V::Int(a), V::Int(b)) = (a, b) {
            return integers(op, *a, *b);
        }
        match op {
            Op::Eq => return Ok(V::Bool(self.equal(a, b)?)),
            Op::Ne => return Ok(V::Bool(!self.equal(a, b)?)),
            Op::Same | Op::NotSame => {
                let same = match (a, b) {
                    (V::Ref(a), V::Ref(b)) => a == b,
                    _ => self.equal(a, b)?,
                };
                return Ok(V::Bool(same == (op == Op::Same)));
            }
            Op::Add if matches!(a, V::Text(_)) || matches!(b, V::Text(_)) => {
                let text = self.show(a)? + &self.show(b)?;
                return self.text(text);
            }
            _ => {}
        }
        if let (V::Bool(a), V::Bool(b)) = (a, b) {
            match op {
                Op::And => return Ok(V::Bool(a & b)),
                Op::Or => return Ok(V::Bool(a | b)),
                Op::Xor => return Ok(V::Bool(a ^ b)),
                _ => {}
            }
        }
        let (Some(x), Some(y)) = (a.number(), b.number()) else {
            if *a == V::Null || *b == V::Null {
                return null(op.symbol());
            }
            let (a, b) = (self.class(a), self.class(b));
            return fail(
                CAST,
                format!(
                    "Cannot apply [{}] operation to types [{a}] and [{b}].",
                    op.symbol()
                ),
            );
        };
        if let (Some(x), Some(y)) = (a.integer(), b.integer()) {
            let shift = matches!(op, Op::Shl | Op::Shr | Op::UnsignedShr);
            let long = matches!(a, V::Long(_)) || (!shift && matches!(b, V::Long(_)));
            if long {
                return longs(op, x, y);
            }
            // The shift only uses the lower bits.
            #[allow(clippy::as_conversions)]
            return integers(op, x as i32, y as i32);
        }
        let double = matches!(a, V::Double(_)) || matches!(b, V::Double(_));
        if double {
            return reals(op, x, y, V::Double).or_else(|_| self.unfit(op, a, b));
        }
        #[allow(clippy::as_conversions)]
        let (x, y) = (f64::from(x as f32), f64::from(y as f32));
        // A double is precise enough that rounding twice makes no difference.
        #[allow(clippy::as_conversions)]
        reals(op, x, y, |n| V::Float(n as f32)).or_else(|_| self.unfit(op, a, b))
    }

    fn unfit(&self, op: Op, a: &V, b: &V) -> Result {
        let (a, b, op) = (self.class(a), self.class(b), op.symbol());
        fail(
            CAST,
            format!("Cannot apply [{op}] operation to types [{a}] and [{b}]."),
        )
    }

    /// `==`, which takes numbers of different types for the same.
    fn equal(&mut self, a: &V, b: &V) -> Result<bool> {
        if let (Some(x), Some(y)) = (a.number(), b.number()) {
            return Ok(match (a.integer(), b.integer()) {
                (Some(x), Some(y)) => x == y,
                _ => x == y,
            });
        }
        if let (V::Char(_), V::Text(_)) | (V::Text(_), V::Char(_)) = (a, b) {
            return fail(CAST, "Cannot cast from [char] to [java.lang.Object].");
        }
        self.equals(a, b)
    }

    /// `equals`
    pub fn equals(&mut self, a: &V, b: &V) -> Result<bool> {
        let is_list = |run: &Self, v: &V| match v {
            V::Doc(_) => true,
            V::Ref(number) => matches!(run.object(*number), Object::List(..)),
            _ => false,
        };
        match (a, b) {
            (V::Double(a), V::Double(b)) => Ok(order(*a, *b).is_eq()),
            (V::Float(a), V::Float(b)) => Ok(order(f64::from(*a), f64::from(*b)).is_eq()),
            (V::Ref(a), V::Ref(b)) if a == b => Ok(true),
            (a, b) if is_list(self, a) && is_list(self, b) => {
                let (a, b) = (self.items(a)?, self.items(b)?);
                if a.len() != b.len() {
                    return Ok(false);
                }
                self.nested(|run| {
                    for (a, b) in a.iter().zip(&b) {
                        if !run.equals(a, b)? {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                })
            }
            (V::Ref(x), V::Ref(y)) => match (self.object(*x), self.object(*y)) {
                (Object::Map(x), Object::Map(y)) | (Object::Set(x), Object::Set(y)) => {
                    if x.len() != y.len() {
                        return Ok(false);
                    }
                    let (entries, other) = (x.entries(), y.clone());
                    self.charge(2 * entries.len())?;
                    self.nested(|run| {
                        for (key, value) in entries {
                            let key = run.key(&key)?;
                            match other.get(&key) {
                                Some(other) if run.equals(&value, other)? => {}
                                _ => return Ok(false),
                            }
                        }
                        Ok(true)
                    })
                }
                (Object::Entry(a, x), Object::Entry(b, y)) => {
                    let ((a, x), (b, y)) = ((a.clone(), x.clone()), (b.clone(), y.clone()));
                    self.nested(|run| Ok(run.equals(&a, &b)? && run.equals(&x, &y)?))
                }
                (Object::Optional(Some(a)), Object::Optional(Some(b))) => {
                    let (a, b) = (a.clone(), b.clone());
                    self.nested(|run| run.equals(&a, &b))
                }
                (Object::Optional(None), Object::Optional(None)) => Ok(true),
                _ => Ok(false),
            },
            (a, b) => Ok(a == b),
        }
    }

    /// What identifies a value in a map or a set.
    pub fn key(&mut self, value: &V) -> Result<Key> {
        Ok(match value {
            V::Null => Key::Null,
            V::Bool(value) => Key::Bool(*value),
            V::Char(n) => Key::Char(*n),
            V::Int(n) => Key::Int(*n),
            V::Long(n) => Key::Long(*n),
            V::Float(n) if n.is_nan() => Key::Float(f32::NAN.to_bits()),
            V::Float(n) => Key::Float(n.to_bits()),
            V::Double(n) if n.is_nan() => Key::Double(f64::NAN.to_bits()),
            V::Double(n) => Key::Double(n.to_bits()),
            V::Text(text) => Key::Text(Name::clone(text)),
            V::Doc(_) => self.list_key(value)?,
            V::Ref(number) => match self.object(*number) {
                Object::List(..) => self.list_key(value)?,
                Object::Map(_) | Object::Set(_) | Object::Entry(..) => {
                    Key::Other(self.show(value)?)
                }
                // The others are only equal to themselves.
                _ => Key::Other(format!("#{number}")),
            },
            value => Key::Other(self.show(value)?),
        })
    }

    fn list_key(&mut self, list: &V) -> Result<Key> {
        let items = self.items(list)?;
        let keys = self.nested(|run| items.iter().map(|item| run.key(item)).collect());
        Ok(Key::List(keys?))
    }

    /// `hashCode`
    pub fn hash(&mut self, value: &V) -> Result<i32> {
        if let V::Ref(number) = value {
            let (entries, is_map) = match self.object(*number) {
                Object::Map(table) => (table.entries(), true),
                Object::Set(table) => (table.entries(), false),
                Object::Entry(key, value) => (vec![(key.clone(), value.clone())], true),
                _ => return Ok(hash(&self.key(value)?)),
            };
            self.charge(entries.len())?;
            return self.nested(|run| {
                let mut sum = 0i32;
                for (key, value) in entries {
                    let value = if is_map { run.hash(&value)? } else { 0 };
                    sum = sum.wrapping_add(run.hash(&key)? ^ value);
                }
                Ok(sum)
            });
        }
        Ok(hash(&self.key(value)?))
    }

    /// The elements of anything that a `for` loop takes.
    pub fn items(&mut self, of: &V) -> Result<Vec<V>> {
        let items = match of {
            V::Doc(field) => {
                let values = self.fields[*field];
                self.charge(values.len())?;
                return values.iter().map(|value| self.import(value)).collect();
            }
            V::Ref(number) => match self.object(*number) {
                Object::List(items, _) | Object::Stream(items, _) => items.clone(),
                Object::Iterator(items, at) => items[*at..].to_vec(),
                Object::Set(table) => table.entries().into_iter().map(|(key, _)| key).collect(),
                _ => {
                    let class = self.class(of);
                    return fail(
                        super::value::ARGUMENT,
                        format!("Cannot iterate over [{class}]"),
                    );
                }
            },
            V::Null => return null("iterator()"),
            of => {
                let class = self.class(of);
                return fail(
                    super::value::ARGUMENT,
                    format!("Cannot iterate over [{class}]"),
                );
            }
        };
        self.charge(items.len())?;
        Ok(items)
    }

    /// The doc values of a field.
    pub fn values(&self, field: usize) -> &'a [Val] {
        self.fields[field]
    }

    /// One of the doc values of a field.
    pub fn value(&mut self, field: usize, at: i64) -> Result {
        let values = self.fields[field];
        if values.is_empty() {
            return fail(STATE, MISSING);
        }
        let value = usize::try_from(at).ok().and_then(|at| values.get(at));
        match value {
            Some(value) => self.import(value),
            None => index(at, values.len()),
        }
    }

    /// The position in a list, where negative ones count from the end.
    fn position(&self, key: &V, len: usize) -> Result<usize> {
        let at = self.int(key)?;
        let len_or = i64::try_from(len).unwrap_or(i64::MAX);
        let from_start = if at < 0 { at + len_or } else { at };
        match usize::try_from(from_start) {
            Ok(found) if found < len => Ok(found),
            _ => index(at, len),
        }
    }

    /// `of[key]`
    fn at(&mut self, of: &V, key: &V) -> Result {
        match of {
            V::Params => match key {
                V::Text(name) => self.param(name),
                _ => Ok(V::Null),
            },
            V::Doc(field) => {
                let at = self.int(key)?;
                self.value(*field, at)
            }
            V::Ref(number) => match self.object(*number) {
                Object::List(items, _) => Ok(items[self.position(key, items.len())?].clone()),
                Object::Map(_) => methods::call(self, of, "get", vec![key.clone()]),
                _ => self.not_an_array(of),
            },
            V::Null => null("get(Object)"),
            of => self.not_an_array(of),
        }
    }

    fn not_an_array<T>(&self, of: &V) -> Result<T> {
        let class = self.class(of);
        fail(
            super::value::ARGUMENT,
            format!("Attempting to address a non-array-like type [{class}] as an array."),
        )
    }

    /// `of[key] = value`
    fn put(&mut self, of: &V, key: &V, value: V) -> Result<()> {
        let V::Ref(number) = of else {
            return if *of == V::Null {
                null("put(Object, Object)")
            } else {
                self.not_an_array(of)
            };
        };
        match self.object(*number) {
            Object::List(items, growth) => {
                let at = self.position(key, items.len())?;
                let value = match growth {
                    Growth::Free => value,
                    Growth::Fixed(typ) => {
                        let typ = *typ;
                        self.convert(value, typ, false)?
                    }
                    Growth::ReadOnly => return fail(UNSUPPORTED, "the list cannot change"),
                };
                if let Object::List(items, _) = self.object_mut(*number) {
                    items[at] = value;
                }
                Ok(())
            }
            Object::Map(_) => methods::call(self, of, "put", vec![key.clone(), value]).map(|_| ()),
            _ => self.not_an_array(of),
        }
    }

    /// `of.name = value`
    fn put_field(&mut self, of: &V, name: &Name, value: V) -> Result<()> {
        if let Some(at) = position_in(name) {
            return self.put(of, &at, value);
        }
        let is_map = match of {
            V::Ref(number) => matches!(self.object(*number), Object::Map(_)),
            _ => false,
        };
        if is_map {
            return self.put(of, &V::Text(Name::clone(name)), value);
        }
        if *of == V::Null {
            return null(name);
        }
        let class = self.class(of);
        fail(
            super::value::ARGUMENT,
            format!("dynamic setter [{class}, {name}] not found"),
        )
    }

    /// `of.name`
    fn get(&mut self, of: &V, name: &Name) -> Result {
        match of {
            V::Params => return self.param(name),
            V::Null => return null(name),
            V::Ref(number) => match self.object(*number) {
                Object::Map(_) => {
                    return methods::call(self, of, "get", vec![V::Text(Name::clone(name))]);
                }
                Object::List(..) => {
                    if let Some(at) = position_in(name) {
                        return self.at(of, &at);
                    }
                }
                _ => {}
            },
            V::Doc(_) if **name == *"values" => {
                let items = self.items(of)?;
                return self.allocate(Object::List(items, Growth::ReadOnly));
            }
            _ => {}
        }
        let mut letters = name.chars();
        let first = letters.next().into_iter().flat_map(char::to_uppercase);
        let rest: String = first.chain(letters).collect();
        for prefix in ["get", "is"] {
            let getter = format!("{prefix}{rest}");
            if methods::NAMES.contains(&&*getter) {
                return methods::call(self, of, &getter, Vec::new());
            }
        }
        let class = self.class(of);
        fail(
            super::value::ARGUMENT,
            format!("dynamic getter [{class}, {name}] not found"),
        )
    }

    pub fn param(&mut self, name: &str) -> Result {
        if let Some(value) = self.known.get(name) {
            return Ok(value.clone());
        }
        let value = match (self.env.params.get(name), self.params.get(name)) {
            (Some(value), _) => self.import(value)?,
            (_, Some(value)) => self.import_json(value)?,
            _ => return Ok(V::Null),
        };
        self.known.insert(name.into(), value.clone());
        Ok(value)
    }

    pub fn has_param(&self, name: &str) -> bool {
        self.env.params.contains_key(name) || self.params.get(name).is_some()
    }

    /// The parameters as a map that is not special.
    pub fn all_params(&mut self) -> Result {
        if let Some(params) = &self.all_params {
            return Ok(params.clone());
        }
        let own = self.params.as_object();
        let names = own
            .into_iter()
            .flat_map(|own| own.keys().map(String::as_str));
        let names: Vec<&str> = names.chain(self.env.params.keys().copied()).collect();
        let mut table = Table::new(Sort::Hash);
        for name in names {
            let value = self.param(name)?;
            table.put(Key::Text(name.into()), V::text(name), value);
        }
        let params = self.allocate(Object::Map(table))?;
        self.all_params = Some(params.clone());
        Ok(params)
    }

    pub fn import(&mut self, value: &Val) -> Result {
        Ok(match value {
            Val::Null => V::Null,
            Val::Bool(value) => V::Bool(*value),
            Val::Long(n) => V::Long(*n),
            Val::Double(n) => V::Double(*n),
            Val::Text(text) => self.text(text)?,
            Val::Date(millis) => V::Date(Moment::from_millis(*millis), UTC),
            Val::Point(lat, lon) => V::Point(*lat, *lon),
            Val::List(items) => {
                let items = self.nested(|run| items.iter().map(|item| run.import(item)).collect());
                self.list(items?)?
            }
            Val::Map(entries) => {
                let mut table = Table::new(Sort::Hash);
                for (name, value) in entries {
                    let value = self.nested(|run| run.import(value))?;
                    table.put(Key::Text((&**name).into()), V::text(name), value);
                }
                self.allocate(Object::Map(table))?
            }
        })
    }

    fn import_json(&mut self, value: &Value) -> Result {
        Ok(match value {
            Value::Null => V::Null,
            Value::Bool(value) => V::Bool(*value),
            Value::Number(n) => match (n.as_i64(), n.as_f64()) {
                (Some(n), _) => i32::try_from(n).map_or(V::Long(n), V::Int),
                (_, n) => V::Double(n.unwrap_or(f64::NAN)),
            },
            Value::String(text) => self.text(text)?,
            Value::Array(items) => {
                let items =
                    self.nested(|run| items.iter().map(|item| run.import_json(item)).collect());
                self.list(items?)?
            }
            Value::Object(entries) => {
                let mut table = Table::new(Sort::Hash);
                for (name, value) in entries {
                    let value = self.nested(|run| run.import_json(value))?;
                    table.put(Key::Text((&**name).into()), V::text(name), value);
                }
                self.allocate(Object::Map(table))?
            }
        })
    }

    pub fn export(&mut self, value: &V) -> Result<Val> {
        Ok(match value {
            V::Null => Val::Null,
            V::Bool(value) => Val::Bool(*value),
            V::Int(n) => Val::Long(i64::from(*n)),
            V::Long(n) => Val::Long(*n),
            V::Float(n) => Val::Double(f64::from(*n)),
            V::Double(n) => Val::Double(*n),
            V::Date(moment, _) => Val::Date(moment.millis()?),
            V::Point(lat, lon) => Val::Point(*lat, *lon),
            V::Params => {
                let params = self.all_params()?;
                return self.export(&params);
            }
            V::Ref(number) => match self.object(*number) {
                Object::Map(table) => {
                    let entries = table.entries();
                    self.charge(entries.len())?;
                    let mut map = BTreeMap::new();
                    for (key, value) in entries {
                        let value = self.nested(|run| run.export(&value))?;
                        map.insert(self.show(&key)?, value);
                    }
                    Val::Map(map)
                }
                Object::List(..) | Object::Set(_) => self.export_items(value)?,
                Object::Builder(text) => Val::Text(text.clone()),
                Object::Optional(_) | Object::Joiner { .. } | Object::Entry(..) => {
                    Val::Text(self.show(value)?)
                }
                _ => {
                    let class = self.class(value);
                    return fail(
                        super::value::ARGUMENT,
                        format!("a script cannot return [{class}]"),
                    );
                }
            },
            V::Doc(_) => self.export_items(value)?,
            value => Val::Text(self.show(value)?),
        })
    }

    fn export_items(&mut self, of: &V) -> Result<Val> {
        let items = self.items(of)?;
        let items = self.nested(|run| items.iter().map(|item| run.export(item)).collect());
        Ok(Val::List(items?))
    }

    /// `String.valueOf`
    pub fn show(&mut self, value: &V) -> Result<String> {
        let text = self.nested(|run| run.show_here(value))?;
        self.charge(text.len() / 8)?;
        Ok(text)
    }

    fn show_here(&mut self, value: &V) -> Result<String> {
        let name = |names: &[&str], number: u32| {
            let at = usize::try_from(number).unwrap_or(0).saturating_sub(1);
            names.get(at).copied().unwrap_or("").to_owned()
        };
        Ok(match value {
            V::Null => "null".to_owned(),
            V::Bool(value) => value.to_string(),
            V::Char(unit) => String::from_utf16_lossy(&[*unit]),
            V::Int(n) => n.to_string(),
            V::Long(n) => n.to_string(),
            V::Float(n) => float_text(*n),
            V::Double(n) => double_text(*n),
            V::Text(text) => text.to_string(),
            V::Date(moment, zone) => time::zoned_text(*moment, *zone)?,
            V::Instant(moment) => time::instant_text(*moment)?,
            V::Duration(nanos) => time::duration_text(*nanos),
            V::Month(number) => name(&time::MONTHS, *number),
            V::Weekday(number) => name(&time::WEEKDAYS, *number),
            V::Unit(unit) => unit.text().to_owned(),
            V::Part(name) => (*name).to_owned(),
            V::Zone(zone) => zone.text(),
            V::Formatter(pattern) => pattern.to_string(),
            V::Point(lat, lon) => format!("{}, {}", double_text(*lat), double_text(*lon)),
            V::Failure(failure) => format!("{}: {}", self.class(value), failure.message),
            V::Doc(_) => self.show_items(value)?,
            V::Params => {
                let params = self.all_params()?;
                self.show(&params)?
            }
            V::Ref(number) => match self.object(*number) {
                Object::List(..) | Object::Set(_) => self.show_items(value)?,
                Object::Map(table) => {
                    let entries = table.entries();
                    self.charge(entries.len())?;
                    let mut texts = Vec::with_capacity(entries.len());
                    for (key, value) in entries {
                        texts.push(format!("{}={}", self.show(&key)?, self.show(&value)?));
                    }
                    format!("{{{}}}", texts.join(", "))
                }
                Object::Entry(key, value) => {
                    let (key, value) = (key.clone(), value.clone());
                    format!("{}={}", self.show(&key)?, self.show(&value)?)
                }
                Object::Builder(text) => text.clone(),
                Object::Joiner {
                    parts,
                    separator,
                    around,
                } => format!("{}{}{}", around.0, parts.join(separator), around.1),
                Object::Optional(None) => "Optional.empty".to_owned(),
                Object::Optional(Some(inner)) => {
                    let inner = inner.clone();
                    format!("Optional[{}]", self.show(&inner)?)
                }
                _ => {
                    let class = self.class(value);
                    return fail(
                        super::value::ARGUMENT,
                        format!("[{class}] has no text that is always the same"),
                    );
                }
            },
        })
    }

    fn show_items(&mut self, of: &V) -> Result<String> {
        let items = self.items(of)?;
        let texts: Result<Vec<_>> = items.iter().map(|item| self.show(item)).collect();
        Ok(format!("[{}]", texts?.join(", ")))
    }

    /// The name of the class in Java.
    pub fn class(&self, value: &V) -> String {
        let name = match value {
            V::Null => "null",
            V::Bool(_) => "java.lang.Boolean",
            V::Char(_) => "java.lang.Character",
            V::Int(_) => "java.lang.Integer",
            V::Long(_) => "java.lang.Long",
            V::Float(_) => "java.lang.Float",
            V::Double(_) => "java.lang.Double",
            V::Text(_) => "java.lang.String",
            V::Date(..) => "java.time.ZonedDateTime",
            V::Instant(_) => "java.time.Instant",
            V::Duration(_) => "java.time.Duration",
            V::Month(_) => "java.time.Month",
            V::Weekday(_) => "java.time.DayOfWeek",
            V::Unit(_) => "java.time.temporal.ChronoUnit",
            V::Part(_) => "java.time.temporal.ChronoField",
            V::Zone(_) => "java.time.ZoneId",
            V::Formatter(_) => "java.time.format.DateTimeFormatter",
            V::Point(..) => "org.opensearch.common.geo.GeoPoint",
            V::Failure(failure) => {
                let package = match failure.class {
                    "DateTimeException" => "java.time",
                    "DateTimeParseException" => "java.time.format",
                    "NoSuchElementException" => "java.util",
                    _ => "java.lang",
                };
                return format!("{package}.{}", failure.class);
            }
            V::Doc(_) => "org.opensearch.index.fielddata.ScriptDocValues",
            V::Params => "java.util.Map",
            V::Ref(number) => match self.object(*number) {
                Object::List(..) => "java.util.ArrayList",
                Object::Map(_) => "java.util.HashMap",
                Object::Set(_) => "java.util.HashSet",
                Object::Entry(..) => "java.util.Map.Entry",
                Object::Iterator(..) => "java.util.Iterator",
                Object::Builder(_) => "java.lang.StringBuilder",
                Object::Joiner { .. } => "java.util.StringJoiner",
                Object::Stream(_, Kind::Int) => "java.util.stream.IntStream",
                Object::Stream(_, Kind::Long) => "java.util.stream.LongStream",
                Object::Stream(_, Kind::Double) => "java.util.stream.DoubleStream",
                Object::Stream(_, Kind::Any) => "java.util.stream.Stream",
                Object::Optional(_) => "java.util.Optional",
                Object::Function(_) => "java.util.function.Function",
                Object::Comparator(_) => "java.util.Comparator",
                Object::Collector(_) => "java.util.stream.Collector",
            },
        };
        name.to_owned()
    }

    /// An integer argument.
    pub fn int(&self, value: &V) -> Result<i64> {
        match value.integer() {
            Some(n) => Ok(n),
            None if *value == V::Null => null("intValue()"),
            None => {
                let class = self.class(value);
                fail(CAST, format!("Cannot cast {class} to java.lang.Integer"))
            }
        }
    }

    /// A number argument.
    pub fn real(&self, value: &V) -> Result<f64> {
        match value.number() {
            Some(n) => Ok(n),
            None if *value == V::Null => null("doubleValue()"),
            None => {
                let class = self.class(value);
                fail(CAST, format!("Cannot cast {class} to java.lang.Number"))
            }
        }
    }

    /// An argument that is a `CharSequence`.
    pub fn chars(&self, value: &V) -> Result<Name> {
        match value {
            V::Text(text) => return Ok(Name::clone(text)),
            V::Char(unit) => return Ok(String::from_utf16_lossy(&[*unit]).into()),
            V::Null => return null("toString()"),
            V::Ref(number) => {
                if let Object::Builder(text) = self.object(*number) {
                    return Ok((&**text).into());
                }
            }
            _ => {}
        }
        let class = self.class(value);
        fail(CAST, format!("Cannot cast {class} to java.lang.String"))
    }

    /// Whether a value that is not null has a type.
    pub fn is(&self, value: &V, typ: Type) -> bool {
        let object = match value {
            V::Ref(number) => Some(self.object(*number)),
            _ => None,
        };
        if typ.dims > 0 {
            return matches!(object, Some(Object::List(_, Growth::Fixed(_))));
        }
        match typ.base {
            Base::Any => true,
            Base::Void => false,
            Base::Bool => matches!(value, V::Bool(_)),
            Base::Char => matches!(value, V::Char(_)),
            Base::Int => matches!(value, V::Int(_)),
            Base::Long => matches!(value, V::Long(_)),
            Base::Float => matches!(value, V::Float(_)),
            Base::Double => matches!(value, V::Double(_)),
            Base::Byte | Base::Short => false,
            Base::Number => !matches!(value, V::Char(_)) && value.number().is_some(),
            Base::Text => matches!(value, V::Text(_)),
            Base::List => match object {
                Some(Object::List(_, growth)) => !matches!(growth, Growth::Fixed(_)),
                _ => matches!(value, V::Doc(_)),
            },
            Base::Map => matches!(value, V::Params) || matches!(object, Some(Object::Map(_))),
            Base::Set => matches!(object, Some(Object::Set(_))),
            Base::Collection => {
                self.is(value, Type::of(Base::List)) || self.is(value, Type::of(Base::Set))
            }
            Base::Iterator => matches!(object, Some(Object::Iterator(..))),
            Base::Entry => matches!(object, Some(Object::Entry(..))),
            Base::Builder => matches!(object, Some(Object::Builder(_))),
            Base::Joiner => matches!(object, Some(Object::Joiner { .. })),
            Base::Date => matches!(value, V::Date(..)),
            Base::Instant => matches!(value, V::Instant(_)),
            Base::Duration => matches!(value, V::Duration(_)),
            Base::Unit => matches!(value, V::Unit(_)),
            Base::Month => matches!(value, V::Month(_)),
            Base::Weekday => matches!(value, V::Weekday(_)),
            Base::Zone => matches!(value, V::Zone(_)),
            Base::Formatter => matches!(value, V::Formatter(_)),
            Base::Point => matches!(value, V::Point(..)),
            Base::Function => matches!(object, Some(Object::Function(_))),
            Base::Comparator => {
                matches!(object, Some(Object::Comparator(_) | Object::Function(_)))
            }
            Base::Optional => matches!(object, Some(Object::Optional(_))),
            Base::Stream => matches!(object, Some(Object::Stream(..))),
            Base::Failure => matches!(value, V::Failure(_)),
        }
    }

    /// Makes a value have a type. Without a cast, numbers can only become wider.
    pub fn convert(&self, value: V, typ: Type, explicit: bool) -> Result {
        if typ == ANY {
            return Ok(value);
        }
        if value == V::Null {
            return match typ.is_primitive() {
                true => null("the conversion to a primitive type"),
                false => Ok(V::Null),
            };
        }
        if typ.is_number() {
            let rank = |value: &V| match value {
                V::Char(_) | V::Int(_) => 0,
                V::Long(_) => 1,
                V::Float(_) => 2,
                V::Double(_) => 3,
                _ => 4,
            };
            let needs = match typ.base {
                Base::Long => 1,
                Base::Float => 2,
                Base::Double => 3,
                _ => 0,
            };
            if let (Base::Char, V::Text(text)) = (typ.base, &value) {
                let mut units = text.encode_utf16();
                if let (Some(unit), None) = (units.next(), units.next()) {
                    return Ok(V::Char(unit));
                }
            }
            if let (Some(n), true) = (value.number(), explicit || rank(&value) <= needs) {
                return self.convert_number(&value, n, typ.base, explicit);
            }
        } else if self.is(&value, typ) {
            return Ok(value);
        } else if let (Base::Text, 0, V::Char(unit)) = (typ.base, typ.dims, &value) {
            return Ok(V::text(String::from_utf16_lossy(&[*unit])));
        }
        let class = self.class(&value);
        let base = format!("{:?}", typ.base);
        fail(CAST, format!("Cannot cast {class} to {base}"))
    }

    /// Conversions from numbers with a fraction saturate, and those from longer integers cut off.
    #[allow(clippy::as_conversions)]
    fn convert_number(&self, value: &V, n: f64, base: Base, explicit: bool) -> Result {
        let int = value.integer().map_or(n as i32, |n| n as i32);
        let small = match base {
            Base::Byte => i32::from(int as i8),
            Base::Short => i32::from(int as i16),
            _ => int,
        };
        if small != int && !explicit {
            let class = self.class(value);
            return fail(CAST, format!("Cannot cast {class} to {base:?}"));
        }
        Ok(match base {
            Base::Char => V::Char(int as u16),
            Base::Byte | Base::Short | Base::Int => V::Int(small),
            Base::Long => V::Long(value.integer().unwrap_or(n as i64)),
            Base::Float => V::Float(value.integer().map_or(n as f32, |n| n as f32)),
            _ => V::Double(n),
        })
    }
}

/// The index that a name like the one in `list.0` stands for.
fn position_in(name: &str) -> Option<V> {
    name.parse().ok().map(V::Int)
}

/// What a variable has that gets no value.
fn zero(typ: Type) -> V {
    if !typ.is_primitive() {
        return V::Null;
    }
    match typ.base {
        Base::Bool => V::Bool(false),
        Base::Char => V::Char(0),
        Base::Long => V::Long(0),
        Base::Float => V::Float(0.0),
        Base::Double => V::Double(0.0),
        _ => V::Int(0),
    }
}

/// `Double.compare`
pub fn order(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (false, false) => a.total_cmp(&b),
        (a, b) => a.cmp(&b),
    }
}

fn compared<T: PartialOrd>(op: Op, a: T, b: T) -> Option<V> {
    Some(V::Bool(match op {
        Op::Lt => a < b,
        Op::Le => a <= b,
        Op::Gt => a > b,
        Op::Ge => a >= b,
        Op::Eq | Op::Same => a == b,
        Op::Ne | Op::NotSame => a != b,
        _ => return None,
    }))
}

fn integers(op: Op, a: i32, b: i32) -> Result {
    if let Some(value) = compared(op, a, b) {
        return Ok(value);
    }
    // Only uses the lower bits, as Java does.
    let shift = b.cast_unsigned();
    Ok(V::Int(match op {
        Op::Add => a.wrapping_add(b),
        Op::Sub => a.wrapping_sub(b),
        Op::Mul => a.wrapping_mul(b),
        Op::Div | Op::Rem if b == 0 => return fail(ARITHMETIC, "/ by zero"),
        Op::Div => a.wrapping_div(b),
        Op::Rem => a.wrapping_rem(b),
        Op::And => a & b,
        Op::Or => a | b,
        Op::Xor => a ^ b,
        Op::Shl => a.wrapping_shl(shift),
        Op::Shr => a.wrapping_shr(shift),
        _ => a.cast_unsigned().wrapping_shr(shift).cast_signed(),
    }))
}

fn longs(op: Op, a: i64, b: i64) -> Result {
    if let Some(value) = compared(op, a, b) {
        return Ok(value);
    }
    let shift = u32::try_from(b & 63).unwrap_or(0);
    Ok(V::Long(match op {
        Op::Add => a.wrapping_add(b),
        Op::Sub => a.wrapping_sub(b),
        Op::Mul => a.wrapping_mul(b),
        Op::Div | Op::Rem if b == 0 => return fail(ARITHMETIC, "/ by zero"),
        Op::Div => a.wrapping_div(b),
        Op::Rem => a.wrapping_rem(b),
        Op::And => a & b,
        Op::Or => a | b,
        Op::Xor => a ^ b,
        Op::Shl => a.wrapping_shl(shift),
        Op::Shr => a.wrapping_shr(shift),
        _ => a.cast_unsigned().wrapping_shr(shift).cast_signed(),
    }))
}

fn reals(op: Op, a: f64, b: f64, result: impl Fn(f64) -> V) -> Result {
    if let Some(value) = compared(op, a, b) {
        return Ok(value);
    }
    Ok(result(match op {
        Op::Add => a + b,
        Op::Sub => a - b,
        Op::Mul => a * b,
        Op::Div => a / b,
        Op::Rem => a % b,
        _ => return fail(CAST, ""),
    }))
}
