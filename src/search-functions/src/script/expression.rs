// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Lucene's expressions, where everything is a double.

use chrono::{Datelike, Timelike};
use serde_json::Value;

use super::ast::Name;
use super::lexer::{Token, tokens};
use super::methods::larger;
use super::statics::power;
use super::time::{Moment, UTC};
use super::value::V;
use super::{Env, Val};
use crate::geo;

type Result<T> = std::result::Result<T, String>;

const MAX_DEPTH: usize = 100;
/// Bounds the depth of what `a + b + c` makes.
const MAX_NODES: usize = 2000;

#[derive(Clone, Debug)]
enum Node {
    Const(f64),
    Score,
    /// A variable of the environment, or else a field.
    Name(Name),
    Field(Name, Of, Option<Mode>),
    Call(Name, Vec<Node>),
    /// What stands before the first operator, and the operators with what follows them.
    Chain(Box<Node>, Vec<(&'static str, Node)>),
    Unary(&'static str, Box<Node>),
    If(Box<(Node, Node, Node)>),
}

/// What an expression reads of the values of a field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Of {
    Value,
    Count,
    Empty,
    Lat,
    Lon,
    /// A part of the first date.
    Date(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Max,
    Average,
    Sum,
    Median,
}

#[derive(Clone, Debug)]
pub struct Expression {
    root: Node,
    pub fields: Vec<Name>,
    pub uses_score: bool,
    pub nodes: usize,
}

struct Parser<'a> {
    tokens: Vec<Token>,
    at: usize,
    depth: usize,
    params: &'a Value,
    found: Expression,
}

const FUNCTIONS: &[(&str, usize)] = &[
    ("abs", 1),
    ("acos", 1),
    ("acosh", 1),
    ("asin", 1),
    ("asinh", 1),
    ("atan", 1),
    ("atan2", 2),
    ("atanh", 1),
    ("ceil", 1),
    ("cos", 1),
    ("cosh", 1),
    ("exp", 1),
    ("floor", 1),
    ("haversin", 4),
    ("haversinMeters", 4),
    ("ln", 1),
    ("log10", 1),
    ("logn", 2),
    ("max", 2),
    ("min", 2),
    ("pow", 2),
    ("sin", 1),
    ("sinh", 1),
    ("sqrt", 1),
    ("tan", 1),
    ("tanh", 1),
];

/// The operators from those that bind least to those that bind most.
const LEVELS: &[&[&str]] = &[
    &["||"],
    &["&&"],
    &["|"],
    &["^"],
    &["&"],
    &["==", "!="],
    &["<", "<=", ">", ">="],
    &["<<", ">>", ">>>"],
    &["+", "-"],
    &["*", "/", "%"],
];

pub fn parse(source: &str, params: &Value) -> Result<Expression> {
    let mut parser = Parser {
        tokens: tokens(source, true)?,
        at: 0,
        depth: 0,
        params,
        found: Expression {
            root: Node::Score,
            fields: Vec::new(),
            uses_score: false,
            nodes: 0,
        },
    };
    let root = parser.expr()?;
    match parser.token() {
        Token::End => {}
        token => return Err(format!("unexpected token [{token:?}] in an expression")),
    }
    parser.found.root = root;
    Ok(parser.found)
}

impl Parser<'_> {
    fn token(&self) -> &Token {
        self.tokens.get(self.at).unwrap_or(&Token::End)
    }

    fn eat(&mut self, symbol: &str) -> bool {
        let found = matches!(self.token(), Token::Symbol(own) if *own == symbol);
        self.at += usize::from(found);
        found
    }

    fn expect(&mut self, symbol: &str) -> Result<()> {
        if self.eat(symbol) {
            return Ok(());
        }
        Err(format!(
            "expected [{symbol}] but found [{:?}]",
            self.token()
        ))
    }

    fn expr(&mut self) -> Result<Node> {
        if self.depth >= MAX_DEPTH {
            return Err(format!("the expression has more than {MAX_DEPTH} levels"));
        }
        self.depth += 1;
        let test = self.level(0)?;
        let node = if self.eat("?") {
            let yes = self.expr()?;
            self.expect(":")?;
            Node::If(Box::new((test, yes, self.expr()?)))
        } else {
            test
        };
        self.depth -= 1;
        Ok(node)
    }

    fn level(&mut self, level: usize) -> Result<Node> {
        let Some(own) = LEVELS.get(level) else {
            return self.unary();
        };
        let first = self.level(level + 1)?;
        let mut rest = Vec::new();
        while let Token::Symbol(symbol) = *self.token() {
            if !own.contains(&symbol) {
                break;
            }
            self.at += 1;
            rest.push((symbol, self.level(level + 1)?));
        }
        Ok(match rest.is_empty() {
            true => first,
            false => Node::Chain(Box::new(first), rest),
        })
    }

    fn unary(&mut self) -> Result<Node> {
        self.found.nodes += 1;
        if self.found.nodes > MAX_NODES {
            return Err(format!("the expression has more than {MAX_NODES} parts"));
        }
        for symbol in ["-", "+", "!", "~"] {
            if self.eat(symbol) {
                if self.depth >= MAX_DEPTH {
                    return Err(format!("the expression has more than {MAX_DEPTH} levels"));
                }
                self.depth += 1;
                let of = self.unary()?;
                self.depth -= 1;
                return Ok(Node::Unary(symbol, Box::new(of)));
            }
        }
        if self.eat("(") {
            let inner = self.expr()?;
            self.expect(")")?;
            return Ok(inner);
        }
        match self.token().clone() {
            Token::Const(value) => {
                self.at += 1;
                let number = value.number();
                let number = number.ok_or("a text can only be the name of a field")?;
                Ok(Node::Const(number))
            }
            Token::Word(word) => {
                self.at += 1;
                self.named(word)
            }
            token => Err(format!("unexpected token [{token:?}] in an expression")),
        }
    }

    fn word(&mut self) -> Result<Name> {
        match self.token().clone() {
            Token::Word(word) => {
                self.at += 1;
                Ok(word)
            }
            token => Err(format!("unexpected token [{token:?}] in an expression")),
        }
    }

    fn field(&mut self, name: &Name) {
        if !self.found.fields.contains(name) {
            self.found.fields.push(Name::clone(name));
        }
    }

    fn named(&mut self, word: Name) -> Result<Node> {
        if self.eat("(") {
            let mut args = Vec::new();
            while !self.eat(")") {
                if !args.is_empty() {
                    self.expect(",")?;
                }
                args.push(self.expr()?);
            }
            let known = FUNCTIONS.iter().find(|(name, _)| *name == &*word);
            return match known {
                Some((_, count)) if *count == args.len() => Ok(Node::Call(word, args)),
                Some((_, count)) => Err(format!(
                    "Expected ({count}) arguments for function call ({word}), but found ({}).",
                    args.len()
                )),
                None => Err(format!("Unrecognized function call ({word}).")),
            };
        }
        if *word == *"doc" && self.eat("[") {
            let name = match self.token().clone() {
                Token::Const(V::Text(name)) => name,
                _ => {
                    return Err(
                        "Variable 'doc' must be used with a specific field like: doc['myfield']"
                            .to_owned(),
                    );
                }
            };
            self.at += 1;
            self.expect("]")?;
            self.field(&name);
            return self.of_field(name);
        }
        let mut name = word.to_string();
        while self.eat(".") {
            name = format!("{name}.{}", self.word()?);
        }
        if let Some(param) = self.params.get(&name) {
            let number = param.as_f64();
            // The environment can have another value for it.
            return match number {
                Some(_) => Ok(Node::Name(name.into())),
                None => Err(format!("Parameter [{name}] must be a numeric type")),
            };
        }
        if name == "_score" {
            self.found.uses_score = true;
            return Ok(Node::Score);
        }
        let name = Name::from(name);
        if !matches!(&*name, "_value" | "_count") {
            self.field(&name);
        }
        Ok(Node::Name(name))
    }

    fn of_field(&mut self, field: Name) -> Result<Node> {
        if !self.eat(".") {
            return Ok(Node::Field(field, Of::Value, None));
        }
        let mut name = self.word()?;
        let mut call = self.call()?;
        let mut is_date = false;
        if (&*name, call) == ("date", false) {
            self.expect(".")?;
            name = self.word()?;
            call = self.call()?;
            is_date = true;
        }
        let part = date_part(&name, call, is_date).map(Of::Date);
        let (of, mode) = match (&*name, call) {
            _ if part.is_some() => (part.unwrap_or(Of::Value), None),
            _ if is_date => return Err(unknown(&field, &name)),
            ("value", false) | ("getValue" | "min", true) => (Of::Value, None),
            ("empty", false) | ("isEmpty", true) => (Of::Empty, None),
            ("length", false) | ("size" | "count", true) => (Of::Count, None),
            ("lat", false) | ("getLat", true) => (Of::Lat, None),
            ("lon", false) | ("getLon", true) => (Of::Lon, None),
            ("max", true) => (Of::Value, Some(Mode::Max)),
            ("avg", true) => (Of::Value, Some(Mode::Average)),
            ("sum", true) => (Of::Value, Some(Mode::Sum)),
            ("median", true) => (Of::Value, Some(Mode::Median)),
            _ => return Err(unknown(&field, &name)),
        };
        Ok(Node::Field(field, of, mode))
    }

    fn call(&mut self) -> Result<bool> {
        if self.eat("(") {
            self.expect(")")?;
            return Ok(true);
        }
        Ok(false)
    }
}

fn unknown(field: &str, name: &str) -> String {
    format!("Member variable or method [{name}] does not exist for field [{field}].")
}

/// The canonical name of a part of a date.
fn date_part(name: &str, call: bool, is_date: bool) -> Option<&'static str> {
    const PARTS: &[&str] = &[
        "centuryOfEra",
        "dayOfMonth",
        "dayOfWeek",
        "dayOfYear",
        "era",
        "hourOfDay",
        "millisOfDay",
        "millisOfSecond",
        "minuteOfDay",
        "minuteOfHour",
        "monthOfYear",
        "secondOfDay",
        "secondOfMinute",
        "weekOfWeekyear",
        "weekyear",
        "year",
        "yearOfCentury",
        "yearOfEra",
    ];
    if !is_date {
        // Only these exist without `date`, and the first month is 0.
        return match (name, call) {
            ("getYear", true) => Some("year"),
            ("getMonth", true) => Some("month"),
            ("getDayOfMonth", true) => Some("dayOfMonth"),
            ("getHourOfDay", true) => Some("hourOfDay"),
            ("getMinutes", true) => Some("minuteOfHour"),
            ("getSeconds", true) => Some("secondOfMinute"),
            _ => None,
        };
    }
    let own = match (call, name.strip_prefix("get")) {
        (true, Some(rest)) => rest,
        (false, None) => name,
        _ => return None,
    };
    let found = PARTS.iter().find(|part| part.eq_ignore_ascii_case(own));
    found.copied()
}

fn part(millis: i64, name: &str) -> f64 {
    let Ok((local, _)) = Moment::from_millis(millis).local(UTC) else {
        return f64::NAN;
    };
    let second = local.num_seconds_from_midnight();
    let milli = local.nanosecond() / 1_000_000;
    let year = local.year();
    let of_era = if year > 0 { year } else { 1 - year };
    match name {
        "year" => f64::from(year),
        "yearOfEra" => f64::from(of_era),
        "yearOfCentury" => f64::from(of_era % 100),
        "centuryOfEra" => f64::from(of_era / 100),
        "era" => f64::from(u8::from(year > 0)),
        "month" => f64::from(local.month0()),
        "monthOfYear" => f64::from(local.month()),
        "weekyear" => f64::from(local.iso_week().year()),
        "weekOfWeekyear" => f64::from(local.iso_week().week()),
        "dayOfMonth" => f64::from(local.day()),
        "dayOfYear" => f64::from(local.ordinal()),
        "dayOfWeek" => f64::from(local.weekday().number_from_monday()),
        "hourOfDay" => f64::from(second / 3600),
        "minuteOfDay" => f64::from(second / 60),
        "minuteOfHour" => f64::from(second / 60 % 60),
        "secondOfDay" => f64::from(second),
        "secondOfMinute" => f64::from(second % 60),
        "millisOfDay" => f64::from(second * 1000 + milli),
        "millisOfSecond" => f64::from(milli),
        _ => f64::NAN,
    }
}

#[allow(clippy::as_conversions)]
fn number(value: &Val) -> Option<f64> {
    match value {
        Val::Bool(value) => Some(f64::from(u8::from(*value))),
        Val::Long(n) | Val::Date(n) => Some(*n as f64),
        Val::Double(n) => Some(*n),
        _ => None,
    }
}

fn truth(value: bool) -> f64 {
    f64::from(u8::from(value))
}

/// The value of a field is 0 if the document has none.
fn read(env: &Env, field: &str, of: Of, mode: Option<Mode>) -> Result<f64> {
    let values = env.fields.get(field).copied().unwrap_or_default();
    #[allow(clippy::as_conversions)]
    let count = values.len() as f64;
    match (of, values.first()) {
        (Of::Count, _) => return Ok(count),
        (Of::Empty, _) => return Ok(truth(values.is_empty())),
        (_, None) => return Ok(0.0),
        (Of::Lat, Some(Val::Point(lat, _))) => return Ok(*lat),
        (Of::Lon, Some(Val::Point(_, lon))) => return Ok(*lon),
        (Of::Date(name), Some(Val::Date(millis))) => return Ok(part(*millis, name)),
        (Of::Value, _) => {}
        _ => return Err(format!("Field [{field}] does not have what is read of it")),
    }
    let numbers: Option<Vec<f64>> = values.iter().map(number).collect();
    let Some(mut numbers) = numbers else {
        return Err(format!(
            "Field [{field}] must be numeric, date, or geopoint"
        ));
    };
    numbers.sort_by(f64::total_cmp);
    let sum = || numbers.iter().sum::<f64>();
    let middle = numbers.len() / 2;
    Ok(match mode {
        None => numbers[0],
        Some(Mode::Max) => numbers[numbers.len() - 1],
        Some(Mode::Sum) => sum(),
        Some(Mode::Average) => sum() / count,
        Some(Mode::Median) if numbers.len() % 2 == 0 => {
            (numbers[middle - 1] + numbers[middle]) / 2.0
        }
        Some(Mode::Median) => numbers[middle],
    })
}

/// Bits are those of the number without its fraction.
#[allow(clippy::as_conversions)]
fn long(n: f64) -> i64 {
    n as i64
}

#[allow(clippy::as_conversions)]
fn operate(symbol: &str, a: f64, b: f64) -> f64 {
    let bits = |of: fn(i64, i64) -> i64| of(long(a), long(b)) as f64;
    let shift = (long(b) & 63) as u32;
    match symbol {
        "+" => a + b,
        "-" => a - b,
        "*" => a * b,
        "/" => a / b,
        "%" => a % b,
        "<" => truth(a < b),
        "<=" => truth(a <= b),
        ">" => truth(a > b),
        ">=" => truth(a >= b),
        "==" => truth(a == b),
        "!=" => truth(a != b),
        "&" => bits(|a, b| a & b),
        "|" => bits(|a, b| a | b),
        "^" => bits(|a, b| a ^ b),
        "<<" => (long(a) << shift) as f64,
        ">>" => (long(a) >> shift) as f64,
        ">>>" => (long(a).cast_unsigned() >> shift).cast_signed() as f64,
        _ => f64::NAN,
    }
}

fn function(name: &str, args: &[f64]) -> f64 {
    match (name, args) {
        ("abs", [n]) => n.abs(),
        ("acos", [n]) => n.acos(),
        ("acosh", [n]) => n.acosh(),
        ("asin", [n]) => n.asin(),
        ("asinh", [n]) => n.asinh(),
        ("atan", [n]) => n.atan(),
        ("atan2", [y, x]) => y.atan2(*x),
        ("atanh", [n]) => n.atanh(),
        ("ceil", [n]) => n.ceil(),
        ("cos", [n]) => n.cos(),
        ("cosh", [n]) => n.cosh(),
        ("exp", [n]) => n.exp(),
        ("floor", [n]) => n.floor(),
        ("haversin", [a, b, c, d]) => geo::arc_distance((*a, *b), (*c, *d)) / 1000.0,
        ("haversinMeters", [a, b, c, d]) => geo::arc_distance((*a, *b), (*c, *d)),
        ("ln", [n]) => n.ln(),
        ("log10", [n]) => n.log10(),
        ("logn", [base, n]) => n.ln() / base.ln(),
        ("max", [a, b]) => larger(*a, *b, true),
        ("min", [a, b]) => larger(*a, *b, false),
        ("pow", [a, b]) => power(*a, *b),
        ("sin", [n]) => n.sin(),
        ("sinh", [n]) => n.sinh(),
        ("sqrt", [n]) => n.sqrt(),
        ("tan", [n]) => n.tan(),
        ("tanh", [n]) => n.tanh(),
        _ => f64::NAN,
    }
}

impl Expression {
    pub fn run(&self, params: &Value, env: &Env) -> Result<f64> {
        eval(&self.root, params, env)
    }
}

fn eval(node: &Node, params: &Value, env: &Env) -> Result<f64> {
    let run = |node: &Node| eval(node, params, env);
    match node {
        Node::Const(n) => Ok(*n),
        Node::Score => Ok(env.score),
        Node::Name(name) => {
            let own = env.variables.get(&**name).or(env.params.get(&**name));
            if let Some(value) = own {
                let bad = || format!("Parameter [{name}] must be a numeric type");
                return number(value).ok_or_else(bad);
            }
            match params.get(&**name).and_then(Value::as_f64) {
                Some(n) => Ok(n),
                None => read(env, name, Of::Value, None),
            }
        }
        Node::Field(name, of, mode) => read(env, name, *of, *mode),
        Node::Call(name, args) => {
            let args: Result<Vec<f64>> = args.iter().map(run).collect();
            Ok(function(name, &args?))
        }
        Node::Unary(symbol, of) => {
            let n = run(of)?;
            #[allow(clippy::as_conversions)]
            Ok(match *symbol {
                "-" => -n,
                "!" => truth(n == 0.0),
                "~" => !long(n) as f64,
                _ => n,
            })
        }
        Node::If(parts) => {
            let test = run(&parts.0)?;
            run(if test != 0.0 { &parts.1 } else { &parts.2 })
        }
        Node::Chain(first, rest) => {
            let mut value = run(first)?;
            for (symbol, next) in rest {
                value = match *symbol {
                    "&&" => truth(value != 0.0 && run(next)? != 0.0),
                    "||" => truth(value != 0.0 || run(next)? != 0.0),
                    symbol => operate(symbol, value, run(next)?),
                };
            }
            Ok(value)
        }
    }
}
