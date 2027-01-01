// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Scripts in a deterministic and bounded subset of Painless and in Lucene's expressions.

mod ast;
mod expression;
mod lexer;
mod methods;
mod parser;
mod run;
mod scoring;
mod statics;
mod time;
mod value;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use ast::Program;
use expression::Expression;
use run::Run;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Lang {
    Painless,
    Expression,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Script {
    pub lang: Lang,
    pub source: String,
    pub params: serde_json::Value,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    Null,
    Bool(bool),
    Long(i64),
    Double(f64),
    Text(String),
    /// Milliseconds since 1970 in UTC.
    Date(i64),
    /// Latitude and longitude.
    Point(f64, f64),
    List(Vec<Val>),
    Map(BTreeMap<String, Val>),
}

/// Computes `MovingFunctions.NAME(values, args...)`. Booleans among the arguments are 0 or 1.
pub type MovingFunction<'a> = &'a dyn Fn(&str, &[f64], &[f64]) -> Result<f64, String>;

/// What a script sees of a document.
#[derive(Clone, Default)]
pub struct Env<'a> {
    pub score: f64,
    /// The doc values of the fields. A field that is not here has none.
    pub fields: BTreeMap<&'a str, &'a [Val]>,
    pub variables: BTreeMap<&'a str, Val>,
    /// These hide the parameters of the script that have the same names. They can be numbers that
    /// JSON does not have.
    pub params: BTreeMap<&'a str, Val>,
    /// Without it, a call of `MovingFunctions` is an error.
    pub functions: Option<MovingFunction<'a>>,
    /// What the script passed to `emit`.
    pub emitted: RefCell<Vec<Val>>,
}

impl fmt::Debug for Env<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Env")
            .field("score", &self.score)
            .field("fields", &self.fields)
            .field("variables", &self.variables)
            .field("params", &self.params)
            .field("functions", &self.functions.is_some())
            .field("emitted", &self.emitted)
            .finish()
    }
}

/// A script that is ready to run. Without an error from [`Script::compile`] it uses nothing that
/// is unknown here.
pub struct Compiled {
    code: Code,
    params: serde_json::Value,
    /// Sorted.
    fields: Vec<String>,
    weight: usize,
}

enum Code {
    Painless(Program),
    Expression(Expression),
}

impl Script {
    pub fn compile(&self) -> Result<Compiled, String> {
        let (code, fields) = match self.lang {
            Lang::Painless => {
                let program = parser::parse(&self.source, &self.params)?;
                let fields = program.fields.clone();
                (Code::Painless(program), fields)
            }
            Lang::Expression => {
                let expression = expression::parse(&self.source, &self.params)?;
                let fields = expression.fields.clone();
                (Code::Expression(expression), fields)
            }
        };
        let mut fields: Vec<_> = fields.iter().map(|name| name.to_string()).collect();
        fields.sort();
        // A token of a few bytes takes up to about two expressions.
        let weight = 256 + 100 * self.source.len() + 4 * self.params.to_string().len();
        Ok(Compiled {
            code,
            params: self.params.clone(),
            fields,
            weight,
        })
    }
}

/// The text that Java has for such a value, which is also how aggregations show it as a key.
impl fmt::Display for Val {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Val::Null => f.write_str("null"),
            Val::Bool(value) => value.fmt(f),
            Val::Long(n) => n.fmt(f),
            Val::Double(n) => f.write_str(&value::double_text(*n)),
            Val::Text(text) => f.write_str(text),
            Val::Date(millis) => {
                let moment = time::Moment::from_millis(*millis);
                match time::zoned_text(moment, time::UTC) {
                    Ok(text) => f.write_str(&text),
                    Err(_) => millis.fmt(f),
                }
            }
            Val::Point(lat, lon) => {
                let (lat, lon) = (value::double_text(*lat), value::double_text(*lon));
                write!(f, "{lat}, {lon}")
            }
            Val::List(items) => {
                let items: Vec<_> = items.iter().map(Val::to_string).collect();
                write!(f, "[{}]", items.join(", "))
            }
            Val::Map(entries) => {
                let entries = entries
                    .iter()
                    .map(|(name, value)| format!("{name}={value}"));
                write!(f, "{{{}}}", entries.collect::<Vec<_>>().join(", "))
            }
        }
    }
}

impl Compiled {
    /// About how many bytes this takes.
    pub(crate) fn weight(&self) -> usize {
        self.weight
    }

    /// The fields whose doc values the script reads, sorted. An expression also names variables
    /// here that it neither has as parameters nor reads with `doc`.
    pub fn fields(&self) -> Vec<String> {
        self.fields.clone()
    }

    pub fn uses_score(&self) -> bool {
        match &self.code {
            Code::Painless(program) => program.uses_score,
            Code::Expression(expression) => expression.uses_score,
        }
    }

    /// Whether a function takes the values of a field as a vector, so that their order counts.
    pub(crate) fn takes_vector(&self, field: &str) -> bool {
        match &self.code {
            Code::Painless(program) => program.vectors.iter().any(|name| **name == *field),
            Code::Expression(_) => false,
        }
    }

    /// The result, which is null if the script ends without one.
    pub fn run(&self, env: &Env) -> Result<Val, String> {
        Ok(self.result(env)?.unwrap_or(Val::Null))
    }

    /// The result, or none if the script ends without one.
    pub(crate) fn result(&self, env: &Env) -> Result<Option<Val>, String> {
        match &self.code {
            Code::Painless(program) => {
                let mut run = Run::new(program, &self.params, env);
                let result = run.script().and_then(|value| match value {
                    Some(value) => run.export(&value).map(Some),
                    None => Ok(None),
                });
                result.map_err(|failure| failure.message)
            }
            Code::Expression(expression) => expression
                .run(&self.params, env)
                .map(|n| Some(Val::Double(n))),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn compile(lang: Lang, source: &str) -> Result<Compiled, String> {
        let params = json!({"x": 3, "l": [1, 2], "f": "n"});
        let source = source.to_owned();
        Script {
            lang,
            source,
            params,
        }
        .compile()
    }

    fn painless(source: &str, env: &Env) -> Result<String, String> {
        let result = compile(Lang::Painless, source)?.run(env)?;
        Ok(result.to_string())
    }

    fn expression(source: &str, env: &Env) -> Result<Val, String> {
        compile(Lang::Expression, source)?.run(env)
    }

    #[mz_ore::test]
    fn arithmetic_is_that_of_java() {
        for (source, expected) in [
            (
                "-7 / 2 + ' ' + -7 % 3 + ' ' + (-7 >>> 28) + ' ' + (1 << 33)",
                "-3 -1 15 2",
            ),
            ("Integer.MAX_VALUE + 1", "-2147483648"),
            ("Integer.MAX_VALUE + 1L", "2147483648"),
            ("1.0 / 0", "Infinity"),
            (
                "(int) 1e20 + ' ' + (byte) 300 + ' ' + (int) (0.0 / 0)",
                "2147483647 44 0",
            ),
            ("0.1f + 0.1", "0.20000000149011612"),
            ("1e10 + ' ' + 1e-5 + ' ' + 100.0", "1.0E10 1.0E-5 100.0"),
            (
                "Double.MIN_VALUE + ' ' + 1e23 + ' ' + 5.0",
                "4.9E-324 1.0E23 5.0",
            ),
            ("-2147483648", "-2147483648"),
            ("Math.max(1, 2)", "2.0"),
            ("Math.round(-2.5) + ' ' + Math.round(2.5)", "-2 3"),
            ("true ? 1 : 2.0", "1.0"),
            ("def x = 5; x += 1.7; x", "6"),
        ] {
            assert_eq!(
                painless(source, &Env::default()).as_deref(),
                Ok(expected),
                "{source}"
            );
        }
        assert_eq!(
            painless("def x = 0; 1 / x", &Env::default()),
            Err("/ by zero".to_owned())
        );
    }

    #[mz_ore::test]
    fn statements_and_collections() {
        for (source, expected) in [
            (
                "int f(int n) { return n < 2 ? 1 : n * f(n - 1) } f(5)",
                "120",
            ),
            (
                "def s = 0; for (x in params.l) s += x; for (int i = 0; i < 9; i++) { if (i == 2) continue; if (i > 3) break; s += i } s",
                "7",
            ),
            (
                "def m = ['zeta': 1, 'alpha': 2, 'x1': 4]; m.toString()",
                "{zeta=1, alpha=2, x1=4}",
            ),
            (
                "[3, 1, 2].stream().filter(x -> x > 1).sorted().collect(Collectors.toList())",
                "[2, 3]",
            ),
            ("[1, 2, 3].sum() + [1, 2].join('-')", "6.01-2"),
            (
                "try { [1][5] } catch (IndexOutOfBoundsException e) { return 'caught' }",
                "caught",
            ),
            ("def x = null; x?.foo ?: 'none'", "none"),
            (
                "StringBuilder b = new StringBuilder(); b.append(1).append('a'); b.toString()",
                "1a",
            ),
            ("String.format('%05d %.2f', [42, 3.14159])", "00042 3.14"),
            (
                "ZonedDateTime.parse('2020-01-31T10:20:30Z').plusMonths(1).toString()",
                "2020-02-29T10:20:30Z",
            ),
        ] {
            assert_eq!(
                painless(source, &Env::default()).as_deref(),
                Ok(expected),
                "{source}"
            );
        }
    }

    #[mz_ore::test]
    fn documents() {
        let numbers = [Val::Long(4), Val::Long(6)];
        let env = Env {
            score: 1.5,
            fields: BTreeMap::from([("n", &numbers[..])]),
            ..Env::default()
        };
        let source = "_score + doc['n'].value + doc[params.f].size() + doc['n'][1]";
        let compiled = compile(Lang::Painless, source).unwrap();
        assert_eq!(compiled.fields(), ["n"]);
        assert!(compiled.uses_score());
        assert_eq!(compiled.run(&env), Ok(Val::Double(13.5)));
        assert_eq!(
            expression("doc['n'].value * 2 + n + doc['n'].max()", &env),
            Ok(Val::Double(18.0))
        );
        let missing = painless("doc['n'].value", &Env::default()).unwrap_err();
        assert!(missing.starts_with("A document doesn't have a value for a field!"));
        assert_eq!(
            expression("doc['n'].value", &Env::default()),
            Ok(Val::Double(0.0))
        );
        painless("emit(1); emit('a')", &env).unwrap();
        assert_eq!(
            *env.emitted.borrow(),
            [Val::Long(1), Val::Text("a".to_owned())]
        );
    }

    #[mz_ore::test]
    fn params_of_the_environment_hide_those_of_the_script() {
        let env = Env {
            params: BTreeMap::from([("x", Val::Double(f64::NAN)), ("y", Val::Double(2.0))]),
            ..Env::default()
        };
        for source in ["params.x", "params['x']", "params.get('x')"] {
            assert_eq!(painless(source, &env).as_deref(), Ok("NaN"), "{source}");
        }
        assert_eq!(
            painless("params.y + params.l[1]", &env).as_deref(),
            Ok("4.0")
        );
        assert_eq!(expression("y * 2", &env), Ok(Val::Double(4.0)));
        assert!(matches!(expression("x", &env), Ok(Val::Double(n)) if n.is_nan()));
        assert_eq!(expression("x", &Env::default()), Ok(Val::Double(3.0)));
    }

    #[mz_ore::test]
    fn moving_functions_come_from_the_environment() {
        let function = |name: &str, values: &[f64], args: &[f64]| match name {
            "holtWinters" => Ok(values.iter().sum::<f64>() + args.iter().sum::<f64>()),
            name => Err(format!("no {name}")),
        };
        let values = Val::List(vec![Val::Double(1.0), Val::Double(2.0)]);
        let env = Env {
            variables: BTreeMap::from([("values", values)]),
            functions: Some(&function),
            ..Env::default()
        };
        let source = "MovingFunctions.holtWinters(values, 0.5, 1, true)";
        assert_eq!(painless(source, &env).as_deref(), Ok("5.5"));
        assert_eq!(
            painless("MovingFunctions.max(values)", &env),
            Err("no max".to_owned())
        );
        assert!(painless("MovingFunctions.max([1])", &Env::default()).is_err());
    }

    #[mz_ore::test]
    fn vectors() {
        let vector = [3.0, 1.0, 2.0].map(Val::Double);
        let env = Env {
            fields: BTreeMap::from([("v", &vector[..])]),
            ..Env::default()
        };
        for (source, expected) in [
            ("dotProduct([1.0, 0.0, 2.0], doc['v'])", "7.0"),
            ("l2Squared([1.0, 0.0, 2.0], doc['v'])", "5.0"),
            ("l1Norm([1.0, 0.0, 2.0], doc['v'])", "3.0"),
            ("cosineSimilarity([3.0, 1.0, 2.0], doc['v'])", "1.0"),
        ] {
            assert_eq!(painless(source, &env).as_deref(), Ok(expected), "{source}");
        }
        let error = painless("dotProduct([1.0], doc['v'])", &env).unwrap_err();
        assert_eq!(
            error,
            "query vector dimension mismatch. Expected: 3, Given: 1"
        );
    }

    /// Tests run with 2 MiB of stack.
    #[mz_ore::test]
    fn no_script_hangs_or_overflows() {
        let deep =
            |open: &str, close: &str| format!("{}1{}", open.repeat(20_000), close.repeat(20_000));
        for source in [
            "while (true) { }",
            "for (;;) { def x = [1] }",
            "int f(int n) { return f(n + 1) } f(0)",
            "int f(int n) { return [n].stream().map(x -> f(x)).findFirst().get() } f(0)",
            "def l = [1]; while (true) { l.addAll(l) }",
            "def s = 'a'; while (true) { s += s }",
            "def s = 'a'; for (int i = 0; i < 1000000; i++) { s = s.replace('a', 'aa') }",
            "StringBuilder b = new StringBuilder('a'); while (true) { b.append(b) }",
            "def l = []; l.add(l); l.hashCode()",
            "def l = []; l.add(l); l.toString()",
            "def l = []; l.add(l); l",
            "def l = []; def k = [l]; l.add(k); l == k",
            "def l = []; for (int i = 0; i < 100000; i++) { l = [l] } l",
            "def m = [:]; m.a = m; [m].contains(m); m.hashCode()",
            "def l = [1]; for (int i = 0; i < 60; i++) { l = [l, l] } l.toString()",
            "def l = [1]; for (int i = 0; i < 60; i++) { l = [l, l] } l",
            "def l = [1]; for (int i = 0; i < 60; i++) { l = [l, l] } l.hashCode()",
            "IntStream.range(0, 2000000000).sum()",
            "Collections.nCopies(2000000000, 'x')",
            "new int[2000000000]",
            "new int[100000][100000]",
            "String.format('%999999999d', [1])",
            "StringBuilder b = new StringBuilder(); b.setLength(2000000000); b",
            "def f = null; f = x -> x; def g = x -> f.apply(x); g.apply(1)",
            "ZonedDateTime.parse('2020-01-01T00:00:00Z').plusYears(9223372036854775807L)",
            "Instant.ofEpochMilli(9223372036854775807L).plusSeconds(9223372036854775807L)",
            "Duration.ofDays(9223372036854775807L).multipliedBy(9223372036854775807L)",
            "ZonedDateTime.ofInstant(Instant.ofEpochSecond(9223372036854775807L), ZoneId.of('Asia/Tokyo')).getYear()",
            "def x = Long.MIN_VALUE; x / -1 + x % -1",
            "Collections.max([1, 'a'])",
            "[3, 1, 2].sort((a, b) -> 1)",
            "'é😀'.substring(0, 2) + 'é😀'.charAt(1)",
            &deep("(", ")"),
            &deep("[", "]"),
            &deep("-", ""),
            &deep("{", "}"),
            &deep("if (true) ", ""),
            &deep("x -> ", ""),
            &deep("true ? 1 : ", ""),
            &deep("1 + ", ""),
            &format!("1{}", ".a".repeat(20_000)),
            &"a".repeat(100_000),
        ] {
            for lang in [Lang::Painless, Lang::Expression] {
                let first = compile(lang, source).and_then(|own| own.run(&Env::default()));
                let second = compile(lang, source).and_then(|own| own.run(&Env::default()));
                assert_eq!(first, second);
            }
        }
    }

    #[mz_ore::test]
    fn what_is_not_known_is_refused() {
        for source in [
            "Math.random()",
            "2147483648",
            "new Date()",
            "ZonedDateTime.now()",
            "Instant.now()",
            "Collections.shuffle([1, 2])",
            "'a' =~ /b/",
            "doc[_score.toString()].value",
        ] {
            assert!(compile(Lang::Painless, source).is_err(), "{source}");
        }
    }
}
