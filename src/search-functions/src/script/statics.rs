// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Constants, static methods and constructors of classes.

use super::ast::Name;
use super::methods::{between, duration, extreme, format, larger, parse_integer, parse_real};
use super::run::{Run, null, order};
use super::time::{self, Moment, UTC, Zone};
use super::value::{
    ARGUMENT, CAST, Collector, Comparator, Fail, Growth, Kind, Object, Result, Sort, Table,
    UNSUPPORTED, Unit, V, double_text, fail, failure, radix_text,
};

/// Classes that are only good for what is static in them.
pub const CLASSES: &[&str] = &[
    "Math",
    "StrictMath",
    "Collections",
    "Collectors",
    "Arrays",
    "Objects",
    "ChronoField",
    "Locale",
    "MovingFunctions",
];

pub const CONSTRUCTORS: &[&str] = &[
    "ArrayList",
    "HashMap",
    "LinkedHashMap",
    "TreeMap",
    "HashSet",
    "LinkedHashSet",
    "TreeSet",
    "StringBuilder",
    "StringJoiner",
    "String",
    "Object",
];

const FUNCTIONS: &[(&str, &[&str])] = &[
    (
        "Math",
        &[
            "abs",
            "acos",
            "asin",
            "atan",
            "atan2",
            "cbrt",
            "ceil",
            "copySign",
            "cos",
            "cosh",
            "exp",
            "expm1",
            "floor",
            "hypot",
            "IEEEremainder",
            "log",
            "log10",
            "log1p",
            "max",
            "min",
            "nextDown",
            "nextUp",
            "pow",
            "rint",
            "round",
            "signum",
            "sin",
            "sinh",
            "sqrt",
            "tan",
            "tanh",
            "toDegrees",
            "toRadians",
            "ulp",
        ],
    ),
    (
        "Integer",
        &[
            "bitCount",
            "compare",
            "hashCode",
            "highestOneBit",
            "lowestOneBit",
            "max",
            "min",
            "numberOfLeadingZeros",
            "numberOfTrailingZeros",
            "parseInt",
            "reverse",
            "signum",
            "sum",
            "toBinaryString",
            "toHexString",
            "toOctalString",
            "toString",
            "valueOf",
        ],
    ),
    (
        "Long",
        &[
            "bitCount",
            "compare",
            "hashCode",
            "highestOneBit",
            "lowestOneBit",
            "max",
            "min",
            "numberOfLeadingZeros",
            "numberOfTrailingZeros",
            "parseLong",
            "reverse",
            "signum",
            "sum",
            "toBinaryString",
            "toHexString",
            "toOctalString",
            "toString",
            "valueOf",
        ],
    ),
    (
        "Double",
        &[
            "compare",
            "doubleToLongBits",
            "hashCode",
            "isFinite",
            "isInfinite",
            "isNaN",
            "longBitsToDouble",
            "max",
            "min",
            "parseDouble",
            "sum",
            "toString",
            "valueOf",
        ],
    ),
    (
        "Float",
        &[
            "compare",
            "hashCode",
            "isFinite",
            "isInfinite",
            "isNaN",
            "max",
            "min",
            "parseFloat",
            "sum",
            "toString",
            "valueOf",
        ],
    ),
    (
        "Boolean",
        &[
            "compare",
            "hashCode",
            "logicalAnd",
            "logicalOr",
            "logicalXor",
            "parseBoolean",
            "toString",
            "valueOf",
        ],
    ),
    (
        "Character",
        &[
            "compare",
            "getNumericValue",
            "hashCode",
            "isAlphabetic",
            "isDigit",
            "isLetter",
            "isLetterOrDigit",
            "isLowerCase",
            "isUpperCase",
            "isWhitespace",
            "toLowerCase",
            "toString",
            "toUpperCase",
            "valueOf",
        ],
    ),
    ("String", &["copyValueOf", "format", "join", "valueOf"]),
    (
        "Objects",
        &[
            "equals",
            "hash",
            "hashCode",
            "isNull",
            "nonNull",
            "requireNonNull",
            "toString",
        ],
    ),
    ("Arrays", &["asList"]),
    (
        "Collections",
        &[
            "addAll",
            "emptyList",
            "emptyMap",
            "emptySet",
            "frequency",
            "max",
            "min",
            "nCopies",
            "reverse",
            "reverseOrder",
            "singleton",
            "singletonList",
            "singletonMap",
            "sort",
            "swap",
            "unmodifiableList",
        ],
    ),
    (
        "Comparator",
        &[
            "comparing",
            "comparingDouble",
            "comparingInt",
            "comparingLong",
            "naturalOrder",
            "nullsFirst",
            "nullsLast",
            "reverseOrder",
        ],
    ),
    ("Map.Entry", &["comparingByKey", "comparingByValue"]),
    ("Optional", &["empty", "of", "ofNullable"]),
    ("Stream", &["concat", "empty", "of"]),
    ("IntStream", &["empty", "of", "range", "rangeClosed"]),
    ("LongStream", &["empty", "of", "range", "rangeClosed"]),
    ("DoubleStream", &["empty", "of"]),
    (
        "Collectors",
        &[
            "averagingDouble",
            "averagingInt",
            "averagingLong",
            "collectingAndThen",
            "counting",
            "groupingBy",
            "joining",
            "mapping",
            "maxBy",
            "minBy",
            "partitioningBy",
            "reducing",
            "summingDouble",
            "summingInt",
            "summingLong",
            "toCollection",
            "toList",
            "toMap",
            "toSet",
        ],
    ),
    ("ZonedDateTime", &["of", "ofInstant", "parse"]),
    ("Instant", &["ofEpochMilli", "ofEpochSecond", "parse"]),
    (
        "Duration",
        &[
            "between",
            "of",
            "ofDays",
            "ofHours",
            "ofMillis",
            "ofMinutes",
            "ofNanos",
            "ofSeconds",
        ],
    ),
    ("ChronoUnit", &["valueOf"]),
    ("ZoneId", &["of"]),
    ("ZoneOffset", &["of", "ofHours", "ofTotalSeconds"]),
    ("DateTimeFormatter", &["ofPattern"]),
    ("Month", &["of", "valueOf"]),
    ("DayOfWeek", &["of", "valueOf"]),
    (
        "MovingFunctions",
        &[
            "max",
            "min",
            "sum",
            "stdDev",
            "unweightedAvg",
            "linearWeightedAvg",
            "ewma",
            "holt",
            "holtWinters",
        ],
    ),
];

/// The class that has the functions of another one.
fn canonical(class: &str) -> &str {
    match class {
        "StrictMath" => "Math",
        "OptionalInt" | "OptionalLong" | "OptionalDouble" => "Optional",
        class => class,
    }
}

pub fn has_function(class: &str, name: &str) -> bool {
    let class = canonical(class);
    let mut classes = FUNCTIONS.iter().filter(|(own, _)| *own == class);
    classes.any(|(_, names)| names.contains(&name))
}

#[allow(clippy::as_conversions)]
pub fn constant(class: &str, name: &str) -> Option<V> {
    let numbered = |names: &[&str]| {
        let found = names.iter().position(|own| *own == name)?;
        u32::try_from(found + 1).ok()
    };
    Some(match (class, name) {
        ("Math" | "StrictMath", "PI") => V::Double(std::f64::consts::PI),
        ("Math" | "StrictMath", "E") => V::Double(std::f64::consts::E),
        ("Integer", "MAX_VALUE") => V::Int(i32::MAX),
        ("Integer", "MIN_VALUE") => V::Int(i32::MIN),
        ("Long", "MAX_VALUE") => V::Long(i64::MAX),
        ("Long", "MIN_VALUE") => V::Long(i64::MIN),
        ("Short", "MAX_VALUE") => V::Int(i32::from(i16::MAX)),
        ("Short", "MIN_VALUE") => V::Int(i32::from(i16::MIN)),
        ("Byte", "MAX_VALUE") => V::Int(i32::from(i8::MAX)),
        ("Byte", "MIN_VALUE") => V::Int(i32::from(i8::MIN)),
        ("Double", "MAX_VALUE") => V::Double(f64::MAX),
        ("Double", "MIN_VALUE") => V::Double(f64::from_bits(1)),
        ("Double", "MIN_NORMAL") => V::Double(f64::MIN_POSITIVE),
        ("Double", "NaN") => V::Double(f64::NAN),
        ("Double", "POSITIVE_INFINITY") => V::Double(f64::INFINITY),
        ("Double", "NEGATIVE_INFINITY") => V::Double(f64::NEG_INFINITY),
        ("Float", "MAX_VALUE") => V::Float(f32::MAX),
        ("Float", "MIN_VALUE") => V::Float(f32::from_bits(1)),
        ("Float", "NaN") => V::Float(f32::NAN),
        ("Float", "POSITIVE_INFINITY") => V::Float(f32::INFINITY),
        ("Float", "NEGATIVE_INFINITY") => V::Float(f32::NEG_INFINITY),
        ("Boolean", "TRUE") => V::Bool(true),
        ("Boolean", "FALSE") => V::Bool(false),
        ("Character", "MAX_VALUE") => V::Char(u16::MAX),
        ("Character", "MIN_VALUE") => V::Char(0),
        // Only good for the language of `toLowerCase`, where null stands for the usual one.
        ("Locale", "ROOT" | "ENGLISH" | "US") => V::Null,
        ("Month", _) => V::Month(numbered(&time::MONTHS)?),
        ("DayOfWeek", _) => V::Weekday(numbered(&time::WEEKDAYS)?),
        ("ChronoUnit", name) => V::Unit(Unit::named(name)?),
        ("ChronoField", name) => V::Part(time::PARTS.iter().find(|part| **part == name)?),
        ("ZoneOffset", "UTC") => V::Zone(UTC),
        ("Instant", "EPOCH") => V::Instant(Moment(0)),
        ("Duration", "ZERO") => V::Duration(0),
        (
            "DateTimeFormatter",
            "ISO_LOCAL_DATE"
            | "ISO_LOCAL_TIME"
            | "ISO_LOCAL_DATE_TIME"
            | "ISO_DATE"
            | "ISO_OFFSET_DATE_TIME"
            | "ISO_DATE_TIME"
            | "ISO_ZONED_DATE_TIME"
            | "ISO_INSTANT",
        ) => V::Formatter(name.into()),
        _ => return None,
    })
}

pub fn construct(run: &mut Run, class: &Name, args: Vec<V>) -> Result {
    if let Some(class) = failure(class) {
        let message = match &args[..] {
            [] => String::new(),
            [message, ..] => run.show(message)?,
        };
        return Ok(V::Failure(Fail { class, message }.into()));
    }
    let sort = match &**class {
        "HashMap" | "HashSet" => Sort::Hash,
        "TreeMap" | "TreeSet" => Sort::Natural,
        _ => Sort::Insertion,
    };
    match (&**class, &args[..]) {
        ("ArrayList", []) => run.list(Vec::new()),
        ("ArrayList", [size]) if size.integer().is_some() => run.list(Vec::new()),
        ("ArrayList", [items]) => {
            let items = run.items(items)?;
            run.list(items)
        }
        ("HashMap" | "LinkedHashMap" | "TreeMap", []) => {
            run.allocate(Object::Map(Table::new(sort)))
        }
        ("HashMap" | "LinkedHashMap" | "TreeMap", [other]) => {
            let other = match other {
                V::Params => run.all_params()?,
                other => other.clone(),
            };
            let len = match &other {
                V::Ref(number) => match run.object(*number) {
                    Object::Map(table) => table.len(),
                    _ => 0,
                },
                _ => 0,
            };
            let map = run.allocate(Object::Map(Table::sized(sort, len, 1)))?;
            super::methods::call(run, &map, "putAll", vec![other])?;
            Ok(map)
        }
        ("HashSet" | "LinkedHashSet" | "TreeSet", []) => {
            run.allocate(Object::Set(Table::new(sort)))
        }
        ("HashSet" | "LinkedHashSet" | "TreeSet", [items]) => {
            let len = run.items(items)?.len();
            let set = run.allocate(Object::Set(Table::sized(sort, len, 16)))?;
            super::methods::call(run, &set, "addAll", vec![items.clone()])?;
            Ok(set)
        }
        ("StringBuilder", [] | [V::Int(_)]) => run.allocate(Object::Builder(String::new())),
        ("StringBuilder", [text]) => {
            let text = run.chars(text)?.to_string();
            run.allocate(Object::Builder(text))
        }
        ("StringJoiner", [separator, around @ ..]) if matches!(around.len(), 0 | 2) => {
            let around = match around {
                [prefix, suffix] => (
                    run.chars(prefix)?.to_string(),
                    run.chars(suffix)?.to_string(),
                ),
                _ => Default::default(),
            };
            let separator = run.chars(separator)?.to_string();
            run.allocate(Object::Joiner {
                parts: Vec::new(),
                separator,
                around,
            })
        }
        ("String", []) => Ok(V::text("")),
        ("Object", []) => run.allocate(Object::Optional(None)),
        (_, args) => fail(
            ARGUMENT,
            format!("constructor [{class}, <init>/{}] not found", args.len()),
        ),
    }
}

pub fn call(run: &mut Run, class: &str, name: &str, args: Vec<V>) -> Result {
    let found = match canonical(class) {
        "Math" => math(run, name, &args)?,
        "Integer" | "Long" | "Double" | "Float" => number(run, class, name, &args)?,
        "Boolean" | "Character" | "String" | "Objects" => basic(run, class, name, &args)?,
        "Collectors" => collector(run, name, &args)?,
        "MovingFunctions" => Some(moving(run, name, &args)?),
        "ZonedDateTime" | "Instant" | "Duration" | "ChronoUnit" | "ZoneId" | "ZoneOffset"
        | "DateTimeFormatter" | "Month" | "DayOfWeek" => times(run, class, name, &args)?,
        class => collections(run, class, name, &args)?,
    };
    found.map_or_else(
        || {
            fail(
                ARGUMENT,
                format!("static method [{class}, {name}/{}] not found", args.len()),
            )
        },
        Ok,
    )
}

/// `Math.round`
#[allow(clippy::as_conversions)]
fn round(n: f64) -> i64 {
    let floor = n.floor();
    (if n - floor >= 0.5 { floor + 1.0 } else { floor }) as i64
}

fn signum(n: f64) -> f64 {
    if n == 0.0 || n.is_nan() {
        n
    } else {
        n.signum()
    }
}

/// The remainder for the quotient that is closest.
fn remainder(x: f64, y: f64) -> f64 {
    if x.is_nan() || y.is_nan() || x.is_infinite() || y == 0.0 {
        return f64::NAN;
    }
    if y.is_infinite() {
        return x;
    }
    // Twice the divisor keeps whether the quotient is even. It overflows only if x is smaller.
    let (whole, twice) = (y.abs(), 2.0 * y.abs());
    let rest = if twice.is_finite() {
        x.abs() % twice
    } else {
        x.abs()
    };
    let rest = if rest <= whole / 2.0 {
        rest
    } else if rest < whole * 1.5 {
        rest - whole
    } else {
        rest - twice
    };
    if x.is_sign_negative() { -rest } else { rest }
}

fn math(run: &mut Run, name: &str, args: &[V]) -> Result<Option<V>> {
    let numbers: Result<Vec<f64>> = args.iter().map(|arg| run.real(arg)).collect();
    let result = match (name, &numbers?[..]) {
        ("round", [n]) => return Ok(Some(V::Long(round(*n)))),
        ("abs", [n]) => n.abs(),
        ("acos", [n]) => n.acos(),
        ("asin", [n]) => n.asin(),
        ("atan", [n]) => n.atan(),
        ("atan2", [y, x]) => y.atan2(*x),
        ("cbrt", [n]) => n.cbrt(),
        ("ceil", [n]) => n.ceil(),
        ("copySign", [a, b]) => a.copysign(*b),
        ("cos", [n]) => n.cos(),
        ("cosh", [n]) => n.cosh(),
        ("exp", [n]) => n.exp(),
        ("expm1", [n]) => n.exp_m1(),
        ("floor", [n]) => n.floor(),
        ("hypot", [a, b]) => a.hypot(*b),
        ("IEEEremainder", [a, b]) => remainder(*a, *b),
        ("log", [n]) => n.ln(),
        ("log10", [n]) => n.log10(),
        ("log1p", [n]) => n.ln_1p(),
        ("max", [a, b]) => larger(*a, *b, true),
        ("min", [a, b]) => larger(*a, *b, false),
        ("nextDown", [n]) => n.next_down(),
        ("nextUp", [n]) => n.next_up(),
        ("pow", [a, b]) => power(*a, *b),
        ("rint", [n]) => n.round_ties_even(),
        ("signum", [n]) => signum(*n),
        ("sin", [n]) => n.sin(),
        ("sinh", [n]) => n.sinh(),
        ("sqrt", [n]) => n.sqrt(),
        ("tan", [n]) => n.tan(),
        ("tanh", [n]) => n.tanh(),
        // Java multiplies with the rounded quotient.
        ("toDegrees", [n]) => n * (180.0 / std::f64::consts::PI),
        ("toRadians", [n]) => n * (std::f64::consts::PI / 180.0),
        ("ulp", [n]) if n.is_infinite() => f64::INFINITY,
        ("ulp", [n]) if n.abs() == f64::MAX => n.abs() - n.abs().next_down(),
        ("ulp", [n]) => n.abs().next_up() - n.abs(),
        _ => return Ok(None),
    };
    Ok(Some(V::Double(result)))
}

/// `Math.pow`, which gives NaN in two cases where C gives 1.
pub fn power(a: f64, b: f64) -> f64 {
    if b.is_nan() || (a.abs() == 1.0 && b.is_infinite()) {
        return f64::NAN;
    }
    a.powf(b)
}

fn number(run: &mut Run, class: &str, name: &str, args: &[V]) -> Result<Option<V>> {
    let is_int = class == "Integer";
    #[allow(clippy::as_conversions)]
    let whole = |n: i64| if is_int { V::Int(n as i32) } else { V::Long(n) };
    #[allow(clippy::as_conversions)]
    let real = |n: f64| match class {
        "Float" => V::Float(n as f32),
        _ => V::Double(n),
    };
    let signed =
        |order: std::cmp::Ordering| V::Int(i32::from(order.is_gt()) - i32::from(order.is_lt()));
    if name == "hashCode" && args.len() == 1 {
        return run.hash(&args[0]).map(|hash| Some(V::Int(hash)));
    }
    if matches!(class, "Double" | "Float") {
        return Ok(Some(match (name, args) {
            ("doubleToLongBits", [n]) => {
                let n = run.real(n)?;
                let bits = if n.is_nan() { f64::NAN } else { n }.to_bits();
                V::Long(bits.cast_signed())
            }
            ("longBitsToDouble", [n]) => V::Double(f64::from_bits(run.int(n)?.cast_unsigned())),
            ("parseDouble" | "parseFloat", [text]) => real(parse_real(&run.chars(text)?)?),
            ("valueOf", [V::Text(text)]) => real(parse_real(text)?),
            ("valueOf", [n]) => real(run.real(n)?),
            ("toString", [n]) => {
                let n = real(run.real(n)?);
                let text = run.show(&n)?;
                run.text(text)?
            }
            ("isNaN", [n]) => V::Bool(run.real(n)?.is_nan()),
            ("isInfinite", [n]) => V::Bool(run.real(n)?.is_infinite()),
            ("isFinite", [n]) => V::Bool(run.real(n)?.is_finite()),
            (name, [a, b]) => {
                let (a, b) = (run.real(a)?, run.real(b)?);
                match name {
                    "compare" => signed(order(a, b)),
                    "max" | "min" => real(larger(a, b, name == "max")),
                    "sum" => real(a + b),
                    _ => return Ok(None),
                }
            }
            _ => return Ok(None),
        }));
    }
    match (name, args) {
        ("parseInt" | "parseLong" | "valueOf", [V::Text(text), rest @ ..]) if rest.len() < 2 => {
            let radix = rest.first().map_or(Ok(10), |radix| run.int(radix))?;
            let n = parse_integer(text, radix)?;
            if is_int && i32::try_from(n).is_err() {
                return fail(
                    super::value::NUMBER_FORMAT,
                    format!("For input string: \"{text}\""),
                );
            }
            return Ok(Some(whole(n)));
        }
        _ => {}
    }
    let numbers: Result<Vec<i64>> = args.iter().map(|arg| run.int(arg)).collect();
    let numbers = numbers?;
    if is_int && numbers.iter().any(|n| i32::try_from(*n).is_err()) {
        return fail(CAST, "Cannot cast java.lang.Long to java.lang.Integer");
    }
    // The bits of an integer as those of a long one, with zeros before them.
    let bits = |n: i64| {
        let bits = n.cast_unsigned();
        if is_int { bits & 0xFFFF_FFFF } else { bits }
    };
    let unused = if is_int { 32 } else { 0 };
    let based = |n: u64, radix: u32| radix_text(i128::from(n), radix);
    Ok(Some(match (name, &numbers[..]) {
        ("toString", [n]) => run.text(n.to_string())?,
        ("toString", [n, radix]) => {
            let radix = u32::try_from(*radix)
                .ok()
                .filter(|radix| (2..=36).contains(radix));
            run.text(radix_text(i128::from(*n), radix.unwrap_or(10)))?
        }
        ("toBinaryString", [n]) => run.text(based(bits(*n), 2))?,
        ("toOctalString", [n]) => run.text(based(bits(*n), 8))?,
        ("toHexString", [n]) => run.text(based(bits(*n), 16))?,
        ("valueOf", [n]) => whole(*n),
        ("compare", [a, b]) => signed(a.cmp(b)),
        ("max", [a, b]) => whole(*a.max(b)),
        ("min", [a, b]) => whole(*a.min(b)),
        ("sum", [a, b]) => whole(a.wrapping_add(*b)),
        ("signum", [n]) => signed(n.cmp(&0)),
        ("bitCount", [n]) => V::Int(bits(*n).count_ones().cast_signed()),
        ("numberOfLeadingZeros", [n]) => V::Int((bits(*n).leading_zeros() - unused).cast_signed()),
        ("numberOfTrailingZeros", [n]) => {
            V::Int(bits(*n).trailing_zeros().min(64 - unused).cast_signed())
        }
        ("reverse", [n]) => whole((bits(*n).reverse_bits() >> unused).cast_signed()),
        ("highestOneBit", [n]) => {
            let highest = bits(*n).checked_ilog2().map_or(0, |bit| 1u64 << bit);
            whole(highest.cast_signed())
        }
        ("lowestOneBit", [n]) => whole(n & n.wrapping_neg()),
        _ => return Ok(None),
    }))
}

fn basic(run: &mut Run, class: &str, name: &str, args: &[V]) -> Result<Option<V>> {
    let truths = |run: &Run| -> Result<Vec<bool>> { args.iter().map(|v| run.truth(v)).collect() };
    Ok(Some(match (class, name, args) {
        (_, "hashCode", [value]) => V::Int(run.hash(value)?),
        ("Objects", "toString", [V::Null, default]) => default.clone(),
        (_, "toString", [value, ..]) | ("String", "valueOf" | "copyValueOf", [value]) => {
            let array = match value {
                V::Ref(number) => match run.object(*number) {
                    Object::List(items, Growth::Fixed(_)) => Some(items.clone()),
                    _ => None,
                },
                _ => None,
            };
            let text = match array {
                // An array of characters is a text.
                Some(items) if items.iter().all(|item| matches!(item, V::Char(_))) => {
                    let texts: Result<Vec<_>> = items.iter().map(|item| run.show(item)).collect();
                    texts?.concat()
                }
                _ => run.show(value)?,
            };
            run.text(text)?
        }
        ("Boolean", "parseBoolean" | "valueOf", [V::Text(text)]) => {
            V::Bool(text.eq_ignore_ascii_case("true"))
        }
        ("Boolean", "valueOf", [value]) => V::Bool(run.truth(value)?),
        ("Boolean", "compare", [_, _]) => {
            let truths = truths(run)?;
            V::Int(i32::from(truths[0]) - i32::from(truths[1]))
        }
        ("Boolean", "logicalAnd", [_, _]) => V::Bool(truths(run)?.into_iter().all(|v| v)),
        ("Boolean", "logicalOr", [_, _]) => V::Bool(truths(run)?.into_iter().any(|v| v)),
        ("Boolean", "logicalXor", [_, _]) => {
            let truths = truths(run)?;
            V::Bool(truths[0] != truths[1])
        }
        ("Character", "compare", [a, b]) => super::methods::int(run.int(a)? - run.int(b)?)?,
        ("Character", name, [value]) => {
            let code = u32::try_from(run.int(value)?).ok().and_then(char::from_u32);
            let Some(c) = code else {
                return Ok(Some(V::Bool(false)));
            };
            let changed = |mut to: Vec<char>| {
                // Changes that take more than one character do not happen.
                let to = if to.len() == 1 { to.remove(0) } else { c };
                let mut units = [0; 2];
                match value {
                    V::Char(_) => V::Char(to.encode_utf16(&mut units)[0]),
                    _ => V::Int(u32::from(to).cast_signed()),
                }
            };
            match name {
                "valueOf" => value.clone(),
                "isDigit" => V::Bool(c.is_numeric() && c.to_digit(10).is_some()),
                "isLetter" => V::Bool(c.is_alphabetic()),
                "isAlphabetic" => V::Bool(c.is_alphabetic()),
                "isLetterOrDigit" => V::Bool(c.is_alphabetic() || c.is_ascii_digit()),
                "isUpperCase" => V::Bool(c.is_uppercase()),
                "isLowerCase" => V::Bool(c.is_lowercase()),
                "isWhitespace" => V::Bool(
                    c.is_whitespace()
                        && !matches!(c, '\u{a0}' | '\u{2007}' | '\u{202f}' | '\u{85}')
                        || ('\u{1c}'..='\u{1f}').contains(&c),
                ),
                "toUpperCase" => changed(c.to_uppercase().collect()),
                "toLowerCase" => changed(c.to_lowercase().collect()),
                "getNumericValue" => V::Int(c.to_digit(36).map_or(-1, u32::cast_signed)),
                _ => return Ok(None),
            }
        }
        ("String", "join", [separator, items]) => {
            let separator = run.chars(separator)?;
            let items = run.items(items)?;
            let texts: Result<Vec<_>> = items.iter().map(|item| run.show(item)).collect();
            run.charge(items.len().saturating_mul(separator.len()) / 8)?;
            run.text(texts?.join(&separator))?
        }
        ("String", "format", [V::Null, rest @ ..]) => return basic(run, class, name, rest),
        ("String", "format", [pattern, rest @ ..]) => {
            let pattern = run.chars(pattern)?;
            let args = match rest {
                [list @ V::Ref(number)] if matches!(run.object(*number), Object::List(..)) => {
                    run.items(list)?
                }
                rest => rest.to_vec(),
            };
            let text = format(run, &pattern, &args)?;
            run.text(text)?
        }
        ("Objects", "equals", [a, b]) => V::Bool(run.equals(a, b)?),
        ("Objects", "isNull", [value]) => V::Bool(*value == V::Null),
        ("Objects", "nonNull", [value]) => V::Bool(*value != V::Null),
        ("Objects", "requireNonNull", [V::Null, rest @ ..]) => {
            let message = rest
                .first()
                .map_or(Ok(String::new()), |text| run.show(text))?;
            return fail(super::value::NULL, message);
        }
        ("Objects", "requireNonNull", [value, ..]) => value.clone(),
        ("Objects", "hash", values) => {
            let values = match values {
                [list @ V::Ref(_)] => list.clone(),
                values => run.list(values.to_vec())?,
            };
            V::Int(run.hash(&values)?)
        }
        _ => return Ok(None),
    }))
}

fn collections(run: &mut Run, class: &str, name: &str, args: &[V]) -> Result<Option<V>> {
    let numbers = |run: &Run| -> Result<Vec<i64>> { args.iter().map(|v| run.int(v)).collect() };
    let kind = match class {
        "IntStream" => Kind::Int,
        "LongStream" => Kind::Long,
        "DoubleStream" => Kind::Double,
        _ => Kind::Any,
    };
    let comparator = |run: &mut Run, comparator: Comparator| {
        run.allocate(Object::Comparator(comparator)).map(Some)
    };
    let natural = V::Null;
    match (class, name, args) {
        ("Arrays", "asList", [list @ V::Ref(_)]) | ("Collections", "unmodifiableList", [list]) => {
            let items = run.items(list)?;
            run.allocate(Object::List(items, Growth::ReadOnly))
                .map(Some)
        }
        ("Arrays", "asList", items) => run
            .allocate(Object::List(items.to_vec(), Growth::ReadOnly))
            .map(Some),
        ("Collections", "emptyList" | "singletonList", items) if items.len() < 2 => run
            .allocate(Object::List(items.to_vec(), Growth::ReadOnly))
            .map(Some),
        ("Collections", "emptySet" | "singleton", items) if items.len() < 2 => {
            let set = run.allocate(Object::Set(Table::new(Sort::Insertion)))?;
            for item in items {
                super::methods::call(run, &set, "add", vec![item.clone()])?;
            }
            Ok(Some(set))
        }
        ("Collections", "emptyMap", []) => run
            .allocate(Object::Map(Table::new(Sort::Insertion)))
            .map(Some),
        ("Collections", "singletonMap", [_, _]) => {
            let map = run.allocate(Object::Map(Table::new(Sort::Insertion)))?;
            super::methods::call(run, &map, "put", args.to_vec())?;
            Ok(Some(map))
        }
        ("Collections", "nCopies", [count, value]) => {
            let Ok(count) = usize::try_from(run.int(count)?) else {
                return fail(ARGUMENT, "List length < 0");
            };
            run.charge(count)?;
            let items = vec![value.clone(); count];
            run.allocate(Object::List(items, Growth::ReadOnly))
                .map(Some)
        }
        ("Collections", "sort", [list, rest @ ..]) if rest.len() < 2 => {
            let order = rest.first().unwrap_or(&natural).clone();
            super::methods::call(run, list, "sort", vec![order]).map(Some)
        }
        ("Collections", "reverse", [list]) => {
            let items = run.items(list)?;
            for (i, item) in items.into_iter().rev().enumerate() {
                super::methods::call(run, list, "set", vec![super::methods::int(i)?, item])?;
            }
            Ok(Some(V::Null))
        }
        ("Collections", "swap", [list, i, j]) => {
            let mut call = |name, args| super::methods::call(run, list, name, args);
            let (a, b) = (call("get", vec![i.clone()])?, call("get", vec![j.clone()])?);
            call("set", vec![i.clone(), b])?;
            call("set", vec![j.clone(), a])?;
            Ok(Some(V::Null))
        }
        ("Collections", "addAll", [to, items]) => {
            super::methods::call(run, to, "addAll", vec![items.clone()]).map(Some)
        }
        ("Collections", "frequency", [list, value]) => {
            let mut count = 0;
            for item in run.items(list)? {
                count += i32::from(run.equals(value, &item)?);
            }
            Ok(Some(V::Int(count)))
        }
        ("Collections", "max" | "min", [list, rest @ ..]) if rest.len() < 2 => {
            let items = run.items(list)?;
            let order = rest.first().unwrap_or(&natural).clone();
            match extreme(run, items, &order, name == "max")? {
                None => fail("NoSuchElementException", ""),
                found => Ok(found),
            }
        }
        ("Collections" | "Comparator", "reverseOrder", []) => {
            comparator(run, Comparator::Reversed(V::Null))
        }
        ("Collections", "reverseOrder", [inner]) => {
            comparator(run, Comparator::Reversed(inner.clone()))
        }
        ("Comparator", "naturalOrder", []) => comparator(run, Comparator::Natural),
        (
            "Comparator",
            "comparing" | "comparingInt" | "comparingLong" | "comparingDouble",
            [key, rest @ ..],
        ) if rest.len() < 2 => comparator(run, Comparator::By(key.clone(), rest.first().cloned())),
        ("Comparator", "nullsFirst" | "nullsLast", [inner]) => {
            comparator(run, Comparator::Nulls(name == "nullsFirst", inner.clone()))
        }
        ("Map.Entry", "comparingByKey" | "comparingByValue", rest) if rest.len() < 2 => {
            let by_key = name == "comparingByKey";
            comparator(run, Comparator::Entry(by_key, rest.first().cloned()))
        }
        ("Optional", "empty", []) => run.allocate(Object::Optional(None)).map(Some),
        ("Optional", "of", [V::Null]) => null("Optional.of"),
        ("Optional", "of" | "ofNullable", [value]) => {
            let value = Some(value.clone()).filter(|value| *value != V::Null);
            run.allocate(Object::Optional(value)).map(Some)
        }
        ("Stream", "concat", [a, b]) => {
            let mut items = run.items(a)?;
            items.extend(run.items(b)?);
            run.allocate(Object::Stream(items, kind)).map(Some)
        }
        ("IntStream" | "LongStream", "range" | "rangeClosed", [_, _]) => {
            let numbers = numbers(run)?;
            let last = if name == "range" {
                numbers[1]
            } else {
                numbers[1].saturating_add(1)
            };
            let len = usize::try_from(last.saturating_sub(numbers[0])).unwrap_or(0);
            run.charge(len)?;
            #[allow(clippy::as_conversions)]
            let one = |n| {
                if kind == Kind::Int {
                    V::Int(n as i32)
                } else {
                    V::Long(n)
                }
            };
            let items = (numbers[0]..last).map(one).collect();
            run.allocate(Object::Stream(items, kind)).map(Some)
        }
        (_, "empty", []) => run.allocate(Object::Stream(Vec::new(), kind)).map(Some),
        (_, "of", items) => {
            let items = match items {
                [list @ V::Ref(number)] if matches!(run.object(*number), Object::List(..)) => {
                    run.items(list)?
                }
                items => items.to_vec(),
            };
            let typ = match kind {
                Kind::Int => super::ast::Base::Int,
                Kind::Long => super::ast::Base::Long,
                Kind::Double => super::ast::Base::Double,
                Kind::Any => super::ast::Base::Any,
            };
            let typ = super::ast::Type::of(typ);
            let items = items.into_iter().map(|item| run.convert(item, typ, false));
            let items = items.collect::<Result<_>>()?;
            run.allocate(Object::Stream(items, kind)).map(Some)
        }
        _ => Ok(None),
    }
}

fn collector(run: &mut Run, name: &str, args: &[V]) -> Result<Option<V>> {
    let found = match (name, args) {
        ("toList", []) => Collector::List,
        ("toSet", []) => Collector::Set,
        ("toCollection", [supplier]) => Collector::To(supplier.clone()),
        ("counting", []) => Collector::Count,
        ("joining", [] | [_] | [_, _, _]) => {
            let texts: Result<Vec<_>> = args.iter().map(|arg| run.chars(arg)).collect();
            let mut texts = texts?.into_iter().map(|text| text.to_string());
            let mut next = || texts.next().unwrap_or_default();
            Collector::Join(next(), next(), next())
        }
        ("averagingInt" | "averagingLong" | "averagingDouble", [function]) => {
            Collector::Average(function.clone())
        }
        ("summingInt", [function]) => Collector::Sum(function.clone(), Kind::Int),
        ("summingLong", [function]) => Collector::Sum(function.clone(), Kind::Long),
        ("summingDouble", [function]) => Collector::Sum(function.clone(), Kind::Double),
        ("minBy" | "maxBy", [order]) => Collector::Extreme(order.clone(), name == "maxBy"),
        ("mapping", [function, inner]) => Collector::Mapping(function.clone(), inner.clone()),
        ("reducing", [operator]) => Collector::Reducing(None, None, operator.clone()),
        ("reducing", [start, operator]) => {
            Collector::Reducing(Some(start.clone()), None, operator.clone())
        }
        ("reducing", [start, function, operator]) => Collector::Reducing(
            Some(start.clone()),
            Some(function.clone()),
            operator.clone(),
        ),
        ("groupingBy", [function, rest @ ..]) if rest.len() < 2 => {
            Collector::Grouping(function.clone(), rest.first().cloned())
        }
        ("partitioningBy", [function, rest @ ..]) if rest.len() < 2 => {
            Collector::Partitioning(function.clone(), rest.first().cloned())
        }
        ("toMap", [key, value, rest @ ..]) if rest.len() < 2 => {
            Collector::Map(key.clone(), value.clone(), rest.first().cloned())
        }
        ("collectingAndThen", [inner, function]) => {
            Collector::Then(inner.clone(), function.clone())
        }
        _ => return Ok(None),
    };
    run.allocate(Object::Collector(found)).map(Some)
}

/// `MovingFunctions`, which the environment has.
fn moving(run: &mut Run, name: &str, args: &[V]) -> Result {
    let Some(functions) = run.env.functions else {
        return fail(
            UNSUPPORTED,
            format!("[MovingFunctions.{name}] is only available in a [moving_fn] aggregation"),
        );
    };
    let Some((values, args)) = args.split_first() else {
        return fail(ARGUMENT, format!("[MovingFunctions.{name}] needs values"));
    };
    let numbers = |run: &Run, values: &[V]| -> Result<Vec<f64>> {
        let number = |value: &V| match value {
            V::Bool(value) => Ok(f64::from(u8::from(*value))),
            value => run.real(value),
        };
        values.iter().map(number).collect()
    };
    let values = run.items(values)?;
    let (values, args) = (numbers(run, &values)?, numbers(run, args)?);
    run.charge(values.len())?;
    match functions(name, &values, &args) {
        Ok(result) => Ok(V::Double(result)),
        Err(message) => fail(ARGUMENT, message),
    }
}

fn times(run: &mut Run, class: &str, name: &str, args: &[V]) -> Result<Option<V>> {
    let named = |run: &Run, names: &[&str], value: &V| -> Result<u32> {
        let own = run.chars(value)?;
        let found = names.iter().position(|name| *name == &*own);
        match found.and_then(|found| u32::try_from(found + 1).ok()) {
            Some(number) => Ok(number),
            None => fail(ARGUMENT, format!("No enum constant {class}.{own}")),
        }
    };
    let numbered = |run: &Run, value: &V, most: u32| -> Result<u32> {
        let own = run.int(value)?;
        match u32::try_from(own) {
            Ok(number) if (1..=most).contains(&number) => Ok(number),
            _ => fail(
                super::value::DATE_TIME,
                format!("Invalid value for {class}: {own}"),
            ),
        }
    };
    Ok(Some(match (class, name, args) {
        ("ZonedDateTime", "parse", [text]) => {
            let (moment, zone) = time::parse_zoned(&run.chars(text)?)?;
            V::Date(moment, zone)
        }
        ("ZonedDateTime", "ofInstant", [V::Instant(moment), V::Zone(zone)]) => {
            V::Date(*moment, *zone)
        }
        ("ZonedDateTime", "of", [parts @ .., V::Zone(zone)]) if parts.len() == 7 => {
            let parts: Result<Vec<i64>> = parts.iter().map(|part| run.int(part)).collect();
            let parts = parts?;
            let part = |i: usize| u32::try_from(parts[i]).ok();
            let local = || {
                let year = i32::try_from(parts[0]).ok()?;
                let date = chrono::NaiveDate::from_ymd_opt(year, part(1)?, part(2)?)?;
                let nano = part(6).filter(|nano| *nano < 1_000_000_000)?;
                date.and_hms_nano_opt(part(3)?, part(4)?, part(5)?, nano)
            };
            match local() {
                Some(local) => V::Date(Moment::from_local(local, *zone, None)?, *zone),
                None => {
                    let parts = double_text(run.real(&args[0])?);
                    return fail(
                        super::value::DATE_TIME,
                        format!("Invalid date in the year {parts}"),
                    );
                }
            }
        }
        ("Instant", "parse", [text]) => V::Instant(time::parse_instant(&run.chars(text)?)?),
        ("Instant", "ofEpochMilli", [millis]) => V::Instant(Moment::from_millis(run.int(millis)?)),
        ("Instant", "ofEpochSecond", [seconds, rest @ ..]) if rest.len() < 2 => {
            let nanos = rest.first().map_or(Ok(0), |nanos| run.int(nanos))?;
            let seconds = i128::from(run.int(seconds)?) * time::NANOS;
            V::Instant(Moment(seconds + i128::from(nanos)))
        }
        ("Duration", "between", [from, to]) => {
            let nanos = match (from, to) {
                (V::Date(from, _) | V::Instant(from), V::Date(to, _) | V::Instant(to)) => {
                    to.0 - from.0
                }
                _ => {
                    // Has the message for what is not a time.
                    between(run, Unit::Nanos, from, to)?;
                    0
                }
            };
            duration(Some(nanos))?
        }
        ("Duration", "of", [amount, V::Unit(unit)]) if *unit <= Unit::Days => {
            duration(i128::from(run.int(amount)?).checked_mul(unit.nanos()))?
        }
        ("Duration", name, [amount]) if name != "between" => {
            let unit = name.strip_prefix("of").map(str::to_uppercase);
            let Some(unit) = unit.and_then(|unit| Unit::named(&unit)) else {
                return Ok(None);
            };
            duration(i128::from(run.int(amount)?).checked_mul(unit.nanos()))?
        }
        ("ChronoUnit", "valueOf", [text]) => {
            let text = run.chars(text)?;
            match Unit::named(&text) {
                Some(unit) => V::Unit(unit),
                None => return fail(ARGUMENT, format!("No enum constant ChronoUnit.{text}")),
            }
        }
        ("ZoneId" | "ZoneOffset", "of", [text]) => V::Zone(Zone::named(&run.chars(text)?)?),
        ("ZoneOffset", "ofHours", [hours]) => {
            V::Zone(time::fixed(run.int(hours)?.saturating_mul(3600))?)
        }
        ("ZoneOffset", "ofTotalSeconds", [seconds]) => V::Zone(time::fixed(run.int(seconds)?)?),
        ("DateTimeFormatter", "ofPattern", [pattern, ..]) if args.len() < 3 => {
            let pattern = run.chars(pattern)?;
            time::check_pattern(&pattern)?;
            V::Formatter(pattern)
        }
        ("Month", "of", [number]) => V::Month(numbered(run, number, 12)?),
        ("DayOfWeek", "of", [number]) => V::Weekday(numbered(run, number, 7)?),
        ("Month", "valueOf", [name]) => V::Month(named(run, &time::MONTHS, name)?),
        ("DayOfWeek", "valueOf", [name]) => V::Weekday(named(run, &time::WEEKDAYS, name)?),
        _ => return Ok(None),
    }))
}
