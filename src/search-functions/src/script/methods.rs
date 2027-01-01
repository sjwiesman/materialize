// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The methods of values, by their names in Java.

use chrono::{Datelike, Timelike};

use super::run::{Run, index, null, order};
use super::time::{self, Moment, NANOS, Zone};
use super::value::{
    ARGUMENT, CAST, Collector, Comparator, Growth, Key, Kind, LIMIT, NUMBER_FORMAT, Object, Result,
    STATE, Sort, Table, UNSUPPORTED, Unit, V, fail,
};
use crate::geo;

/// The names of all methods here. A script that calls another one does not compile.
pub const NAMES: &[&str] = &[
    "abs",
    "add",
    "addAll",
    "allMatch",
    "any",
    "anyMatch",
    "append",
    "apply",
    "applyAsDouble",
    "applyAsInt",
    "applyAsLong",
    "arcDistance",
    "arcDistanceWithDefault",
    "asCollection",
    "asDoubleStream",
    "asList",
    "asLongStream",
    "atZone",
    "average",
    "between",
    "booleanValue",
    "boxed",
    "byteValue",
    "charAt",
    "charValue",
    "chars",
    "clear",
    "clone",
    "collect",
    "compare",
    "compareTo",
    "compareToIgnoreCase",
    "computeIfAbsent",
    "computeIfPresent",
    "compute",
    "concat",
    "contains",
    "containsAll",
    "containsKey",
    "containsValue",
    "contentEquals",
    "count",
    "decodeBase64",
    "delete",
    "deleteCharAt",
    "distinct",
    "dividedBy",
    "doubleValue",
    "each",
    "eachWithIndex",
    "encodeBase64",
    "endsWith",
    "entrySet",
    "equals",
    "equalsIgnoreCase",
    "every",
    "filter",
    "find",
    "findAll",
    "findAny",
    "findFirst",
    "findResult",
    "findResults",
    "flatMap",
    "floatValue",
    "forEach",
    "forEachOrdered",
    "forEachRemaining",
    "format",
    "geohashDistance",
    "geohashDistanceWithDefault",
    "get",
    "getAsDouble",
    "getAsInt",
    "getAsLong",
    "getByPath",
    "getDayOfMonth",
    "getDayOfWeek",
    "getDayOfWeekEnum",
    "getDayOfYear",
    "getEpochSecond",
    "getHour",
    "getId",
    "getKey",
    "getLat",
    "getLats",
    "getLength",
    "getLon",
    "getLong",
    "getLons",
    "getMessage",
    "getMinute",
    "getMonth",
    "getMonthValue",
    "getNano",
    "getOffset",
    "getOrDefault",
    "getSecond",
    "getSeconds",
    "getValue",
    "getYear",
    "getZone",
    "groupBy",
    "hasNext",
    "hashCode",
    "ifPresent",
    "indexOf",
    "insert",
    "intValue",
    "isAfter",
    "isBefore",
    "isEmpty",
    "isEqual",
    "isInfinite",
    "isNaN",
    "isNegative",
    "isPresent",
    "isZero",
    "iterator",
    "join",
    "keySet",
    "lastIndexOf",
    "length",
    "limit",
    "longValue",
    "map",
    "mapToDouble",
    "mapToInt",
    "mapToLong",
    "mapToObj",
    "max",
    "merge",
    "min",
    "minus",
    "minusDays",
    "minusHours",
    "minusMillis",
    "minusMinutes",
    "minusMonths",
    "minusNanos",
    "minusSeconds",
    "minusWeeks",
    "minusYears",
    "multipliedBy",
    "name",
    "negated",
    "next",
    "noneMatch",
    "ofPattern",
    "orElse",
    "orElseGet",
    "ordinal",
    "peek",
    "planeDistance",
    "planeDistanceWithDefault",
    "plus",
    "plusDays",
    "plusHours",
    "plusMillis",
    "plusMinutes",
    "plusMonths",
    "plusNanos",
    "plusSeconds",
    "plusWeeks",
    "plusYears",
    "put",
    "putAll",
    "putIfAbsent",
    "reduce",
    "regionMatches",
    "remove",
    "removeAll",
    "removeIf",
    "replace",
    "replaceAll",
    "retainAll",
    "reverse",
    "reversed",
    "sequential",
    "set",
    "setCharAt",
    "setLength",
    "shortValue",
    "size",
    "skip",
    "sort",
    "sorted",
    "split",
    "splitOnToken",
    "startsWith",
    "stream",
    "subList",
    "subSequence",
    "substring",
    "sum",
    "test",
    "accept",
    "thenComparing",
    "thenComparingDouble",
    "thenComparingInt",
    "thenComparingLong",
    "toArray",
    "toCharArray",
    "toDays",
    "toEpochMilli",
    "toEpochSecond",
    "toHours",
    "toInstant",
    "toLowerCase",
    "toMillis",
    "toMinutes",
    "toNanos",
    "toString",
    "toUpperCase",
    "trim",
    "truncatedTo",
    "until",
    "values",
    "withDayOfMonth",
    "withDayOfYear",
    "withHour",
    "withMinute",
    "withMonth",
    "withNano",
    "withSecond",
    "withYear",
    "withZoneSameInstant",
    "withZoneSameLocal",
];

/// What the functions for each class return if there is no such method.
type Found = Result<Option<V>>;

pub fn call(run: &mut Run, of: &V, name: &str, args: Vec<V>) -> Result {
    if *of == V::Null {
        return null(&format!("{name}()"));
    }
    match (name, &args[..]) {
        ("equals", [other]) => return Ok(V::Bool(run.equals(of, other)?)),
        ("hashCode", []) => return Ok(V::Int(run.hash(of)?)),
        ("toString", []) => {
            let text = run.show(of)?;
            return run.text(text);
        }
        ("compareTo", [other]) => return compare_to(run, of, other),
        _ => {}
    }
    let found = match of {
        V::Text(text) => of_text(run, text, name, &args),
        V::Doc(field) => match of_doc(run, *field, name, &args)? {
            Some(value) => Ok(Some(value)),
            None => {
                let items = run.items(of)?;
                let list = run.allocate(Object::List(items, Growth::ReadOnly))?;
                of_list(run, &list, name, &args)
            }
        },
        V::Params => match (name, &args[..]) {
            ("get", [V::Text(name)]) => run.param(name).map(Some),
            ("containsKey", [V::Text(name)]) => Ok(Some(V::Bool(run.has_param(name)))),
            _ => {
                let params = run.all_params()?;
                return call(run, &params, name, args);
            }
        },
        V::Ref(number) => of_object(run, of, *number, name, &args),
        V::Failure(failure) if name == "getMessage" && args.is_empty() => {
            run.text(&failure.message).map(Some)
        }
        V::Bool(_) if name == "booleanValue" && args.is_empty() => Ok(Some(of.clone())),
        V::Char(_) if name == "charValue" && args.is_empty() => Ok(Some(of.clone())),
        of if of.number().is_some() && args.is_empty() => of_number(of, name),
        of => of_time(run, of, name, &args),
    };
    found?.map_or_else(
        || {
            let class = run.class(of);
            fail(
                ARGUMENT,
                format!("dynamic method [{class}, {name}/{}] not found", args.len()),
            )
        },
        Ok,
    )
}

fn compare_to(run: &mut Run, of: &V, other: &V) -> Result {
    // Java gives the distance for texts and characters.
    let distance = match (of, other) {
        (V::Text(a), V::Text(b)) => {
            let mut units = a.encode_utf16().zip(b.encode_utf16());
            let len = |text: &str| i64::try_from(text.encode_utf16().count()).unwrap_or(0);
            match units.find(|(a, b)| a != b) {
                Some((a, b)) => i64::from(a) - i64::from(b),
                None => len(a) - len(b),
            }
        }
        (V::Char(a), V::Char(b)) => i64::from(*a) - i64::from(*b),
        (V::Month(a), V::Month(b)) | (V::Weekday(a), V::Weekday(b)) => {
            i64::from(*a) - i64::from(*b)
        }
        _ => {
            i64::from(run.compare(of, other)?.is_gt()) - i64::from(run.compare(of, other)?.is_lt())
        }
    };
    int(distance)
}

pub fn int(n: impl TryInto<i64>) -> Result {
    let n = n.try_into().ok().and_then(|n| i32::try_from(n).ok());
    Ok(V::Int(n.unwrap_or(i32::MAX)))
}

#[allow(clippy::as_conversions)]
fn of_number(of: &V, name: &str) -> Found {
    let n = of.number().unwrap_or(0.0);
    let long = of.integer().unwrap_or(n as i64);
    let int = of.integer().map_or(n as i32, |n| n as i32);
    Ok(Some(match (name, of) {
        ("intValue", _) => V::Int(int),
        ("longValue", _) => V::Long(long),
        ("shortValue", _) => V::Int(i32::from(int as i16)),
        ("byteValue", _) => V::Int(i32::from(int as i8)),
        ("doubleValue", _) => V::Double(n),
        ("floatValue", _) => V::Float(n as f32),
        ("isNaN", V::Double(_) | V::Float(_)) => V::Bool(n.is_nan()),
        ("isInfinite", V::Double(_) | V::Float(_)) => V::Bool(n.is_infinite()),
        _ => return Ok(None),
    }))
}

/// A position from 0 to a length.
fn offset(run: &Run, at: &V, len: usize) -> Result<usize> {
    let at = run.int(at)?;
    match usize::try_from(at) {
        Ok(found) if found <= len => Ok(found),
        _ => fail(
            "StringIndexOutOfBoundsException",
            format!("Index {at} out of bounds for length {len}"),
        ),
    }
}

/// Positions in Java are in units of UTF-16.
struct Units(Vec<u16>);

impl Units {
    fn of(text: &str) -> Units {
        Units(text.encode_utf16().collect())
    }

    fn cut(&self, from: usize, to: usize) -> Result<String> {
        match self.0.get(from..to) {
            Some(units) => Ok(String::from_utf16_lossy(units)),
            None => fail(
                "StringIndexOutOfBoundsException",
                format!("begin {from}, end {to}, length {}", self.0.len()),
            ),
        }
    }

    fn find(&self, part: &Units, from: usize) -> Option<usize> {
        let last = self.0.len().checked_sub(part.0.len())?;
        (from..=last).find(|at| self.0[*at..].starts_with(&part.0))
    }

    fn find_last(&self, part: &Units, from: usize) -> Option<usize> {
        let last = self.0.len().checked_sub(part.0.len())?.min(from);
        (0..=last)
            .rev()
            .find(|at| self.0[*at..].starts_with(&part.0))
    }
}

/// Methods that `String` and `StringBuilder` have in common.
fn of_chars(run: &mut Run, text: &str, name: &str, args: &[V]) -> Found {
    let units = || Units::of(text);
    let position = |found: Option<usize>| found.map_or(Ok(V::Int(-1)), int);
    // Copying the text costs as much as making it.
    run.charge(text.len() / 8)?;
    Ok(Some(match (name, args) {
        ("length", []) => int(text.encode_utf16().count())?,
        ("isEmpty", []) => V::Bool(text.is_empty()),
        ("charAt", [at]) => {
            let units = units();
            let at = run.int(at)?;
            let unit = usize::try_from(at).ok().and_then(|at| units.0.get(at));
            match unit {
                Some(unit) => V::Char(*unit),
                None => {
                    let len = units.0.len();
                    return fail(
                        "StringIndexOutOfBoundsException",
                        format!("Index {at} out of bounds for length {len}"),
                    );
                }
            }
        }
        ("substring" | "subSequence", [from, rest @ ..]) if rest.len() < 2 => {
            let units = units();
            let len = units.0.len();
            let from = offset(run, from, len)?;
            let to = rest.first().map_or(Ok(len), |to| offset(run, to, len))?;
            run.text(units.cut(from, to)?)?
        }
        ("indexOf", [part, rest @ ..]) if rest.len() < 2 => {
            let part = Units::of(&run.chars(part)?);
            let from = rest.first().map_or(Ok(0), |from| run.int(from))?;
            run.charge(text.len() / 8 * part.0.len().min(64))?;
            position(units().find(&part, usize::try_from(from).unwrap_or(0)))?
        }
        ("lastIndexOf", [part, rest @ ..]) if rest.len() < 2 => {
            let part = Units::of(&run.chars(part)?);
            let from = rest.first().map_or(Ok(i64::MAX), |from| run.int(from))?;
            run.charge(text.len() / 8 * part.0.len().min(64))?;
            let from = usize::try_from(from).ok();
            position(from.and_then(|from| units().find_last(&part, from)))?
        }
        ("chars", []) => {
            let units = units().0.into_iter().map(|unit| V::Int(i32::from(unit)));
            run.allocate(Object::Stream(units.collect(), Kind::Int))?
        }
        _ => return Ok(None),
    }))
}

fn of_text(run: &mut Run, text: &str, name: &str, args: &[V]) -> Found {
    if let Some(value) = of_chars(run, text, name, args)? {
        return Ok(Some(value));
    }
    let fold = |text: &str| text.to_uppercase().to_lowercase();
    Ok(Some(match (name, args) {
        ("concat", [other]) => {
            let other = run.chars(other)?;
            run.text(format!("{text}{other}"))?
        }
        ("contains", [part]) => V::Bool(text.contains(&*run.chars(part)?)),
        ("contentEquals", [other]) => V::Bool(*text == *run.chars(other)?),
        ("startsWith", [part]) => V::Bool(text.starts_with(&*run.chars(part)?)),
        ("startsWith", [part, at]) => {
            let (units, part) = (Units::of(text), Units::of(&run.chars(part)?));
            let at = usize::try_from(run.int(at)?).ok();
            let rest = at.and_then(|at| units.0.get(at..));
            V::Bool(rest.is_some_and(|rest| rest.starts_with(&part.0)))
        }
        ("endsWith", [part]) => V::Bool(text.ends_with(&*run.chars(part)?)),
        ("equalsIgnoreCase", [other]) => {
            V::Bool(*other != V::Null && fold(text) == fold(&run.chars(other)?))
        }
        ("compareToIgnoreCase", [other]) => {
            let other = V::text(fold(&run.chars(other)?));
            compare_to(run, &V::text(fold(text)), &other)?
        }
        ("replace", [from, to]) => {
            let (from, to) = (run.chars(from)?, run.chars(to)?);
            let count = text.matches(&*from).count();
            run.charge(count.saturating_mul(to.len()) / 8)?;
            run.text(text.replace(&*from, &to))?
        }
        ("toLowerCase", [] | [V::Null]) => run.text(text.to_lowercase())?,
        ("toUpperCase", [] | [V::Null]) => run.text(text.to_uppercase())?,
        ("trim", []) => run.text(text.trim_matches(|c: char| c <= ' '))?,
        ("toCharArray", []) => {
            let units = text.encode_utf16().map(V::Char).collect();
            let typ = super::ast::Type::of(super::ast::Base::Char);
            run.allocate(Object::List(units, Growth::Fixed(typ)))?
        }
        ("splitOnToken", [token, rest @ ..]) if rest.len() < 2 => {
            let token = run.chars(token)?;
            let limit = rest.first().map_or(Ok(-1), |limit| run.int(limit))?;
            let limit = usize::try_from(limit).ok().filter(|limit| *limit > 0);
            let parts: Vec<V> = if token.is_empty() || text.len() < token.len() {
                vec![V::text(text)]
            } else {
                let limit = limit.unwrap_or(usize::MAX);
                text.splitn(limit, &*token).map(V::text).collect()
            };
            let typ = super::ast::Type::of(super::ast::Base::Text);
            run.allocate(Object::List(parts, Growth::Fixed(typ)))?
        }
        ("encodeBase64", []) => run.text(encode_base64(text.as_bytes()))?,
        ("decodeBase64", []) => {
            let Some(bytes) = decode_base64(text) else {
                return fail(ARGUMENT, "Illegal base64 character");
            };
            run.text(String::from_utf8_lossy(&bytes))?
        }
        _ => return Ok(None),
    }))
}

const BASE_64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn encode_base64(bytes: &[u8]) -> String {
    let mut text = String::new();
    for chunk in bytes.chunks(3) {
        let mut bits = 0u32;
        for i in 0..3 {
            bits = bits << 8 | u32::from(chunk.get(i).copied().unwrap_or(0));
        }
        for i in 0..4 {
            let digit = usize::try_from(bits >> (18 - 6 * i) & 63).unwrap_or(0);
            text.push(if i > chunk.len() {
                '='
            } else {
                char::from(BASE_64[digit])
            });
        }
    }
    text
}

fn decode_base64(text: &str) -> Option<Vec<u8>> {
    let digits = text.trim_end_matches('=').bytes();
    let (mut bits, mut count, mut bytes) = (0u32, 0, Vec::new());
    for digit in digits {
        let digit = BASE_64.iter().position(|own| *own == digit)?;
        bits = bits << 6 | u32::try_from(digit).ok()?;
        count += 6;
        if count >= 8 {
            count -= 8;
            bytes.push(u8::try_from(bits >> count & 255).ok()?);
        }
    }
    // A single digit at the end is not a byte.
    (count < 6).then_some(bytes)
}

fn of_doc(run: &mut Run, field: usize, name: &str, args: &[V]) -> Found {
    let len = run.values(field).len();
    let points = |run: &Run| -> Vec<(f64, f64)> {
        let values = run.values(field).iter();
        let points = values.filter_map(|value| match value {
            super::Val::Point(lat, lon) => Some((*lat, *lon)),
            _ => None,
        });
        points.collect()
    };
    Ok(Some(match (name, args) {
        ("getValue", []) => run.value(field, 0)?,
        ("get", [at]) => {
            let at = run.int(at)?;
            run.value(field, at)?
        }
        ("size" | "getLength", []) => int(len)?,
        ("isEmpty", []) => V::Bool(len == 0),
        ("getLat" | "getLon", []) => match run.value(field, 0)? {
            V::Point(lat, _) if name == "getLat" => V::Double(lat),
            V::Point(_, lon) => V::Double(lon),
            _ => return Ok(None),
        },
        ("getLats" | "getLons", []) => {
            let points = points(run).into_iter();
            let one = |(lat, lon)| V::Double(if name == "getLats" { lat } else { lon });
            run.allocate(Object::List(points.map(one).collect(), Growth::ReadOnly))?
        }
        (
            "arcDistance" | "planeDistance" | "arcDistanceWithDefault" | "planeDistanceWithDefault",
            [lat, lon, rest @ ..],
        ) if rest.len() == usize::from(name.ends_with("Default")) => {
            let to = (run.real(lat)?, run.real(lon)?);
            distance(
                run,
                field,
                &points(run),
                to,
                rest,
                name.starts_with("plane"),
            )?
        }
        ("geohashDistance" | "geohashDistanceWithDefault", [hash, rest @ ..])
            if rest.len() == usize::from(name.ends_with("Default")) =>
        {
            let hash = run.chars(hash)?;
            let Some(to) = geo::parse_geohash(&hash) else {
                return fail(ARGUMENT, format!("unsupported symbol in geohash [{hash}]"));
            };
            distance(run, field, &points(run), to, rest, false)?
        }
        _ => return Ok(None),
    }))
}

fn distance(
    run: &mut Run,
    field: usize,
    points: &[(f64, f64)],
    to: (f64, f64),
    default: &[V],
    plane: bool,
) -> Result {
    let distance = match plane {
        true => geo::plane_distance,
        false => geo::arc_distance,
    };
    match (points.first(), default) {
        (None, [default]) if run.values(field).is_empty() => Ok(V::Double(run.real(default)?)),
        (Some(from), _) => Ok(V::Double(distance(*from, to))),
        // Fails with the right message if there is none.
        _ => match run.value(field, 0)? {
            V::Point(lat, lon) => Ok(V::Double(distance((lat, lon), to))),
            _ => fail(ARGUMENT, "the field has no points"),
        },
    }
}

fn of_object(run: &mut Run, of: &V, number: usize, name: &str, args: &[V]) -> Found {
    match run.object(number) {
        Object::List(..) => of_list(run, of, name, args),
        Object::Map(_) => of_map(run, of, number, name, args),
        Object::Set(_) => of_set(run, of, number, name, args),
        Object::Stream(items, kind) => {
            let (items, kind) = (items.clone(), *kind);
            run.charge(items.len())?;
            of_stream(run, of, items, kind, name, args)
        }
        Object::Builder(text) => {
            let text = text.clone();
            of_builder(run, of, number, text, name, args)
        }
        Object::Optional(inner) => {
            let inner = inner.clone();
            of_optional(run, of, inner, name, args)
        }
        Object::Entry(key, value) => Ok(match (name, args) {
            ("getKey", []) => Some(key.clone()),
            ("getValue", []) => Some(value.clone()),
            _ => None,
        }),
        Object::Iterator(items, at) => {
            let (next, at) = (items.get(*at).cloned(), *at);
            Ok(match (name, args) {
                ("hasNext", []) => Some(V::Bool(next.is_some())),
                ("next", []) => match next {
                    None => return fail("NoSuchElementException", ""),
                    next => {
                        if let Object::Iterator(_, own) = run.object_mut(number) {
                            *own = at + 1;
                        }
                        next
                    }
                },
                ("forEachRemaining", [function]) => {
                    let items = run.items(of)?;
                    each(run, &items, function)?
                }
                _ => None,
            })
        }
        Object::Joiner { .. } => match (name, args) {
            ("add", [part]) => {
                let part = run.show(part)?;
                run.charge(part.len() / 8 + 1)?;
                if let Object::Joiner { parts, .. } = run.object_mut(number) {
                    parts.push(part);
                }
                Ok(Some(of.clone()))
            }
            ("length", []) => int(run.show(of)?.encode_utf16().count()).map(Some),
            _ => Ok(None),
        },
        Object::Function(_) => match name {
            "apply" | "test" | "accept" | "get" | "applyAsDouble" | "applyAsInt"
            | "applyAsLong" | "compare" => run.apply(of, args).map(Some),
            _ => of_comparator(run, of, name, args),
        },
        Object::Comparator(_) => match name {
            "compare" => run.apply(of, args).map(Some),
            _ => of_comparator(run, of, name, args),
        },
        Object::Collector(_) => Ok(None),
    }
}

fn of_comparator(run: &mut Run, of: &V, name: &str, args: &[V]) -> Found {
    let next = match (name, args) {
        ("reversed", []) => Comparator::Reversed(of.clone()),
        ("thenComparing", [other]) => {
            // One parameter makes it a function for the key.
            let other = match takes_one(run, other) {
                true => run.allocate(Object::Comparator(Comparator::By(other.clone(), None)))?,
                false => other.clone(),
            };
            Comparator::Then(of.clone(), other)
        }
        ("thenComparing", [key, order]) => {
            let by = Comparator::By(key.clone(), Some(order.clone()));
            Comparator::Then(of.clone(), run.allocate(Object::Comparator(by))?)
        }
        ("thenComparingInt" | "thenComparingLong" | "thenComparingDouble", [key]) => {
            let by = run.allocate(Object::Comparator(Comparator::By(key.clone(), None)))?;
            Comparator::Then(of.clone(), by)
        }
        _ => return Ok(None),
    };
    run.allocate(Object::Comparator(next)).map(Some)
}

/// Whether a function finds the key of a value and does not compare two.
fn takes_one(run: &Run, function: &V) -> bool {
    use super::value::Function;
    let V::Ref(number) = function else {
        return false;
    };
    match run.object(*number) {
        Object::Function(Function::Lambda(number, _)) => {
            run.program.functions[*number].params.len() == 1
        }
        Object::Function(Function::Reference(_, name)) => !name.starts_with("compare"),
        _ => false,
    }
}

fn each(run: &mut Run, items: &[V], function: &V) -> Found {
    for item in items {
        run.apply(function, std::slice::from_ref(item))?;
    }
    Ok(Some(V::Null))
}

fn test(run: &mut Run, function: &V, args: &[V]) -> Result<bool> {
    let result = run.apply(function, args)?;
    run.truth(&result)
}

/// The elements for which a function gives a result, up to a count.
fn matching(run: &mut Run, items: &[V], function: &V, count: usize) -> Result<Vec<V>> {
    let mut found = Vec::new();
    for item in items {
        if found.len() >= count {
            break;
        }
        if test(run, function, std::slice::from_ref(item))? {
            found.push(item.clone());
        }
    }
    Ok(found)
}

fn mapped(run: &mut Run, items: &[V], function: &V) -> Result<Vec<V>> {
    let mut results = Vec::with_capacity(items.len());
    for item in items {
        results.push(run.apply(function, std::slice::from_ref(item))?);
    }
    Ok(results)
}

fn sum(run: &mut Run, items: &[V]) -> Result<f64> {
    let mut sum = 0.0;
    for item in items {
        sum += run.real(item)?;
    }
    Ok(sum)
}

fn position(run: &mut Run, items: &[V], value: &V) -> Result<Option<usize>> {
    for (i, item) in items.iter().enumerate() {
        if run.equals(value, item)? {
            return Ok(Some(i));
        }
    }
    Ok(None)
}

/// Adds the elements to a new list or set, or to the given one.
fn add_to(run: &mut Run, to: &V, items: Vec<V>) -> Result<bool> {
    let mut changed = false;
    for item in items {
        changed |= call(run, to, "add", vec![item])? == V::Bool(true);
    }
    Ok(changed)
}

/// Methods that all collections have and that do not change them.
fn of_collection(run: &mut Run, items: &[V], name: &str, args: &[V]) -> Found {
    Ok(Some(match (name, args) {
        ("isEmpty", []) => V::Bool(items.is_empty()),
        ("contains", [value]) => V::Bool(position(run, items, value)?.is_some()),
        ("containsAll", [others]) => {
            for other in run.items(others)? {
                if position(run, items, &other)?.is_none() {
                    return Ok(Some(V::Bool(false)));
                }
            }
            V::Bool(true)
        }
        ("stream", []) => run.allocate(Object::Stream(items.to_vec(), Kind::Any))?,
        ("iterator", []) => run.allocate(Object::Iterator(items.to_vec(), 0))?,
        ("toArray", _) => {
            let typ = super::ast::ANY;
            run.allocate(Object::List(items.to_vec(), Growth::Fixed(typ)))?
        }
        ("asList" | "asCollection", []) => run.list(items.to_vec())?,
        ("forEach" | "each", [function]) => return each(run, items, function),
        ("eachWithIndex", [function]) => {
            for (i, item) in items.iter().enumerate() {
                run.apply(function, &[item.clone(), int(i)?])?;
            }
            V::Null
        }
        ("any", [function]) => V::Bool(!matching(run, items, function, 1)?.is_empty()),
        ("every", [function]) => {
            V::Bool(matching(run, items, function, usize::MAX)?.len() == items.len())
        }
        ("find", [function]) => {
            let found = matching(run, items, function, 1)?;
            found.into_iter().next().unwrap_or(V::Null)
        }
        ("findAll", [function]) => {
            let found = matching(run, items, function, usize::MAX)?;
            run.list(found)?
        }
        ("collect", [function]) => {
            let results = mapped(run, items, function)?;
            run.list(results)?
        }
        ("collect", [to, function]) => {
            let results = mapped(run, items, function)?;
            add_to(run, to, results)?;
            to.clone()
        }
        ("findResult", [rest @ .., function]) if rest.len() < 2 => {
            for item in items {
                let result = run.apply(function, std::slice::from_ref(item))?;
                if result != V::Null {
                    return Ok(Some(result));
                }
            }
            rest.first().cloned().unwrap_or(V::Null)
        }
        ("findResults", [function]) => {
            let mut results = mapped(run, items, function)?;
            results.retain(|result| *result != V::Null);
            run.list(results)?
        }
        ("split", [function]) => {
            let (mut yes, mut no) = (Vec::new(), Vec::new());
            for item in items {
                let found = test(run, function, std::slice::from_ref(item))?;
                if found { &mut yes } else { &mut no }.push(item.clone());
            }
            let both = vec![run.list(yes)?, run.list(no)?];
            run.list(both)?
        }
        ("join", [separator]) => {
            let separator = run.chars(separator)?;
            let texts: Result<Vec<_>> = items.iter().map(|item| run.show(item)).collect();
            run.charge(items.len().saturating_mul(separator.len()) / 8)?;
            run.text(texts?.join(&separator))?
        }
        ("sum", []) => V::Double(sum(run, items)?),
        ("sum", [function]) => {
            let results = mapped(run, items, function)?;
            V::Double(sum(run, &results)?)
        }
        ("groupBy", [function]) => {
            let grouping = Collector::Grouping(function.clone(), None);
            let grouping = run.allocate(Object::Collector(grouping))?;
            collect(run, &grouping, items.to_vec())?
        }
        _ => return Ok(None),
    }))
}

/// Refuses to change a list that is an array or read only. Arrays can still change elements.
fn growable(run: &Run, of: &V, only_elements: bool) -> Result<usize> {
    if let V::Ref(number) = of {
        match run.object(*number) {
            Object::List(_, Growth::Free) => return Ok(*number),
            Object::List(_, Growth::Fixed(_)) if only_elements => return Ok(*number),
            _ => {}
        }
    }
    fail(UNSUPPORTED, "the list cannot change")
}

fn of_list(run: &mut Run, of: &V, name: &str, args: &[V]) -> Found {
    let V::Ref(number) = of else {
        return Ok(None);
    };
    let Object::List(items, _) = run.object(*number) else {
        return Ok(None);
    };
    let len = items.len();
    let within = |run: &Run, at: &V, len: usize| {
        let at = run.int(at)?;
        match usize::try_from(at) {
            Ok(found) if found < len => Ok(found),
            _ => index(at, len),
        }
    };
    // These do not copy the list.
    match (name, args) {
        ("size" | "getLength", []) => return int(len).map(Some),
        ("isEmpty", []) => return Ok(Some(V::Bool(len == 0))),
        ("get", [at]) => return Ok(Some(items[within(run, at, len)?].clone())),
        ("set", [at, value]) => {
            let at = within(run, at, len)?;
            growable(run, of, true)?;
            if let Object::List(items, _) = run.object_mut(*number) {
                return Ok(Some(std::mem::replace(&mut items[at], value.clone())));
            }
        }
        ("add", [rest @ .., value]) if rest.len() < 2 => {
            let at = match rest.first() {
                Some(at) => within(run, at, len + 1)?,
                None => len,
            };
            growable(run, of, false)?;
            run.charge(1 + (len - at) / 8)?;
            if let Object::List(items, _) = run.object_mut(*number) {
                items.insert(at, value.clone());
            }
            // The one with a position returns nothing.
            return Ok(Some(if rest.is_empty() {
                V::Bool(true)
            } else {
                V::Null
            }));
        }
        ("remove", [at]) => {
            let at = within(run, at, len)?;
            growable(run, of, false)?;
            run.charge(1 + (len - at) / 8)?;
            if let Object::List(items, _) = run.object_mut(*number) {
                return Ok(Some(items.remove(at)));
            }
        }
        _ => {}
    }
    let items = run.items(of)?;
    let replaced = |run: &mut Run, new: Vec<V>, only_elements: bool| {
        let number = growable(run, of, only_elements)?;
        run.charge(new.len())?;
        let mut changed = false;
        if let Object::List(items, _) = run.object_mut(number) {
            changed = items.len() != new.len();
            *items = new;
        }
        Ok(Some(V::Bool(changed)))
    };
    match (name, args) {
        ("sort", [comparator]) => {
            let sorted = run.sort(items, comparator)?;
            replaced(run, sorted, true)?;
            Ok(Some(V::Null))
        }
        ("replaceAll", [function]) => {
            let new = mapped(run, &items, function)?;
            replaced(run, new, true)?;
            Ok(Some(V::Null))
        }
        ("clear", []) => {
            replaced(run, Vec::new(), false)?;
            Ok(Some(V::Null))
        }
        ("addAll", [rest @ .., others]) if rest.len() < 2 => {
            let at = match rest.first() {
                Some(at) => within(run, at, len + 1)?,
                None => len,
            };
            let mut new = items;
            let others = run.items(others)?;
            new.splice(at..at, others);
            replaced(run, new, false)
        }
        ("removeIf" | "removeAll" | "retainAll", [which]) => {
            let kept = without(run, items, name, which)?;
            replaced(run, kept, false)
        }
        ("indexOf", [value]) => {
            let found = position(run, &items, value)?;
            found.map_or(Ok(V::Int(-1)), int).map(Some)
        }
        ("lastIndexOf", [value]) => {
            let reversed: Vec<_> = items.into_iter().rev().collect();
            let found = position(run, &reversed, value)?;
            found
                .map_or(Ok(V::Int(-1)), |at| int(len - 1 - at))
                .map(Some)
        }
        ("subList", [from, to]) => {
            let (from, to) = (offset(run, from, len)?, offset(run, to, len)?);
            match items.get(from..to) {
                Some(part) => run
                    .allocate(Object::List(part.to_vec(), Growth::ReadOnly))
                    .map(Some),
                None => fail(ARGUMENT, format!("fromIndex({from}) > toIndex({to})")),
            }
        }
        ("clone", []) => run.list(items).map(Some),
        ("getByPath", [path, rest @ ..]) if rest.len() < 2 => {
            by_path(run, of, path, rest.first()).map(Some)
        }
        _ => of_collection(run, &items, name, args),
    }
}

/// What is left after removing elements.
fn without(run: &mut Run, items: Vec<V>, name: &str, which: &V) -> Result<Vec<V>> {
    let others = match name {
        "removeIf" => Vec::new(),
        _ => run.items(which)?,
    };
    let mut kept = Vec::new();
    for item in items {
        let remove = match name {
            "removeIf" => test(run, which, std::slice::from_ref(&item))?,
            name => position(run, &others, &item)?.is_some() == (name == "removeAll"),
        };
        if !remove {
            kept.push(item);
        }
    }
    Ok(kept)
}

/// Follows a path like `a.0.b` through maps and lists.
fn by_path(run: &mut Run, of: &V, path: &V, default: Option<&V>) -> Result {
    let path = run.chars(path)?;
    let mut found = of.clone();
    for (i, part) in path.split('.').enumerate() {
        if part.is_empty() {
            return fail(
                ARGUMENT,
                format!("Extra '.' in path [{path}] at index [{i}]"),
            );
        }
        let next = match &found {
            V::Ref(number) => match run.object(*number) {
                Object::Map(table) => table.get(&Key::Text(part.into())).cloned(),
                Object::List(items, _) => match part.parse::<usize>() {
                    Ok(at) => items.get(at).cloned(),
                    Err(_) => {
                        return fail(
                            ARGUMENT,
                            format!(
                                "Could not parse [{part}] as a int index into list at path \
                                 [{path}] and index [{i}]"
                            ),
                        );
                    }
                },
                _ => None,
            },
            _ => None,
        };
        found = match (next, default) {
            (Some(next), _) => next,
            (None, Some(default)) => return Ok(default.clone()),
            (None, None) => {
                return fail(ARGUMENT, format!("Could not find value at path [{path}]"));
            }
        };
    }
    Ok(found)
}

fn table_mut<'r>(run: &'r mut Run<'_>, number: usize) -> Result<&'r mut Table> {
    match run.object_mut(number) {
        Object::Map(table) | Object::Set(table) => Ok(table),
        _ => fail(CAST, "not a map or a set"),
    }
}

fn of_set(run: &mut Run, of: &V, number: usize, name: &str, args: &[V]) -> Found {
    match (name, args) {
        ("size", []) => return int(table_mut(run, number)?.len()).map(Some),
        ("add", [value]) => {
            let key = run.key(value)?;
            run.charge(2)?;
            let table = table_mut(run, number)?;
            let old = table.put(key, value.clone(), V::Bool(true));
            return Ok(Some(V::Bool(old.is_none())));
        }
        ("contains", [value]) => {
            let key = run.key(value)?;
            return Ok(Some(V::Bool(table_mut(run, number)?.get(&key).is_some())));
        }
        ("remove", [value]) => {
            let key = run.key(value)?;
            let old = table_mut(run, number)?.remove(&key);
            return Ok(Some(V::Bool(old.is_some())));
        }
        ("clear", []) => {
            table_mut(run, number)?.clear();
            return Ok(Some(V::Null));
        }
        _ => {}
    }
    let items = run.items(of)?;
    match (name, args) {
        ("addAll", [others]) => {
            let others = run.items(others)?;
            Ok(Some(V::Bool(add_to(run, of, others)?)))
        }
        ("removeIf" | "removeAll" | "retainAll", [which]) => {
            let kept = without(run, items.clone(), name, which)?;
            let changed = kept.len() != items.len();
            for item in items {
                if position(run, &kept, &item)?.is_none() {
                    let key = run.key(&item)?;
                    table_mut(run, number)?.remove(&key);
                }
            }
            Ok(Some(V::Bool(changed)))
        }
        _ => of_collection(run, &items, name, args),
    }
}

fn of_map(run: &mut Run, of: &V, number: usize, name: &str, args: &[V]) -> Found {
    // Those with a key as the first argument.
    let found = |run: &mut Run, key: &V| -> Result<(Key, Option<V>)> {
        let key = run.key(key)?;
        run.charge(1)?;
        let found = table_mut(run, number)?.get(&key).cloned();
        Ok((key, found))
    };
    let put = |run: &mut Run, key: Key, name: &V, value: &V| -> Result<Option<V>> {
        run.charge(2)?;
        Ok(match value {
            // The functions of maps remove what they compute to null.
            V::Null => table_mut(run, number)?.remove(&key),
            value => table_mut(run, number)?.put(key, name.clone(), value.clone()),
        })
    };
    match (name, args) {
        ("size", []) => return int(table_mut(run, number)?.len()).map(Some),
        ("isEmpty", []) => return Ok(Some(V::Bool(table_mut(run, number)?.len() == 0))),
        ("clear", []) => {
            table_mut(run, number)?.clear();
            return Ok(Some(V::Null));
        }
        ("get", [key]) => return Ok(Some(found(run, key)?.1.unwrap_or(V::Null))),
        ("containsKey", [key]) => return Ok(Some(V::Bool(found(run, key)?.1.is_some()))),
        ("getOrDefault", [key, default]) => {
            return Ok(Some(found(run, key)?.1.unwrap_or_else(|| default.clone())));
        }
        ("put", [name, value]) => {
            let key = run.key(name)?;
            run.charge(2)?;
            let old = table_mut(run, number)?.put(key, name.clone(), value.clone());
            return Ok(Some(old.unwrap_or(V::Null)));
        }
        ("putIfAbsent", [name, value]) => {
            return Ok(Some(match found(run, name)? {
                (key, None | Some(V::Null)) => {
                    put(run, key, name, value)?;
                    V::Null
                }
                (_, Some(old)) => old,
            }));
        }
        ("remove", [name]) => {
            let (key, old) = found(run, name)?;
            table_mut(run, number)?.remove(&key);
            return Ok(Some(old.unwrap_or(V::Null)));
        }
        ("remove", [name, value]) => {
            let (key, old) = found(run, name)?;
            let same = match old {
                Some(old) => run.equals(&old, value)?,
                None => false,
            };
            if same {
                table_mut(run, number)?.remove(&key);
            }
            return Ok(Some(V::Bool(same)));
        }
        ("replace", [name, value]) => {
            let (key, old) = found(run, name)?;
            if old.is_some() {
                table_mut(run, number)?.put(key, name.clone(), value.clone());
            }
            return Ok(Some(old.unwrap_or(V::Null)));
        }
        ("computeIfAbsent", [name, function]) => {
            return Ok(Some(match found(run, name)? {
                (key, None | Some(V::Null)) => {
                    let value = run.apply(function, std::slice::from_ref(name))?;
                    put(run, key, name, &value)?;
                    value
                }
                (_, Some(old)) => old,
            }));
        }
        ("compute" | "computeIfPresent", [key_name, function]) => {
            let (key, old) = found(run, key_name)?;
            let old = old.unwrap_or(V::Null);
            if old == V::Null && name == "computeIfPresent" {
                return Ok(Some(V::Null));
            }
            let value = run.apply(function, &[key_name.clone(), old])?;
            put(run, key, key_name, &value)?;
            return Ok(Some(value));
        }
        ("merge", [name, value, function]) => {
            let (key, old) = found(run, name)?;
            let value = match old {
                None | Some(V::Null) => value.clone(),
                Some(old) => run.apply(function, &[old, value.clone()])?,
            };
            put(run, key, name, &value)?;
            return Ok(Some(value));
        }
        _ => {}
    }
    let entries = table_mut(run, number)?.entries();
    run.charge(entries.len())?;
    let sort = table_mut(run, number)?.sort;
    let matching = |run: &mut Run, function: &V| -> Result<Vec<(V, V)>> {
        let mut found = Vec::new();
        for (key, value) in &entries {
            if test(run, function, &[key.clone(), value.clone()])? {
                found.push((key.clone(), value.clone()));
            }
        }
        Ok(found)
    };
    let results = |run: &mut Run, function: &V| -> Result<Vec<V>> {
        let mut results = Vec::new();
        for (key, value) in &entries {
            results.push(run.apply(function, &[key.clone(), value.clone()])?);
        }
        Ok(results)
    };
    // Changes to these sets do not change the map, unlike in Java, so they cannot change.
    let view = |run: &mut Run, items: Vec<V>| {
        run.allocate(Object::List(items, Growth::ReadOnly))
            .map(Some)
    };
    match (name, args) {
        ("keySet", []) => {
            let mut keys = Table::sized(Sort::Insertion, 0, 16);
            for (name, _) in entries {
                keys.put(run.key(&name)?, name, V::Bool(true));
            }
            run.allocate(Object::Set(keys)).map(Some)
        }
        ("values", []) => {
            let values = entries.into_iter().map(|(_, value)| value).collect();
            view(run, values)
        }
        ("entrySet", []) => {
            let mut items = Vec::new();
            for (key, value) in entries {
                items.push(run.allocate(Object::Entry(key, value))?);
            }
            view(run, items)
        }
        ("containsValue", [value]) => {
            let values: Vec<_> = entries.into_iter().map(|(_, value)| value).collect();
            Ok(Some(V::Bool(position(run, &values, value)?.is_some())))
        }
        ("forEach" | "each", [function]) => {
            results(run, function)?;
            Ok(Some(if name == "each" { of.clone() } else { V::Null }))
        }
        ("putAll", [other]) => {
            let other = match other {
                V::Params => run.all_params()?,
                other => other.clone(),
            };
            let others = match other {
                V::Ref(number) => table_mut(run, number)?.entries(),
                _ => return null("putAll(Map)"),
            };
            for (name, value) in others {
                let key = run.key(&name)?;
                run.charge(2)?;
                table_mut(run, number)?.put(key, name, value);
            }
            Ok(Some(V::Null))
        }
        ("replaceAll", [function]) => {
            for ((name, _), value) in entries.iter().zip(results(run, function)?) {
                let key = run.key(name)?;
                table_mut(run, number)?.put(key, name.clone(), value);
            }
            Ok(Some(V::Null))
        }
        ("count", [function]) => int(matching(run, function)?.len()).map(Some),
        ("every", [function]) => Ok(Some(V::Bool(
            matching(run, function)?.len() == entries.len(),
        ))),
        ("find", [function]) => match matching(run, function)?.into_iter().next() {
            Some((key, value)) => run.allocate(Object::Entry(key, value)).map(Some),
            None => Ok(Some(V::Null)),
        },
        ("findAll", [function]) => {
            let mut table = Table::new(sort);
            for (name, value) in matching(run, function)? {
                table.put(run.key(&name)?, name, value);
            }
            run.allocate(Object::Map(table)).map(Some)
        }
        ("collect", [function]) => {
            let results = results(run, function)?;
            run.list(results).map(Some)
        }
        ("collect", [to, function]) => {
            let results = results(run, function)?;
            add_to(run, to, results)?;
            Ok(Some(to.clone()))
        }
        ("findResult", [rest @ .., function]) if rest.len() < 2 => {
            let mut results = results(run, function)?.into_iter();
            let found = results.find(|result| *result != V::Null);
            Ok(Some(found.or(rest.first().cloned()).unwrap_or(V::Null)))
        }
        ("findResults", [function]) => {
            let mut results = results(run, function)?;
            results.retain(|result| *result != V::Null);
            run.list(results).map(Some)
        }
        ("clone", []) => {
            let table = table_mut(run, number)?.clone();
            run.allocate(Object::Map(table)).map(Some)
        }
        ("getByPath", [path, rest @ ..]) if rest.len() < 2 => {
            by_path(run, of, path, rest.first()).map(Some)
        }
        _ => Ok(None),
    }
}

fn of_builder(run: &mut Run, of: &V, number: usize, text: String, name: &str, args: &[V]) -> Found {
    if let ("append", [value]) = (name, args) {
        let more = run.show(value)?;
        run.charge(more.len() / 8 + 1)?;
        if let Object::Builder(text) = run.object_mut(number) {
            text.push_str(&more);
        }
        return Ok(Some(of.clone()));
    }
    if let Some(value) = of_chars(run, &text, name, args)? {
        return Ok(Some(value));
    }
    let units = Units::of(&text);
    let len = units.0.len();
    let new = match (name, args) {
        ("reverse", []) => text.chars().rev().collect(),
        ("insert", [at, value]) => {
            let at = offset(run, at, len)?;
            units.cut(0, at)? + &run.show(value)? + &units.cut(at, len)?
        }
        ("delete", [from, to]) => {
            let (from, to) = (offset(run, from, len)?, run.int(to)?);
            let to = usize::try_from(to).unwrap_or(0).min(len);
            // Fails if the end is before the start.
            units.cut(from, to)?;
            units.cut(0, from)? + &units.cut(to, len)?
        }
        ("deleteCharAt", [at]) => {
            let at = offset(run, at, len.saturating_sub(1))?;
            units.cut(0, at)? + &units.cut((at + 1).min(len), len)?
        }
        ("replace", [from, to, value]) => {
            let (from, to) = (offset(run, from, len)?, run.int(to)?);
            let to = usize::try_from(to).unwrap_or(0).min(len);
            units.cut(from, to)?;
            units.cut(0, from)? + &run.chars(value)? + &units.cut(to, len)?
        }
        ("setCharAt", [at, value]) => {
            let at = offset(run, at, len.saturating_sub(1))?;
            units.cut(0, at)? + &run.chars(value)? + &units.cut((at + 1).min(len), len)?
        }
        ("setLength", [to]) => {
            let to = usize::try_from(run.int(to)?).unwrap_or(0);
            run.charge(to / 8)?;
            units.cut(0, to.min(len))? + &"\0".repeat(to.saturating_sub(len))
        }
        _ => return Ok(None),
    };
    run.charge(new.len() / 8)?;
    if let Object::Builder(text) = run.object_mut(number) {
        *text = new;
    }
    let is_void = matches!(name, "setCharAt" | "setLength");
    Ok(Some(if is_void { V::Null } else { of.clone() }))
}

fn of_optional(run: &mut Run, of: &V, inner: Option<V>, name: &str, args: &[V]) -> Found {
    Ok(Some(match (name, args, inner) {
        ("isPresent", [], inner) => V::Bool(inner.is_some()),
        ("isEmpty", [], inner) => V::Bool(inner.is_none()),
        ("get" | "getAsInt" | "getAsLong" | "getAsDouble", [], Some(inner)) => inner,
        ("get" | "getAsInt" | "getAsLong" | "getAsDouble", [], None) => {
            return fail("NoSuchElementException", "No value present");
        }
        ("orElse" | "orElseGet", [_], Some(inner)) => inner,
        ("orElse", [other], None) => other.clone(),
        ("orElseGet", [function], None) => run.apply(function, &[])?,
        ("ifPresent", [function], inner) => {
            if let Some(inner) = inner {
                run.apply(function, &[inner])?;
            }
            V::Null
        }
        ("map" | "flatMap" | "filter", [_], None) => of.clone(),
        ("filter", [function], Some(inner)) => match test(run, function, &[inner])? {
            true => of.clone(),
            false => run.allocate(Object::Optional(None))?,
        },
        ("map", [function], Some(inner)) => {
            let result = run.apply(function, &[inner])?;
            run.allocate(Object::Optional(Some(result).filter(|v| *v != V::Null)))?
        }
        ("flatMap", [function], Some(inner)) => run.apply(function, &[inner])?,
        _ => return Ok(None),
    }))
}

/// Numbers with the type that a stream has.
#[allow(clippy::as_conversions)]
fn typed(run: &Run, value: V, kind: Kind) -> Result {
    Ok(match kind {
        Kind::Any => value,
        Kind::Int => int(run.int(&value)?)?,
        Kind::Long => V::Long(run.int(&value)?),
        Kind::Double => V::Double(run.real(&value)?),
    })
}

fn total(run: &mut Run, items: &[V], kind: Kind) -> Result {
    if kind == Kind::Double {
        return Ok(V::Double(sum(run, items)?));
    }
    let mut sum = 0i64;
    for item in items {
        sum = sum.wrapping_add(run.int(item)?);
    }
    #[allow(clippy::as_conversions)]
    Ok(match kind {
        Kind::Int => V::Int(sum as i32),
        _ => V::Long(sum),
    })
}

/// Streams have all of their elements at once, which makes no difference without endless ones.
fn of_stream(run: &mut Run, of: &V, items: Vec<V>, kind: Kind, name: &str, args: &[V]) -> Found {
    let stream = |run: &mut Run, items: Vec<V>, kind: Kind| {
        let items = items.into_iter().map(|item| typed(run, item, kind));
        let items = items.collect::<Result<_>>()?;
        run.allocate(Object::Stream(items, kind)).map(Some)
    };
    let optional = |run: &mut Run, item: Option<V>| run.allocate(Object::Optional(item)).map(Some);
    match (name, args) {
        ("filter", [function]) => {
            let found = matching(run, &items, function, usize::MAX)?;
            stream(run, found, kind)
        }
        ("map" | "mapToObj" | "mapToInt" | "mapToLong" | "mapToDouble", [function]) => {
            let kind = match name {
                "map" => kind,
                "mapToInt" => Kind::Int,
                "mapToLong" => Kind::Long,
                "mapToDouble" => Kind::Double,
                _ => Kind::Any,
            };
            let results = mapped(run, &items, function)?;
            stream(run, results, kind)
        }
        ("flatMap", [function]) => {
            let mut all = Vec::new();
            for inner in mapped(run, &items, function)? {
                if inner != V::Null {
                    all.extend(run.items(&inner)?);
                }
            }
            stream(run, all, kind)
        }
        ("boxed", []) => stream(run, items, Kind::Any),
        ("asDoubleStream", []) => stream(run, items, Kind::Double),
        ("asLongStream", []) => stream(run, items, Kind::Long),
        ("sequential", []) => Ok(Some(of.clone())),
        ("peek", [function]) => {
            each(run, &items, function)?;
            Ok(Some(of.clone()))
        }
        ("distinct", []) => {
            let mut table = Table::new(Sort::Insertion);
            for item in items {
                table.put(run.key(&item)?, item, V::Null);
            }
            let distinct = table.entries().into_iter().map(|(item, _)| item).collect();
            stream(run, distinct, kind)
        }
        ("sorted", [] | [_]) => {
            let sorted = run.sort(items, args.first().unwrap_or(&V::Null))?;
            stream(run, sorted, kind)
        }
        ("limit" | "skip", [count]) => {
            let Ok(count) = usize::try_from(run.int(count)?) else {
                return fail(ARGUMENT, "a negative count");
            };
            let items = items.into_iter();
            let some = match name {
                "limit" => items.take(count).collect(),
                _ => items.skip(count).collect(),
            };
            stream(run, some, kind)
        }
        ("forEach" | "forEachOrdered", [function]) => each(run, &items, function),
        ("anyMatch", [function]) => Ok(Some(V::Bool(
            !matching(run, &items, function, 1)?.is_empty(),
        ))),
        ("noneMatch", [function]) => Ok(Some(V::Bool(
            matching(run, &items, function, 1)?.is_empty(),
        ))),
        ("allMatch", [function]) => {
            let found = matching(run, &items, function, usize::MAX)?;
            Ok(Some(V::Bool(found.len() == items.len())))
        }
        ("findFirst" | "findAny", []) => optional(run, items.into_iter().next()),
        ("count", []) => Ok(Some(V::Long(i64::try_from(items.len()).unwrap_or(0)))),
        ("sum", []) if kind != Kind::Any => total(run, &items, kind).map(Some),
        ("average", []) if kind != Kind::Any => {
            let mean = average(run, &items)?;
            optional(run, (!items.is_empty()).then_some(V::Double(mean)))
        }
        ("min" | "max", [] | [_]) if args.is_empty() == (kind != Kind::Any) => {
            let found = extreme(run, items, args.first().unwrap_or(&V::Null), name == "max")?;
            optional(run, found)
        }
        ("reduce", [function]) => {
            let found = reduce(run, None, &items, function)?;
            optional(run, found)
        }
        ("reduce", [start, function, ..]) if args.len() < 4 => {
            reduce(run, Some(start.clone()), &items, function)
        }
        ("collect", [collector]) => collect(run, collector, items).map(Some),
        ("collect", [supplier, function, _]) => {
            let to = run.apply(supplier, &[])?;
            for item in items {
                run.apply(function, &[to.clone(), item])?;
            }
            Ok(Some(to))
        }
        ("toArray", _) => {
            let typ = super::ast::ANY;
            run.allocate(Object::List(items, Growth::Fixed(typ)))
                .map(Some)
        }
        ("iterator", []) => run.allocate(Object::Iterator(items, 0)).map(Some),
        _ => Ok(None),
    }
}

fn average(run: &mut Run, items: &[V]) -> Result<f64> {
    if items.is_empty() {
        return Ok(0.0);
    }
    #[allow(clippy::as_conversions)]
    let count = items.len() as f64;
    Ok(sum(run, items)? / count)
}

fn reduce(run: &mut Run, start: Option<V>, items: &[V], function: &V) -> Found {
    let mut result = start;
    for item in items {
        result = Some(match result {
            Some(before) => run.apply(function, &[before, item.clone()])?,
            None => item.clone(),
        });
    }
    Ok(result)
}

/// The first of the smallest or the last of the largest elements.
pub fn extreme(run: &mut Run, items: Vec<V>, comparator: &V, max: bool) -> Result<Option<V>> {
    let mut found: Option<V> = None;
    for item in items {
        let better = match &found {
            None => true,
            Some(found) => {
                let order = run.order(comparator, &item, found)?;
                if max { order.is_ge() } else { order.is_lt() }
            }
        };
        if better {
            found = Some(item);
        }
    }
    Ok(found)
}

/// Evaluates one of `Collectors`.
fn collect(run: &mut Run, collector: &V, items: Vec<V>) -> Result {
    let found = match collector {
        V::Ref(number) => match run.object(*number) {
            Object::Collector(collector) => collector.clone(),
            _ => return fail(CAST, "not a collector"),
        },
        _ => return fail(CAST, "not a collector"),
    };
    run.nested(|run| match found {
        Collector::List => run.list(items),
        Collector::Set => {
            let set = run.allocate(Object::Set(Table::new(Sort::Hash)))?;
            add_to(run, &set, items)?;
            Ok(set)
        }
        Collector::To(supplier) => {
            let to = run.apply(&supplier, &[])?;
            add_to(run, &to, items)?;
            Ok(to)
        }
        Collector::Count => Ok(V::Long(i64::try_from(items.len()).unwrap_or(0))),
        Collector::Join(separator, prefix, suffix) => {
            let texts: Result<Vec<_>> = items.iter().map(|item| run.chars(item)).collect();
            run.charge(items.len().saturating_mul(separator.len()) / 8)?;
            run.text(format!("{prefix}{}{suffix}", texts?.join(&separator)))
        }
        Collector::Average(function) => {
            let values = mapped(run, &items, &function)?;
            Ok(V::Double(average(run, &values)?))
        }
        Collector::Sum(function, kind) => {
            let values = mapped(run, &items, &function)?;
            total(run, &values, kind)
        }
        Collector::Extreme(comparator, max) => {
            let found = extreme(run, items, &comparator, max)?;
            run.allocate(Object::Optional(found))
        }
        Collector::Mapping(function, inner) => {
            let values = mapped(run, &items, &function)?;
            collect(run, &inner, values)
        }
        Collector::Reducing(start, function, operator) => {
            let values = match function {
                Some(function) => mapped(run, &items, &function)?,
                None => items,
            };
            let is_optional = start.is_none();
            let found = reduce(run, start, &values, &operator)?;
            match is_optional {
                true => run.allocate(Object::Optional(found)),
                false => Ok(found.unwrap_or(V::Null)),
            }
        }
        Collector::Then(inner, function) => {
            let value = collect(run, &inner, items)?;
            run.apply(&function, &[value])
        }
        Collector::Map(key, value, merge) => {
            let mut table = Table::new(Sort::Hash);
            for item in items {
                let name = run.apply(&key, std::slice::from_ref(&item))?;
                let mut new = run.apply(&value, &[item])?;
                let key = run.key(&name)?;
                if let Some(old) = table.get(&key).cloned() {
                    new = match &merge {
                        Some(merge) => run.apply(merge, &[old, new])?,
                        None => {
                            let name = run.show(&name)?;
                            return fail(STATE, format!("Duplicate key {name}"));
                        }
                    };
                }
                table.put(key, name, new);
            }
            run.allocate(Object::Map(table))
        }
        Collector::Grouping(function, inner) | Collector::Partitioning(function, inner) => {
            let mut groups: Vec<(V, Vec<V>)> = Vec::new();
            let mut table = Table::new(Sort::Hash);
            if matches!(
                run_collector(run, collector),
                Some(Collector::Partitioning(..))
            ) {
                table = Table::new(Sort::Insertion);
                for value in [false, true] {
                    let name = V::Bool(value);
                    table.put(Key::Bool(value), name.clone(), int(groups.len())?);
                    groups.push((name, Vec::new()));
                }
            }
            for item in items {
                let name = run.apply(&function, std::slice::from_ref(&item))?;
                let key = run.key(&name)?;
                let number = match table.get(&key).and_then(V::integer) {
                    Some(number) => usize::try_from(number).unwrap_or(0),
                    None => {
                        table.put(key, name.clone(), int(groups.len())?);
                        groups.push((name, Vec::new()));
                        groups.len() - 1
                    }
                };
                groups[number].1.push(item);
            }
            for (name, items) in groups {
                let value = match &inner {
                    Some(inner) => collect(run, inner, items)?,
                    None => run.list(items)?,
                };
                table.put(run.key(&name)?, name, value);
            }
            run.allocate(Object::Map(table))
        }
    })
}

fn run_collector<'r>(run: &'r Run, collector: &V) -> Option<&'r Collector> {
    match collector {
        V::Ref(number) => match run.object(*number) {
            Object::Collector(collector) => Some(collector),
            _ => None,
        },
        _ => None,
    }
}

fn unit(run: &Run, value: &V) -> Result<Unit> {
    match value {
        V::Unit(unit) => Ok(*unit),
        value => fail(
            CAST,
            format!(
                "Cannot cast {} to java.time.temporal.ChronoUnit",
                run.class(value)
            ),
        ),
    }
}

/// The unit in a name like `plusDays`, and whether to add.
fn step(name: &str) -> Option<(Unit, bool)> {
    let (unit, adds) = match name.strip_prefix("plus") {
        Some(unit) => (unit, true),
        None => (name.strip_prefix("minus")?, false),
    };
    Some((Unit::named(&unit.to_uppercase())?, adds))
}

pub fn between(run: &Run, unit: Unit, from: &V, to: &V) -> Result {
    let ((from, zone), to) = match (from, to) {
        (V::Date(from, zone), V::Date(to, _)) => ((*from, *zone), *to),
        (V::Instant(from), V::Instant(to) | V::Date(to, _)) => ((*from, time::UTC), *to),
        _ => {
            let (from, to) = (run.class(from), run.class(to));
            return fail(CAST, format!("Cannot measure from {from} to {to}"));
        }
    };
    Ok(V::Long(from.until(to, unit, zone)?))
}

fn of_time(run: &mut Run, of: &V, name: &str, args: &[V]) -> Found {
    match of {
        V::Date(moment, zone) => of_date(run, *moment, *zone, name, args),
        V::Instant(moment) => {
            if let ("toEpochMilli", []) = (name, args) {
                return Ok(Some(V::Long(moment.millis()?)));
            }
            Ok(Some(match (name, args) {
                ("getEpochSecond", []) => V::Long(moment.seconds()),
                ("getNano", []) => V::Int(moment.nano()),
                ("atZone", [V::Zone(zone)]) => V::Date(*moment, *zone),
                ("isBefore" | "isAfter", [V::Instant(_)])
                | ("truncatedTo", [_])
                | ("plus" | "minus", _)
                | ("until", [_, _]) => {
                    let args: Vec<V> = args.iter().map(dated).collect();
                    let result = of_date(run, *moment, time::UTC, name, &args)?;
                    return Ok(result.map(undated));
                }
                (name, [amount]) => match step(name) {
                    Some((unit, _)) if unit > Unit::Seconds => return Ok(None),
                    Some((unit, adds)) => {
                        let amount = run.int(amount)?;
                        let amount = if adds { amount } else { amount.wrapping_neg() };
                        V::Instant(moment.plus(amount, unit, time::UTC)?)
                    }
                    None => return Ok(None),
                },
                _ => return Ok(None),
            }))
        }
        V::Duration(nanos) => of_duration(run, *nanos, name, args),
        V::Point(lat, lon) => Ok(match (name, args) {
            ("getLat", []) => Some(V::Double(*lat)),
            ("getLon", []) => Some(V::Double(*lon)),
            _ => None,
        }),
        V::Unit(unit) => match (name, args) {
            ("between", [from, to]) => between(run, *unit, from, to).map(Some),
            _ => Ok(None),
        },
        V::Month(number) | V::Weekday(number) => {
            let is_month = matches!(of, V::Month(_));
            let count = if is_month { 12 } else { 7 };
            let moved = |by: i64| {
                let next = (i64::from(*number) - 1 + by % count).rem_euclid(count) + 1;
                let next = u32::try_from(next).unwrap_or(1);
                if is_month {
                    V::Month(next)
                } else {
                    V::Weekday(next)
                }
            };
            Ok(match (name, args) {
                ("getValue", []) => Some(int(*number)?),
                ("ordinal", []) => Some(int(*number - 1)?),
                ("name", []) => {
                    let text = run.show(of)?;
                    Some(run.text(text)?)
                }
                ("plus", [by]) => Some(moved(run.int(by)?)),
                ("minus", [by]) => Some(moved(-(run.int(by)? % count))),
                _ => None,
            })
        }
        V::Zone(zone) => match (name, args) {
            ("getId", []) => run.text(zone.text()).map(Some),
            _ => Ok(None),
        },
        V::Formatter(pattern) => match (name, args) {
            ("format", [V::Date(moment, zone)]) => {
                let text = time::format(*moment, *zone, pattern)?;
                run.text(text).map(Some)
            }
            _ => Ok(None),
        },
        _ => Ok(None),
    }
}

fn dated(value: &V) -> V {
    match value {
        V::Instant(moment) => V::Date(*moment, time::UTC),
        value => value.clone(),
    }
}

fn undated(value: V) -> V {
    match value {
        V::Date(moment, _) => V::Instant(moment),
        value => value,
    }
}

fn of_date(run: &mut Run, moment: Moment, zone: Zone, name: &str, args: &[V]) -> Found {
    let date = |moment: Result<Moment>| Ok(Some(V::Date(moment?, zone)));
    let (local, seconds) = moment.local(zone)?;
    if let (Some((unit, adds)), [amount]) = (step(name), args) {
        let amount = run.int(amount)?;
        let amount = if adds { amount } else { amount.wrapping_neg() };
        return date(moment.plus(amount, unit, zone));
    }
    if let (Some(part), [value]) = (name.strip_prefix("with"), args) {
        if let V::Zone(new) = value {
            return Ok(match part {
                "ZoneSameInstant" => Some(V::Date(moment, *new)),
                "ZoneSameLocal" => {
                    let moment = Moment::from_local(local, *new, Some(seconds))?;
                    Some(V::Date(moment, *new))
                }
                _ => None,
            });
        }
        let n = run.int(value)?;
        let positive = u32::try_from(n).ok();
        return date(moment.with(zone, |local| match part {
            "Year" => {
                let year = i32::try_from(n).ok()?;
                // The last of February if the other year is not a leap year.
                let day = if local.month() == 2 {
                    local.day().min(28)
                } else {
                    local.day()
                };
                local
                    .with_year(year)
                    .or_else(|| local.with_day(day)?.with_year(year))
            }
            "Month" => {
                let month = positive?;
                let day = (28..=local.day())
                    .rev()
                    .find_map(|day| local.with_day(day)?.with_month(month));
                day.or_else(|| local.with_month(month))
            }
            "DayOfMonth" => local.with_day(positive?),
            "DayOfYear" => local.with_ordinal(positive?),
            "Hour" => local.with_hour(positive?),
            "Minute" => local.with_minute(positive?),
            "Second" => local.with_second(positive?),
            "Nano" => local.with_nanosecond(positive.filter(|n| *n < 1_000_000_000)?),
            _ => None,
        }));
    }
    let compared = |other: &V| match other {
        V::Date(other, _) => Ok(moment.cmp(other)),
        other => fail(
            CAST,
            format!(
                "Cannot cast {} to java.time.ZonedDateTime",
                run.class(other)
            ),
        ),
    };
    Ok(Some(match (name, args) {
        ("getYear", []) => V::Int(local.year()),
        ("getMonthValue", []) => int(local.month())?,
        ("getMonth", []) => V::Month(local.month()),
        ("getDayOfMonth", []) => int(local.day())?,
        ("getDayOfYear", []) => int(local.ordinal())?,
        ("getDayOfWeek" | "getDayOfWeekEnum", []) => {
            V::Weekday(local.weekday().number_from_monday())
        }
        ("getHour", []) => int(local.hour())?,
        ("getMinute", []) => int(local.minute())?,
        ("getSecond", []) => int(local.second())?,
        ("getNano", []) => V::Int(moment.nano()),
        ("getZone", []) => V::Zone(zone),
        ("getOffset", []) => V::Zone(Zone::Fixed(seconds)),
        ("toInstant", []) => V::Instant(moment),
        ("toEpochSecond", []) => V::Long(moment.seconds()),
        ("isBefore", [other]) => V::Bool(compared(other)?.is_lt()),
        ("isAfter", [other]) => V::Bool(compared(other)?.is_gt()),
        ("isEqual", [other]) => V::Bool(compared(other)?.is_eq()),
        ("truncatedTo", [to]) => V::Date(moment.truncated(unit(run, to)?, zone)?, zone),
        ("until", [to, of]) => {
            let of = unit(run, of)?;
            between(run, of, &V::Date(moment, zone), to)?
        }
        ("plus" | "minus", [amount, of]) => {
            let amount = run.int(amount)?;
            let amount = if name == "plus" {
                amount
            } else {
                amount.wrapping_neg()
            };
            return date(moment.plus(amount, unit(run, of)?, zone));
        }
        ("plus" | "minus", [V::Duration(nanos)]) => {
            let nanos = if name == "plus" { *nanos } else { -nanos };
            return date(Moment(moment.0 + nanos).plus(0, Unit::Nanos, zone));
        }
        ("get" | "getLong", [V::Part(part)]) => {
            let value = time::part(moment, zone, part)?;
            if name == "get" {
                int(value)?
            } else {
                V::Long(value)
            }
        }
        ("format", [V::Formatter(pattern)]) => {
            let text = time::format(moment, zone, pattern)?;
            run.text(text)?
        }
        _ => return Ok(None),
    }))
}

/// Refuses what Java's `Duration` cannot hold.
pub fn duration(nanos: Option<i128>) -> Result {
    let nanos = nanos.filter(|n| n.abs() / NANOS <= i128::from(i64::MAX));
    nanos.map_or_else(
        || fail(super::value::ARITHMETIC, "long overflow"),
        |nanos| Ok(V::Duration(nanos)),
    )
}

fn of_duration(run: &mut Run, nanos: i128, name: &str, args: &[V]) -> Found {
    let whole = |unit: Unit| {
        let count = i64::try_from(nanos.div_euclid(unit.nanos()));
        count
            .or_else(|_| fail(super::value::ARITHMETIC, "long overflow"))
            .map(V::Long)
    };
    if let (Some((unit, adds)), [amount]) = (step(name), args) {
        let amount = i128::from(run.int(amount)?) * if adds { 1 } else { -1 };
        let more = amount.checked_mul(unit.nanos());
        return duration(more.and_then(|more| nanos.checked_add(more))).map(Some);
    }
    Ok(Some(match (name, args) {
        // Towards zero, unlike the parts of a second.
        ("toDays", []) => V::Long(i64::try_from(nanos / Unit::Days.nanos()).unwrap_or(0)),
        ("toHours", []) => V::Long(i64::try_from(nanos / Unit::Hours.nanos()).unwrap_or(0)),
        ("toMinutes", []) => V::Long(i64::try_from(nanos / Unit::Minutes.nanos()).unwrap_or(0)),
        ("toMillis", []) => whole(Unit::Millis)?,
        ("toNanos", []) => whole(Unit::Nanos)?,
        ("getSeconds", []) => whole(Unit::Seconds)?,
        ("getNano", []) => V::Int(Moment(nanos).nano()),
        ("isNegative", []) => V::Bool(nanos < 0),
        ("isZero", []) => V::Bool(nanos == 0),
        ("abs", []) => V::Duration(nanos.abs()),
        ("negated", []) => V::Duration(-nanos),
        ("plus", [V::Duration(other)]) => duration(nanos.checked_add(*other))?,
        ("minus", [V::Duration(other)]) => duration(nanos.checked_sub(*other))?,
        ("multipliedBy", [by]) => duration(nanos.checked_mul(i128::from(run.int(by)?)))?,
        ("dividedBy", [by]) => match run.int(by)? {
            0 => return fail(super::value::ARITHMETIC, "Cannot divide by zero"),
            by => V::Duration(nanos / i128::from(by)),
        },
        _ => return Ok(None),
    }))
}

/// `String.format` for the conversions that do not depend on the language.
pub fn format(run: &mut Run, pattern: &str, args: &[V]) -> Result<String> {
    let mut text = String::new();
    let mut args = args.iter();
    let mut rest = pattern;
    while let Some((before, after)) = rest.split_once('%') {
        text += before;
        let end = after.find(|c: char| c.is_ascii_alphabetic() || c == '%');
        let Some(end) = end else {
            return fail(ARGUMENT, format!("Conversion = '%' in [{pattern}]"));
        };
        let (options, conversion) = (&after[..end], &after[end..=end]);
        rest = &after[end + 1..];
        let flags: String = options
            .chars()
            .take_while(|c| "-+0,".contains(*c))
            .collect();
        let sizes = &options[flags.len()..];
        let (width, precision) = match sizes.split_once('.') {
            Some((width, precision)) => (width, precision.parse::<usize>().ok()),
            None => (sizes, None),
        };
        let width = if width.is_empty() {
            Some(0)
        } else {
            width.parse::<usize>().ok()
        };
        let (Some(width), true) = (width, precision.is_some() || !sizes.contains('.')) else {
            return fail(
                ARGUMENT,
                format!("the format [%{options}{conversion}] is not supported"),
            );
        };
        // Nobody needs more, and it bounds what this allocates.
        if width > 1000 || precision.is_some_and(|precision| precision > 1000) {
            return fail(LIMIT, "a format is wider than 1000");
        }
        match conversion {
            "%" => {
                text.push('%');
                continue;
            }
            "n" => {
                text.push('\n');
                continue;
            }
            _ => {}
        }
        let Some(arg) = args.next() else {
            return fail(ARGUMENT, format!("Format specifier '%{conversion}'"));
        };
        let mut own = match (conversion, arg) {
            (_, V::Null) => "null".to_owned(),
            ("s" | "S", arg) => {
                let own = run.show(arg)?;
                match precision {
                    Some(precision) => own.chars().take(precision).collect(),
                    None => own,
                }
            }
            ("b", V::Bool(value)) => value.to_string(),
            ("c", V::Char(_)) => run.show(arg)?,
            ("d", arg) if arg.integer().is_some() => run.int(arg)?.to_string(),
            ("x", V::Int(n)) => format!("{n:x}"),
            ("x", V::Long(n)) => format!("{n:x}"),
            ("f", V::Double(_) | V::Float(_)) => {
                super::value::fixed_text(run.real(arg)?, precision.unwrap_or(6))
            }
            ("d" | "f" | "x" | "c" | "b", arg) => {
                let class = run.class(arg);
                return fail(ARGUMENT, format!("{conversion} != {class}"));
            }
            _ => {
                return fail(
                    ARGUMENT,
                    format!("the format [%{conversion}] is not supported"),
                );
            }
        };
        if matches!(conversion, "d" | "f") {
            if flags.contains(',') {
                own = grouped(&own);
            }
            if flags.contains('+') && !own.starts_with('-') {
                own.insert(0, '+');
            }
        }
        if conversion == "S" {
            own = own.to_uppercase();
        }
        let missing = width.saturating_sub(own.chars().count());
        if flags.contains('-') {
            own += &" ".repeat(missing);
        } else if flags.contains('0') {
            let sign = usize::from(own.starts_with(['-', '+']));
            own.insert_str(sign, &"0".repeat(missing));
        } else {
            own.insert_str(0, &" ".repeat(missing));
        }
        run.charge(own.len() / 8 + 1)?;
        text += &own;
    }
    Ok(text + rest)
}

/// Puts commas between thousands.
fn grouped(number: &str) -> String {
    let (whole, fraction) = match number.find('.') {
        Some(at) => number.split_at(at),
        None => (number, ""),
    };
    let digits = whole.trim_start_matches('-');
    let mut text = whole[..whole.len() - digits.len()].to_owned();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            text.push(',');
        }
        text.push(digit);
    }
    text + fraction
}

/// Reads an integer in a base like `Long.parseLong`.
pub fn parse_integer(text: &str, radix: i64) -> Result<i64> {
    let radix_ok = u32::try_from(radix)
        .ok()
        .filter(|radix| (2..=36).contains(radix));
    let Some(radix) = radix_ok else {
        return fail(NUMBER_FORMAT, format!("radix {radix} is out of range"));
    };
    i64::from_str_radix(text, radix)
        .or_else(|_| fail(NUMBER_FORMAT, format!("For input string: \"{text}\"")))
}

/// Reads a number like `Double.parseDouble`.
pub fn parse_real(text: &str) -> Result<f64> {
    let own = text.trim();
    let unsigned = own.trim_start_matches(['+', '-']);
    // The standard library also takes other spellings of these.
    let ok = matches!(unsigned, "NaN" | "Infinity")
        || unsigned.starts_with(|c: char| c.is_ascii_digit() || c == '.');
    let number = own.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(own);
    match number.parse() {
        Ok(n) if ok => Ok(n),
        _ if own.is_empty() => fail(NUMBER_FORMAT, "empty String"),
        _ => fail(NUMBER_FORMAT, format!("For input string: \"{text}\"")),
    }
}

/// `Math.max` and `Math.min`, which know that -0.0 is less than 0.0 and give NaN for NaN.
pub fn larger(a: f64, b: f64, max: bool) -> f64 {
    if a.is_nan() || b.is_nan() {
        return f64::NAN;
    }
    if order(a, b).is_ge() == max { a } else { b }
}
