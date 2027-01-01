// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Takes the scalars of a document field out of a column.
//!
//! A search index sees a document as fields that each have any number of values. Here a field is a
//! column, or a path into the objects of a `jsonb` column. Arrays only add values, also those on the
//! way to a field, so `{"a": [{"b": 1}, {"b": 2}]}` has the values 1 and 2 at `a.b`.

use std::net::IpAddr;

use mz_ddir_client::{Bounds, Extract, Values};
use mz_repr::adt::jsonb::JsonbRef;
use mz_repr::adt::numeric::{self, Numeric};
use mz_repr::{Datum, RowPacker, SqlScalarType, strconv};
use mz_search_functions::compute::parse_point;
use mz_text_analysis::Analyzer;
use serde_json::Value as Json;

/// Separates two texts in a list of tokens.
const SEPARATOR: &str = "\0";

/// What to make of each scalar, see [`mz_ddir_client::Manifest::inputs`].
#[derive(Clone, Debug, PartialEq)]
pub struct Kind {
    extract: Extract,
    analyzer: Option<Analyzer>,
}

impl Kind {
    /// Reads a type such as `terms(lowercase,256)`. Returns `None` if this is not one of these types.
    pub fn parse(typ: &str) -> Option<Result<Self, String>> {
        if typ.starts_with('{') {
            let extract = serde_json::from_str(typ).map_err(|e| e.to_string());
            return Some(extract.and_then(Self::new));
        }
        let (name, args) = match typ.split_once('(') {
            Some((name, rest)) => (name, rest.strip_suffix(')')?),
            None => (typ, ""),
        };
        let mut args = args.split(',').map(str::trim).filter(|arg| !arg.is_empty());
        let values = match name.to_lowercase().as_str() {
            "longs" => Values::Longs,
            "doubles" => Values::Doubles { scale: None },
            "dates" => Values::Dates,
            "tokens" => Values::Tokens {
                analyzer: args.next().unwrap_or("standard").into(),
            },
            "terms" => {
                let (mut normalizer, mut limit, mut paths) = (None, None, false);
                for arg in args.by_ref() {
                    match (arg, arg.parse()) {
                        ("lowercase", _) => normalizer = Some("lowercase".into()),
                        ("paths", _) => paths = true,
                        (_, Ok(n)) => limit = Some(n),
                        _ => return Some(Err(format!("terms cannot be {arg}"))),
                    }
                }
                Values::Terms {
                    normalizer,
                    limit,
                    paths,
                }
            }
            _ => return None,
        };
        Some(match args.next() {
            None => Self::new(Extract::new(values)),
            Some(arg) => Err(format!("{name} has no option {arg}")),
        })
    }

    fn new(extract: Extract) -> Result<Self, String> {
        let analyzer = match &extract.values {
            Values::Tokens { analyzer }
            | Values::Counts { analyzer }
            | Values::Completions { analyzer } => Some(analyzer),
            // Only folds case, which analyzers do differently for some characters.
            Values::Terms { normalizer, .. } => normalizer.as_ref().filter(|n| *n != "lowercase"),
            _ => None,
        };
        let analyzer = analyzer.map(|definition| Analyzer::from_definition(definition));
        Ok(Kind {
            analyzer: analyzer.transpose()?,
            extract,
        })
    }

    /// The kind for paths without their first `names`, which are those of the column.
    pub fn within(mut self, names: usize) -> Self {
        if let Values::Parents(Some(depth)) = &mut self.extract.values {
            *depth = depth.saturating_sub(names);
        }
        if let Some(depth) = &mut self.extract.nested {
            *depth = depth.saturating_sub(names);
        }
        self
    }

    /// The type of the list that [`Kind::pack`] makes.
    pub fn list_type(&self) -> SqlScalarType {
        let list = |element| SqlScalarType::List {
            element_type: Box::new(element),
            custom_id: None,
        };
        let element = match &self.extract.values {
            Values::Terms { .. }
            | Values::Completions { .. }
            | Values::Tokens { .. }
            | Values::Ips
            | Values::Shapes
            | Values::Ranges(Bounds::Ips)
            | Values::FeatureNames
            | Values::JoinName
            | Values::JoinParent => SqlScalarType::String,
            Values::Doubles { .. }
            | Values::Points { .. }
            | Values::Ranges(Bounds::Doubles)
            | Values::FeatureValues => SqlScalarType::Float64,
            Values::Longs
            | Values::Unsigned
            | Values::Counts { .. }
            | Values::Dates
            | Values::Ranges(_)
            | Values::Parents(_) => SqlScalarType::Int64,
        };
        match self.extract.nested {
            Some(_) => list(list(element)),
            None => list(element),
        }
    }

    /// Packs a list of what is at `path` in a `jsonb` datum.
    pub fn pack(&self, json: Datum<'_>, path: &[String], packer: &mut RowPacker<'_>) {
        if let Values::Parents(above) = self.extract.values {
            packer.push_list_with(|packer| {
                let around = above.map(|n| path.split_at(n.min(path.len())));
                let mut parents = vec![];
                match around {
                    None => objects(json, path, &mut |_| parents.push(0)),
                    Some((outer, inner)) => {
                        let mut i = 0;
                        objects(json, outer, &mut |object| {
                            objects(object, inner, &mut |_| parents.push(i));
                            i += 1;
                        });
                    }
                }
                parents
                    .into_iter()
                    .for_each(|i| packer.push(Datum::Int64(i)));
            });
            return;
        }
        match self.extract.nested {
            None => packer.push_list_with(|packer| self.list(json, path, packer)),
            Some(depth) => {
                let (outer, inner) = path.split_at(depth.min(path.len()));
                packer.push_list_with(|packer| {
                    objects(json, outer, &mut |object| {
                        packer.push_list_with(|packer| self.list(object, inner, packer))
                    });
                });
            }
        }
    }

    fn list(&self, json: Datum<'_>, path: &[String], packer: &mut RowPacker<'_>) {
        // Phrases must not match across two values.
        let mut first = true;
        let mut scalar = |datum: Datum<'_>, inner: &[&str]| match &self.extract.values {
            Values::Terms {
                normalizer,
                limit,
                paths,
            } => {
                let Some(mut text) = text(datum) else {
                    return;
                };
                if limit.is_some_and(|n| text.chars().nth(n).is_some()) {
                    return;
                }
                match &self.analyzer {
                    Some(analyzer) => {
                        let Some(token) = analyzer.tokens(&text).pop() else {
                            return;
                        };
                        text = token.term;
                    }
                    None if normalizer.is_some() => text = mz_text_analysis::lowercase(&text),
                    None => (),
                }
                if *paths {
                    packer.push(Datum::String(&format!("={text}")));
                    if inner.is_empty() {
                        return;
                    }
                    text = format!("{}={text}", inner.join("."));
                }
                packer.push(Datum::String(&text));
            }
            Values::Tokens { .. } => {
                let Some(text) = text(datum) else {
                    return;
                };
                if !first {
                    packer.push(Datum::String(SEPARATOR));
                }
                first = false;
                let mut next = 0;
                for token in self.analyzer.as_ref().expect("made for it").tokens(&text) {
                    // Zeros say what a token is, so a term has none.
                    let term = token.term.replace('\0', "\u{fffd}");
                    if token.position < next {
                        packer.push(Datum::String(&format!("\0{term}")));
                        continue;
                    }
                    for _ in next..token.position {
                        packer.push(Datum::String(""));
                    }
                    next = token.position + 1;
                    packer.push(Datum::String(&term));
                }
            }
            Values::Counts { .. } => {
                if let Some(text) = text(datum) {
                    let tokens = self.analyzer.as_ref().expect("made for it").tokens(&text);
                    let count = tokens.last().map_or(0, |token| token.position + 1);
                    packer.push(Datum::Int64(i64::try_from(count).unwrap_or(i64::MAX)));
                }
            }
            Values::Longs => packer.extend(long(datum).map(Datum::Int64)),
            Values::Unsigned => packer.extend(unsigned(datum).map(Datum::Int64)),
            Values::Doubles { scale } => packer.extend(double(datum).map(|x| match scale {
                Some(scale) => Datum::from((x * scale + 0.5).floor() / scale),
                None => Datum::from(x),
            })),
            Values::Dates => packer.extend(date(datum).map(Datum::Int64)),
            Values::Ips => {
                if let Some(ip) = text(datum).and_then(|text| ip(&text)) {
                    packer.push(Datum::String(&ip));
                }
            }
            _ => (),
        };
        let null = self.extract.null.as_ref().map(|null| {
            let mut row = mz_repr::Row::default();
            // A null value is a scalar, so this cannot fail for lack of space or precision.
            let packed = mz_repr::adt::jsonb::JsonbPacker::new(&mut row.packer())
                .pack_serde_json(null.clone());
            packed.map(|()| row).unwrap_or_default()
        });
        let null = null.as_ref().and_then(|row| row.iter().next());
        match &self.extract.values {
            Values::Points { .. }
            | Values::Shapes
            | Values::Ranges(_)
            | Values::FeatureNames
            | Values::FeatureValues
            | Values::JoinName
            | Values::Completions { .. }
            | Values::JoinParent => objects(json, path, &mut |datum| {
                self.whole(&JsonbRef::from_datum(datum).to_serde_json(), packer);
            }),
            _ => walk(json, path, null, &mut scalar),
        }
    }

    /// Packs what a value that can be an object stands for.
    fn whole(&self, json: &Json, packer: &mut RowPacker<'_>) {
        let object = json.as_object();
        match &self.extract.values {
            Values::Points { cartesian } => {
                let point = match cartesian {
                    false => parse_point(json),
                    true => parse_xy(json),
                };
                if let Some((a, b)) = point {
                    packer.extend([a, b].map(Datum::from));
                }
            }
            Values::Shapes => match json {
                Json::String(text) => packer.push(Datum::String(text)),
                json => packer.push(Datum::String(&json.to_string())),
            },
            Values::Ranges(bounds) => match bounds {
                Bounds::Longs => packer.extend(
                    range(
                        json,
                        i64::MIN,
                        i64::MAX,
                        |x| number_or(x, whole_number),
                        |x| x.checked_add(1),
                        |x| x.checked_sub(1),
                    )
                    .into_iter()
                    .flatten()
                    .map(Datum::Int64),
                ),
                Bounds::Dates => packer.extend(
                    range(
                        json,
                        i64::MIN,
                        i64::MAX,
                        |x| match x {
                            Json::String(text) => date(Datum::String(text)),
                            x => x.as_i64(),
                        },
                        |x| x.checked_add(1),
                        |x| x.checked_sub(1),
                    )
                    .into_iter()
                    .flatten()
                    .map(Datum::Int64),
                ),
                Bounds::Doubles => packer.extend(
                    range(
                        json,
                        f64::NEG_INFINITY,
                        f64::INFINITY,
                        |x| number_or(x, Some),
                        |x| Some(x.next_up()),
                        |x| Some(x.next_down()),
                    )
                    .into_iter()
                    .flatten()
                    .map(Datum::from),
                ),
                Bounds::Ips => {
                    let step = |ip: u128, up: bool| match up {
                        true => ip.checked_add(1),
                        false => ip.checked_sub(1),
                    };
                    let network = json.as_str().and_then(|text| text.split_once('/'));
                    let ends = match network {
                        Some((base, bits)) => network_ends(base, bits),
                        None => range(
                            json,
                            0,
                            u128::MAX,
                            |x| address(x.as_str()?),
                            |x| step(x, true),
                            |x| step(x, false),
                        ),
                    };
                    for ip in ends.into_iter().flatten() {
                        packer.push(Datum::String(&format!("{ip:032x}")));
                    }
                }
            },
            Values::FeatureNames | Values::FeatureValues => {
                let entries = object.into_iter().flatten();
                let entries = entries.filter_map(|(name, x)| Some((name, x.as_f64()?)));
                for (name, x) in entries.filter(|(_, x)| *x > 0.0) {
                    match self.extract.values {
                        Values::FeatureNames => packer.push(Datum::String(name)),
                        _ => packer.push(Datum::from(x)),
                    }
                }
            }
            Values::Completions { .. } => {
                let inputs = match json {
                    Json::Object(object) => object.get("input").unwrap_or(&Json::Null),
                    text => text,
                };
                let inputs = match inputs {
                    Json::Array(inputs) => &inputs[..],
                    input => std::slice::from_ref(input),
                };
                let analyzer = self.analyzer.as_ref().expect("made for it");
                for text in inputs.iter().filter_map(|input| input.as_str()) {
                    if let Some(token) = analyzer.tokens(text).pop() {
                        packer.push(Datum::String(&token.term));
                    }
                }
            }
            Values::JoinName => {
                let name = json.as_str().or_else(|| object?.get("name")?.as_str());
                packer.extend(name.map(Datum::String));
            }
            Values::JoinParent => {
                let parent = object.and_then(|object| object.get("parent"));
                let parent = parent.map(|parent| match parent {
                    Json::String(text) => text.clone(),
                    parent => parent.to_string(),
                });
                if let Some(parent) = parent {
                    packer.push(Datum::String(&parent));
                }
            }
            _ => unreachable!("reads scalars"),
        }
    }
}

/// The least and greatest value that a range includes, or nothing if it is not one or empty. It is
/// an object, or the text that SQL has for ranges.
fn range<T: Copy + PartialOrd>(
    json: &Json,
    least: T,
    greatest: T,
    read: impl Fn(&Json) -> Option<T>,
    above: impl Fn(T) -> Option<T>,
    below: impl Fn(T) -> Option<T>,
) -> Option<[T; 2]> {
    let (from, to) = match json {
        Json::Object(object) => {
            let get = |name: &str| object.get(name).filter(|x| !x.is_null());
            let from = match (get("gte"), get("gt")) {
                (Some(x), _) => read(x)?,
                (None, Some(x)) => above(read(x)?)?,
                (None, None) => least,
            };
            let to = match (get("lte"), get("lt")) {
                (Some(x), _) => read(x)?,
                (None, Some(x)) => below(read(x)?)?,
                (None, None) => greatest,
            };
            (from, to)
        }
        Json::String(text) => {
            let inner = text.strip_prefix(['[', '('])?.strip_suffix([']', ')'])?;
            let (from, to) = inner.split_once(',')?;
            let read = |text: &str| read(&Json::String(text.trim_matches('"').into()));
            let from = match from {
                "" => least,
                from if text.starts_with('(') => above(read(from)?)?,
                from => read(from)?,
            };
            let to = match to {
                "" => greatest,
                to if text.ends_with(')') => below(read(to)?)?,
                to => read(to)?,
            };
            (from, to)
        }
        _ => return None,
    };
    (from <= to).then_some([from, to])
}

fn number_or<T>(json: &Json, convert: impl Fn(f64) -> Option<T>) -> Option<T>
where
    T: TryFromJson,
{
    T::exact(json).or_else(|| {
        let number = match json {
            Json::String(text) => text.trim().parse().ok(),
            json => json.as_f64(),
        };
        convert(number?)
    })
}

trait TryFromJson: Sized {
    fn exact(json: &Json) -> Option<Self>;
}

impl TryFromJson for i64 {
    fn exact(json: &Json) -> Option<Self> {
        json.as_i64().or_else(|| json.as_str()?.trim().parse().ok())
    }
}

impl TryFromJson for f64 {
    fn exact(_: &Json) -> Option<Self> {
        None
    }
}

fn parse_xy(json: &Json) -> Option<(f64, f64)> {
    let pair = |a: &Json, b: &Json| Some((a.as_f64()?, b.as_f64()?));
    match json {
        Json::Object(object) => match object.get("coordinates") {
            Some(Json::Array(point)) if point.len() >= 2 => pair(&point[0], &point[1]),
            _ => pair(object.get("x")?, object.get("y")?),
        },
        Json::Array(point) if point.len() >= 2 => pair(&point[0], &point[1]),
        Json::String(text) => {
            let text = text.trim();
            let inner = text
                .strip_prefix("POINT")
                .and_then(|rest| rest.trim().strip_prefix('(')?.strip_suffix(')'));
            let (a, b) = match inner {
                Some(inner) => inner.trim().split_once(' ')?,
                None => text.split_once(',')?,
            };
            Some((a.trim().parse().ok()?, b.trim().parse().ok()?))
        }
        _ => None,
    }
}

fn address(text: &str) -> Option<u128> {
    Some(match text.trim().parse().ok()? {
        IpAddr::V4(ip) => ip.to_ipv6_mapped().to_bits(),
        IpAddr::V6(ip) => ip.to_bits(),
    })
}

fn ip(text: &str) -> Option<String> {
    address(text).map(|ip| format!("{ip:032x}"))
}

fn network_ends(base: &str, bits: &str) -> Option<[u128; 2]> {
    let mapped = 128 - if base.contains(':') { 128 } else { 32 };
    let bits = bits.parse::<u32>().ok()? + mapped;
    let rest = u128::MAX.checked_shr(bits).unwrap_or(0);
    let base = address(base).filter(|_| bits <= 128)?;
    Some([base & !rest, base | rest])
}

/// Calls `found` with each value at `path`. A list there is a point if it holds numbers, and else
/// has more such values.
fn objects<'a>(json: Datum<'a>, path: &[String], found: &mut impl FnMut(Datum<'a>)) {
    match (json, path) {
        (Datum::List(list), []) if list.iter().next().is_some_and(is_number) => found(json),
        (Datum::List(list), _) => list.iter().for_each(|datum| objects(datum, path, found)),
        (Datum::Null | Datum::JsonNull, _) => (),
        (Datum::Map(map), [field, rest @ ..]) => {
            for (_, datum) in map.iter().filter(|(name, _)| name == field) {
                objects(datum, rest, found);
            }
        }
        (_, [_, ..]) => (),
        (value, []) => found(value),
    }
}

fn is_number(datum: Datum<'_>) -> bool {
    matches!(datum, Datum::Numeric(_))
}

/// Calls `found` with each scalar at `path` or, if there are objects, anywhere below it, and the rest
/// of its own path. Nulls at `path` are `null`, or nothing without one.
fn walk<'a>(
    json: Datum<'a>,
    path: &[String],
    null: Option<Datum<'a>>,
    found: &mut impl FnMut(Datum<'a>, &[&'a str]),
) {
    match (json, path) {
        (Datum::List(list), _) => list.iter().for_each(|datum| walk(datum, path, null, found)),
        (Datum::Map(map), [field, rest @ ..]) => {
            for (_, datum) in map.iter().filter(|(name, _)| name == field) {
                walk(datum, rest, null, found);
            }
        }
        (Datum::Map(_), []) => below(json, &mut vec![], found),
        (Datum::Null | Datum::JsonNull, []) => {
            if let Some(null) = null {
                found(null, &[]);
            }
        }
        (_, [_, ..]) => (),
        (scalar, []) => found(scalar, &[]),
    }
}

fn below<'a>(
    json: Datum<'a>,
    inner: &mut Vec<&'a str>,
    found: &mut impl FnMut(Datum<'a>, &[&'a str]),
) {
    match json {
        Datum::List(list) => list.iter().for_each(|datum| below(datum, inner, found)),
        Datum::Map(map) => {
            for (name, datum) in map.iter() {
                inner.push(name);
                below(datum, inner, found);
                inner.pop();
            }
        }
        Datum::Null | Datum::JsonNull => (),
        scalar => found(scalar, inner),
    }
}

fn text(datum: Datum<'_>) -> Option<String> {
    Some(match datum {
        Datum::String(text) => text.into(),
        Datum::True => "true".into(),
        Datum::False => "false".into(),
        Datum::Numeric(x) => x.into_inner().to_standard_notation_string(),
        _ => return None,
    })
}

fn double(datum: Datum<'_>) -> Option<f64> {
    let number: f64 = match datum {
        Datum::Numeric(x) => number(x.into_inner())?,
        Datum::String(text) => text.trim().parse().ok()?,
        _ => return None,
    };
    number.is_finite().then_some(number)
}

fn number(x: Numeric) -> Option<f64> {
    numeric::cx_datum().try_into_f64(x).ok()
}

fn unsigned(datum: Datum<'_>) -> Option<i64> {
    let x: u64 = match datum {
        Datum::Numeric(x) => x.into_inner().to_standard_notation_string().parse().ok()?,
        Datum::String(text) => text.trim().parse().ok()?,
        _ => return None,
    };
    // Flipping the highest bit keeps the order.
    Some((x ^ (1 << 63)).cast_signed())
}

/// A number without its fraction, if it fits.
fn whole_number(x: f64) -> Option<i64> {
    let whole = x.trunc();
    // Both bounds are exact as floats, and the upper one is already too large.
    #[allow(clippy::as_conversions)]
    let fits = (i64::MIN as f64..-(i64::MIN as f64)).contains(&whole);
    #[allow(clippy::as_conversions)]
    fits.then_some(whole as i64)
}

fn long(datum: Datum<'_>) -> Option<i64> {
    let exact = match datum {
        Datum::True => Some(1),
        Datum::False => Some(0),
        Datum::Numeric(x) => numeric::cx_datum().try_into_i64(x.into_inner()).ok(),
        Datum::String(text) => text.trim().parse().ok(),
        _ => return None,
    };
    exact.or_else(|| whole_number(double(datum)?))
}

fn date(datum: Datum<'_>) -> Option<i64> {
    match datum {
        Datum::String(text) => {
            let time = strconv::parse_timestamptz(text).ok()?;
            Some(time.timestamp_millis())
        }
        Datum::Numeric(_) => long(datum),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use mz_repr::Row;
    use mz_repr::adt::jsonb::Jsonb;

    use super::*;

    fn field(json: &str, path: &str, typ: &str) -> String {
        let json: Jsonb = json.parse().unwrap();
        let path = path.split('.').filter(|s| !s.is_empty());
        let path: Vec<_> = path.map(String::from).collect();
        let mut row = Row::default();
        let kind = Kind::parse(typ).unwrap().unwrap();
        kind.pack(json.as_ref().into_datum(), &path, &mut row.packer());
        show(row.unpack_first().unwrap_list().iter())
    }

    fn show<'a>(list: impl Iterator<Item = Datum<'a>>) -> String {
        let values = list.map(|datum| match datum {
            Datum::String(text) => text.to_string(),
            Datum::Int64(x) => x.to_string(),
            Datum::Float64(x) => format!("{:?}", *x),
            Datum::List(list) => format!("[{}]", show(list.iter())),
            other => panic!("{other:?}"),
        });
        values.collect::<Vec<_>>().join("|")
    }

    #[mz_ore::test]
    fn fields_have_every_value_on_their_path() {
        let json = r#"{"a": [{"b": 1}, {"b": [2, null, "x"]}, 7], "c": {"d": true}}"#;
        for (path, typ, expected) in [
            ("a.b", "terms", "1|2|x"),
            ("a.b", "longs", "1|2"),
            ("c.d", "longs", "1"),
            ("c.d", "doubles", ""),
            ("c.d.e", "terms", ""),
            ("nope", "terms", ""),
            ("c", "terms", "true"),
            ("c", "terms(paths)", "=true|d=true"),
            (
                "",
                "terms(paths)",
                "=1|a.b=1|=2|a.b=2|=x|a.b=x|=7|a=7|=true|c.d=true",
            ),
        ] {
            assert_eq!(field(json, path, typ), expected, "{path} as {typ}");
        }
    }

    #[mz_ore::test]
    fn values_are_coerced_or_left_out() {
        for (json, typ, expected) in [
            (
                r#"["Big CAT", "dog"]"#,
                "tokens(standard)",
                "big|cat|\0|dog",
            ),
            (r#"["Big CAT", "dog"]"#, "tokens(keyword)", "Big CAT|\0|dog"),
            (r#"["Ab", "Abc"]"#, "terms(lowercase,2)", "ab"),
            ("[1.9, \"-1.9\", 1e30, \"cat\"]", "longs", "1|-1"),
            ("9007199254740993", "longs", "9007199254740993"),
            (r#"[0.5, "2", "NaN"]"#, "doubles", "0.5|2.0"),
            (
                r#"["1970-01-02", "1970-01-01 00:00:01+00", "1970-01-01T00:00:00.5Z", 7, "x"]"#,
                "dates",
                "86400000|1000|500|7",
            ),
        ] {
            assert_eq!(field(json, "", typ), expected, "{json} as {typ}");
        }
    }

    #[mz_ore::test]
    fn values_can_be_objects_and_nested() {
        let json = r#"{"a": [{"b": [{"c": 1}, {"c": [2, null]}]}, {"b": {"d": 1}}, {}], "p": [1.5, 2],
            "q": [{"lat": 1, "lon": 2}, "3,4"], "r": [{"gt": 1, "lt": 5}, {"gte": 9}, "[2,3)"], "n": null,
            "i": ["1.2.3.4", "::1", "x"], "net": "10.0.0.0/8", "f": {"x": 2, "y": 0},
            "j": {"name": "answer", "parent": 7}, "k": "question", "s": ["Ab", {"input": ["Cd", "EF"], "weight": 3}], "u": 18446744073709551615}"#;
        for (path, extract, expected) in [
            ("a.b.c", r#"{"values": "longs", "nested": 2}"#, "[1]|[2]|[]"),
            ("a.b", r#"{"values": {"parents": 1}}"#, "0|0|1"),
            ("a", r#"{"values": {"parents": null}}"#, "0|0|0"),
            (
                "p",
                r#"{"values": {"points": {"cartesian": true}}}"#,
                "1.5|2.0",
            ),
            (
                "q",
                r#"{"values": {"points": {"cartesian": false}}}"#,
                "1.0|2.0|3.0|4.0",
            ),
            (
                "r",
                r#"{"values": {"ranges": "longs"}}"#,
                "2|4|9|9223372036854775807|2|2",
            ),
            ("n", r#"{"values": "longs", "null": 3}"#, "3"),
            ("m", r#"{"values": "longs", "null": 3}"#, ""),
            (
                "i",
                r#"{"values": "ips"}"#,
                "00000000000000000000ffff01020304|00000000000000000000000000000001",
            ),
            (
                "net",
                r#"{"values": {"ranges": "ips"}}"#,
                "00000000000000000000ffff0a000000|00000000000000000000ffff0affffff",
            ),
            ("f", r#"{"values": "feature_names"}"#, "x"),
            ("f", r#"{"values": "feature_values"}"#, "2.0"),
            ("j", r#"{"values": "join_name"}"#, "answer"),
            ("k", r#"{"values": "join_name"}"#, "question"),
            ("j", r#"{"values": "join_parent"}"#, "7"),
            (
                "s",
                r#"{"values": {"completions": {"analyzer": "lowercase"}}}"#,
                "ab|cd|ef",
            ),
            ("u", r#"{"values": "unsigned"}"#, "9223372036854775807"),
            ("p", r#"{"values": {"doubles": {"scale": 1}}}"#, "2.0|2.0"),
            (
                "k",
                r#"{"values": {"counts": {"analyzer": "standard"}}}"#,
                "1",
            ),
        ] {
            assert_eq!(field(json, path, extract), expected, "{path} as {extract}");
        }
    }

    #[mz_ore::test]
    fn unknown_options_are_errors() {
        assert!(Kind::parse("bigint").is_none());
        for typ in ["terms(upper)", "tokens(nope)", "longs(1)"] {
            assert!(Kind::parse(typ).unwrap().is_err(), "{typ}");
        }
    }
}
