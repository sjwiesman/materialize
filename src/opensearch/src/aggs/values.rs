// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Where aggregations get their values from, which ones they keep, and how a response shows them.

use mz_search_functions::compute::Compute;
use mz_search_functions::pattern::{DEFAULT_MAX_STATES, flags};
use serde_json::{Value as Json, json};

use crate::aggs::rounding::integer;
use crate::compile::{Builder, code};
use crate::date_format::{Format, Zone};
use crate::dates;
use crate::error::{Error, Result};
use crate::functions::{Number, point};
use crate::mapping::{Field, FieldType, Keyword, KeywordKind, address, addresses};
use crate::pipeline;
use crate::query::{Context, Object, Pattern, count, flag, known, number, text};
use crate::value::{self, Value};

/// The options that [`Values::parse`] reads.
pub const VALUES: [&str; 4] = ["field", "missing", "script", "value_type"];

/// The values of documents.
#[derive(Clone, Debug, PartialEq)]
pub struct Values {
    of: Of,
    /// The list of values of a document without any.
    missing: Option<String>,
    pub typ: FieldType,
    /// As in [`Field::scope`].
    pub scope: usize,
    stored: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Of {
    Field(usize),
    /// The words of a text.
    Tokens(usize),
    /// The `_id`.
    Id,
    /// Makes one number for each document.
    Script(Number),
    /// Makes texts from the fields.
    Texts(Compute, Vec<usize>),
    /// No document has any.
    Nothing,
}

impl Values {
    /// Reads where an aggregation gets its values. Nothing if that is a field that does not exist,
    /// without anything in its place. `default` is the type if no field says it.
    pub fn parse(
        context: &Context,
        kind: &str,
        options: &Object,
        default: FieldType,
        accepts: &dyn Fn(&Field) -> bool,
    ) -> Result<Option<Self>> {
        let named = options.get("value_type").filter(|x| !x.is_null());
        let named = named.map(|typ| text(typ, "value_type")).transpose()?;
        let asked = match named.as_deref() {
            None => None,
            Some("long" | "integer" | "short" | "byte") => Some(FieldType::Long("long")),
            Some("double" | "float" | "half_float" | "number" | "numeric") => Some(double()),
            Some("date") => Some(FieldType::Date),
            Some("boolean") => Some(FieldType::Boolean),
            Some("ip") => Some(FieldType::Keyword(Keyword {
                kind: KeywordKind::Ip,
                ..Keyword::default()
            })),
            Some("string") => Some(FieldType::Keyword(Keyword::default())),
            Some(other) => {
                return Err(Error::unsupported(format!("the [value_type] [{other}]")));
            }
        };
        let missing = options.get("missing").filter(|x| !x.is_null());
        let missing = |name: &str, typ: &FieldType| {
            let missing = missing.map(|json| match typ {
                FieldType::Point { .. } => {
                    // A number can be a geohash.
                    let json = match json {
                        Json::Number(hash) => &json!(hash.to_string()),
                        json => json,
                    };
                    let (lat, lon) = point(json, name)?;
                    Ok::<_, Error>(format!("[{}, {}]", value::float(lat), value::float(lon)))
                }
                typ => Ok(one(&constant(name, typ, json, context.now)?)),
            });
            missing.transpose()
        };
        let script = options.get("script").filter(|x| !x.is_null());
        let name = options.get("field").map(|name| text(name, "field"));
        let Some(name) = name.transpose()? else {
            let script = script.ok_or_else(|| {
                Error::illegal("Required one of fields [field, script], but none were specified. ")
            })?;
            let typ = asked.unwrap_or(default);
            let number = context.script(script)?;
            if shape(&typ) == "List(List(int))"
                && let Number::Compute(compute, fields) = number
            {
                return Ok(Some(Values {
                    of: Of::Texts(compute, fields),
                    missing: missing("missing", &typ)?,
                    typ,
                    scope: context.scope,
                    stored: false,
                }));
            }
            // A script makes a float, whatever stands for.
            let typ = match typ {
                FieldType::Date => typ,
                _ => double(),
            };
            return Ok(Some(Values {
                of: Of::Script(number),
                missing: None,
                typ,
                scope: context.scope,
                stored: false,
            }));
        };
        if script.is_some() {
            return Err(Error::unsupported(format!(
                "a [script] that changes the values of a [field] in [{kind}]"
            )));
        }
        let found = context.index.field(&name);
        // Members of another scope have no values in the field.
        let Some((i, field)) = found.filter(|(_, f)| f.scope == context.scope) else {
            if name == "_id" && context.scope == 0 && kind != "date_histogram" {
                return Ok(Some(Values {
                    of: Of::Id,
                    missing: None,
                    typ: FieldType::Keyword(Keyword::default()),
                    scope: 0,
                    stored: false,
                }));
            }
            if matches!(
                name.as_str(),
                "_id" | "_seq_no" | "_version" | "_routing" | "_ignored" | "_score"
            ) {
                return Err(Error::unsupported(format!(
                    "[{kind}] on the field [{name}]"
                )));
            }
            let typ = asked.unwrap_or(default);
            let index = json!(context.index.name);
            let missing = match name.as_str() {
                "_index" if shape(&typ) == "List(List(int))" => {
                    let index = constant(&name, &typ, &index, 0)?;
                    Some(one(&index))
                }
                _ => missing(&name, &typ)?,
            };
            return Ok(missing.map(|missing| Values {
                of: Of::Nothing,
                missing: Some(missing),
                typ,
                scope: context.scope,
                stored: false,
            }));
        };
        if matches!(field.typ, FieldType::Text(_)) && !field.has_doc_values() {
            return Err(Error::illegal(format!(
                "Text fields are not optimised for operations that require per-document field data \
                 like aggregations and sorting, so these operations are disabled by default. Please \
                 use a keyword field instead. Alternatively, set fielddata=true on [{name}] in order \
                 to load field data by uninverting the inverted index. Note that this can use \
                 significant memory."
            )));
        }
        let ranges = matches!(field.typ, FieldType::Range(..)) && field.has_column();
        if !(field.has_doc_values() || ranges) || !accepts(field) {
            return Err(Error::illegal(format!(
                "Field [{name}] of type [{}] is not supported for aggregation [{kind}]",
                field.type_name()
            )));
        }
        if let Some(asked) = &asked
            && (shape(asked) == "List(List(int))") != (field.shape() == "List(List(int))")
        {
            return Err(Error::unsupported(format!(
                "a [value_type] that is not the type of [{name}]"
            )));
        }
        Ok(Some(Values {
            of: Of::Field(i),
            missing: missing(&name, &field.typ)?,
            typ: field.typ.clone(),
            scope: context.scope,
            stored: false,
        }))
    }

    /// The words of a text, or the values of a keyword.
    pub fn words(field: usize, typ: &FieldType, scope: usize) -> Self {
        Values {
            of: match typ {
                FieldType::Text(_) => Of::Tokens(field),
                _ => Of::Field(field),
            },
            missing: None,
            typ: FieldType::Keyword(Keyword::default()),
            scope,
            stored: false,
        }
    }

    /// The field that all values come from.
    pub fn source(&self) -> Option<usize> {
        match self.of {
            Of::Field(i) | Of::Tokens(i) => Some(i),
            _ => None,
        }
    }

    /// Reads `(document, vs)` for at least the `members`, which are `(document, _)`. Only
    /// [`Values::list`] knows what to make of `vs`.
    pub fn collection(&self, builder: &mut Builder, members: &str) -> String {
        match &self.of {
            Of::Field(i) | Of::Tokens(i) => builder.column(*i),
            Of::Id => {
                let docs = builder.docs();
                builder.define(format!("{docs} | map((d, (id, _)) -> (d, id enlist))"))
            }
            Of::Nothing => builder.define(format!(
                "{members} | map((d, _) -> (d, [] : List(int))) | distinct"
            )),
            Of::Script(number) => {
                let rows = builder.define(format!(
                    "{members} | map((d, _) -> (d, (0.0, 0, ()))) | distinct"
                ));
                let rows = builder.number(&rows, number);
                builder.fails(format!(
                    "{rows} | filter((_, (_, _, (_, x))) -> (x, x) call fne)"
                ));
                let x = match self.typ {
                    FieldType::Date => "x call fint",
                    _ => "x",
                };
                builder.define(format!(
                    "{rows} | map((d, (_, _, (_, x))) -> (d, {x} enlist))"
                ))
            }
            Of::Texts(compute, fields) => {
                let mut rows = format!("{members} | map((d, _) -> (d, ())) | distinct");
                let mut names = "()".to_string();
                for (i, field) in fields.iter().enumerate() {
                    let column = builder.column(*field);
                    rows = format!("{rows} | join({column}, (d, (vs, v)) -> (d, (vs, v)))");
                    names = format!("({names}, v{i})");
                }
                let args = builder.arguments(fields);
                builder.define(format!(
                    "{rows} | map((d, {names}) -> \
                     (d, ({}, 0.0, {args}) call search_texts))",
                    code(compute)
                ))
            }
        }
    }

    /// The expression for the list of values of a document with `vs`.
    pub fn list(&self) -> String {
        match (&self.of, &self.missing) {
            // What the zeros mean is in `mz_ddir_client::Values::Tokens`.
            (Of::Tokens(_), _) => "vs map (w -> let w = (((0, w) get, 0) ne, w, \
                                   ((1, (w len, 1) max) range, w) gather) select in (w len, w)) \
                                   filter"
                .into(),
            (Of::Nothing, Some(missing)) => missing.clone(),
            (_, None) if self.stored => stored(),
            (_, Some(missing)) if self.stored => {
                format!("(vs len, {}, {missing}) select", stored())
            }
            (_, None) => "vs".into(),
            (_, Some(missing)) => format!("(vs len, vs, {missing}) select"),
        }
    }

    /// The expression for the values as floats.
    pub fn floats(&self) -> String {
        let list = self.list();
        match (self.shape(), &self.typ) {
            ("List(float)", _) => list,
            // These have the sign bit turned around.
            (_, FieldType::Unsigned) => {
                format!(
                    "{list} map (v -> ((v, 9223372036854775807) and to_float, \
                     ((v, 0) ge to_float, 9223372036854775808.0) mul) add)"
                )
            }
            _ => format!("{list} map (v -> v to_float)"),
        }
    }

    /// The expression for a list with an item for each value, also if a value has two parts.
    pub fn items(&self) -> String {
        let list = self.list();
        match self.typ {
            FieldType::Point { .. } | FieldType::Range(..) => {
                format!("let vs = {list} in {}", pairs("vs"))
            }
            _ => list,
        }
    }

    /// Points with the precision that the index of OpenSearch keeps.
    pub fn stored(mut self) -> Self {
        self.stored = true;
        self
    }

    pub fn shape(&self) -> &'static str {
        shape(&self.typ)
    }

    pub fn is_text(&self) -> bool {
        self.shape() == "List(List(int))"
    }
}

/// The expression for the points `vs` as whole numbers of what the index counts in.
fn stored() -> String {
    let [lat, lon] = [180.0, 360.0].map(|range| value::float(range / 4_294_967_296.0));
    format!(
        "{} map ((y, x) -> (((y, {lat}) div call ffloor, {lat}) mul enlist, \
         ((x, {lon}) div call ffloor, {lon}) mul enlist) append) flatten",
        pairs("vs")
    )
}

/// The expression for a list of one value.
fn one(value: &str) -> String {
    // An empty list has its type behind it.
    format!("let x = {value} in x enlist")
}

/// The expression for the pairs in a list with their parts.
pub fn pairs(list: &str) -> String {
    let half = |second: &str| {
        format!(
            "((0, ({list} len, 2) div) range map (i -> ((i, 2) mul, {second}) add), {list}) gather"
        )
    };
    format!("({}, {}) zip", half("0"), half("1"))
}

pub fn double() -> FieldType {
    FieldType::Double {
        name: "double",
        scale: None,
    }
}

pub fn shape(typ: &FieldType) -> &'static str {
    Field {
        name: String::new(),
        paths: vec![],
        typ: typ.clone(),
        scope: 0,
        null: None,
        counts: None,
        indexed: false,
        doc_values: false,
        hidden: false,
    }
    .shape()
}

pub fn is_number(field: &Field) -> bool {
    use FieldType::*;
    matches!(
        field.typ,
        Long(_) | Double { .. } | Unsigned | Date | Boolean
    )
}

/// A value of a type as a literal of a program.
pub fn constant(name: &str, typ: &FieldType, json: &Json, now: i64) -> Result<String> {
    Ok(match typ {
        FieldType::Keyword(keyword) if keyword.kind == KeywordKind::Ip => {
            let ip = text(json, name)?;
            let term = addresses(&ip).filter(|(from, to)| from == to);
            let term =
                term.ok_or_else(|| Error::illegal(format!("'{ip}' is not an IP string literal.")))?;
            value::list(value::bytes(&term.0))
        }
        FieldType::Keyword(_) | FieldType::Text(_) => value::list(value::bytes(&text(json, name)?)),
        FieldType::Long(_) => match json.as_i64() {
            // The least one has no literal.
            Some(x) => x.max(i64::MIN + 1).to_string(),
            None => integer(number(json, name)?).to_string(),
        },
        FieldType::Boolean => {
            let set = match json {
                Json::Number(x) => x.as_f64() != Some(0.0),
                json => flag(json, name)?,
            };
            i64::from(set).to_string()
        }
        FieldType::Date => dates::parse(&text(json, name)?, now, false, 0)?.to_string(),
        FieldType::Double { .. } => value::float(number(json, name)?),
        FieldType::Unsigned => {
            let x = match json {
                Json::String(text) => text.parse().ok(),
                json => json.as_u64(),
            };
            let x: u64 = x.ok_or_else(|| {
                Error::illegal(format!("[{name}] needs an unsigned integer, found {json}"))
            })?;
            (x ^ (1 << 63)).cast_signed().max(i64::MIN + 1).to_string()
        }
        _ => {
            return Err(Error::unsupported(format!(
                "a value for the field [{name}]"
            )));
        }
    })
}

/// Which keys have buckets.
#[derive(Clone, Debug, PartialEq)]
pub enum Keep {
    All,
    Some {
        include: Option<Set>,
        exclude: Option<Set>,
    },
    Partition(usize, usize),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Set {
    Pattern(Pattern),
    /// These are literals.
    List(Vec<String>),
}

impl Keep {
    /// Reads `include` and `exclude`.
    pub fn parse(context: &Context, name: &str, options: &Object, typ: &FieldType) -> Result<Self> {
        let is_text = shape(typ) == "List(List(int))";
        let set = |key: &str| -> Result<Option<Set>> {
            let Some(json) = options.get(key).filter(|x| !x.is_null()) else {
                return Ok(None);
            };
            Ok(Some(match json {
                Json::Array(items) => {
                    let literal = |json: &Json| match (typ, json) {
                        (FieldType::Long(_) | FieldType::Date | FieldType::Unsigned, json)
                            if json.as_f64().is_some_and(|x| x.fract() != 0.0) =>
                        {
                            Err(Error::illegal(format!("For input string: \"{json}\"")))
                        }
                        (typ, json) => constant(key, typ, json, context.now),
                    };
                    Set::List(items.iter().map(literal).collect::<Result<_>>()?)
                }
                Json::String(_) if !is_text => {
                    return Err(Error::illegal(format!(
                        "Aggregation [{name}] cannot support regular expression style \
                         include/exclude settings as they can only be applied to string fields. Use \
                         an array of numeric values for include/exclude clauses used to filter \
                         numeric fields"
                    )));
                }
                Json::String(_)
                    if matches!(
                        typ,
                        FieldType::Keyword(Keyword {
                            kind: KeywordKind::Ip,
                            ..
                        })
                    ) =>
                {
                    return Err(Error::illegal(format!(
                        "Aggregation [{name}] cannot support regular expression style \
                         include/exclude settings as they can only be applied to string fields. Use \
                         an array of values for include/exclude clauses"
                    )));
                }
                Json::String(pattern) => {
                    let pattern = Pattern::Regexp {
                        pattern: pattern.clone(),
                        flags: flags::ALL,
                        fold: false,
                        max_states: DEFAULT_MAX_STATES,
                    };
                    pattern.check().map_err(Error::illegal)?;
                    Set::Pattern(pattern)
                }
                _ => return Err(Error::parsing(format!("Unknown token in [{key}]"))),
            }))
        };
        if let Some(Json::Object(partition)) = options.get("include") {
            known(partition, "include", &["partition", "num_partitions"])?;
            if options.contains_key("exclude") {
                return Err(Error::illegal(
                    "Cannot specify any excludes when using a partition-based include",
                ));
            }
            let part = |key: &str| {
                let part = partition.get(key);
                let part = part.ok_or_else(|| {
                    Error::illegal(format!(
                        "Missing [{key}] parameter for partition-based include"
                    ))
                })?;
                count(part, key)
            };
            let (i, n) = (part("partition")?, part("num_partitions")?);
            if n < 2 || i >= n {
                return Err(Error::illegal(
                    "partition must be less than num_partitions, of at least 2",
                ));
            }
            return Ok(Keep::Partition(i, n));
        }
        Ok(match (set("include")?, set("exclude")?) {
            (None, None) => Keep::All,
            (Some(Set::Pattern(_)), Some(Set::List(_))) => {
                return Err(Error::parsing(
                    "Cannot mix a regex-based include with a set-based method",
                ));
            }
            (Some(Set::List(_)), Some(Set::Pattern(_))) => {
                return Err(Error::parsing(
                    "Cannot mix a set-based include with a regex-based method",
                ));
            }
            (include, exclude) => Keep::Some { include, exclude },
        })
    }

    /// The test of the key `k`, if there is any.
    pub fn test(&self) -> Option<String> {
        let within = |set: &Set| match set {
            Set::Pattern(pattern) => format!("(({}, k) call search_term, 0.0) gt", code(pattern)),
            Set::List(literals) => {
                let tests = literals.iter().map(|literal| format!("(k, {literal}) eq"));
                any(tests)
            }
        };
        match self {
            Keep::All => None,
            Keep::Partition(i, n) => {
                Some(format!("((((k hash, {n}) rem, {n}) add, {n}) rem, {i}) eq"))
            }
            Keep::Some { include, exclude } => {
                let include = include.as_ref().map(within);
                let exclude = exclude
                    .as_ref()
                    .map(|set| format!("({}, 0) eq", within(set)));
                let tests = include.into_iter().chain(exclude);
                tests.reduce(|a, b| format!("({a}, {b}) and"))
            }
        }
    }
}

/// Whether any of some tests holds, without a deep nest of expressions.
fn any(tests: impl Iterator<Item = String>) -> String {
    let mut tests: Vec<_> = tests.collect();
    if tests.is_empty() {
        return "0".into();
    }
    while tests.len() > 1 {
        let pairs = tests.chunks(2).map(|pair| match pair {
            [a, b] => format!("({a}, {b}) or"),
            rest => rest[0].clone(),
        });
        tests = pairs.collect();
    }
    tests.remove(0)
}

/// How a response shows values.
#[derive(Clone, Debug, PartialEq)]
pub enum Show {
    Plain,
    Boolean,
    Unsigned,
    Ip,
    Date(Format, Zone),
    Decimal(String),
    /// These have the sign bit turned around.
    UnsignedDecimal(String),
}

impl Show {
    /// Reads the `format` of an aggregation.
    pub fn parse(options: &Object, typ: &FieldType, zone: Zone) -> Result<Self> {
        let format = options.get("format").filter(|x| !x.is_null());
        let format = format.map(|x| text(x, "format")).transpose()?;
        Ok(match (typ, format) {
            (FieldType::Date, None) => Show::Date(Format::default(), zone),
            (FieldType::Date, Some(format)) => Show::Date(Format::parse(&format)?, zone),
            (FieldType::Boolean, None) => Show::Boolean,
            (FieldType::Unsigned, None) => Show::Unsigned,
            (FieldType::Keyword(keyword), None) if keyword.kind == KeywordKind::Ip => Show::Ip,
            (_, None) => Show::Plain,
            (FieldType::Long(_) | FieldType::Double { .. } | FieldType::Unsigned, Some(format)) => {
                pipeline::decimal_format(&format, 0.0)?;
                match typ {
                    FieldType::Unsigned => Show::UnsignedDecimal(format),
                    _ => Show::Decimal(format),
                }
            }
            (_, Some(_)) => {
                let name = options
                    .get("field")
                    .and_then(|x| x.as_str())
                    .unwrap_or_default();
                let name = format!("Field [{name}]");
                return Err(Error::illegal(format!(
                    "{name} does not support custom formats"
                )));
            }
        })
    }

    /// A value as a key of a bucket, also as text if that differs.
    pub fn key(&self, value: &Value) -> Result<(Json, Option<String>)> {
        let plain = |value: &Value| {
            Ok::<_, Error>(match value {
                Value::Int(x) => json!(x),
                Value::Float(x) => json!(x),
                list => json!(list.text()?),
            })
        };
        Ok(match self {
            Show::Plain => (plain(value)?, None),
            Show::Boolean => (plain(value)?, Some((value.int()? != 0).to_string())),
            Show::Unsigned => (json!(unsigned(value.int()?)), None),
            Show::Ip => (json!(address(&value.text()?)), None),
            Show::Date(format, zone) => {
                let x = match value {
                    Value::Float(x) => integer(*x),
                    value => value.int()?,
                };
                (json!(x), Some(format.show(x, *zone)))
            }
            Show::Decimal(format) => {
                let x = match value {
                    Value::Float(x) => *x,
                    value => super::rounding::float(value.int()?),
                };
                (plain(value)?, Some(pipeline::decimal_format(format, x)?))
            }
            Show::UnsignedDecimal(format) => {
                let x = unsigned(value.int()?);
                #[allow(clippy::as_conversions)]
                let shown = pipeline::decimal_format(format, x as f64)?;
                (json!(x), Some(shown))
            }
        })
    }

    /// The text of a number that an aggregation computed, if it differs.
    pub fn number(&self, x: f64) -> Result<Option<String>> {
        Ok(match self {
            _ if !x.is_finite() => None,
            Show::Plain | Show::Ip => None,
            Show::Boolean => Some((x != 0.0).to_string()),
            Show::Unsigned => Some(java_double(x)),
            Show::Date(format, zone) => Some(format.show(integer(x), *zone)),
            Show::Decimal(format) | Show::UnsignedDecimal(format) => {
                Some(pipeline::decimal_format(format, x)?)
            }
        })
    }
}

fn unsigned(x: i64) -> u64 {
    x.cast_unsigned() ^ (1 << 63)
}

/// A number as Java prints it.
pub fn java_double(x: f64) -> String {
    let size = x.abs();
    if size != 0.0 && !(1e-3..1e7).contains(&size) && size.is_finite() {
        let text = format!("{x:E}");
        let (digits, exponent) = text.split_once('E').expect("has an exponent");
        let point = if digits.contains('.') { "" } else { ".0" };
        return format!("{digits}{point}E{exponent}");
    }
    format!("{x:?}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn numbers_look_as_in_java() {
        for (x, expected) in [
            (3.0, "3.0"),
            (-0.25, "-0.25"),
            (1710055800000.0, "1.7100558E12"),
            (1.8e19, "1.8E19"),
            (1e7, "1.0E7"),
            (9999999.0, "9999999.0"),
            (0.0001, "1.0E-4"),
            (0.0, "0.0"),
        ] {
            assert_eq!(java_double(x), expected);
        }
    }
}
