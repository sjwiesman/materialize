// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads queries that compute a number for each document from its values and score.

use std::collections::BTreeMap;

use mz_search_functions::compute::{
    self, Class, Column, Compute, DecayKind, Mode, Origin, Shape, Space, parse_point,
};
use mz_search_functions::script::{Compiled, Env, Lang, Script, Val};
use serde_json::{Value as Json, json};

use crate::dates;
use crate::error::{Error, Result};
use crate::mapping::{Field, FieldType, KeywordKind};
use crate::pipeline::moving_function;
use crate::query::{
    Context, Leaf, Object, Pattern, Query, Word, any, boost, flag, known, many, number, object,
    single, text,
};

/// A query whose matches and scores depend on more than an index of the documents.
#[derive(Clone, Debug, PartialEq)]
pub struct Computed {
    /// The documents to compute something for.
    pub query: Query,
    /// Bit `i` of a document says whether it matches this.
    pub filters: Vec<Query>,
    pub functions: Vec<Function>,
    pub combine: Combine,
    /// What a score must be at least.
    pub min_score: Option<f64>,
    pub boost: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Function {
    pub filter: Option<usize>,
    pub number: Number,
    pub weight: f64,
}

/// How to get a number from a document. One that is not a number fails the request.
#[derive(Clone, Debug, PartialEq)]
pub enum Number {
    One,
    /// The least value of a field times a factor.
    Field {
        field: usize,
        factor: f64,
        modifier: Modifier,
        missing: Option<f64>,
    },
    Random(i64),
    /// With the fields that it reads.
    Compute(Compute, Vec<usize>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Modifier {
    None,
    Log,
    Log1p,
    Log2p,
    Ln,
    Ln1p,
    Ln2p,
    Square,
    Sqrt,
    Reciprocal,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Several {
    Multiply,
    Sum,
    Avg,
    First,
    Max,
    Min,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum With {
    Multiply,
    Replace,
    Sum,
    Avg,
    Max,
    Min,
}

/// What becomes of the numbers of the functions.
#[derive(Clone, Debug, PartialEq)]
pub enum Combine {
    Functions {
        several: Several,
        with: With,
        max: f64,
    },
    /// The only number is the score.
    Replace,
    /// Keeps documents whose only number is from the first to the second, with the same score.
    Between(f64, f64),
    /// Keeps documents that match at least as many filters as the only number.
    AtLeast,
    /// `pivot / (pivot + number)`
    Near(f64),
    /// `number / (number + pivot)`
    Saturation(f64),
    Log(f64),
    Sigmoid(f64, f64),
    Linear,
}

/// Reads a script, which can be just its source.
pub fn script(json: &Json) -> Result<Script> {
    let empty = Object::new();
    let options = json.as_object().unwrap_or(&empty);
    let source = match json {
        Json::Object(_) => {
            known(options, "script", &["source", "inline", "lang", "params"])?;
            let source = options.get("source").or(options.get("inline"));
            source.ok_or_else(|| {
                Error::illegal(
                    "must specify either [source] for an inline script or [id] for a stored script",
                )
            })?
        }
        source => source,
    };
    let lang = options
        .get("lang")
        .map(|lang| text(lang, "lang"))
        .transpose()?;
    let script = Script {
        lang: match lang.as_deref() {
            None | Some("painless") => Lang::Painless,
            Some("expression") => Lang::Expression,
            Some(other) => {
                return Err(Error::illegal(format!(
                    "script_lang not supported [{other}]"
                )));
            }
        },
        source: text(source, "source")?,
        params: options.get("params").cloned().unwrap_or_else(|| json!({})),
    };
    script.compile().map_err(|e| failed(&e))?;
    Ok(script)
}

/// Reads a script to run in this process.
pub fn compiled(json: &Json) -> Result<Compiled> {
    script(json)?.compile().map_err(|e| failed(&e))
}

pub fn failed(reason: &str) -> Error {
    Error::new(
        axum::http::StatusCode::BAD_REQUEST,
        "script_exception",
        format!("compile error: {reason}"),
    )
}

/// Runs a script on nothing but parameters, of which `values` is a variable. Numbers that JSON does
/// not have are strings.
pub fn run(json: &Json, params: &BTreeMap<String, Json>) -> Result<Json> {
    let compiled = script(json)?.compile().map_err(|e| failed(&e))?;
    let params = params
        .iter()
        .map(|(name, value)| (name.as_str(), seen_as(value)));
    let (variables, params) = params.partition(|(name, _)| *name == "values");
    let moving = |name: &str, values: &[f64], args: &[f64]| {
        moving_function(name, values, args).map_err(|e| e.reason)
    };
    let env = Env {
        params,
        variables,
        functions: Some(&moving),
        ..Env::default()
    };
    shown(compiled.run(&env).map_err(|e| failed(&e))?)
}

pub fn seen_as(json: &Json) -> Val {
    match json {
        Json::Null => Val::Null,
        Json::Bool(x) => Val::Bool(*x),
        Json::Number(x) => match x.as_i64() {
            Some(x) => Val::Long(x),
            None => Val::Double(x.as_f64().unwrap_or(f64::NAN)),
        },
        Json::String(text) => match text.as_str() {
            "NaN" => Val::Double(f64::NAN),
            "Infinity" => Val::Double(f64::INFINITY),
            "-Infinity" => Val::Double(f64::NEG_INFINITY),
            text => Val::Text(text.into()),
        },
        Json::Array(items) => Val::List(items.iter().map(seen_as).collect()),
        Json::Object(entries) => {
            let entries = entries
                .iter()
                .map(|(key, value)| (key.clone(), seen_as(value)));
            Val::Map(entries.collect())
        }
    }
}

/// A value of a script as JSON.
pub fn shown(value: Val) -> Result<Json> {
    Ok(match value {
        Val::Null => Json::Null,
        Val::Bool(x) => json!(x),
        Val::Long(x) => json!(x),
        Val::Double(x) if x.is_nan() => json!("NaN"),
        Val::Double(x) if x.is_infinite() => {
            json!(if x > 0.0 { "Infinity" } else { "-Infinity" })
        }
        Val::Double(x) => json!(x),
        Val::Text(x) => json!(x),
        Val::Date(x) => json!(dates::format(x)),
        Val::Point(lat, lon) => json!({"lat": lat, "lon": lon}),
        Val::List(items) => {
            let items = items.into_iter().map(shown);
            Json::Array(items.collect::<Result<_>>()?)
        }
        Val::Map(entries) => {
            let entries = entries
                .into_iter()
                .map(|(key, value)| Ok((key, shown(value)?)));
            Json::Object(entries.collect::<Result<_>>()?)
        }
    })
}

/// The values of a field in the order and with the types that doc values have.
pub fn doc_values(field: &Field, source: &Json) -> Vec<Val> {
    let mut found = vec![];
    for path in &field.paths {
        for value in crate::source::values(source, path) {
            if let (FieldType::Text(options), Json::String(text)) = (&field.typ, value) {
                let tokens = options.analyzer.tokens(text).into_iter();
                found.extend(tokens.map(|token| Val::Text(token.term)));
                continue;
            }
            let value = match (value, &field.null) {
                (Json::Null, Some(null)) => null,
                (value, _) => value,
            };
            let real = || match value {
                Json::Number(x) => x.as_f64(),
                Json::String(text) => text.trim().parse().ok(),
                _ => None,
            };
            let text = || match value {
                Json::String(text) => Some(text.clone()),
                Json::Number(_) | Json::Bool(_) => Some(value.to_string()),
                _ => None,
            };
            found.extend(match &field.typ {
                FieldType::Long(_) => match value.as_i64() {
                    Some(x) => Some(Val::Long(x)),
                    None => real().map(|x| Val::Long(crate::aggs::integer(x.trunc()))),
                },
                FieldType::Double { scale, .. } => real()
                    .map(|x| Val::Double(scale.map_or(x, |scale| (x * scale).round() / scale))),
                FieldType::Boolean => match value {
                    Json::Bool(x) => Some(Val::Bool(*x)),
                    Json::String(text) => text.parse().ok().map(Val::Bool),
                    _ => None,
                },
                FieldType::Date => match value {
                    Json::Number(x) => x.as_i64().map(Val::Date),
                    Json::String(text) => dates::parse(text, 0, false, 0).ok().map(Val::Date),
                    _ => None,
                },
                FieldType::Point { .. } => {
                    parse_point(value).map(|(lat, lon)| Val::Point(lat, lon))
                }
                FieldType::Keyword(keyword) => text().and_then(|text| {
                    if keyword
                        .ignore_above
                        .is_some_and(|n| text.chars().count() > n)
                    {
                        return None;
                    }
                    let Some(normalizer) = &keyword.normalizer else {
                        return Some(Val::Text(text));
                    };
                    let token = normalizer.tokens(&text).into_iter().next();
                    token.map(|token| Val::Text(token.term))
                }),
                _ => text().map(Val::Text),
            });
        }
    }
    let order = |a: &Val, b: &Val| match (a, b) {
        (Val::Long(a), Val::Long(b)) | (Val::Date(a), Val::Date(b)) => a.cmp(b),
        (Val::Double(a), Val::Double(b)) => a.total_cmp(b),
        (Val::Bool(a), Val::Bool(b)) => a.cmp(b),
        (Val::Text(a), Val::Text(b)) => a.cmp(b),
        _ => std::cmp::Ordering::Equal,
    };
    found.sort_by(order);
    if field.shape() == "List(List(int))" {
        found.dedup();
    }
    found
}

/// What a script sees of the values of a field, if it can read them.
pub fn seen(field: &Field) -> Option<(Class, compute::Kind)> {
    use compute::Kind::*;
    if !field.has_doc_values() {
        return None;
    }
    Some(match &field.typ {
        FieldType::Text(_) => (Class::Texts, Text),
        FieldType::Keyword(keyword) if keyword.kind == KeywordKind::Ip => return None,
        FieldType::Keyword(_) => (Class::Texts, Text),
        FieldType::Long(_) => (Class::Longs, Long),
        FieldType::Double { .. } => (Class::Doubles, Double),
        FieldType::Boolean => (Class::Longs, Bool),
        FieldType::Date => (Class::Longs, Date),
        FieldType::Point { .. } => (Class::Doubles, Point),
        _ => return None,
    })
}

const METERS: [(&str, f64); 15] = [
    ("nauticalmiles", 1852.0),
    ("nmi", 1852.0),
    ("NM", 1852.0),
    ("kilometers", 1000.0),
    ("km", 1000.0),
    ("centimeters", 0.01),
    ("cm", 0.01),
    ("millimeters", 0.001),
    ("mm", 0.001),
    ("miles", 1609.344),
    ("mi", 1609.344),
    ("yd", 0.9144),
    ("ft", 0.3048),
    ("in", 0.0254),
    ("m", 1.0),
];

/// The meters in a unit of length.
pub fn meters_in(unit: &str) -> Result<f64> {
    let found = METERS.iter().find(|(name, _)| *name == unit);
    let found = found.map(|(_, meters)| *meters);
    found.ok_or_else(|| Error::illegal(format!("No distance unit match [{unit}]")))
}

/// Reads a distance such as `12km` in meters.
pub fn distance(json: &Json, unit: f64) -> Result<f64> {
    let Json::String(text) = json else {
        return Ok(number(json, "distance")? * unit);
    };
    let text = text.trim();
    let digits = text.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let unit = match &text[digits.len()..] {
        "" => unit,
        name => meters_in(name)?,
    };
    Ok(number(&json!(digits.trim()), "distance")? * unit)
}

pub fn point(json: &Json, name: &str) -> Result<(f64, f64)> {
    let point = parse_point(json);
    point.ok_or_else(|| Error::parsing(format!("failed to parse the point {json} of [{name}]")))
}

fn mode(json: Option<&Json>, default: Mode) -> Result<Mode> {
    let Some(json) = json else {
        return Ok(default);
    };
    Ok(
        match text(json, "multi_value_mode")?.to_lowercase().as_str() {
            "min" => Mode::Min,
            "max" => Mode::Max,
            "avg" => Mode::Avg,
            "sum" => Mode::Sum,
            other => return Err(Error::illegal(format!("Illegal sort mode: {other}"))),
        },
    )
}

impl Context<'_> {
    /// Reads one of the queries that this module is about, or returns nothing for another one.
    pub fn computed(
        &self,
        kind: &str,
        body: &Json,
        mut inner: impl FnMut(&Json) -> Result<Query>,
    ) -> Result<Option<Query>> {
        let options = object(body, kind)?;
        let get = |key: &str| {
            let value = options.get(key);
            value.ok_or_else(|| Error::parsing(format!("[{kind}] requires [{key}]")))
        };
        let boost = options
            .get("boost")
            .map_or(Ok(1.0), |x| number(x, "boost"))?;
        let min_score = options.get("min_score").map(|x| number(x, "min_score"));
        let min_score = min_score.transpose()?;
        let only = |query: Query, function: Number, combine| Computed {
            query,
            filters: vec![],
            functions: vec![Function {
                filter: None,
                number: function,
                weight: 1.0,
            }],
            combine,
            min_score,
            boost,
        };
        let computed = match kind {
            "script" => {
                known(options, kind, &["script", "boost"])?;
                let number = self.script(get("script")?)?;
                // A true condition is 1.
                only(Query::All(1.0), number, Combine::Between(1.0, 1.0))
            }
            "script_score" => {
                known(options, kind, &["query", "script", "min_score", "boost"])?;
                let number = self.script(get("script")?)?;
                only(inner(get("query")?)?, number, Combine::Replace)
            }
            "function_score" => self.function_score(options, min_score, boost, inner)?,
            "distance_feature" => {
                known(options, kind, &["field", "origin", "pivot", "boost"])?;
                let name = text(get("field")?, "field")?;
                let Some((i, field)) = self.index.field(&name) else {
                    return Ok(Some(Query::None));
                };
                let (compute, pivot) = match field.typ {
                    FieldType::Date => {
                        let origin = text(get("origin")?, "origin")?;
                        let origin = dates::parse(&origin, self.now, true, 0)?;
                        let pivot = text(get("pivot")?, "pivot")?;
                        let pivot = dates::duration(&pivot);
                        let pivot =
                            pivot.ok_or_else(|| Error::illegal("failed to parse [pivot]"))?;
                        // The distance from a script, as no function gives it for dates.
                        let source = "double best = Double.POSITIVE_INFINITY; \
                                      for (d in doc[params.field]) { \
                                      best = Math.min(best, Math.abs(\
                                      d.toInstant().toEpochMilli() - params.origin)); } \
                                      return best;";
                        let script = json!({
                            "source": source,
                            "params": {"field": field.name, "origin": origin},
                        });
                        let script = self::script(&script)?;
                        let column = Column {
                            name: field.name.clone(),
                            class: Class::Longs,
                            kind: compute::Kind::Date,
                        };
                        let pivot = value_of(pivot);
                        (Compute::Script(script, vec![column]), pivot)
                    }
                    FieldType::Point { cartesian: false } => {
                        let (lat, lon) = point(get("origin")?, "origin")?;
                        let compute = Compute::GeoDistance {
                            lat,
                            lon,
                            plane: false,
                            mode: Mode::Min,
                        };
                        (compute, distance(get("pivot")?, 1.0)?)
                    }
                    _ => {
                        return Err(Error::illegal(format!(
                            "Illegal data type of [{}]! [distance_feature] query can only be run \
                             on a date, date_nanos or geo_point field type!",
                            field.type_name()
                        )));
                    }
                };
                let exists = self.exists(&name, 1.0)?;
                only(
                    exists,
                    Number::Compute(compute, vec![i]),
                    Combine::Near(pivot),
                )
            }
            "rank_feature" => {
                let keys = ["field", "saturation", "log", "sigmoid", "linear", "boost"];
                known(options, kind, &keys)?;
                let name = text(get("field")?, "field")?;
                return Ok(Some(self.rank_feature(&name, options, boost)?));
            }
            "terms_set" => {
                let (name, body) = single(body, kind)?;
                let options = object(body, name)?;
                let keys = [
                    "terms",
                    "minimum_should_match_field",
                    "minimum_should_match_script",
                    "boost",
                ];
                known(options, kind, &keys)?;
                let boost = options
                    .get("boost")
                    .map_or(Ok(1.0), |x| number(x, "boost"))?;
                let terms = options.get("terms").map_or(&[][..], many);
                let filters = terms
                    .iter()
                    .map(|term| self.values(name, std::slice::from_ref(term), 1.0))
                    .collect::<Result<Vec<_>>>()?;
                let least = match (
                    options.get("minimum_should_match_field"),
                    options.get("minimum_should_match_script"),
                ) {
                    (Some(field), None) => {
                        let field = text(field, "minimum_should_match_field")?;
                        let Some((field, _)) = self.index.field(&field) else {
                            return Ok(Some(Query::None));
                        };
                        Number::Field {
                            field,
                            factor: 1.0,
                            modifier: Modifier::None,
                            // Such a document never matches.
                            missing: Some(f64::MAX),
                        }
                    }
                    (None, Some(script)) => {
                        let mut script = self::script(script)?;
                        script.params["num_terms"] = json!(terms.len());
                        self.compiled(script)?
                    }
                    _ => {
                        return Err(Error::illegal(
                            "One of minimum_should_match_field or minimum_should_match_script \
                             must be specified",
                        ));
                    }
                };
                Computed {
                    query: crate::query::any(filters.clone()),
                    filters,
                    boost,
                    ..only(Query::None, least, Combine::AtLeast)
                }
            }
            "geo_distance" | "geo_bounding_box" | "geo_polygon" | "geo_shape" | "xy_shape" => {
                return self.geometry(kind, options, boost).map(Some);
            }
            _ => return Ok(None),
        };
        Ok(Some(Query::Leaf(Leaf::Computed(Box::new(computed)))))
    }

    /// Reads a script that computes a number from the fields of a document.
    pub fn script(&self, json: &Json) -> Result<Number> {
        if let Json::Object(options) = json
            && options.get("lang") == Some(&json!("knn"))
        {
            return self.vector_score(options);
        }
        self.compiled(script(json)?)
    }

    fn compiled(&self, script: Script) -> Result<Number> {
        let compiled = script.compile().map_err(|e| failed(&e))?;
        let mut fields = vec![];
        let mut columns = vec![];
        for name in compiled.fields() {
            let found = self.index.field(&name);
            let (i, field) =
                found.ok_or_else(|| failed(&format!("No field found for [{name}] in mapping")))?;
            let (class, kind) = seen(field).ok_or_else(|| {
                failed(&format!(
                    "a script cannot read the field [{name}] of type [{}]",
                    field.type_name()
                ))
            })?;
            fields.push(i);
            columns.push(Column { name, class, kind });
        }
        Ok(Number::Compute(Compute::Script(script, columns), fields))
    }

    fn function_score(
        &self,
        options: &Object,
        min_score: Option<f64>,
        boost: f64,
        mut inner: impl FnMut(&Json) -> Result<Query>,
    ) -> Result<Computed> {
        let kind = "function_score";
        const SETTINGS: [&str; 8] = [
            "query",
            "functions",
            "score_mode",
            "boost_mode",
            "max_boost",
            "min_score",
            "boost",
            "_name",
        ];
        const FUNCTIONS: [&str; 7] = [
            "weight",
            "field_value_factor",
            "random_score",
            "script_score",
            "gauss",
            "exp",
            "linear",
        ];
        known(options, kind, &[&SETTINGS[..], &FUNCTIONS[..]].concat())?;
        let query = options
            .get("query")
            .map_or(Ok(Query::All(1.0)), &mut inner)?;
        let mut filters = vec![];
        let mut functions = vec![];
        let own = Json::Object(
            options
                .iter()
                .filter(|(key, _)| FUNCTIONS.contains(&key.as_str()))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        );
        let own_is_empty = own.as_object().is_some_and(|own| own.is_empty());
        let list = options.get("functions");
        if list.is_some() && !own_is_empty {
            return Err(Error::parsing(
                "failed to parse [function_score] query. already found [functions] array, now \
                 encountering a function outside of it",
            ));
        }
        let own = [own];
        let given = match list {
            Some(list) => many(list),
            None if own_is_empty => &[],
            None => &own,
        };
        for json in given {
            let options = object(json, "functions")?;
            known(
                options,
                "functions",
                &[&FUNCTIONS[..], &["filter"]].concat(),
            )?;
            let filter = options.get("filter").map(&mut inner).transpose()?;
            let filter = filter.map(|filter| {
                filters.push(filter);
                filters.len() - 1
            });
            let weight = options.get("weight").map(|x| number(x, "weight"));
            let mut kinds = options
                .iter()
                .filter(|(key, _)| !matches!(key.as_str(), "weight" | "filter"));
            let number = match (kinds.next(), kinds.next()) {
                (Some((name, body)), None) => self.function(name, body)?,
                (None, _) if weight.is_some() => Number::One,
                _ => {
                    return Err(Error::parsing(
                        "an entry in functions list is missing a function, or has several",
                    ));
                }
            };
            functions.push(Function {
                filter,
                number,
                weight: weight.transpose()?.unwrap_or(1.0),
            });
        }
        let spelled = |key: &str| options.get(key).map(|x| text(x, key)).transpose();
        let several = match spelled("score_mode")?.as_deref() {
            None | Some("multiply") => Several::Multiply,
            Some("sum") => Several::Sum,
            Some("avg") => Several::Avg,
            Some("first") => Several::First,
            Some("max") => Several::Max,
            Some("min") => Several::Min,
            Some(other) => {
                return Err(Error::illegal(format!("illegal score_mode [{other}]")));
            }
        };
        let with = match spelled("boost_mode")?.as_deref() {
            None | Some("multiply") => With::Multiply,
            Some("replace") => With::Replace,
            Some("sum") => With::Sum,
            Some("avg") => With::Avg,
            Some("max") => With::Max,
            Some("min") => With::Min,
            Some(other) => {
                return Err(Error::illegal(format!("illegal boost_mode [{other}]")));
            }
        };
        let max = options.get("max_boost").map(|x| number(x, "max_boost"));
        Ok(Computed {
            query,
            filters,
            functions,
            combine: Combine::Functions {
                several,
                with,
                max: max.transpose()?.unwrap_or(f64::MAX),
            },
            min_score,
            boost,
        })
    }

    fn function(&self, name: &str, body: &Json) -> Result<Number> {
        let options = object(body, name)?;
        let column = |name: &str| {
            let found = self.index.field(name);
            found.ok_or_else(|| {
                Error::parsing(format!("Unable to find a field mapper for field [{name}]"))
            })
        };
        match name {
            "field_value_factor" => {
                known(options, name, &["field", "factor", "modifier", "missing"])?;
                let field = options.get("field").map(|x| text(x, "field")).transpose()?;
                let field = field.ok_or_else(|| {
                    Error::parsing("[field_value_factor] required field 'field' missing")
                })?;
                let (i, field) = column(&field)?;
                if !matches!(
                    field.typ,
                    FieldType::Long(_)
                        | FieldType::Double { .. }
                        | FieldType::Date
                        | FieldType::Boolean
                ) {
                    return Err(Error::illegal(format!(
                        "[{}] is not a field of numbers",
                        field.name
                    )));
                }
                let modifier = options.get("modifier").map(|x| text(x, "modifier"));
                let modifier = match modifier.transpose()?.map(|x| x.to_lowercase()).as_deref() {
                    None | Some("none") => Modifier::None,
                    Some("log") => Modifier::Log,
                    Some("log1p") => Modifier::Log1p,
                    Some("log2p") => Modifier::Log2p,
                    Some("ln") => Modifier::Ln,
                    Some("ln1p") => Modifier::Ln1p,
                    Some("ln2p") => Modifier::Ln2p,
                    Some("square") => Modifier::Square,
                    Some("sqrt") => Modifier::Sqrt,
                    Some("reciprocal") => Modifier::Reciprocal,
                    Some(other) => {
                        return Err(Error::illegal(format!("No enum constant [{other}]")));
                    }
                };
                let factor = options.get("factor");
                let missing = options.get("missing").map(|x| number(x, "missing"));
                Ok(Number::Field {
                    field: i,
                    factor: factor.map_or(Ok(1.0), |x| number(x, "factor"))?,
                    modifier,
                    missing: missing.transpose()?,
                })
            }
            "random_score" => {
                known(options, name, &["seed", "field"])?;
                let seed = match options.get("seed") {
                    Some(Json::Number(seed)) if seed.is_i64() => seed.as_i64().expect("checked"),
                    Some(seed) => {
                        let bytes = text(seed, "seed")?.into_bytes();
                        let add = |hash: i64, byte| hash.wrapping_mul(31) + i64::from(byte);
                        bytes.into_iter().fold(0, add)
                    }
                    None => self.now,
                };
                // The negative of the least has no literal.
                Ok(Number::Random(seed.max(i64::MIN + 1)))
            }
            "script_score" => {
                known(options, name, &["script"])?;
                let script = options.get("script");
                self.script(
                    script.ok_or_else(|| Error::parsing("[script_score] requires [script]"))?,
                )
            }
            "gauss" | "exp" | "linear" => {
                let mut fields = options.iter().filter(|(key, _)| *key != "multi_value_mode");
                let (Some((name_of, body)), None) = (fields.next(), fields.next()) else {
                    return Err(Error::parsing(format!("[{name}] needs exactly one field")));
                };
                let mode = mode(options.get("multi_value_mode"), Mode::Min)?;
                let (i, field) = column(name_of)?;
                let options = object(body, name_of)?;
                known(options, name, &["origin", "scale", "offset", "decay"])?;
                let given = |key: &str| options.get(key);
                let scale = given("scale")
                    .ok_or_else(|| Error::parsing(format!("[{name}] requires [scale]")))?;
                let offset = given("offset");
                let origin = given("origin");
                let needed = || Error::parsing(format!("[{name}] requires [origin]"));
                let (origin, scale, offset) = match field.typ {
                    FieldType::Date => {
                        let origin = match origin {
                            None => self.now,
                            Some(origin) => {
                                dates::parse(&text(origin, "origin")?, self.now, false, 0)?
                            }
                        };
                        let span = |json: &Json| {
                            let span = text(json, "scale")?;
                            let zero = span.trim_start_matches('0').parse::<char>().is_ok();
                            let millis = dates::duration(&span).or(zero.then_some(0));
                            let bad = || Error::illegal(format!("failed to parse [{span}]"));
                            millis.map(value_of).ok_or_else(bad)
                        };
                        let offset = offset.map_or(Ok(0.0), span)?;
                        (Origin::Number(value_of(origin)), span(scale)?, offset)
                    }
                    FieldType::Point { cartesian: false } => {
                        let (lat, lon) = point(origin.ok_or_else(needed)?, "origin")?;
                        let offset = offset.map_or(Ok(0.0), |x| distance(x, 1.0))?;
                        (Origin::Point { lat, lon }, distance(scale, 1.0)?, offset)
                    }
                    FieldType::Long(_) | FieldType::Double { .. } => {
                        let origin = number(origin.ok_or_else(needed)?, "origin")?;
                        let offset = offset.map_or(Ok(0.0), |x| number(x, "offset"))?;
                        (Origin::Number(origin), number(scale, "scale")?, offset)
                    }
                    _ => {
                        return Err(Error::parsing(format!(
                            "field [{name_of}] is of type [{}], but only numeric types are \
                             supported.",
                            field.type_name()
                        )));
                    }
                };
                let decay = given("decay").map_or(Ok(0.5), |x| number(x, "decay"))?;
                let compute = Compute::Decay {
                    kind: match name {
                        "gauss" => DecayKind::Gauss,
                        "exp" => DecayKind::Exp,
                        _ => DecayKind::Linear,
                    },
                    origin,
                    scale,
                    offset,
                    decay,
                    mode,
                };
                compute.check().map_err(Error::illegal)?;
                Ok(Number::Compute(compute, vec![i]))
            }
            other => Err(Error::unsupported(format!("the function [{other}]"))),
        }
    }

    /// The documents with a feature in a field of type `rank_features`, and its number.
    fn feature(&self, field: &str, feature: &str) -> Result<(Query, Number)> {
        let (names, f) = self.index.field(field).expect("the caller found it");
        if f.typ != FieldType::RankFeatures(true) {
            return Err(Error::unsupported(
                "a field of type [rank_features] with a negative score impact",
            ));
        }
        let (values, _) = self
            .index
            .field(&format!("{field}#values"))
            .expect("comes with the names");
        let pattern = Pattern::Exact {
            text: feature.into(),
        };
        let query = Query::Leaf(Leaf::Words {
            field: names,
            words: vec![Word::new(0, pattern, 1.0)],
            minimum: 1,
            scored: false,
        });
        let name = Some(feature.into());
        let number = Number::Compute(Compute::Feature { name }, vec![names, values]);
        Ok((query, number))
    }

    /// Reads a `neural_sparse` query that comes with the weights of its tokens.
    pub fn sparse(&self, body: &Json) -> Result<Query> {
        let (name, options) = single(body, "neural_sparse")?;
        let options = object(options, "neural_sparse")?;
        if ["query_text", "model_id", "analyzer"]
            .iter()
            .any(|key| options.contains_key(*key))
        {
            return Err(Error::unsupported(
                "[neural_sparse] without [query_tokens], which needs a model,",
            ));
        }
        known(
            options,
            "neural_sparse",
            &["query_tokens", "boost", "_name", "max_token_score"],
        )?;
        let tokens = options
            .get("query_tokens")
            .ok_or_else(|| Error::illegal("Either query_text or query_tokens must be provided"))?;
        let Some((_, f)) = self.index.field(name) else {
            return Ok(Query::None);
        };
        if !matches!(f.typ, FieldType::RankFeatures(_)) {
            return Err(Error::illegal(
                "[neural_sparse] query only works on [rank_features] fields",
            ));
        }
        let mut found = vec![];
        let mut functions = vec![];
        for (token, weight) in object(tokens, "query_tokens")? {
            let weight = number(weight, token)?;
            let (query, number) = self.feature(name, token)?;
            found.push(query);
            functions.push(Function {
                filter: None,
                number,
                weight,
            });
        }
        if functions.is_empty() {
            return Ok(Query::None);
        }
        Ok(Query::Leaf(Leaf::Computed(Box::new(Computed {
            query: any(found),
            filters: vec![],
            functions,
            combine: Combine::Functions {
                several: Several::Sum,
                with: With::Replace,
                max: f64::MAX,
            },
            min_score: None,
            boost: boost(options)?,
        }))))
    }

    /// The score that `knn_score` gives each document.
    fn vector_score(&self, options: &Object) -> Result<Number> {
        if options.get("source") != Some(&json!("knn_score")) {
            return Err(failed(
                "Unknown script name for [knn], only [knn_score] exists",
            ));
        }
        let params = object(options.get("params").unwrap_or(&Json::Null), "params")?;
        known(params, "params", &["field", "query_value", "space_type"])?;
        let get = |key: &str| {
            let found = params.get(key);
            found.ok_or_else(|| failed(&format!("Missing parameter [{key}]")))
        };
        let name = text(get("field")?, "field")?;
        let space = match &*text(get("space_type")?, "space_type")? {
            "l2" => Space::L2,
            "cosinesimil" => Space::Cosine,
            "innerproduct" => Space::InnerProduct,
            "l1" => Space::L1,
            "linf" => Space::Linf,
            "hammingbit" | "hamming" => {
                return Err(Error::unsupported("[knn_score] of bits"));
            }
            other => return Err(failed(&format!("Invalid space type [{other}]"))),
        };
        let found = self.index.field(&name);
        let (i, f) = found.ok_or_else(|| failed(&format!("No field found for [{name}]")))?;
        let FieldType::Vector { dimension, .. } = f.typ else {
            return Err(failed(&format!(
                "[{name}] is no field of type [knn_vector]"
            )));
        };
        let query = many(get("query_value")?).iter();
        let query: Vec<_> = query
            .map(|x| number(x, "query_value"))
            .collect::<Result<_>>()?;
        if query.len() != dimension {
            return Err(failed(&format!(
                "query vector and field vector dimensions mismatch. query vector: {}, stored \
                 vector: {dimension}",
                query.len()
            )));
        }
        let compute = Compute::VectorScore { query, space };
        Ok(Number::Compute(compute, vec![i]))
    }

    fn rank_feature(&self, name: &str, options: &Object, boost: f64) -> Result<Query> {
        // A name below a field of several features is one of those.
        let below = || {
            let (field, feature) = name.rsplit_once('.')?;
            let (_, f) = self.index.field(field)?;
            matches!(f.typ, FieldType::RankFeatures(_)).then(|| (field, feature))
        };
        let (query, value, positive) = match (self.index.field(name), below()) {
            (Some((field, f)), _) => {
                let FieldType::RankFeature(positive) = f.typ else {
                    return Err(Error::illegal(format!(
                        "[rank_feature] query only works on [rank_feature] fields and features of \
                         [rank_features] fields, not [{}]",
                        f.type_name()
                    )));
                };
                let number = match positive {
                    true => Number::Compute(Compute::Feature { name: None }, vec![field]),
                    false => Number::Field {
                        field,
                        factor: 1.0,
                        modifier: Modifier::Reciprocal,
                        missing: None,
                    },
                };
                (self.exists(name, 1.0)?, number, positive)
            }
            (None, Some((field, feature))) => {
                let (query, number) = self.feature(field, feature)?;
                (query, number, true)
            }
            (None, None) => return Ok(Query::None),
        };
        let inner = |key: &str| options.get(key).map(|json| object(json, key)).transpose();
        let of = |options: &Object, key: &str| {
            let x = options.get(key);
            number(
                x.ok_or_else(|| Error::parsing(format!("[{key}] is required")))?,
                key,
            )
        };
        let combine = if let Some(log) = inner("log")? {
            if !positive {
                return Err(Error::illegal(
                    "Cannot use the [log] function with a field that has a negative score impact \
                     as it would trigger negative scores",
                ));
            }
            Combine::Log(of(log, "scaling_factor")?)
        } else if let Some(sigmoid) = inner("sigmoid")? {
            Combine::Sigmoid(of(sigmoid, "pivot")?, of(sigmoid, "exponent")?)
        } else if options.contains_key("linear") {
            Combine::Linear
        } else {
            let saturation = inner("saturation")?;
            let pivot = saturation.and_then(|options| options.get("pivot"));
            // OpenSearch then takes one from the values of the whole index.
            let pivot = pivot.ok_or_else(|| {
                Error::unsupported("[rank_feature] with [saturation] but without [pivot]")
            })?;
            Combine::Saturation(number(pivot, "pivot")?)
        };
        let function = Function {
            filter: None,
            number: value,
            weight: 1.0,
        };
        Ok(Query::Leaf(Leaf::Computed(Box::new(Computed {
            query,
            filters: vec![],
            functions: vec![function],
            combine,
            min_score: None,
            boost,
        }))))
    }

    /// Reads a query for documents that are somewhere, which all score the same.
    fn geometry(&self, kind: &str, options: &Object, boost: f64) -> Result<Query> {
        const SETTINGS: [&str; 9] = [
            "boost",
            "distance",
            "distance_type",
            "unit",
            "type",
            "validation_method",
            "ignore_unmapped",
            "ignore_malformed",
            "_name",
        ];
        let mut fields = options
            .iter()
            .filter(|(key, _)| !SETTINGS.contains(&key.as_str()));
        let (Some((name, body)), None) = (fields.next(), fields.next()) else {
            return Err(Error::parsing(format!("[{kind}] needs exactly one field")));
        };
        let ignore = options.get("ignore_unmapped");
        let ignore = ignore.map_or(Ok(false), |x| flag(x, "ignore_unmapped"))?;
        let Some((i, field)) = self.index.field(name) else {
            if ignore {
                return Ok(Query::None);
            }
            return Err(Error::new(
                axum::http::StatusCode::BAD_REQUEST,
                "query_shard_exception",
                format!("failed to find geo field [{name}]"),
            ));
        };
        let (is_point, cartesian) = match field.typ {
            FieldType::Point { cartesian } => (true, cartesian),
            FieldType::Shape { cartesian } => (false, cartesian),
            _ => {
                return Err(Error::illegal(format!(
                    "field [{name}] is not a geo_point or geo_shape field"
                )));
            }
        };
        let unit = options
            .get("unit")
            .map(|unit| meters_in(&text(unit, "unit")?));
        let unit = unit.transpose()?.unwrap_or(1.0);
        let inside = |shape: Shape| match is_point {
            true => Compute::PointIn { shape, cartesian },
            false => Compute::ShapeRelation {
                shape,
                relation: compute::Relation::Intersects,
                cartesian,
            },
        };
        let mut between = (1.0, 1.0);
        let compute = match kind {
            "geo_distance" => {
                let radius = options.get("distance");
                let radius = radius.ok_or_else(|| {
                    Error::parsing("geo_distance requires 'distance' to be specified")
                })?;
                let (lat, lon) = point(body, name)?;
                let radius = distance(radius, unit)?;
                if is_point {
                    let plane = options
                        .get("distance_type")
                        .map(|x| text(x, "distance_type"));
                    between = (0.0, radius);
                    Compute::GeoDistance {
                        lat,
                        lon,
                        plane: plane.transpose()?.as_deref() == Some("plane"),
                        mode: Mode::Min,
                    }
                } else {
                    inside(Shape::Circle {
                        x: lon,
                        y: lat,
                        radius,
                    })
                }
            }
            "geo_bounding_box" => {
                let corners = object(body, name)?;
                let corner = |key: &str| corners.get(key).map(|x| point(x, key)).transpose();
                let side = |key: &str, other: Option<f64>| match (corners.get(key), other) {
                    (Some(x), _) => number(x, key),
                    (None, Some(x)) => Ok(x),
                    (None, None) => Err(Error::parsing(format!(
                        "failed to parse bounding box: no [{key}]"
                    ))),
                };
                let (left_top, right_top) = (corner("top_left")?, corner("top_right")?);
                let (left_low, right_low) = (corner("bottom_left")?, corner("bottom_right")?);
                let (top, low) = (left_top.or(right_top), left_low.or(right_low));
                let (left, right) = (left_top.or(left_low), right_top.or(right_low));
                inside(Shape::Box {
                    top: side("top", top.map(|p| p.0))?,
                    left: side("left", left.map(|p| p.1))?,
                    bottom: side("bottom", low.map(|p| p.0))?,
                    right: side("right", right.map(|p| p.1))?,
                })
            }
            "geo_polygon" => {
                let points = object(body, name)?.get("points").map_or(&[][..], many);
                let ring = points
                    .iter()
                    .map(|x| point(x, name).map(|(lat, lon)| (lon, lat)));
                let mut ring = ring.collect::<Result<Vec<_>>>()?;
                if ring.first() != ring.last() {
                    ring.push(ring[0]);
                }
                if ring.len() < 4 {
                    return Err(Error::illegal(
                        "too few points defined for geo_polygon query",
                    ));
                }
                inside(Shape::Polygon(vec![ring]))
            }
            _ => {
                let options = object(body, name)?;
                known(options, kind, &["shape", "relation"])?;
                let shape = options
                    .get("shape")
                    .ok_or_else(|| Error::unsupported(format!("[{kind}] without [shape]")))?;
                let shape = Shape::parse(shape).map_err(Error::parsing)?;
                let relation = options.get("relation").map(|x| text(x, "relation"));
                let relation = match relation.transpose()?.map(|x| x.to_lowercase()).as_deref() {
                    None | Some("intersects") => compute::Relation::Intersects,
                    Some("disjoint") => compute::Relation::Disjoint,
                    Some("within") => compute::Relation::Within,
                    Some("contains") => compute::Relation::Contains,
                    Some(other) => {
                        return Err(Error::illegal(format!("unknown relation [{other}]")));
                    }
                };
                if is_point {
                    if relation == compute::Relation::Contains {
                        return Err(Error::unsupported("[contains] for a field of points"));
                    }
                    if relation == compute::Relation::Disjoint {
                        between = (0.0, 0.0);
                    }
                    inside(shape)
                } else {
                    Compute::ShapeRelation {
                        shape,
                        relation,
                        cartesian,
                    }
                }
            }
        };
        compute.check().map_err(Error::illegal)?;
        // OpenSearch has no score for these unless the request has a boost.
        let boost = match kind {
            "geo_shape" | "xy_shape" if boost == 1.0 => 0.0,
            _ => boost,
        };
        Ok(Query::Leaf(Leaf::Computed(Box::new(Computed {
            query: self.exists(name, 1.0)?,
            filters: vec![],
            functions: vec![Function {
                filter: None,
                number: Number::Compute(compute, vec![i]),
                weight: 1.0,
            }],
            combine: Combine::Between(between.0, between.1),
            min_score: None,
            boost,
        }))))
    }
}

/// The closest float.
#[allow(clippy::as_conversions)]
fn value_of(x: i64) -> f64 {
    x as f64
}
