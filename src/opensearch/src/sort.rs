// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The order of hits.
//!
//! Each sort gives a document a pair: a flag, which is 0 unless the document has no value, and a
//! value. Values are turned around for a descending sort, so that the least pair always comes first.

use mz_search_functions::compute::{Compute, Mode as Distances};
use serde_json::{Value as Json, json};

use crate::aggs;
use crate::compile::Builder;
use crate::error::{Error, Result};
use crate::functions::{self, Number};
use crate::mapping::{Field, FieldType, Index, KeywordKind, address};
use crate::query::{Context, Object, Query, known, many, number, object, single, text};
use crate::value::{self, Value};

#[derive(Clone, Debug, PartialEq)]
pub struct Sort {
    pub by: By,
    pub descending: bool,
    missing_first: bool,
    /// What to take documents without a value for.
    missing: Option<Json>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum By {
    Score,
    Document,
    Id,
    Field {
        field: usize,
        mode: Mode,
        /// Whether to compare as another type.
        cast: Option<Shape>,
        /// Takes the values from nested documents, possibly only from some.
        nested: Option<(usize, Option<Query>)>,
    },
    /// A script, or a distance in this many meters.
    Number(Number, f64),
    /// A field that is not there, with what the request wants to see in its place.
    Unmapped(Absent),
}

/// Which of several values, or what of them, counts.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Mode {
    Min,
    Max,
    Sum,
    Avg,
    Median,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Shape {
    Int,
    Float,
    Bytes,
}

impl Shape {
    fn of(field: &Field) -> Self {
        match field.shape() {
            "List(int)" => Shape::Int,
            "List(float)" => Shape::Float,
            _ => Shape::Bytes,
        }
    }

    fn zero(self) -> &'static str {
        match self {
            Shape::Int => "0",
            Shape::Float => "0.0",
            Shape::Bytes => "[] : List(int)",
        }
    }
}

/// How a hit shows that it has no value to sort by.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Absent {
    Null,
    Int,
    Long,
    Float,
}

impl Absent {
    fn of(typ: &str) -> Self {
        match typ {
            "integer" | "short" | "byte" | "boolean" => Absent::Int,
            "long" | "date" => Absent::Long,
            "double" | "float" | "half_float" | "scaled_float" => Absent::Float,
            _ => Absent::Null,
        }
    }

    fn json(self, greatest: bool) -> Json {
        match (self, greatest) {
            (Absent::Null, _) => Json::Null,
            (Absent::Int, true) => json!(i32::MAX),
            (Absent::Int, false) => json!(i32::MIN),
            (Absent::Long, true) => json!(i64::MAX),
            (Absent::Long, false) => json!(i64::MIN),
            (Absent::Float, true) => json!("Infinity"),
            (Absent::Float, false) => json!("-Infinity"),
        }
    }
}

impl Sort {
    pub fn score() -> Self {
        Sort {
            by: By::Score,
            descending: true,
            missing_first: false,
            missing: None,
        }
    }

    pub fn parse(context: &Context, json: &Json) -> Result<Self> {
        let (name, options) = match json {
            Json::String(text) => match text.split_once(':') {
                Some((name, order)) => (name.to_string(), json!({ "order": order })),
                None => (text.clone(), json!({})),
            },
            json => {
                let (name, options) = single(json, "sort")?;
                let options = match options {
                    Json::String(order) => json!({ "order": order }),
                    options => options.clone(),
                };
                (name.into(), options)
            }
        };
        let options = object(&options, "sort")?;
        let mut missing = options.get("missing").cloned();
        let order = options.get("order").map(|x| text(x, "order")).transpose()?;
        let descending = match order.map(|order| order.to_lowercase()).as_deref() {
            None => name == "_score",
            Some("asc") => false,
            Some("desc") => true,
            Some(other) => {
                return Err(Error::illegal(format!(
                    "No enum constant for sort order [{other}]"
                )));
            }
        };
        let by = match name.as_str() {
            "_score" | "_doc" | "_shard_doc" | "_id" => {
                known(options, "sort", &["order", "unmapped_type"])?;
                match name.as_str() {
                    "_score" => By::Score,
                    "_id" => By::Id,
                    _ => By::Document,
                }
            }
            "_script" => {
                known(
                    options,
                    "_script",
                    &["order", "script", "type", "mode", "nested"],
                )?;
                if options.contains_key("nested") {
                    return Err(Error::unsupported("[nested] of a [_script] sort"));
                }
                let script = options.get("script");
                let script = script.ok_or_else(|| Error::illegal("[_script] needs a [script]"))?;
                let typ = options
                    .get("type")
                    .map(|typ| text(typ, "type"))
                    .transpose()?;
                match typ.as_deref() {
                    Some("number") => By::Number(context.script(script)?, 1.0),
                    Some("string") => {
                        return Err(Error::unsupported("a [_script] sort of type [string]"));
                    }
                    _ => return Err(Error::illegal("[_script] needs a [type]")),
                }
            }
            "_geo_distance" | "_geoDistance" => {
                missing = None;
                distance(context, options, descending)?
            }
            name => {
                let keys = [
                    "order",
                    "missing",
                    "mode",
                    "unmapped_type",
                    "numeric_type",
                    "nested",
                ];
                known(options, "sort", &keys)?;
                field(context, name, options, descending)?
            }
        };
        Ok(Sort {
            by,
            descending,
            missing_first: missing == Some(json!("_first")),
            missing: missing.filter(|x| *x != json!("_first") && *x != json!("_last")),
        })
    }

    fn shape(&self, index: &Index) -> Shape {
        match &self.by {
            By::Field { field, cast, .. } => {
                cast.unwrap_or_else(|| Shape::of(&index.fields[*field]))
            }
            By::Score | By::Number(..) => Shape::Float,
            By::Id => Shape::Bytes,
            By::Document | By::Unmapped(_) => Shape::Int,
        }
    }

    /// The shape of what this compares, as programs spell it.
    pub fn key_shape(&self, index: &Index) -> String {
        let shape = match self.shape(index) {
            Shape::Int => "int",
            Shape::Float => "float",
            Shape::Bytes => "List(int)",
        };
        format!("(int, {shape})")
    }

    /// Whether this compares text and not numbers, if the index has the field.
    pub fn is_text(&self, index: &Index) -> Option<bool> {
        match self.by {
            By::Unmapped(_) => None,
            _ => Some(self.shape(index) == Shape::Bytes),
        }
    }

    /// The value of a document for a sort that only needs its score and number.
    pub fn key(&self, score: &str, doc: &str) -> String {
        let x = match self.by {
            By::Score => score,
            By::Document => doc,
            _ => "0",
        };
        match self.descending {
            true => format!("(0, {x} neg)"),
            false => format!("(0, {x})"),
        }
    }

    /// Adds the value of this sort to the rows `(document, (score, group, values))`, outside of
    /// those that are there.
    pub fn add(&self, builder: &mut Builder, rows: &str) -> Result<String> {
        let added = match &self.by {
            By::Field { field, nested, .. } => {
                let typed = &builder.index.fields[*field];
                let key = self.field_key(typed);
                let column = builder.column(*field);
                match nested {
                    None => format!(
                        "{rows} | join({column}, (d, ((s, g, ks), vs)) -> (d, (s, g, (ks, {key}))))"
                    ),
                    Some((scope, filter)) => {
                        let shape = typed.shape();
                        let values = match filter {
                            None => column,
                            Some(filter) => {
                                let found = builder.found(filter, *scope)?;
                                format!("{found} | join({column}, (n, (_, vs)) -> (n, vs))")
                            }
                        };
                        let values = builder.around(values, *scope);
                        // Documents without any nested ones have no values either.
                        let values = builder.define(format!(
                            "({rows} | map((d, _) -> (d, [] : {shape}))) + ({values}) \
                             | reduce((_, vals) -> \
                             (vals map ((vs, n) -> (vs, (0, n) range) cap_list map ((vs, _) -> vs)) \
                             flatten flatten, 1) enlist)"
                        ));
                        format!(
                            "{rows} | join({values}, (d, ((s, g, ks), vs)) -> \
                             (d, (s, g, (ks, {key}))))"
                        )
                    }
                }
            }
            By::Number(number, unit) => {
                let numbered = builder.number(rows, number);
                let turned = if self.descending { " neg" } else { "" };
                let unit = value::float(*unit);
                // A script that fails has no number to sort by.
                builder.fails(format!(
                    "{numbered} | filter((_, (_, _, (_, x))) -> (x, x) call fne)"
                ));
                format!(
                    "{numbered} | map((d, (s, g, (ks, x))) -> \
                     (d, (s, g, (ks, (0, (x, {unit}) div{turned})))))"
                )
            }
            By::Id => {
                let docs = builder.docs();
                let key = self.bytes("id");
                format!(
                    "{rows} | join({docs}, (d, ((s, g, ks), (id, _))) -> \
                     (d, (s, g, (ks, (0, {key})))))"
                )
            }
            _ => {
                let key = self.key("s", "d");
                format!("{rows} | map((d, (s, g, ks)) -> (d, (s, g, (ks, {key}))))")
            }
        };
        Ok(builder.define(added))
    }

    /// The bytes of a text such that they sort as this says.
    fn bytes(&self, x: &str) -> String {
        match self.descending {
            true => format!("({x} map (c -> (255, c) sub), [256]) append"),
            false => x.into(),
        }
    }

    /// The value of a document whose field has the values `vs`, after whether it has none.
    fn field_key(&self, field: &Field) -> String {
        let By::Field { mode, cast, .. } = &self.by else {
            unreachable!("only for these");
        };
        let absent = if self.missing_first { -1 } else { 1 };
        let own = Shape::of(field);
        let shape = cast.unwrap_or(own);
        let xs = match (own, shape) {
            (Shape::Int, Shape::Float) => "vs map (v -> v to_float)",
            (Shape::Float, Shape::Int) => "vs map (v -> v call fint)",
            _ => "vs",
        };
        let round = |x: String| match shape {
            Shape::Int => format!("({x}, 0.5) add call ffloor call fint"),
            _ => x,
        };
        let floats = match shape {
            Shape::Int => format!("{xs} map (v -> v to_float)"),
            _ => xs.to_string(),
        };
        let value = match (shape, mode) {
            // The greatest is the least once all bytes are turned around.
            (Shape::Bytes, Mode::Max) if self.descending => {
                "vs map (v -> (v map (c -> (255, c) sub), [256]) append) sort_limit 1 head".into()
            }
            (Shape::Bytes, Mode::Max) => {
                "vs map (v -> ((v map (c -> (255, c) sub), [256]) append, v)) sort_limit 1 head .1"
                    .into()
            }
            (Shape::Bytes, _) => self.bytes("vs sort_limit 1 head"),
            (_, mode) => {
                let value = match mode {
                    Mode::Min => format!("{xs} fold_min"),
                    Mode::Max => format!("{xs} fold_max"),
                    Mode::Sum => format!("{xs} fold_add"),
                    Mode::Avg => {
                        round(format!("({floats} fold_add, (vs len, 1) max to_float) div"))
                    }
                    Mode::Median => {
                        let middle = "(((((n, 1) sub, 2) div, xs) get, \
                                      ((n, 2) div, xs) get) add, 2.0) div";
                        let middle = round(middle.into());
                        format!("let xs = {floats} sort in let n = xs len in {middle}")
                    }
                };
                match self.descending {
                    true => format!("{value} neg"),
                    false => value,
                }
            }
        };
        let missing = match &self.missing {
            Some(json) => match self.literal(field, shape, json) {
                Ok(literal) => format!("(0, {literal})"),
                Err(_) => format!("({absent}, {})", shape.zero()),
            },
            None => format!("({absent}, {})", shape.zero()),
        };
        format!("(vs len, (0, {value}), {missing}) select")
    }

    /// A value of a field, turned around if the sort is.
    fn literal(&self, field: &Field, shape: Shape, json: &Json) -> Result<String> {
        if shape == Shape::Bytes {
            return Ok(self.literal_bytes(&text(json, &field.name)?));
        }
        let literal = match (Shape::of(field), shape) {
            (Shape::Int, Shape::Float) => value::float(number(json, &field.name)?),
            (Shape::Float, Shape::Int) => aggs::integer(number(json, &field.name)?).to_string(),
            // A response has 0 and 1 for these.
            _ if field.typ == FieldType::Boolean && json.is_i64() => json.to_string(),
            _ if field.typ == FieldType::Date && json.is_i64() => json.to_string(),
            _ => aggs::literal(field, json)?,
        };
        Ok(match (self.descending, literal.strip_prefix('-')) {
            (false, _) => literal,
            (true, Some(positive)) => positive.into(),
            (true, None) => format!("-{literal}"),
        })
    }

    fn literal_bytes(&self, text: &str) -> String {
        match self.descending {
            true => value::list(value::bytes(text).map(|b| 255 - b).chain([256])),
            false => value::list(value::bytes(text)),
        }
    }

    /// The value of a `search_after` as this sort's part of the key.
    pub fn after(&self, index: &Index, json: &Json) -> Result<String> {
        let absent = if self.missing_first { -1 } else { 1 };
        match &self.by {
            By::Unmapped(_) => Ok("(0, 0)".into()),
            By::Score | By::Number(..) => {
                let infinite = match json.as_str() {
                    Some("Infinity") => Some(!self.descending),
                    Some("-Infinity") => Some(self.descending),
                    _ => None,
                };
                Ok(match infinite {
                    // There are no literals for these.
                    Some(true) => "(0, 1000.0 call fexp)".into(),
                    Some(false) => "(0, 1000.0 call fexp neg)".into(),
                    None => {
                        let x = number(json, "search_after")?;
                        format!(
                            "(0, {})",
                            value::float(if self.descending { -x } else { x })
                        )
                    }
                })
            }
            By::Document => {
                let doc = json.as_i64();
                let doc = doc.ok_or_else(|| Error::parsing("[search_after] needs a number"))?;
                Ok(format!("(0, {})", if self.descending { -doc } else { doc }))
            }
            By::Id => Ok(format!(
                "(0, {})",
                self.literal_bytes(&text(json, "search_after")?)
            )),
            By::Field { field, .. } => {
                let field = &index.fields[*field];
                let shape = self.shape(index);
                let shown = self.absent(field);
                let is_absent = json.is_null()
                    || [true, false]
                        .iter()
                        .any(|greatest| *json == shown.json(*greatest));
                Ok(match is_absent {
                    true => format!("({absent}, {})", shape.zero()),
                    false => format!("(0, {})", self.literal(field, shape, json)?),
                })
            }
        }
    }

    fn absent(&self, field: &Field) -> Absent {
        match self.by {
            By::Field {
                cast: Some(Shape::Int),
                ..
            } => Absent::Long,
            By::Field {
                cast: Some(Shape::Float),
                ..
            } => Absent::Float,
            _ => Absent::of(field.type_name()),
        }
    }

    /// The value as a hit has it.
    pub fn shown(&self, index: &Index, key: &Value, score: f64) -> Result<Json> {
        let [flag, key] = key.fields()?;
        let present = flag.int()? == 0;
        let last = self.missing_first == self.descending;
        let real = |x: f64| match x.is_finite() {
            true => json!(x),
            false => json!(if x > 0.0 { "Infinity" } else { "-Infinity" }),
        };
        let field = match &self.by {
            By::Field { field, cast, .. } => Some((&index.fields[*field], cast)),
            _ => None,
        };
        Ok(match (&self.by, key) {
            (By::Unmapped(absent), _) => absent.json(last),
            // A `search_after` with less precision would repeat or skip hits.
            (By::Score, _) => json!(score),
            (By::Field { .. }, _) if !present => {
                let (field, _) = field.expect("it is one");
                self.absent(field).json(last)
            }
            (_, Value::Int(x)) => {
                let x = if self.descending {
                    x.wrapping_neg()
                } else {
                    *x
                };
                match field {
                    Some((field, None)) if field.typ == FieldType::Unsigned => {
                        json!(x.cast_unsigned() ^ (1 << 63))
                    }
                    _ => json!(x),
                }
            }
            (_, Value::Float(x)) => real(if self.descending { -x } else { *x }),
            (_, list) => {
                let text = match self.descending {
                    true => value::turned(list)?,
                    false => list.text()?.into(),
                };
                match field {
                    Some((
                        Field {
                            typ: FieldType::Keyword(keyword),
                            ..
                        },
                        _,
                    )) if keyword.kind == KeywordKind::Ip => {
                        json!(address(&text))
                    }
                    _ => json!(text),
                }
            }
        })
    }
}

fn mode(options: &Object, descending: bool) -> Result<Mode> {
    let given = options.get("mode").map(|mode| text(mode, "mode"));
    Ok(
        match given
            .transpose()?
            .map(|mode| mode.to_lowercase())
            .as_deref()
        {
            None if descending => Mode::Max,
            None | Some("min") => Mode::Min,
            Some("max") => Mode::Max,
            Some("sum") => Mode::Sum,
            Some("avg") => Mode::Avg,
            Some("median") => Mode::Median,
            Some(other) => return Err(Error::illegal(format!("Unknown SortMode [{other}]"))),
        },
    )
}

fn field(context: &Context, name: &str, options: &Object, descending: bool) -> Result<By> {
    let nested = options.get("nested").filter(|json| !json.is_null());
    let nested = nested.map(|json| inside(context, json)).transpose()?;
    let (i, field) = match context.index.field(name) {
        Some(found) => found,
        None if options.contains_key("unmapped_type") => {
            let typ = text(&options["unmapped_type"], "unmapped_type")?;
            return Ok(By::Unmapped(Absent::of(&typ)));
        }
        None => {
            return Err(Error::new(
                axum::http::StatusCode::BAD_REQUEST,
                "query_shard_exception",
                format!("No mapping found for [{name}] in order to sort on"),
            ));
        }
    };
    if matches!(field.typ, FieldType::Text(_)) && !field.has_doc_values() {
        return Err(Error::illegal(format!(
            "Text fields are not optimised for operations that require per-document field data \
             like aggregations and sorting, so these operations are disabled by default. Please \
             use a keyword field instead of [{name}]."
        )));
    }
    if !field.has_doc_values() || matches!(field.typ, FieldType::Point { .. }) {
        return Err(Error::illegal(format!(
            "can't sort on [{}] field [{name}] without using specific sorting feature, like \
             geo_distance",
            field.type_name()
        )));
    }
    let around = nested.as_ref().map_or(context.scope, |(scope, _)| *scope);
    if field.scope != around {
        // The documents themselves have no values in it.
        return Ok(By::Unmapped(Absent::of(field.type_name())));
    }
    let mode = mode(options, descending)?;
    let shape = Shape::of(field);
    if shape == Shape::Bytes && !matches!(mode, Mode::Min | Mode::Max) {
        return Err(Error::illegal(
            "we only support AVG, MEDIAN and SUM on number based fields",
        ));
    }
    let cast = options.get("numeric_type").map(|typ| {
        let cast = match text(typ, "numeric_type")?.as_str() {
            "long" | "date" => Shape::Int,
            "double" => Shape::Float,
            other => return Err(Error::unsupported(format!("the [numeric_type] [{other}]"))),
        };
        match shape {
            Shape::Bytes => Err(Error::illegal(format!(
                "[numeric_type] option cannot be set on a non-numeric field, got {}",
                field.type_name()
            ))),
            _ => Ok(cast),
        }
    });
    Ok(By::Field {
        field: i,
        mode,
        cast: cast.transpose()?.filter(|cast| *cast != shape),
        nested,
    })
}

/// Reads which nested documents to take values from.
fn inside(context: &Context, json: &Json) -> Result<(usize, Option<Query>)> {
    let options = object(json, "nested")?;
    known(
        options,
        "nested",
        &["path", "filter", "nested", "max_children"],
    )?;
    if options.contains_key("max_children") {
        return Err(Error::unsupported("[max_children] of a [nested] sort"));
    }
    let path = options.get("path").map(|path| text(path, "path"));
    let path = path.unwrap_or_else(|| Err(Error::illegal("[nested] needs a [path]")))?;
    let scope = context.index.scope(&path).ok_or_else(|| {
        Error::illegal(format!(
            "[nested] failed to find nested object under path [{path}]"
        ))
    })?;
    let within = Context { scope, ..*context };
    let filter = options.get("filter").map(|json| within.query(json));
    let filter = filter.transpose()?;
    match options.get("nested") {
        None => Ok((scope, filter)),
        Some(_) if filter.is_some() => Err(Error::unsupported(
            "a [filter] around another [nested] of a sort",
        )),
        Some(json) => inside(&within, json),
    }
}

fn distance(context: &Context, options: &Object, descending: bool) -> Result<By> {
    let what = "_geo_distance";
    let keys = [
        "order",
        "unit",
        "mode",
        "distance_type",
        "ignore_unmapped",
        "nested",
    ];
    if options.contains_key("nested") {
        return Err(Error::unsupported("[nested] of a [_geo_distance] sort"));
    }
    let mut fields = options
        .iter()
        .filter(|(name, _)| !keys.contains(&name.as_str()));
    let (Some((name, point)), None) = (fields.next(), fields.next()) else {
        return Err(Error::parsing("[_geo_distance] needs exactly one field"));
    };
    // A single point can be a pair of numbers.
    let point = match many(point) {
        [only] => only,
        [Json::Number(_), Json::Number(_)] => point,
        _ => {
            return Err(Error::unsupported(
                "a [_geo_distance] sort with more than one point",
            ));
        }
    };
    let (lat, lon) = functions::point(point, name)?;
    let found = context.index.field(name);
    let field = match found.filter(|(_, field)| field.scope == context.scope) {
        Some((i, field)) if field.typ == (FieldType::Point { cartesian: false }) => i,
        _ => {
            return Err(Error::illegal(format!(
                "failed to find mapper for [{name}] for geo distance based sort"
            )));
        }
    };
    let unit = options.get("unit").map(|unit| text(unit, "unit"));
    let unit = unit.transpose()?;
    let kind = options
        .get("distance_type")
        .map(|x| text(x, "distance_type"));
    let plane = match kind.transpose()?.as_deref() {
        None | Some("arc") => false,
        Some("plane") => true,
        Some(other) => {
            return Err(Error::illegal(format!(
                "No geo distance for [{other}] in [{what}]"
            )));
        }
    };
    let mode = match mode(options, descending)? {
        Mode::Min => Distances::Min,
        Mode::Max => Distances::Max,
        Mode::Avg => Distances::Avg,
        Mode::Sum | Mode::Median => {
            return Err(Error::illegal(
                "sort_mode [sum] and [median] are not supported for sorting by geo distance",
            ));
        }
    };
    let compute = Compute::GeoDistance {
        lat,
        lon,
        plane,
        mode,
    };
    let unit = unit.map_or(Ok(1.0), |unit| functions::meters_in(&unit))?;
    Ok(By::Number(Number::Compute(compute, vec![field]), unit))
}
