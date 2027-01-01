// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Metric aggregations that need more than a few sums.

use mz_search_functions::digest::Digest;
use serde_json::{Map, Value as Json, json};

use crate::aggs::values::{Show, VALUES, Values, double, is_number, java_double};
use crate::compile::{Builder, code};
use crate::date_format::Zone;
use crate::error::{Error, Result};
use crate::mapping::{Field, FieldType};
use crate::pipeline::{self, Powers};
use crate::query::{Context, Object, flag, known, many, number, object, text};
use crate::value::{self, Value};

/// The options that say how to approximate, which this does not.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Method {
    Digest,
    Hdr,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Statistic {
    Percentiles {
        /// Nothing if no document has any, as everywhere here.
        values: Option<Values>,
        percents: Vec<f64>,
        keyed: bool,
        method: Method,
        show: Show,
    },
    Ranks {
        values: Option<Values>,
        at: Vec<f64>,
        keyed: bool,
        method: Method,
        show: Show,
    },
    MedianDeviation {
        values: Option<Values>,
        show: Show,
    },
    WeightedAvg {
        /// The values and their weights.
        inputs: Option<Box<[Values; 2]>>,
        show: Show,
    },
    GeoBounds(Option<Values>),
    GeoCentroid(Option<Values>),
    Matrix {
        names: Vec<String>,
        fields: Vec<Values>,
        mode: &'static str,
    },
}

const DEFAULT_PERCENTS: [f64; 7] = [1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0];

impl Statistic {
    /// Reads one of these aggregations, or nothing if it is another one.
    pub fn parse(context: &Context, kind: &str, options: &Object) -> Result<Option<Self>> {
        let numeric =
            |options: &Object| Values::parse(context, kind, options, double(), &is_number);
        let shown = |values: &Option<Values>| {
            let typ = values
                .as_ref()
                .map_or_else(double, |values| values.typ.clone());
            Show::parse(options, &typ, Zone::default())
        };
        let point = FieldType::Point { cartesian: false };
        let spatial = || {
            let accepts = |field: &Field| field.typ == point;
            let values = Values::parse(context, kind, options, point.clone(), &accepts)?;
            Ok::<_, Error>(values.map(Values::stored))
        };
        let numbers = |key: &str| {
            let list = options.get(key).map(|list| many(list).iter());
            let list = list.map(|list| list.map(|x| number(x, key)).collect::<Result<Vec<_>>>());
            list.transpose()
        };
        let keyed = || options.get("keyed").map_or(Ok(true), |x| flag(x, "keyed"));
        let method = || {
            for (key, option) in [
                ("tdigest", "compression"),
                ("hdr", "number_of_significant_value_digits"),
            ] {
                if let Some(json) = options.get(key) {
                    known(object(json, key)?, key, &[option])?;
                }
            }
            Ok::<_, Error>(match (options.get("hdr"), options.get("tdigest")) {
                (Some(_), Some(_)) => {
                    return Err(Error::illegal(
                        "Only one percentiles method can be declared.",
                    ));
                }
                (Some(_), None) => Method::Hdr,
                _ => Method::Digest,
            })
        };
        let keys = |own: &[&str]| {
            let own = [&VALUES[..], &["format"], own].concat();
            known(options, kind, &own)
        };
        let found = match kind {
            "percentiles" => {
                keys(&["percents", "keyed", "tdigest", "hdr"])?;
                let mut percents = numbers("percents")?.unwrap_or_else(|| DEFAULT_PERCENTS.into());
                if percents.is_empty() || percents.iter().any(|p| !(0.0..=100.0).contains(p)) {
                    return Err(Error::illegal("percent must be in [0,100]"));
                }
                percents.sort_by(f64::total_cmp);
                let values = numeric(options)?;
                Statistic::Percentiles {
                    show: shown(&values)?,
                    values,
                    percents,
                    keyed: keyed()?,
                    method: method()?,
                }
            }
            "percentile_ranks" => {
                keys(&["values", "keyed", "tdigest", "hdr"])?;
                let at = numbers("values")?.filter(|at| !at.is_empty());
                let at = at.ok_or_else(|| Error::illegal("[values] must not be an empty array"));
                let mut at = at?;
                at.sort_by(f64::total_cmp);
                let values = numeric(options)?;
                Statistic::Ranks {
                    show: shown(&values)?,
                    values,
                    at,
                    keyed: keyed()?,
                    method: method()?,
                }
            }
            "median_absolute_deviation" => {
                keys(&["compression"])?;
                let accepts = |field: &Field| {
                    is_number(field) && !matches!(field.typ, FieldType::Date | FieldType::Boolean)
                };
                let values = Values::parse(context, kind, options, double(), &accepts)?;
                Statistic::MedianDeviation {
                    show: shown(&values)?,
                    values,
                }
            }
            "weighted_avg" => {
                known(options, kind, &["value", "weight", "format", "value_type"])?;
                let input = |key: &str| {
                    let json = options.get(key);
                    let json = json.ok_or_else(|| {
                        Error::illegal(format!("Required [{key}] is missing in [weighted_avg]"))
                    })?;
                    let options = object(json, key)?;
                    known(options, key, &["field", "missing", "script"])?;
                    numeric(options)
                };
                let (value, weight) = (input("value")?, input("weight")?);
                Statistic::WeightedAvg {
                    show: shown(&value)?,
                    inputs: value
                        .zip(weight)
                        .map(|(value, weight)| Box::new([value, weight])),
                }
            }
            "geo_bounds" => {
                known(options, kind, &["field", "missing", "wrap_longitude"])?;
                let wrap = options.get("wrap_longitude");
                if !wrap.map_or(Ok(true), |x| flag(x, "wrap_longitude"))? {
                    return Err(Error::unsupported("[wrap_longitude] of false"));
                }
                Statistic::GeoBounds(spatial()?)
            }
            "geo_centroid" => {
                known(options, kind, &["field", "missing"])?;
                Statistic::GeoCentroid(spatial()?)
            }
            "matrix_stats" => {
                known(options, kind, &["fields", "mode", "missing"])?;
                let mode = options
                    .get("mode")
                    .map(|mode| text(mode, "mode"))
                    .transpose()?;
                let mode = match mode.as_deref().map(str::to_lowercase).as_deref() {
                    None | Some("avg") => "avg",
                    Some("min") => "min",
                    Some("max") => "max",
                    Some("sum") => "sum",
                    Some(other) => {
                        return Err(Error::unsupported(format!(
                            "the [mode] [{other}] of [matrix_stats]"
                        )));
                    }
                };
                let missing = options.get("missing").map(|x| object(x, "missing"));
                let missing = missing.transpose()?;
                let (mut names, mut fields) = (vec![], vec![]);
                for name in options.get("fields").map_or(&[][..], many) {
                    let name = text(name, "fields")?;
                    let mut options = Object::new();
                    options.insert("field".into(), json!(name));
                    if let Some(x) = missing.and_then(|missing| missing.get(&name)) {
                        options.insert("missing".into(), x.clone());
                    }
                    if let Some(values) = numeric(&options)? {
                        names.push(name);
                        fields.push(values);
                    }
                }
                Statistic::Matrix {
                    names,
                    fields,
                    mode,
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(found))
    }

    /// What must be the same for all indexes.
    pub fn shape(&self) -> Vec<&'static str> {
        match self {
            // The sums of one index have no place for those of another field.
            Statistic::Matrix { fields, .. } => vec!["field"; fields.len()],
            _ => vec!["statistic"],
        }
    }

    pub fn has_values(&self) -> bool {
        match self {
            Statistic::Percentiles { values, .. }
            | Statistic::Ranks { values, .. }
            | Statistic::MedianDeviation { values, .. }
            | Statistic::GeoBounds(values)
            | Statistic::GeoCentroid(values) => values.is_some(),
            Statistic::WeightedAvg { inputs, .. } => inputs.is_some(),
            Statistic::Matrix { fields, .. } => !fields.is_empty(),
        }
    }

    /// What `typed_keys` calls the result.
    pub fn type_name(&self) -> &'static str {
        match self {
            Statistic::Percentiles { method, .. } => match method {
                Method::Digest => "tdigest_percentiles",
                Method::Hdr => "hdr_percentiles",
            },
            Statistic::Ranks { method, .. } => match method {
                Method::Digest => "tdigest_percentile_ranks",
                Method::Hdr => "hdr_percentile_ranks",
            },
            Statistic::MedianDeviation { .. } => "median_absolute_deviation",
            Statistic::WeightedAvg { .. } => "weighted_avg",
            Statistic::GeoBounds(_) => "geo_bounds",
            Statistic::GeoCentroid(_) => "geo_centroid",
            Statistic::Matrix { .. } => "matrix_stats",
        }
    }

    /// The rows `(path, ...)` that one index has for [`Statistic::reduce`]. `members` has
    /// `(document, (flags, path))`.
    pub fn rows(&self, builder: &mut Builder, members: &str) -> Option<String> {
        let points = |builder: &mut Builder, values: &Values| {
            let column = values.collection(builder, members);
            format!(
                "{members} | join({column}, (d, ((_, p), vs)) -> (p, {})) \
                 | flatmap((p, ps) -> (p, ps) cap_list)",
                values.items()
            )
        };
        Some(match self {
            Statistic::Percentiles { values, .. }
            | Statistic::Ranks { values, .. }
            | Statistic::MedianDeviation { values, .. } => {
                let values = values.as_ref()?;
                let column = values.collection(builder, members);
                format!(
                    "{members} | join({column}, (d, ((_, p), vs)) -> (p, {})) \
                     | flatmap((p, vs) -> (p, vs) cap_list)",
                    values.floats()
                )
            }
            Statistic::WeightedAvg { inputs, .. } => {
                let mut rows = format!("{members} | map((d, (_, p)) -> (d, (p, ())))");
                for values in inputs.as_ref()?.iter() {
                    let column = values.collection(builder, members);
                    rows = format!(
                        "{rows} | join({column}, (d, ((p, xs), vs)) -> (d, (p, (xs, {}))))",
                        values.floats()
                    );
                }
                // A weight counts for each value of a document.
                format!(
                    "{rows} | filter((_, (_, ((_, _), ws))) -> ws len) \
                     | flatmap((_, (p, (((), vs), ws))) -> \
                     ((p, ws head), vs) cap_list map (((p, w), v) -> (p, ((v, w) mul, w))))"
                )
            }
            Statistic::GeoBounds(values) | Statistic::GeoCentroid(values) => {
                points(builder, values.as_ref()?)
            }
            Statistic::Matrix { fields, mode, .. } => {
                let mut rows = format!("{members} | map((d, (_, p)) -> (d, (p, (), 1)))");
                let mut names = "()".to_string();
                for (i, values) in fields.iter().enumerate() {
                    let column = values.collection(builder, members);
                    let one = match *mode {
                        "min" => "xs fold_min",
                        "max" => "xs fold_max",
                        "sum" => "xs fold_add",
                        _ => "(xs fold_add, (xs len, 1) max to_float) div",
                    };
                    rows = format!(
                        "{rows} | join({column}, (d, ((p, ys, all), vs)) -> let xs = {} in \
                         (d, (p, (ys, {one}), (all, (xs len, 0) gt) and)))",
                        values.floats()
                    );
                    names = format!("({names}, x{i})");
                }
                let own: Vec<_> = (0..fields.len()).map(|i| format!("x{i}")).collect();
                format!(
                    "{rows} | filter((_, (_, _, all)) -> all) \
                     | map((_, (p, {names}, _)) -> (p, ({}, 0)))",
                    own.join(", ")
                )
            }
        })
    }

    /// The output, `(path, result)`, from the rows of all indexes.
    pub fn reduce(&self, rows: &str) -> String {
        let digest = |digest: Digest| {
            // All equal values are one row with their count.
            format!(
                "{rows} | reduce((_, vals) -> (({}, vals) call search_digest, 1) enlist)",
                code(&digest)
            )
        };
        match self {
            Statistic::Percentiles { percents, .. } => {
                digest(Digest::Percentiles(percents.clone()))
            }
            Statistic::Ranks { at, .. } => digest(Digest::PercentileRanks(at.clone())),
            Statistic::MedianDeviation { .. } => digest(Digest::MedianAbsoluteDeviation),
            Statistic::WeightedAvg { .. } => format!(
                "{rows} | reduce((_, vals) -> \
                 ((vals map (((x, _), n) -> (x, n to_float) mul) fold_add, \
                 vals map (((_, w), n) -> (w, n to_float) mul) fold_add), 1) enlist)"
            ),
            Statistic::GeoBounds(_) => {
                let far = value::float(f64::MAX);
                // Longitudes east and west of zero apart, since a box can cross the date line.
                format!(
                    "{rows} | reduce((_, vals) -> let east = vals map (((_, x), _) -> \
                     ((x, 0.0) call fge, x, {far}) select) in \
                     let west = vals map (((_, x), _) -> ((x, 0.0) call flt, x, {far}) select) in \
                     ((vals map (((y, _), _) -> y) fold_max, vals map (((y, _), _) -> y) fold_min, \
                     east fold_min, \
                     vals map (((_, x), _) -> ((x, 0.0) call fge, x, {far} neg) select) fold_max, \
                     west fold_min, \
                     vals map (((_, x), _) -> ((x, 0.0) call flt, x, {far} neg) select) fold_max), \
                     1) enlist)"
                )
            }
            Statistic::GeoCentroid(_) => format!(
                "{rows} | reduce((_, vals) -> ((vals map ((_, n) -> n) fold_add, \
                 vals map (((y, _), n) -> (y, n to_float) mul) fold_add, \
                 vals map (((_, x), n) -> (x, n to_float) mul) fold_add), 1) enlist)"
            ),
            Statistic::Matrix { fields, .. } => {
                let x = |i: usize| format!("(x{i}, c{i}) sub");
                let mut sums = vec![];
                for i in 0..fields.len() {
                    for power in 1..=4 {
                        let product = (1..power)
                            .fold(x(i), |product, _| format!("({product}, {}) mul", x(i)));
                        sums.push(product);
                    }
                }
                for i in 0..fields.len() {
                    for j in i + 1..fields.len() {
                        sums.push(format!("({}, {}) mul", x(i), x(j)));
                    }
                }
                let centers: Vec<_> = (0..fields.len()).map(|i| format!("c{i}")).collect();
                let own: Vec<_> = (0..fields.len()).map(|i| format!("x{i}")).collect();
                let sums = sums.iter().map(|sum| {
                    format!(
                        "(({cs}, 0), vals) cap_list map ((({cs}, _), (({xs}, _), n)) -> \
                         ({sum}, n to_float) mul) fold_add enlist",
                        cs = centers.join(", "),
                        xs = own.join(", ")
                    )
                });
                let sums = sums.reduce(|a, b| format!("({a}, {b}) append"));
                let heads: Vec<_> = (0..fields.len())
                    .map(|i| format!("let c{i} = vals head .0 .{i} in"))
                    .collect();
                let cs = centers.iter().map(|c| format!("{c} enlist"));
                let cs = cs.reduce(|a, b| format!("({a}, {b}) append"));
                format!(
                    "{rows} | reduce((_, vals) -> {} \
                     ((vals map ((_, n) -> n) fold_add, {}, {}), 1) enlist)",
                    heads.join(" "),
                    cs.expect("not empty"),
                    sums.expect("not empty")
                )
            }
        }
    }

    /// The shape of the results of [`Statistic::reduce`].
    pub fn result_shape(&self) -> &'static str {
        match self {
            Statistic::Percentiles { .. }
            | Statistic::Ranks { .. }
            | Statistic::MedianDeviation { .. } => "List(float)",
            Statistic::WeightedAvg { .. } => "(float, float)",
            Statistic::GeoBounds(_) => "(float, float, float, float, float, float)",
            Statistic::GeoCentroid(_) => "(int, float, float)",
            Statistic::Matrix { .. } => "(int, List(float), List(float))",
        }
    }

    pub fn result(&self, found: Option<&Value>) -> Result<Json> {
        let floats = |value: &Value| {
            let items = value.items()?;
            let items = items.iter().map(|x| x.float());
            items.collect::<std::result::Result<Vec<_>, _>>()
        };
        let list = found.filter(|value| matches!(value, Value::List(_)));
        let digest = list.map(floats).transpose()?;
        let spread = |at: &[f64], keyed: bool, show: &Show| {
            let mut named = Map::new();
            let mut list = vec![];
            for (i, at) in at.iter().enumerate() {
                let x = digest.as_ref().and_then(|digest| digest.get(i).copied());
                let x = x.filter(|x| x.is_finite());
                let name = java_double(*at);
                named.insert(name.clone(), json!(x));
                let mut entry = json!({"key": at, "value": x});
                if let Some(shown) = x.map(|x| show.number(x)).transpose()?.flatten() {
                    named.insert(format!("{name}_as_string"), json!(shown));
                    entry["value_as_string"] = json!(shown);
                }
                list.push(entry);
            }
            Ok::<_, Error>(json!({"values": if keyed { json!(named) } else { json!(list) }}))
        };
        let single = |x: Option<f64>, show: &Show| {
            let x = x.filter(|x| x.is_finite());
            let mut result = json!({ "value": x });
            if let Some(shown) = x.map(|x| show.number(x)).transpose()?.flatten() {
                result["value_as_string"] = json!(shown);
            }
            Ok::<_, Error>(result)
        };
        Ok(match self {
            Statistic::Percentiles {
                percents,
                keyed,
                show,
                ..
            } => spread(percents, *keyed, show)?,
            // Without values there is no rank, and what the digest has is not finite.
            Statistic::Ranks {
                at, keyed, show, ..
            } => spread(at, *keyed, show)?,
            Statistic::MedianDeviation { show, .. } => {
                single(digest.and_then(|digest| digest.first().copied()), show)?
            }
            Statistic::WeightedAvg { show, .. } => {
                let mean = found.map(|value| {
                    let [sum, weight] = value.fields()?;
                    Ok::<_, anyhow::Error>(sum.float()? / weight.float()?)
                });
                single(mean.transpose()?, show)?
            }
            Statistic::GeoBounds(_) => {
                let Some(value) = found else {
                    return Ok(json!({}));
                };
                let [top, bottom, east_min, east_max, west_min, west_max] = value.fields()?;
                let (east_min, east_max) = (east_min.float()?, east_max.float()?);
                let (west_min, west_max) = (west_min.float()?, west_max.float()?);
                let (left, right) = if east_min == f64::MAX {
                    (west_min, west_max)
                } else if west_min == f64::MAX {
                    (east_min, east_max)
                } else if east_max - west_min > 360.0 + west_max - east_min {
                    // The box across the date line is smaller.
                    (east_min, west_max)
                } else {
                    (west_min, east_max)
                };
                let (top, bottom) = (top.float()?, bottom.float()?);
                json!({ "bounds": {
                    "top_left": {"lat": top, "lon": left},
                    "bottom_right": {"lat": bottom, "lon": right},
                }})
            }
            Statistic::GeoCentroid(_) => {
                let Some(value) = found else {
                    return Ok(json!({ "count": 0 }));
                };
                let [count, lat, lon] = value.fields()?;
                let count = count.int()?;
                #[allow(clippy::as_conversions)]
                let n = count as f64;
                json!({
                    "location": {"lat": lat.float()? / n, "lon": lon.float()? / n},
                    "count": count,
                })
            }
            Statistic::Matrix { names, fields, .. } => {
                let Some(value) = found else {
                    return Ok(json!({ "doc_count": 0 }));
                };
                let [count, centers, sums] = value.fields()?;
                let (centers, sums) = (floats(centers)?, floats(sums)?);
                let (powers, products) = sums.split_at(4 * fields.len());
                let powers: Vec<_> = centers
                    .iter()
                    .zip(powers.chunks_exact(4))
                    .map(|(center, sums)| Powers {
                        center: *center,
                        sums: sums.try_into().expect("has four"),
                    })
                    .collect();
                pipeline::matrix_stats(names, count.int()?, &powers, products)
            }
        })
    }
}
