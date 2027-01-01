// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Pipeline aggregations, and the statistics that other aggregations finish with.
//!
//! Everything here works on results that are already assembled as JSON, with aggregations by their
//! plain names. Where JSON has `null` for a number, OpenSearch had one that is not finite.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use axum::http::StatusCode;
use itertools::Itertools;
use serde_json::{Map, Value as Json, json};

use crate::error::{Error, Result};
use crate::query::{Object, count, flag, known, many, number, object, text};

/// Evaluates the scripts of `bucket_script`, `bucket_selector` and `moving_fn`.
///
/// JSON has no numbers that are not finite, so parameters and results have the strings `"NaN"`,
/// `"Infinity"` and `"-Infinity"` for them. A parameter is `null` if its path leads nowhere.
pub trait Scripts {
    /// `script` is what the request has. `params` has its own parameters too, and `values` for
    /// `moving_fn`.
    fn run(&self, script: &Json, params: &BTreeMap<String, Json>) -> Result<Json>;

    /// The `key`, and `key_as_string` if there is one, of the bucket that follows this one in the
    /// histogram. Only `predict` of `moving_avg` needs it.
    fn next_bucket(&self, bucket: &Object) -> Result<Object> {
        let _ = bucket;
        Err(Error::unsupported("[predict]"))
    }
}

/// What stands for a number in a bucket that has none.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Gap {
    Skip,
    InsertZeros,
}

/// The aggregation that a pipeline aggregation is in.
#[derive(Clone, Copy, Debug)]
pub enum Parent {
    Root,
    /// Any kind of histogram, with its `min_doc_count`.
    Histogram(i64),
    Other,
}

#[derive(Clone, Debug)]
pub struct Pipeline {
    name: &'static str,
    kind: Kind,
    /// The paths by the names that they have as parameters of scripts.
    paths: Vec<(String, Path)>,
    gap: Gap,
    format: Option<Decimal>,
}

#[derive(Clone, Debug)]
enum Kind {
    Avg,
    Max,
    Min,
    Sum,
    Stats,
    ExtendedStats {
        sigma: f64,
    },
    Percentiles {
        percents: Vec<f64>,
        keyed: bool,
    },
    Derivative {
        /// In milliseconds.
        unit: Option<f64>,
    },
    CumulativeSum,
    SerialDiff {
        lag: usize,
    },
    MovingAvg {
        model: Model,
        window: usize,
        predict: usize,
    },
    MovingFn {
        script: Json,
        window: i64,
        shift: i64,
    },
    Script(Json),
    Selector(Json),
    Sort {
        /// Whether each of the paths is ascending.
        ascending: Vec<bool>,
        from: usize,
        size: Option<usize>,
    },
}

#[derive(Clone, Copy, Debug)]
enum Model {
    Simple,
    Linear,
    Ewma {
        alpha: f64,
    },
    Holt {
        alpha: f64,
        beta: f64,
    },
    HoltWinters {
        smoothing: [f64; 3],
        period: usize,
        multiplicative: bool,
        padding: f64,
    },
}

impl Pipeline {
    /// Nothing if this is not a pipeline aggregation.
    pub fn parse(kind: &str, options: &Object) -> Result<Option<Pipeline>> {
        const PATH: &str = "buckets_path";
        const GAP: &str = "gap_policy";
        const FORMAT: &str = "format";
        let (name, keys): (&'static str, &[&str]) = match kind {
            "avg_bucket" => ("avg_bucket", &[PATH, GAP, FORMAT]),
            "max_bucket" => ("max_bucket", &[PATH, GAP, FORMAT]),
            "min_bucket" => ("min_bucket", &[PATH, GAP, FORMAT]),
            "sum_bucket" => ("sum_bucket", &[PATH, GAP, FORMAT]),
            "stats_bucket" => ("stats_bucket", &[PATH, GAP, FORMAT]),
            "extended_stats_bucket" => ("extended_stats_bucket", &[PATH, GAP, FORMAT, "sigma"]),
            "percentiles_bucket" => (
                "percentiles_bucket",
                &[PATH, GAP, FORMAT, "percents", "keyed"],
            ),
            "derivative" => ("derivative", &[PATH, GAP, FORMAT, "unit"]),
            "cumulative_sum" => ("cumulative_sum", &[PATH, FORMAT]),
            "serial_diff" => ("serial_diff", &[PATH, GAP, FORMAT, "lag"]),
            "moving_avg" => (
                "moving_avg",
                &[
                    PATH, GAP, FORMAT, "model", "settings", "window", "predict", "minimize",
                ],
            ),
            "moving_fn" => (
                "moving_fn",
                &[PATH, GAP, FORMAT, "script", "window", "shift"],
            ),
            "bucket_script" => ("bucket_script", &[PATH, GAP, FORMAT, "script"]),
            "bucket_selector" => ("bucket_selector", &[PATH, GAP, "script"]),
            "bucket_sort" => ("bucket_sort", &[GAP, "sort", "from", "size"]),
            _ => return Ok(None),
        };
        known(options, name, keys)?;
        let required = |key: &str| {
            options.get(key).ok_or_else(|| {
                Error::parsing(format!(
                    "Missing required field [{key}] for {name} aggregation"
                ))
            })
        };
        let script = || {
            let script = required("script")?;
            match script {
                Json::String(_) | Json::Object(_) => Ok(script.clone()),
                _ => Err(Error::parsing(format!(
                    "[{name}] [script] must be a string or an object"
                ))),
            }
        };
        let positive = |key: &str, default: usize| {
            let value = options.get(key).map_or(Ok(default), |x| count(x, key))?;
            if value == 0 || i32::try_from(value).is_err() {
                return Err(Error::illegal(format!(
                    "[{key}] must be a positive, non-zero integer."
                )));
            }
            Ok(value)
        };
        let mut gap = match options.get(GAP) {
            None => Gap::Skip,
            Some(json) => {
                let mut policy = text(json, GAP)?;
                // Only these take any case in OpenSearch.
                if let "bucket_script" | "bucket_sort" | "moving_fn" = name {
                    policy = policy.to_lowercase();
                }
                match policy.as_str() {
                    "skip" => Gap::Skip,
                    "insert_zeros" => Gap::InsertZeros,
                    other => {
                        return Err(Error::parsing(format!(
                            "Invalid gap policy: [{other}], accepted values: [insert_zeros, skip]"
                        )));
                    }
                }
            }
        };
        let format = options
            .get(FORMAT)
            .map(|x| Decimal::parse(&text(x, FORMAT)?));
        let kind = match name {
            "avg_bucket" => Kind::Avg,
            "max_bucket" => Kind::Max,
            "min_bucket" => Kind::Min,
            "sum_bucket" => Kind::Sum,
            "stats_bucket" => Kind::Stats,
            "extended_stats_bucket" => {
                let sigma = options.get("sigma");
                let sigma = sigma.map_or(Ok(2.0), |x| number(x, "sigma"))?;
                if sigma < 0.0 {
                    return Err(Error::illegal("sigma must be a non-negative double"));
                }
                Kind::ExtendedStats { sigma }
            }
            "percentiles_bucket" => {
                let percents = match options.get("percents") {
                    None => vec![1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0],
                    Some(Json::Array(percents)) => {
                        let percents = percents.iter().map(|x| number(x, "percents"));
                        percents.collect::<Result<_>>()?
                    }
                    Some(_) => return Err(Error::parsing("[percents] must be a list")),
                };
                if percents.iter().any(|p| !(0.0..=100.0).contains(p)) {
                    return Err(Error::illegal(
                        "percents must only contain non-null doubles from 0.0-100.0 inclusive",
                    ));
                }
                let keyed = options
                    .get("keyed")
                    .map_or(Ok(true), |x| flag(x, "keyed"))?;
                Kind::Percentiles { percents, keyed }
            }
            "derivative" => Kind::Derivative {
                unit: options
                    .get("unit")
                    .map(|x| duration(&text(x, "unit")?))
                    .transpose()?,
            },
            "cumulative_sum" => {
                gap = Gap::InsertZeros;
                Kind::CumulativeSum
            }
            "serial_diff" => Kind::SerialDiff {
                lag: positive("lag", 1)?,
            },
            "moving_avg" => {
                let window = positive("window", 5)?;
                let model = options.get("model");
                let model = model.map_or(Ok("simple".into()), |x| text(x, "model"))?;
                let empty = Map::new();
                let settings = options.get("settings");
                let settings = settings.map_or(Ok(&empty), |x| object(x, "settings"))?;
                let predict = match options.get("predict") {
                    None => 0,
                    Some(_) => positive("predict", 1)?,
                };
                let minimize = options.get("minimize").map(|x| flag(x, "minimize"));
                let minimize = minimize.transpose()?;
                let model = Model::parse(&model, settings, window)?;
                if let Model::Simple | Model::Linear = model
                    && minimize == Some(true)
                {
                    return Err(invalid("The model cannot be minimized"));
                }
                // OpenSearch chooses the settings at random then, also by default for this model.
                if minimize.unwrap_or(matches!(model, Model::HoltWinters { .. })) {
                    return Err(Error::unsupported(
                        "[moving_avg] with [minimize], which is the default of [holt_winters] \
                         unless it is set to false,",
                    ));
                }
                Kind::MovingAvg {
                    model,
                    window,
                    predict,
                }
            }
            "moving_fn" => {
                required("window")?;
                let shift = options.get("shift").map_or(Some(0), Json::as_i64);
                let shift = shift.filter(|x| i32::try_from(*x).is_ok());
                let script = script()?;
                Kind::MovingFn {
                    script,
                    window: i64::try_from(positive("window", 1)?).expect("small"),
                    shift: shift.ok_or_else(|| Error::illegal("[shift] must be a whole number"))?,
                }
            }
            "bucket_script" => Kind::Script(script()?),
            "bucket_selector" => Kind::Selector(script()?),
            "bucket_sort" => return Self::parse_sort(options, gap).map(Some),
            _ => unreachable!("has a name"),
        };
        let scripted = matches!(kind, Kind::Script(_) | Kind::Selector(_));
        let paths = match required(PATH)? {
            Json::Object(paths) if scripted => {
                let paths = paths.iter();
                let paths = paths.map(|(name, path)| Ok((name.clone(), text(path, PATH)?)));
                paths.collect::<Result<Vec<_>>>()?
            }
            Json::Array(paths) if scripted => {
                let paths = paths.iter().enumerate();
                let paths = paths.map(|(i, path)| Ok((format!("_value{i}"), text(path, PATH)?)));
                paths.collect::<Result<Vec<_>>>()?
            }
            Json::Array(paths) if paths.len() != 1 => {
                return Err(invalid("buckets_path must contain a single entry"));
            }
            path => vec![("_value".into(), text(&many(path)[0], PATH)?)],
        };
        let paths = paths.into_iter();
        let paths = paths.map(|(name, path)| Ok((name, Path::parse(&path)?)));
        let pipeline = Pipeline {
            name,
            kind,
            paths: paths.collect::<Result<_>>()?,
            gap,
            format: format.transpose()?,
        };
        if let [(_, path)] = &pipeline.paths[..]
            && pipeline.is_sibling()
            && path.steps.get(1).is_some_and(|key| key.starts_with('\''))
        {
            return Err(invalid(format!(
                "buckets_path aggregation does not exist: {}",
                path.text
            )));
        }
        Ok(Some(pipeline))
    }

    fn parse_sort(options: &Object, gap: Gap) -> Result<Self> {
        let mut paths = vec![];
        let mut ascending = vec![];
        let mut add = |path: &str, order: Option<&Json>| {
            if path == "_score" {
                return Err(Error::illegal(
                    "[bucket_sort] only supports field based sorting",
                ));
            }
            let order = order.map_or(Ok("asc".into()), |x| text(x, "order"))?;
            ascending.push(match order.to_lowercase().as_str() {
                "asc" => true,
                "desc" => false,
                _ => return Err(Error::illegal(format!("Unknown sort order [{order}]"))),
            });
            paths.push((String::new(), Path::parse(path)?));
            Ok(())
        };
        let sorts = match options.get("sort") {
            Some(Json::String(_)) => return Err(Error::parsing("[sort] must be a list")),
            sorts => sorts.map_or(&[][..], many),
        };
        for sort in sorts {
            if let Json::String(path) = sort {
                add(path, None)?;
                continue;
            }
            for (path, order) in object(sort, "sort")? {
                match order {
                    Json::Object(options) => {
                        known(options, "sort", &["order"])?;
                        add(path, options.get("order"))?;
                    }
                    order => add(path, Some(order))?,
                }
            }
        }
        let from = options.get("from").map_or(Ok(0), |x| count(x, "from"))?;
        let size = options.get("size").map(|x| count(x, "size")).transpose()?;
        if size == Some(0) {
            return Err(Error::illegal("[size] must be a positive integer: [0]"));
        }
        if paths.is_empty() && size.is_none() && from == 0 {
            return Err(invalid(
                "[bucket_sort] is configured to perform nothing. Please set either of [sort, \
                 size, from] to use bucket_sort",
            ));
        }
        Ok(Pipeline {
            name: "bucket_sort",
            kind: Kind::Sort {
                ascending,
                from,
                size,
            },
            paths,
            gap,
            format: None,
        })
    }

    /// Whether this makes a result next to the buckets that it reads, and not in them.
    pub fn is_sibling(&self) -> bool {
        matches!(
            self.kind,
            Kind::Avg
                | Kind::Max
                | Kind::Min
                | Kind::Sum
                | Kind::Stats
                | Kind::ExtendedStats { .. }
                | Kind::Percentiles { .. }
        )
    }

    /// What `typed_keys` calls the result. Empty if there is none, only other buckets.
    pub fn type_name(&self) -> &'static str {
        match self.kind {
            Kind::Max | Kind::Min => "bucket_metric_value",
            Kind::Stats
            | Kind::ExtendedStats { .. }
            | Kind::Percentiles { .. }
            | Kind::Derivative { .. } => self.name,
            Kind::Selector(_) | Kind::Sort { .. } => "",
            _ => "simple_value",
        }
    }

    /// The names of the aggregations of the same level that this reads.
    pub fn references(&self) -> Vec<String> {
        let names = self.paths.iter().filter_map(|(_, path)| path.names.first());
        names.unique().cloned().collect()
    }

    /// Checks where a request has this. `exists` says whether there is an aggregation of either kind
    /// with these names, of which the first is next to this one and each other is below the last.
    pub fn validate(
        &self,
        name: &str,
        parent: Parent,
        exists: &dyn Fn(&[String]) -> bool,
    ) -> Result<()> {
        for (_, path) in &self.paths {
            let missing = (1..=path.names.len()).find(|i| !exists(&path.names[..*i]));
            let missing = match missing {
                None => continue,
                Some(1) => String::new(),
                Some(i) => format!(" [{}]", path.names[i - 1]),
            };
            return Err(invalid(format!(
                "No aggregation{missing} found for path [{}]",
                path.text
            )));
        }
        let kind = self.name;
        let what = format!("{kind} aggregation [{name}] must");
        match (&self.kind, parent) {
            (Kind::Script(_) | Kind::Selector(_) | Kind::Sort { .. }, Parent::Root) => Err(
                invalid(format!("{what} be declared inside of another aggregation")),
            ),
            (
                Kind::Derivative { .. }
                | Kind::CumulativeSum
                | Kind::SerialDiff { .. }
                | Kind::MovingAvg { .. }
                | Kind::MovingFn { .. },
                parent,
            ) => match parent {
                Parent::Histogram(0) => Ok(()),
                Parent::Histogram(_) => Err(invalid(format!(
                    "parent histogram of {what} have min_doc_count of 0"
                ))),
                Parent::Root => Err(invalid(format!(
                    "{what} have a histogram, date_histogram or auto_date_histogram as parent but \
                     doesn't have a parent"
                ))),
                Parent::Other => Err(invalid(format!(
                    "{what} have a histogram, date_histogram or auto_date_histogram as parent"
                ))),
            },
            _ => Ok(()),
        }
    }

    /// The result of a sibling, from the finished aggregations of its level.
    pub fn sibling(&self, level: &Map<String, Json>) -> Result<Json> {
        let path = &self.paths[0].1;
        let (name, below) = path.steps.split_first().expect("not empty");
        let found = level.get(name).and_then(|found| buckets(found));
        let found = found.ok_or_else(|| {
            invalid(format!(
                "The first aggregation in buckets_path must be a multi-bucket aggregation: {}",
                path.text
            ))
        })?;
        let mut values = vec![];
        for (key, bucket) in found {
            if below.is_empty() {
                return Err(not_a_number("Bucket", name));
            }
            if let Some(x) = value(below, bucket, self.gap)?
                && !x.is_nan()
            {
                values.push((key, x));
            }
        }
        let xs = || values.iter().map(|(_, x)| *x);
        let sum = xs().fold(0.0, |a, b| a + b);
        let min = xs().fold(f64::INFINITY, f64::min);
        let max = xs().fold(f64::NEG_INFINITY, f64::max);
        let extreme = |x: f64| {
            let keys = values.iter().filter(|(_, y)| *y == x).map(|(key, _)| key);
            let mut out = self.simple(x);
            out.insert("keys".into(), json!(keys.collect::<Vec<_>>()));
            out
        };
        Ok(Json::Object(match &self.kind {
            Kind::Avg => self.simple(sum / float(values.len())),
            Kind::Sum => self.simple(sum),
            Kind::Max => extreme(max),
            Kind::Min => extreme(min),
            Kind::Stats | Kind::ExtendedStats { .. } => {
                let mut out = Map::new();
                out.insert("count".into(), json!(values.len()));
                let avg = sum / float(values.len());
                let common = [("min", min), ("max", max), ("avg", avg), ("sum", sum)];
                self.group(&mut out, values.is_empty(), &common);
                if let Kind::ExtendedStats { sigma } = self.kind {
                    let squares = xs().fold(0.0, |a, x| a + x * x);
                    self.extended(&mut out, values.len(), [sum, squares], sigma);
                }
                out
            }
            Kind::Percentiles { percents, keyed } => {
                let sorted: Vec<_> = xs().sorted_by(f64::total_cmp).collect();
                let last = sorted.len().saturating_sub(1);
                let mut named = Map::new();
                let mut list = vec![];
                for percent in percents {
                    let rank = (percent / 100.0 * float(last) + 0.5).floor();
                    let x = sorted.get(index(rank)).copied().unwrap_or(f64::NAN);
                    let key = java_text(*percent);
                    let shown = self.format.as_ref().filter(|_| x.is_finite());
                    let shown = shown.map(|format| json!(format.format(x)));
                    let shown = shown.map(|shown| (format!("{key}_as_string"), shown));
                    if *keyed {
                        named.insert(key, json!(x));
                        named.extend(shown);
                    } else {
                        let mut item = Map::new();
                        item.insert("key".into(), json!(percent));
                        item.insert("value".into(), json!(x));
                        item.extend(shown);
                        list.push(Json::Object(item));
                    }
                }
                let found = if *keyed { json!(named) } else { json!(list) };
                Map::from_iter([("values".into(), found)])
            }
            _ => return Err(Error::illegal(format!("[{}] is in buckets", self.name))),
        }))
    }

    /// Adds numbers, and then all of them as text.
    fn group(&self, out: &mut Object, empty: bool, numbers: &[(&str, f64)]) {
        for (name, x) in numbers {
            let x = match empty {
                true if *name == "sum" => json!(0.0),
                true => Json::Null,
                false => real(*x),
            };
            out.insert((*name).into(), x);
        }
        if let Some(format) = self.format.as_ref().filter(|_| !empty) {
            for (name, x) in numbers {
                out.insert(format!("{name}_as_string"), json!(format.format(*x)));
            }
        }
    }

    fn extended(&self, out: &mut Object, count: usize, [sum, squares]: [f64; 2], sigma: f64) {
        let n = float(count);
        let deviations = squares - sum * sum / n;
        // `max` would turn NaN into zero.
        let positive = |x: f64| if x < 0.0 { 0.0 } else { x };
        let population = positive(deviations / n);
        let sampling = positive(deviations / (n - 1.0));
        let bounds = |deviation: f64| {
            let avg = sum / n;
            [avg + deviation * sigma, avg - deviation * sigma]
        };
        let [upper, lower] = bounds(population.sqrt());
        let [upper_sampling, lower_sampling] = bounds(sampling.sqrt());
        let bounds = [
            ("upper", upper),
            ("lower", lower),
            ("upper_population", upper),
            ("lower_population", lower),
            ("upper_sampling", upper_sampling),
            ("lower_sampling", lower_sampling),
        ];
        let object = |show: &dyn Fn(f64) -> Json| {
            let bounds = bounds.iter().map(|(name, x)| ((*name).into(), show(*x)));
            Json::Object(bounds.collect())
        };
        let empty = count == 0;
        let numbers = [
            ("sum_of_squares", squares),
            ("variance", population),
            ("variance_population", population),
            ("variance_sampling", sampling),
            ("std_deviation", population.sqrt()),
            ("std_deviation_population", population.sqrt()),
            ("std_deviation_sampling", sampling.sqrt()),
        ];
        self.group(out, empty, &numbers);
        let shown = object(&|x| if empty { Json::Null } else { real(x) });
        out.insert("std_deviation_bounds".into(), shown);
        if let Some(format) = self.format.as_ref().filter(|_| !empty) {
            let shown = object(&|x| json!(format.format(x)));
            out.insert("std_deviation_bounds_as_string".into(), shown);
        }
    }

    /// Adds a result called `name` to buckets, or removes or sorts them.
    pub fn within(
        &self,
        name: &str,
        buckets: &mut Vec<Map<String, Json>>,
        scripts: &dyn Scripts,
    ) -> Result<()> {
        let read = |bucket: &Object| match self.paths.first() {
            Some((_, path)) => value(&path.steps, bucket, self.gap),
            None => Ok(None),
        };
        match &self.kind {
            Kind::Script(script) => {
                for bucket in buckets {
                    let mut params = script_params(script);
                    let mut skip = false;
                    for (param, path) in &self.paths {
                        let x = value(&path.steps, bucket, self.gap)?;
                        skip |= self.gap == Gap::Skip && x.is_none_or(f64::is_nan);
                        params.insert(param.clone(), x.map_or(Json::Null, real));
                    }
                    if skip {
                        continue;
                    }
                    let result = scripts.run(script, &params)?;
                    if !result.is_null() {
                        let x = script_number(&result)?;
                        bucket.insert(name.into(), Json::Object(self.simple(x)));
                    }
                }
            }
            Kind::Selector(script) => {
                let mut kept = vec![];
                for bucket in buckets.drain(..) {
                    let mut params = script_params(script);
                    for (param, path) in &self.paths {
                        let x = value(&path.steps, &bucket, self.gap)?;
                        params.insert(param.clone(), x.map_or(Json::Null, real));
                    }
                    match scripts.run(script, &params)? {
                        Json::Bool(true) => kept.push(bucket),
                        Json::Bool(false) => {}
                        other => {
                            return Err(script_error(format!("Cannot cast [{other}] to boolean")));
                        }
                    }
                }
                *buckets = kept;
            }
            Kind::Sort {
                ascending,
                from,
                size,
            } => {
                if !ascending.is_empty() {
                    self.sort(ascending, buckets)?;
                }
                buckets.drain(..(*from).min(buckets.len()));
                buckets.truncate(size.unwrap_or(usize::MAX));
            }
            _ => {
                let values = buckets.iter().map(read).collect::<Result<Vec<_>>>()?;
                self.series(name, &values, buckets, scripts)?;
            }
        }
        Ok(())
    }

    /// Adds results that depend on the values of several buckets.
    fn series(
        &self,
        name: &str,
        values: &[Option<f64>],
        buckets: &mut Vec<Object>,
        scripts: &dyn Scripts,
    ) -> Result<()> {
        let add = |bucket: &mut Object, x: f64| {
            bucket.insert(name.into(), Json::Object(self.simple(x)));
        };
        match &self.kind {
            Kind::Derivative { unit } => {
                let keys = match unit {
                    Some(_) => {
                        let keys = buckets.iter().map(|bucket| {
                            let key = bucket.get("key").and_then(Json::as_f64);
                            key.ok_or_else(|| Error::illegal("[unit] needs buckets of a histogram"))
                        });
                        keys.collect::<Result<Vec<_>>>()?
                    }
                    None => vec![],
                };
                for i in 1..values.len() {
                    let (Some(last), Some(this)) = (values[i - 1], values[i]) else {
                        continue;
                    };
                    let mut result = self.simple(this - last);
                    let steps = unit.map(|unit| (keys[i] - keys[i - 1]) / unit);
                    if let Some(steps) = steps.filter(|steps| *steps > 0.0) {
                        self.show(&mut result, "normalized_value", (this - last) / steps);
                    }
                    buckets[i].insert(name.into(), Json::Object(result));
                }
            }
            Kind::CumulativeSum => {
                let mut sum = 0.0;
                for (bucket, x) in buckets.iter_mut().zip_eq(values) {
                    sum += x.unwrap_or(0.0);
                    add(bucket, sum);
                }
            }
            Kind::SerialDiff { lag } => {
                for i in *lag..values.len() {
                    let difference = values[i].zip(values[i - lag]).map(|(x, y)| x - y);
                    if let Some(x) = difference.filter(|x| !x.is_nan()) {
                        add(&mut buckets[i], x);
                    }
                }
            }
            Kind::MovingFn {
                script,
                window,
                shift,
            } => {
                let valid = values.iter().flatten().copied().filter(|x| !x.is_nan());
                let valid: Vec<_> = valid.collect();
                let clamp = |i: i64| usize::try_from(i).unwrap_or(0).min(valid.len());
                let mut params = script_params(script);
                let mut end = *shift;
                for (bucket, x) in buckets.iter_mut().zip_eq(values) {
                    if x.is_none_or(f64::is_nan) {
                        continue;
                    }
                    let values = &valid[clamp(end - window)..clamp(end)];
                    params.insert("values".into(), json!(values));
                    add(bucket, script_number(&scripts.run(script, &params)?)?);
                    end += 1;
                }
            }
            Kind::MovingAvg {
                model,
                window,
                predict,
            } => {
                let mut valid = vec![];
                let recent = |valid: &[f64]| valid[valid.len().saturating_sub(*window)..].to_vec();
                let mut last = None;
                for (i, x) in values.iter().enumerate() {
                    let Some(x) = x.filter(|x| !x.is_nan()) else {
                        continue;
                    };
                    let values = recent(&valid);
                    if values.len() >= model.needs() {
                        add(&mut buckets[i], model.predict(&values, 1)?[0]);
                    }
                    valid.push(x);
                    last = Some(i);
                }
                if *predict == 0 || buckets.is_empty() {
                    return Ok(());
                }
                let last = last
                    .ok_or_else(|| Error::unsupported("[predict] where no bucket has a value"))?;
                let predictions = model.predict(&recent(&valid), *predict)?;
                for (i, x) in predictions.into_iter().enumerate() {
                    let i = last + 1 + i;
                    if i == buckets.len() {
                        let mut bucket = scripts.next_bucket(&buckets[i - 1])?;
                        bucket.insert("doc_count".into(), json!(0));
                        buckets.push(bucket);
                    }
                    add(&mut buckets[i], x);
                }
            }
            _ => return Err(Error::illegal(format!("[{}] is not in buckets", self.name))),
        }
        Ok(())
    }

    fn sort(&self, ascending: &[bool], buckets: &mut Vec<Object>) -> Result<()> {
        let mut keyed = vec![];
        for bucket in buckets.drain(..) {
            let keys = self.paths.iter().map(|(_, path)| {
                if path.text == "_key" {
                    return Ok(match bucket.get("key") {
                        Some(key @ (Json::Number(_) | Json::String(_))) => Some(key.clone()),
                        _ => return Err(Error::unsupported("[bucket_sort] by such a [_key]")),
                    });
                }
                let x = value(&path.steps, &bucket, self.gap)?;
                Ok(x.filter(|x| !x.is_nan()).map(|x| json!(x)))
            });
            let keys = keys.collect::<Result<Vec<_>>>()?;
            if self.gap == Gap::InsertZeros || keys.iter().any(Option::is_some) {
                keyed.push((keys, bucket));
            }
        }
        keyed.sort_by(|(a, _), (b, _)| {
            let orders = a.iter().zip_eq(b).zip_eq(ascending);
            let orders = orders.map(|((a, b), ascending)| match (a, b) {
                (Some(a), Some(b)) if *ascending => compare(a, b),
                (Some(a), Some(b)) => compare(b, a),
                // Buckets without a value come last in either order.
                (a, b) => b.is_some().cmp(&a.is_some()),
            });
            orders.fold(Ordering::Equal, Ordering::then)
        });
        buckets.extend(keyed.into_iter().map(|(_, bucket)| bucket));
        Ok(())
    }

    fn simple(&self, x: f64) -> Object {
        let mut out = Map::new();
        self.show(&mut out, "value", x);
        out
    }

    fn show(&self, out: &mut Object, name: &str, x: f64) {
        out.insert(name.into(), json!(x));
        if let Some(format) = self.format.as_ref().filter(|_| x.is_finite()) {
            out.insert(format!("{name}_as_string"), json!(format.format(x)));
        }
    }
}

/// The order in which to run the pipeline aggregations of a level, so that each finds what it reads.
pub fn order(pipelines: &[(String, Pipeline)]) -> Result<Vec<usize>> {
    #[derive(Clone, Copy, PartialEq)]
    enum State {
        New,
        Open,
        Done,
    }
    fn visit(
        i: usize,
        pipelines: &[(String, Pipeline)],
        states: &mut [State],
        out: &mut Vec<usize>,
    ) -> Result<()> {
        match states[i] {
            State::Done => return Ok(()),
            State::Open => {
                return Err(invalid(format!(
                    "Cyclical dependency found with pipeline aggregator [{}]",
                    pipelines[i].0
                )));
            }
            State::New => states[i] = State::Open,
        }
        for name in pipelines[i].1.references() {
            if let Some(next) = pipelines.iter().position(|(other, _)| *other == name) {
                visit(next, pipelines, states, out)?;
            }
        }
        states[i] = State::Done;
        out.push(i);
        Ok(())
    }
    let mut states = vec![State::New; pipelines.len()];
    let mut out = vec![];
    for i in 0..pipelines.len() {
        visit(i, pipelines, &mut states, &mut out)?;
    }
    Ok(out)
}

/// A `buckets_path`, such as `sales['shoes']>price.avg`.
#[derive(Clone, Debug)]
struct Path {
    text: String,
    /// The names of aggregations, keys of buckets and properties to follow.
    steps: Vec<String>,
    /// Only the names of aggregations.
    names: Vec<String>,
}

impl Path {
    fn parse(text: &str) -> Result<Self> {
        let elements = text.split('>').map(str::trim).filter(|x| !x.is_empty());
        let elements: Vec<_> = elements.collect();
        let mut steps = vec![];
        let mut names = vec![];
        for (i, element) in elements.iter().enumerate() {
            let last = i + 1 == elements.len();
            let bad = || {
                Error::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "aggregation_execution_exception",
                    format!("Invalid path element [{element}] in path [{text}]"),
                )
            };
            let split = match element.rsplit_once('[') {
                Some((name, key)) => Some((name, key.strip_suffix(']').ok_or_else(bad)?)),
                None if last => element.rsplit_once('.'),
                None => None,
            };
            match split {
                Some((name, key)) if name.is_empty() || key.is_empty() => return Err(bad()),
                Some((name, key)) => {
                    names.push(name.into());
                    steps.extend([name.into(), key.into()]);
                }
                None => {
                    if !last || !matches!(*element, "_count" | "_key") {
                        names.push((*element).into());
                    }
                    steps.push((*element).into());
                }
            }
        }
        if steps.is_empty() {
            return Err(invalid("Invalid path []"));
        }
        Ok(Path {
            text: text.into(),
            steps,
            names,
        })
    }
}

/// The number at a `buckets_path` in a bucket. Nothing if the path leads nowhere, such as to a
/// `terms` bucket that does not exist. With [`Gap::Skip`] it is NaN if there is no number.
pub fn resolve(path: &str, at: &Map<String, Json>, gap: Gap) -> Result<Option<f64>> {
    value(&Path::parse(path)?.steps, at, gap)
}

fn value(path: &[String], bucket: &Object, gap: Gap) -> Result<Option<f64>> {
    let Some(x) = in_bucket(path, bucket)? else {
        return Ok(None);
    };
    let count = bucket.get("doc_count").and_then(Json::as_i64);
    if x.is_finite() && (count != Some(0) || path == ["_count"]) {
        return Ok(Some(x));
    }
    Ok(Some(match gap {
        Gap::Skip => f64::NAN,
        Gap::InsertZeros => 0.0,
    }))
}

fn in_bucket(path: &[String], bucket: &Object) -> Result<Option<f64>> {
    let (name, below) = path.split_first().expect("callers check");
    let own = match name.as_str() {
        "_count" => "doc_count",
        "_key" => "key",
        name => {
            let found = bucket.get(name).and_then(Json::as_object);
            return found.map_or(Ok(None), |found| in_aggregation(name, below, found));
        }
    };
    match bucket.get(own) {
        _ if !below.is_empty() => Ok(None),
        Some(Json::Number(x)) => Ok(x.as_f64()),
        _ => Err(not_a_number("String", name)),
    }
}

fn in_aggregation(name: &str, path: &[String], found: &Object) -> Result<Option<f64>> {
    let unsupported = || {
        let path = path.join(", ");
        Error::illegal(format!("path not supported for [{name}]: [{path}]"))
    };
    if let Some(inner) = found.get("buckets") {
        let (first, below) = path
            .split_first()
            .ok_or_else(|| not_a_number("MultiBucketsAggregation", name))?;
        let inner = bucket_list(inner);
        if first == "_bucket_count" {
            return Ok(Some(float(inner.len())));
        }
        let quoted = first.strip_prefix('\'').and_then(|x| x.strip_suffix('\''));
        let quoted = quoted.ok_or_else(|| not_a_number("Object[]", name))?;
        return match inner.into_iter().find(|(key, _)| key == quoted) {
            Some(_) if below.is_empty() => Err(not_a_number("Bucket", name)),
            Some((_, bucket)) => in_bucket(below, bucket),
            None => Ok(None),
        };
    }
    if found.contains_key("doc_count") && !found.contains_key("fields") {
        let first = path.first();
        let first = first.ok_or_else(|| not_a_number("SingleBucketAggregation", name))?;
        return match in_bucket(path, found)? {
            Some(x) if first != "_key" => Ok(Some(x)),
            _ => Err(Error::illegal(format!(
                "Cannot find an aggregation named [{first}] in [{name}]"
            ))),
        };
    }
    let single = found.get("value");
    let property = match path {
        [] if single.is_some() => "value",
        [] => {
            return Err(execution(format!(
                "buckets_path must reference either a number value or a single value numeric metric \
                 aggregation, but [{name}] contains multiple values. Please specify which to use."
            )));
        }
        [property] => property,
        _ => return Err(unsupported()),
    };
    if let Some(values) = found.get("values") {
        let percent = property.parse::<f64>();
        let percent =
            percent.map_err(|_| Error::illegal(format!("For input string: \"{property}\"")))?;
        let values: Vec<_> = match values {
            Json::Object(values) => {
                let values = values.iter();
                values.map(|(k, x)| (k.parse().ok(), Some(x))).collect()
            }
            values => {
                let values = many(values).iter();
                let pair = |x: &'_ Json| x.get("key").and_then(Json::as_f64);
                values.map(|x| (pair(x), x.get("value"))).collect()
            }
        };
        let x = values.iter().find(|(key, _)| *key == Some(percent));
        let x = x.and_then(|(_, x)| *x).and_then(from_real);
        return x.map(Some).ok_or_else(|| {
            Error::illegal(format!(
                "Percent requested [{percent:?}] was not one of the computed percentiles."
            ))
        });
    }
    let bounds = || {
        let bound = property.strip_prefix("std_")?;
        found.get("std_deviation_bounds")?.get(bound)
    };
    let x = found.get(property).or_else(bounds).and_then(from_real);
    x.map(Some).ok_or_else(unsupported)
}

/// The buckets of an aggregation by the text of their keys, if it has any number of them.
fn buckets(aggregation: &Json) -> Option<Vec<(String, &Object)>> {
    aggregation.get("buckets").map(bucket_list)
}

fn bucket_list(buckets: &Json) -> Vec<(String, &Object)> {
    match buckets {
        Json::Object(buckets) => {
            let buckets = buckets.iter();
            let buckets = buckets.filter_map(|(key, x)| Some((key.clone(), x.as_object()?)));
            buckets.collect()
        }
        buckets => {
            let buckets = many(buckets).iter().filter_map(Json::as_object);
            let buckets = buckets.enumerate().map(|(i, bucket)| {
                let key = match bucket.get("key_as_string").or_else(|| bucket.get("key")) {
                    Some(Json::String(key)) => key.clone(),
                    Some(Json::Number(x)) if x.is_f64() => java_text(x.as_f64().unwrap_or(0.0)),
                    Some(key) => key.to_string(),
                    // Filters without names are numbered.
                    None => i.to_string(),
                };
                (key, bucket)
            });
            buckets.collect()
        }
    }
}

fn compare(a: &Json, b: &Json) -> Ordering {
    match (a, b) {
        (Json::String(a), Json::String(b)) => a.encode_utf16().cmp(b.encode_utf16()),
        (a, b) => match (a.as_i64(), b.as_i64()) {
            (Some(a), Some(b)) => a.cmp(&b),
            _ => {
                let float = |x: &Json| x.as_f64().unwrap_or(f64::NAN);
                float(a).total_cmp(&float(b))
            }
        },
    }
}

fn invalid(reason: impl std::fmt::Display) -> Error {
    Error::new(
        StatusCode::BAD_REQUEST,
        "action_request_validation_exception",
        format!("Validation Failed: 1: {reason};"),
    )
}

fn execution(reason: impl Into<String>) -> Error {
    Error::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        "aggregation_execution_exception",
        reason,
    )
}

fn not_a_number(found: &str, name: &str) -> Error {
    execution(format!(
        "buckets_path must reference either a number value or a single value numeric metric \
         aggregation, got: [{found}] at aggregation [{name}]"
    ))
}

fn script_error(reason: impl Into<String>) -> Error {
    Error::new(StatusCode::BAD_REQUEST, "script_exception", reason)
}

fn script_params(script: &Json) -> BTreeMap<String, Json> {
    let params = script.get("params").and_then(Json::as_object);
    let params = params.into_iter().flatten();
    params.map(|(k, v)| (k.clone(), v.clone())).collect()
}

fn script_number(result: &Json) -> Result<f64> {
    let x = from_real(result).filter(|_| !result.is_null());
    x.ok_or_else(|| script_error(format!("Cannot cast [{result}] to a number")))
}

/// A number as OpenSearch writes it, which has a string for those that JSON does not have.
fn real(x: f64) -> Json {
    match x {
        x if x.is_finite() => json!(x),
        x if x.is_nan() => json!("NaN"),
        x if x > 0.0 => json!("Infinity"),
        _ => json!("-Infinity"),
    }
}

fn from_real(json: &Json) -> Option<f64> {
    match json {
        Json::Null => Some(f64::NAN),
        Json::Number(x) => x.as_f64(),
        Json::String(x) => match x.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        },
        _ => None,
    }
}

/// A number as Java prints it.
fn java_text(x: f64) -> String {
    if x == 0.0 || (1e-3..1e7).contains(&x.abs()) {
        return format!("{x:?}");
    }
    let text = format!("{x:e}");
    match text.split_once('e') {
        Some((digits, exponent)) if digits.contains('.') => format!("{digits}E{exponent}"),
        Some((digits, exponent)) => format!("{digits}.0E{exponent}"),
        None => text,
    }
}

/// The milliseconds of a unit such as `month` or `10m`.
fn duration(unit: &str) -> Result<f64> {
    const YEAR: f64 = 31_556_952_000.0;
    let bad = || {
        Error::illegal(format!(
            "failed to parse setting [unit] with value [{unit}] as a time value: unit is missing or \
             unrecognized"
        ))
    };
    Ok(match unit {
        "second" => 1000.0,
        "minute" => 60_000.0,
        "hour" => 3_600_000.0,
        "day" => 86_400_000.0,
        "week" | "1w" => 604_800_000.0,
        "month" | "1M" => YEAR / 12.0,
        "quarter" | "1q" => YEAR / 4.0,
        "year" | "1y" => YEAR,
        _ => {
            let digits = unit.trim_end_matches(|c: char| c.is_ascii_alphabetic());
            let factor = match &unit[digits.len()..] {
                "ms" => 1.0,
                "s" => 1000.0,
                "m" => 60_000.0,
                "h" => 3_600_000.0,
                "d" => 86_400_000.0,
                _ => return Err(bad()),
            };
            f64::from(digits.trim().parse::<i32>().map_err(|_| bad())?) * factor
        }
    })
}

#[allow(clippy::as_conversions)]
fn float(x: usize) -> f64 {
    x as f64
}

/// A number that is not negative, rounded down.
#[allow(clippy::as_conversions)]
fn index(x: f64) -> usize {
    x as usize
}

impl Model {
    fn parse(name: &str, settings: &Object, window: usize) -> Result<Self> {
        let keys: &[&str] = match name {
            "simple" | "linear" => &[],
            "ewma" => &["alpha"],
            "holt" => &["alpha", "beta"],
            "holt_winters" => &["alpha", "beta", "gamma", "period", "type", "pad"],
            _ => {
                return Err(Error::parsing(format!(
                    "no [moving_avg_model] registered for [{name}]"
                )));
            }
        };
        known(settings, name, keys)?;
        let fraction = |key: &str, default: f64| {
            let x = settings.get(key).map_or(Ok(default), |x| number(x, key))?;
            if !(0.0..=1.0).contains(&x) {
                return Err(Error::parsing(format!(
                    "Parameter [{key}] must be between 0-1 inclusive. Provided value was [{x:?}]"
                )));
            }
            Ok(x)
        };
        let alpha = fraction("alpha", 0.3)?;
        let beta = fraction("beta", 0.1)?;
        Ok(match name {
            "simple" => Model::Simple,
            "linear" => Model::Linear,
            "ewma" => Model::Ewma { alpha },
            "holt" => Model::Holt { alpha, beta },
            _ => {
                let period = settings.get("period");
                let period = period.map_or(Ok(1), |x| count(x, "period"))?;
                if period == 0 {
                    return Err(Error::illegal("[period] must be a positive integer"));
                }
                if window < period.saturating_mul(2) {
                    return Err(Error::illegal(format!(
                        "Field [window] must be at least twice as large as the period when using \
                         Holt-Winters.  Value provided was [{window}], which is less than \
                         (2*period) == {}",
                        period.saturating_mul(2)
                    )));
                }
                let seasons = settings.get("type").map(|x| text(x, "type")).transpose()?;
                let multiplicative = match seasons.as_deref() {
                    None | Some("add") => false,
                    Some("mult") => true,
                    Some(other) => {
                        return Err(Error::parsing(format!(
                            "failed to parse seasonality type [{other}]. accepted values are \
                             [[add, mult]]"
                        )));
                    }
                };
                let pad = settings.get("pad").map_or(Ok(true), |x| flag(x, "pad"))?;
                Model::HoltWinters {
                    smoothing: [alpha, beta, fraction("gamma", 0.3)?],
                    period,
                    multiplicative,
                    padding: if multiplicative && pad { PADDING } else { 0.0 },
                }
            }
        })
    }

    /// How many values it takes to predict one.
    fn needs(self) -> usize {
        match self {
            Model::HoltWinters { period, .. } => period * 2,
            _ => 1,
        }
    }

    fn predict(self, values: &[f64], count: usize) -> Result<Vec<f64>> {
        Ok(match self {
            Model::Simple => vec![average(values); count],
            Model::Linear => vec![linear(values); count],
            Model::Ewma { alpha } => vec![ewma(values, alpha); count],
            Model::Holt { alpha, beta } => holt(values, alpha, beta, count),
            Model::HoltWinters {
                smoothing,
                period,
                multiplicative,
                padding,
            } => holt_winters(values, smoothing, period, multiplicative, padding, count)?,
        })
    }
}

/// Keeps multiplicative seasons from dividing by zero.
const PADDING: f64 = 1e-10;

fn average(values: &[f64]) -> f64 {
    values.iter().fold(0.0, |a, b| a + b) / float(values.len())
}

fn deviation(values: &[f64], mean: f64) -> f64 {
    let squares = values.iter().fold(0.0, |a, x| a + (x - mean).powi(2));
    (squares / float(values.len())).sqrt()
}

fn linear(values: &[f64]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    let mut sum = 0.0;
    // OpenSearch starts at one too.
    let mut total = 1.0;
    for (i, x) in values.iter().enumerate() {
        let weight = float(i + 1);
        sum += x * weight;
        total += weight;
    }
    sum / total
}

fn ewma(values: &[f64], alpha: f64) -> f64 {
    let values = values.iter().copied();
    let average = values.reduce(|average, x| x * alpha + average * (1.0 - alpha));
    average.unwrap_or(f64::NAN)
}

fn holt(values: &[f64], alpha: f64, beta: f64, count: usize) -> Vec<f64> {
    let Some((first, values)) = values.split_first() else {
        return vec![f64::NAN; count];
    };
    let (mut level, mut trend) = (*first, 0.0);
    for x in values {
        let last = level;
        level = alpha * x + (1.0 - alpha) * (last + trend);
        trend = beta * (level - last) + (1.0 - beta) * trend;
    }
    (0..count).map(|i| level + float(i) * trend).collect()
}

fn holt_winters(
    values: &[f64],
    [alpha, beta, gamma]: [f64; 3],
    period: usize,
    multiplicative: bool,
    padding: f64,
    count: usize,
) -> Result<Vec<f64>> {
    let needed = period.saturating_mul(2);
    if period == 0 || values.len() < needed {
        return Err(Error::illegal(format!(
            "Holt-Winters aggregation requires at least (2 * period == 2 * {period} == {needed}) \
             data-points to function.  Only [{}] were provided.",
            values.len()
        )));
    }
    let values: Vec<_> = values.iter().map(|x| x + padding).collect();
    let mut level = average(&values[..period]);
    // OpenSearch computes the trend between the first two seasons, but then starts without one.
    let mut trend = 0.0;
    let mut seasonal = vec![0.0; values.len()];
    if level != 0.0 {
        for i in 0..period {
            seasonal[i] = values[i] / level;
        }
    }
    for i in period..values.len() {
        let x = values[i];
        let season = seasonal[i - period];
        let last = level;
        let flat = if multiplicative {
            x / season
        } else {
            x - season
        };
        level = alpha * flat + (1.0 - alpha) * (last + trend);
        let last_trend = trend;
        trend = beta * (level - last) + (1.0 - beta) * last_trend;
        // The additive case subtracts the trend in OpenSearch.
        let flat = match multiplicative {
            true => x / (last + last_trend),
            false => x - (last - last_trend),
        };
        seasonal[i] = gamma * flat + (1.0 - gamma) * season;
    }
    let forecast = (0..count).map(|i| {
        let season = seasonal[values.len() - period + i % period];
        let line = level + float(i + 1) * trend;
        match multiplicative {
            true => line * season,
            false => line + season,
        }
    });
    Ok(forecast.collect())
}

/// The sum as Java streams compute it.
fn compensated(values: &[f64]) -> f64 {
    let (mut sum, mut error) = (0.0, 0.0);
    for x in values {
        let corrected = x - error;
        let next = sum + corrected;
        error = (next - sum) - corrected;
        sum = next;
    }
    sum - error
}

/// How many arguments one of the `MovingFunctions` takes after the values.
fn arity(name: &str) -> Option<usize> {
    Some(match name {
        "max" | "min" | "sum" | "unweightedAvg" | "linearWeightedAvg" => 0,
        "stdDev" | "ewma" => 1,
        "holt" => 2,
        "holtWinters" => 5,
        _ => return None,
    })
}

/// One of the `MovingFunctions` of scripts. A flag is 0 or 1 in the arguments, which come without
/// the values.
pub fn moving_function(name: &str, values: &[f64], args: &[f64]) -> Result<f64> {
    if arity(name) != Some(args.len()) {
        return Err(Error::illegal(format!(
            "static method [MovingFunctions, {name}/{}] not found",
            args.len() + 1
        )));
    }
    let extreme = |pick: fn(f64, f64) -> f64| {
        let extreme = values.iter().copied().reduce(pick);
        extreme.unwrap_or(f64::NAN)
    };
    Ok(match (name, args) {
        ("max", _) => extreme(f64::max),
        ("min", _) => extreme(f64::min),
        ("sum", _) => compensated(values),
        ("unweightedAvg", _) => average(values),
        ("linearWeightedAvg", _) => linear(values),
        ("stdDev", [mean]) => deviation(values, *mean),
        ("ewma", [alpha]) => ewma(values, *alpha),
        ("holt", [alpha, beta]) => holt(values, *alpha, *beta, 1)[0],
        ("holtWinters", [alpha, beta, gamma, period, multiplicative]) => {
            if values.is_empty() {
                return Ok(f64::NAN);
            }
            if *period < 1.0 || period.fract() != 0.0 {
                return Err(Error::illegal("[period] must be a positive integer"));
            }
            let multiplicative = *multiplicative != 0.0;
            let padding = if multiplicative { PADDING } else { 0.0 };
            let smoothing = [*alpha, *beta, *gamma];
            holt_winters(
                values,
                smoothing,
                index(*period),
                multiplicative,
                padding,
                1,
            )?[0]
        }
        _ => unreachable!("has this many arguments"),
    })
}

/// Formats a number with a pattern of `DecimalFormat` in Java, such as `#,##0.00`.
pub fn decimal_format(pattern: &str, x: f64) -> Result<String> {
    Ok(Decimal::parse(pattern)?.format(x))
}

#[derive(Clone, Debug)]
struct Decimal {
    /// What comes before and after a number.
    positive: (String, String),
    negative: (String, String),
    multiplier: f64,
    /// How many digits are in a group, or 0.
    grouping: usize,
    /// The least and most digits.
    integer: (usize, usize),
    fraction: (usize, usize),
    /// Whether whole numbers have a point.
    point: bool,
    /// The least digits of an exponent.
    exponent: Option<usize>,
}

impl Decimal {
    fn parse(pattern: &str) -> Result<Self> {
        let bad = |reason: &str| Error::illegal(format!("{reason} in pattern \"{pattern}\""));
        let malformed = || Error::illegal(format!("Malformed pattern \"{pattern}\""));
        let mut out = Decimal {
            positive: Default::default(),
            negative: ("-".into(), String::new()),
            multiplier: 1.0,
            grouping: 0,
            integer: (0, usize::MAX),
            fraction: (0, usize::MAX),
            point: false,
            exponent: None,
        };
        if pattern.is_empty() {
            out.grouping = 3;
            return Ok(out);
        }
        let chars: Vec<_> = pattern.chars().collect();
        let mut at = 0;
        let affix = |at: &mut usize, multiplier: &mut f64, after: bool| {
            let mut text = String::new();
            let mut quoted = false;
            while let Some(c) = chars.get(*at) {
                match c {
                    '\'' if chars.get(*at + 1) == Some(&'\'') => {
                        text.push('\'');
                        *at += 1;
                    }
                    '\'' => quoted = !quoted,
                    c if quoted => text.push(*c),
                    '#' | '0' | ',' | '.' if !after => break,
                    ';' if after => break,
                    '#' | '0' | ',' | '.' | ';' => {
                        return Err(bad(&format!("Unquoted special character '{c}'")));
                    }
                    '¤' => return Err(Error::unsupported("a currency in [format]")),
                    '%' | '‰' => {
                        if *multiplier != 1.0 {
                            return Err(bad("Too many percent/per mille characters"));
                        }
                        *multiplier = if *c == '%' { 100.0 } else { 1000.0 };
                        text.push(*c);
                    }
                    c => text.push(*c),
                }
                *at += 1;
            }
            match quoted {
                true => Err(malformed()),
                false => Ok(text),
            }
        };
        out.positive.0 = affix(&mut at, &mut out.multiplier, false)?;
        // Digits that may be left out before those that may not, and after them.
        let (mut left, mut zeros, mut right) = (0, 0, 0);
        let mut point = None;
        let mut grouping = None;
        while let Some(c) = chars.get(at) {
            match c {
                '#' if zeros > 0 => right += 1,
                '#' => left += 1,
                '0' if right > 0 => return Err(bad("Unexpected '0'")),
                '0' => zeros += 1,
                ',' => grouping = Some(0),
                '.' if point.is_some() => return Err(bad("Multiple decimal separators")),
                '.' => point = Some(left + zeros + right),
                'E' => {
                    let digits = chars[at + 1..].iter().take_while(|c| **c == '0').count();
                    if left + zeros == 0 || digits == 0 {
                        return Err(Error::illegal(format!(
                            "Malformed exponential pattern \"{pattern}\""
                        )));
                    }
                    out.exponent = Some(digits);
                    at += 1 + digits;
                    break;
                }
                _ => break,
            }
            if let ('#' | '0', Some(digits), None) = (c, &mut grouping, point) {
                *digits += 1;
            }
            at += 1;
        }
        out.positive.1 = affix(&mut at, &mut out.multiplier, true)?;
        if let (0, 1.., Some(point)) = (zeros, left, point) {
            let whole = point.max(1);
            (left, zeros, right) = (whole - 1, 1, left - whole);
        }
        let misplaced = match point {
            Some(point) => point < left || point > left + zeros,
            None => right > 0,
        };
        if misplaced || grouping == Some(0) {
            return Err(malformed());
        }
        let total = left + zeros + right;
        let whole = point.unwrap_or(total);
        out.grouping = grouping.unwrap_or(0);
        out.integer.0 = whole - left;
        if out.exponent.is_some() {
            out.integer.1 = whole;
        }
        out.fraction = (left + zeros - whole.min(left + zeros), total - whole);
        out.point = point.is_some_and(|point| point == 0 || point == total);
        out.negative = (format!("-{}", out.positive.0), out.positive.1.clone());
        if at < chars.len() {
            at += 1;
            let mut multiplier = 1.0;
            let before = affix(&mut at, &mut multiplier, false)?;
            // Only the text around the digits counts here.
            while chars.get(at).is_some_and(|c| "#0,.E".contains(*c)) {
                at += 1;
            }
            let after = affix(&mut at, &mut multiplier, true)?;
            if at < chars.len() {
                return Err(bad("Unquoted special character ';'"));
            }
            if (&before, &after) != (&out.positive.0, &out.positive.1) {
                out.negative = (before, after);
            }
        }
        Ok(out)
    }

    fn format(&self, x: f64) -> String {
        if x.is_nan() {
            return "NaN".into();
        }
        let x = x * self.multiplier;
        let (before, after) = match x.is_sign_negative() {
            true => &self.negative,
            false => &self.positive,
        };
        let digits = match self.exponent {
            _ if x.is_infinite() => "∞".into(),
            Some(digits) => self.scientific(x.abs(), digits),
            None => self.plain(x.abs()),
        };
        format!("{before}{digits}{after}")
    }

    fn plain(&self, x: f64) -> String {
        // The shortest digits that mean this number, unless there are too many of them.
        let shortest = x.to_string();
        let digits = shortest
            .split_once('.')
            .map_or(0, |(_, digits)| digits.len());
        let rounded = match digits > self.fraction.1 {
            true => format!("{x:.*}", self.fraction.1),
            false => shortest,
        };
        let (whole, fraction) = rounded.split_once('.').unwrap_or((&rounded, ""));
        let whole = whole.trim_start_matches('0');
        let mut fraction = fraction.trim_end_matches('0').to_string();
        while fraction.len() < self.fraction.0 {
            fraction.push('0');
        }
        let least = self.integer.0.max(usize::from(fraction.is_empty()));
        let whole = format!("{whole:0>least$}");
        let mut out = String::new();
        for (i, c) in whole.chars().enumerate() {
            let rest = whole.len() - i;
            if i > 0 && self.grouping > 0 && rest % self.grouping == 0 {
                out.push(',');
            }
            out.push(c);
        }
        if self.point || !fraction.is_empty() {
            out.push('.');
        }
        out + &fraction
    }

    fn scientific(&self, x: f64, exponent_digits: usize) -> String {
        let (least, most) = self.integer;
        let significant = most + self.fraction.1;
        let shortest = format!("{x:e}");
        let parts = |text: &str| {
            let (digits, exponent) = text.split_once('e').expect("has an exponent");
            let digits: String = digits.chars().filter(|c| *c != '.').collect();
            // Where the point is in the digits.
            let point = exponent.parse::<i64>().expect("an integer") + 1;
            (digits, point)
        };
        let (mut digits, mut point) = parts(&shortest);
        if significant > 0 && digits.len() > significant {
            (digits, point) = parts(&format!("{x:.*e}", significant - 1));
        }
        digits.truncate(digits.trim_end_matches('0').len());
        let zero = digits.is_empty();
        let signed = |x: usize| i64::try_from(x).expect("a short pattern");
        let (whole, mut exponent) = match most > 1 && most > least {
            true => (1, (point - 1).div_euclid(signed(most)) * signed(most)),
            false => (least, point - signed(least)),
        };
        let mut before = whole;
        if zero {
            exponent = 0;
        } else {
            before = usize::try_from(point - exponent).unwrap_or(0);
        }
        let total = digits.len().max(least + self.fraction.0).max(before);
        let mut out = String::new();
        for (i, c) in digits
            .chars()
            .chain(std::iter::repeat('0'))
            .take(total)
            .enumerate()
        {
            if i == before {
                out.push('.');
            }
            out.push(c);
        }
        if self.point && total == before {
            out.push('.');
        }
        let sign = if exponent < 0 { "-" } else { "" };
        let exponent = exponent.unsigned_abs();
        format!("{out}E{sign}{exponent:0>exponent_digits$}")
    }
}

/// How `significant_terms` scores a term.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Significance {
    Jlh,
    MutualInformation {
        include_negatives: bool,
        background_is_superset: bool,
    },
    ChiSquare {
        include_negatives: bool,
        background_is_superset: bool,
    },
    Gnd {
        background_is_superset: bool,
    },
    Percentage,
}

impl Significance {
    /// The options of `significant_terms` that say how to score, for [`known`].
    pub const NAMES: [&'static str; 6] = [
        "jlh",
        "mutual_information",
        "chi_square",
        "gnd",
        "percentage",
        "script_heuristic",
    ];

    /// Finds the score in the options of `significant_terms`.
    pub fn parse(options: &Object) -> Result<Self> {
        let mut chosen = options
            .iter()
            .filter(|(key, _)| Self::NAMES.contains(&key.as_str()));
        let Some((name, options)) = chosen.next() else {
            return Ok(Significance::Jlh);
        };
        if let Some((other, _)) = chosen.next() {
            return Err(Error::parsing(format!(
                "[{name}] and [{other}] cannot both score terms"
            )));
        }
        let options = object(options, name)?;
        let keys: &[&str] = match name.as_str() {
            "jlh" | "percentage" => &[],
            "gnd" => &["background_is_superset"],
            "script_heuristic" => return Err(Error::unsupported("[script_heuristic]")),
            _ => &["include_negatives", "background_is_superset"],
        };
        known(options, name, keys)?;
        let set = |key: &str, default| options.get(key).map_or(Ok(default), |x| flag(x, key));
        let include_negatives = set("include_negatives", false)?;
        let background_is_superset = set("background_is_superset", true)?;
        Ok(match name.as_str() {
            "jlh" => Significance::Jlh,
            "percentage" => Significance::Percentage,
            "gnd" => Significance::Gnd {
                background_is_superset,
            },
            "chi_square" => Significance::ChiSquare {
                include_negatives,
                background_is_superset,
            },
            _ => Significance::MutualInformation {
                include_negatives,
                background_is_superset,
            },
        })
    }
}

/// Scores a term by how many documents have it, in the results and in the background. Terms that do
/// not score above zero have no bucket.
pub fn significance(
    heuristic: &Significance,
    subset_freq: i64,
    subset_size: i64,
    superset_freq: i64,
    superset_size: i64,
) -> Result<f64> {
    #[allow(clippy::as_conversions)]
    let [n11, class, term, all] =
        [subset_freq, subset_size, superset_freq, superset_size].map(|x| x as f64);
    if n11 < 0.0 || class < 0.0 || term < 0.0 || all < 0.0 {
        return Err(Error::illegal(
            "Frequencies of subset and superset must be positive",
        ));
    }
    if n11 > class {
        return Err(Error::illegal("subsetFreq > subsetSize"));
    }
    if term > all {
        return Err(Error::illegal("supersetFreq > supersetSize"));
    }
    let (include_negatives, superset) = match heuristic {
        Significance::Jlh => {
            if class == 0.0 || all == 0.0 {
                return Ok(0.0);
            }
            let inside = n11 / class;
            let outside = term.max(1.0) / all;
            return Ok(match inside > outside {
                true => (inside - outside) * (inside / outside),
                false => 0.0,
            });
        }
        Significance::Percentage if term == 0.0 => return Ok(0.0),
        Significance::Percentage => return Ok(n11 / term),
        Significance::Gnd {
            background_is_superset,
        } => (true, *background_is_superset),
        Significance::ChiSquare {
            include_negatives,
            background_is_superset,
        }
        | Significance::MutualInformation {
            include_negatives,
            background_is_superset,
        } => (*include_negatives, *background_is_superset),
    };
    // The first digit says whether documents have the term, the second whether they are results.
    let n01 = class - n11;
    let (n10, n00) = match superset {
        true => (term - n11, all - term - n01),
        false => (term, all - term),
    };
    if n10 < 0.0 || n00 < 0.0 {
        return Err(Error::illegal(
            "The background has fewer documents than the results, does your background filter not \
             include all documents in the bucket? If so and it is intentional, set \
             \"background_is_superset\": false",
        ));
    }
    let (with, without) = (n10 + n11, n00 + n01);
    let (inside, outside) = (n01 + n11, n00 + n10);
    let n = inside + outside;
    if let Significance::Gnd { .. } = heuristic {
        if n11 == 0.0 {
            return Ok(0.0);
        }
        if with == inside && with == n11 {
            return Ok(1.0);
        }
        let (x, y) = (with.ln(), inside.ln());
        return Ok((-(x.max(y) - n11.ln()) / (n.ln() - x.min(y))).exp());
    }
    if !include_negatives && n11 / inside < n10 / outside {
        return Ok(f64::NEG_INFINITY);
    }
    if let Significance::ChiSquare { .. } = heuristic {
        let difference = n11 * n00 - n01 * n10;
        return Ok(n * difference.powi(2) / (inside * with * without * outside));
    }
    let information = |both: f64, x: f64, y: f64| match both {
        0.0 => 0.0,
        both => both / n * (n * both / (x * y)).ln(),
    };
    let sum = information(n00, without, outside)
        + information(n01, without, inside)
        + information(n10, with, outside)
        + information(n11, with, inside);
    let bits = sum / std::f64::consts::LN_2;
    Ok(if bits.is_nan() {
        f64::NEG_INFINITY
    } else {
        bits
    })
}

/// The power sums of a field over the documents that have all of the fields.
#[derive(Clone, Copy, Debug)]
pub struct Powers {
    /// What was subtracted from each value first. Sums of large values that are close to each other,
    /// such as times, lose all precision unless this is close to them too.
    pub center: f64,
    /// The sums of the first four powers.
    pub sums: [f64; 4],
}

/// The result of `matrix_stats` over `n` documents. `products` has the sum of the products of each
/// pair of fields, centered like the powers, in the order (0, 1), (0, 2), ..., (1, 2), ...
pub fn matrix_stats(fields: &[String], n: i64, powers: &[Powers], products: &[f64]) -> Json {
    #[allow(clippy::as_conversions)]
    let count = n as f64;
    // The mean of what was summed, and the sums of the powers of the distances from it.
    let moments = powers.iter().map(|Powers { sums, .. }| {
        let [s1, s2, s3, s4] = *sums;
        let mean = s1 / count;
        let second = s2 - s1 * mean;
        // What is left of equal values is only rounding.
        if second <= s2 * f64::EPSILON * 4.0 {
            return (mean, [0.0; 3]);
        }
        let third = s3 - 3.0 * mean * s2 + 2.0 * mean * mean * s1;
        let fourth = s4 - 4.0 * mean * s3 + 6.0 * mean * mean * s2 - 3.0 * mean * mean * mean * s1;
        (mean, [second, third, fourth])
    });
    let moments: Vec<_> = moments.collect();
    let variance = |i: usize| moments[i].1[0] / (count - 1.0);
    let covariance = |i: usize, j: usize| {
        let (i, j) = (i.min(j), i.max(j));
        if i == j {
            return variance(i);
        }
        let skipped = i * (2 * fields.len() - i - 1) / 2;
        let product = products[skipped + j - i - 1];
        (product - count * moments[i].0 * moments[j].0) / (count - 1.0)
    };
    let correlation = |i: usize, j: usize| {
        if variance(i) == 0.0 || variance(j) == 0.0 {
            return f64::NAN;
        }
        covariance(i, j) / (variance(i).sqrt() * variance(j).sqrt())
    };
    // OpenSearch has zeros where there are no documents.
    let show = |x: f64| if n == 0 { json!(0.0) } else { real(x) };
    let row = |i: usize, f: &dyn Fn(usize, usize) -> f64, same: Option<f64>| {
        let row = fields.iter().enumerate().map(|(j, name)| {
            let x = match same.filter(|_| i == j) {
                Some(same) => json!(same),
                None => show(f(i, j)),
            };
            (name.clone(), x)
        });
        Json::Object(row.collect())
    };
    let found = fields.iter().enumerate().map(|(i, name)| {
        let (mean, [second, third, fourth]) = moments[i];
        json!({
            "name": name,
            "count": n,
            "mean": show(powers[i].center + mean),
            "variance": show(variance(i)),
            "skewness": show(count.sqrt() * third / second.powf(1.5)),
            "kurtosis": show(count * fourth / (second * second)),
            "covariance": row(i, &covariance, None),
            "correlation": row(i, &correlation, Some(1.0)),
        })
    });
    json!({"doc_count": n, "fields": found.collect::<Vec<_>>()})
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Knows a few scripts by heart.
    struct Known;

    impl Scripts for Known {
        fn run(&self, script: &Json, params: &BTreeMap<String, Json>) -> Result<Json> {
            let param = |name: &str| from_real(&params[name]).unwrap();
            Ok(
                match script.as_str().or(script["source"].as_str()).unwrap() {
                    "params._value > 10" => json!(param("_value") > 10.0),
                    "params.a == null" => json!(params["a"].is_null()),
                    "params.a * params.f" => json!(param("a") * param("f")),
                    "1.0 / 0" => json!("Infinity"),
                    "1" => json!(1),
                    "values.length" => json!(params["values"].as_array().unwrap().len()),
                    _ => crate::functions::run(script, params)?,
                },
            )
        }

        fn next_bucket(&self, bucket: &Object) -> Result<Object> {
            let key = bucket["key"].as_i64().unwrap() + 1;
            Ok(Map::from_iter([("key".into(), json!(key))]))
        }
    }

    fn months() -> Vec<Object> {
        let values = [
            (2, json!(15.375)),
            (1, json!(5.0)),
            (0, Json::Null),
            (1, Json::Null),
            (2, json!(9.925)),
            (1, json!(100.0)),
            (1, json!(42.0)),
            (1, json!(-3.3)),
            (1, json!(55.5)),
        ];
        let months = values.into_iter().enumerate().map(|(i, (count, x))| {
            let shops = match i {
                0 | 1 | 3 | 5 => json!([{"key": "a", "doc_count": 1, "m": {"value": x}}]),
                _ => json!([]),
            };
            let bucket = json!({
                "key": i,
                "doc_count": count,
                "s": {"value": x},
                "st": {"count": 1, "min": x, "max": x, "avg": x, "sum": x},
                "p": {"values": {"50.0": x, "99.0": x}},
                "f": {"doc_count": count, "m": {"value": x}},
                "t": {"buckets": shops},
            });
            object(&bucket, "").unwrap().clone()
        });
        months.collect()
    }

    fn pipeline(json: Json) -> Result<Pipeline> {
        let (kind, options) = crate::query::single(&json, "").unwrap();
        Ok(Pipeline::parse(kind, object(options, kind)?)?.expect("a pipeline"))
    }

    fn buckets_with(json: Json) -> Vec<Object> {
        let mut buckets = months();
        let pipeline = pipeline(json).unwrap();
        pipeline.within("z", &mut buckets, &Known).unwrap();
        buckets
    }

    /// The value of each bucket, or `"-"` for those without one.
    #[track_caller]
    fn check(pipeline: Json, expected: Json) {
        let buckets = buckets_with(pipeline);
        let found = buckets
            .iter()
            .map(|b| b.get("z").map_or(json!("-"), |z| z["value"].clone()));
        assert_eq!(json!(found.collect::<Vec<_>>()), expected);
    }

    #[track_caller]
    fn check_keys(pipeline: Json, expected: Json) {
        let buckets = buckets_with(pipeline);
        let keys: Vec<_> = buckets.iter().map(|b| &b["key"]).collect();
        assert_eq!(json!(keys), expected);
    }

    #[track_caller]
    fn fails(json: Json, reason: &str) {
        let result = pipeline(json).and_then(|p| match p.is_sibling() {
            true => p.sibling(&level()).map(|_| ()),
            false => p.within("z", &mut months(), &Known),
        });
        let found = result.unwrap_err().reason;
        assert!(found.contains(reason), "{found}");
    }

    fn level() -> Object {
        Map::from_iter([("h".into(), json!({"buckets": months()}))])
    }

    #[mz_ore::test]
    fn differences_have_gaps() {
        let of = |path: &str| json!({"derivative": {"buckets_path": path}});
        let s = json!(["-", -10.375, null, null, null, 90.075, -58.0, -45.3, 58.8]);
        for path in [
            "s", "s.value", " s ", ">s>", "st.avg", "p.50", "p[99.0]", "f>m",
        ] {
            check(of(path), s.clone());
        }
        check(
            of("_count"),
            json!(["-", -1.0, -1.0, 1.0, 1.0, -1.0, 0.0, 0.0, 0.0]),
        );
        check(
            of("t._bucket_count"),
            json!(["-", 0.0, null, null, -1.0, 1.0, -1.0, 0.0, 0.0]),
        );
        check(
            of("t['a']>m"),
            json!(["-", -10.375, "-", "-", "-", "-", "-", "-", "-"]),
        );
        check(
            json!({"derivative": {"buckets_path": "s", "gap_policy": "insert_zeros"}}),
            json!(["-", -10.375, -5.0, 0.0, 9.925, 90.075, -58.0, -45.3, 58.8]),
        );
        check(
            json!({"serial_diff": {"buckets_path": "s", "lag": 2}}),
            json!(["-", "-", "-", "-", "-", "-", 32.075, -103.3, 13.5]),
        );
        check(
            json!({"cumulative_sum": {"buckets_path": "s"}}),
            json!([
                15.375, 20.375, 20.375, 20.375, 30.3, 130.3, 172.3, 169.0, 224.5
            ]),
        );
    }

    #[mz_ore::test]
    fn derivatives_have_units() {
        let day = 86_400_000_i64;
        let units = [
            ("day", -0.3346774193548387),
            ("1M", -10.186534778225806),
            ("quarter", -30.55960433467742),
            ("36h", -0.502016129032258),
        ];
        for (unit, expected) in units {
            let bucket = |key: i64, x: f64| {
                let bucket = json!({"key": key, "doc_count": 1, "s": {"value": x}});
                object(&bucket, "").unwrap().clone()
            };
            let mut buckets = vec![bucket(0, 15.375), bucket(31 * day, 5.0)];
            let options =
                json!({"derivative": {"buckets_path": "s", "unit": unit, "format": "0.0"}});
            let pipeline = pipeline(options).unwrap();
            pipeline.within("z", &mut buckets, &Known).unwrap();
            assert_eq!(buckets[1]["z"]["normalized_value"], json!(expected));
            assert_eq!(buckets[1]["z"]["value_as_string"], json!("-10.4"));
        }
        fails(
            json!({"derivative": {"buckets_path": "s", "unit": "1x"}}),
            "unit is missing or unrecognized",
        );
    }

    #[mz_ore::test]
    fn paths_that_lead_to_no_number_fail() {
        for (path, reason) in [
            ("st", "contains multiple values"),
            ("st.bogus", "path not supported"),
            ("s.x", "path not supported for [s]: [x]"),
            ("f", "got: [SingleBucketAggregation]"),
            ("t", "got: [MultiBucketsAggregation]"),
            ("t>m", "got: [Object[]] at aggregation [t]"),
            ("t['a']._count", "Invalid path element [t['a']._count]"),
            ("s.", "Invalid path element [s.]"),
            ("", "Invalid path []"),
            ("p[42]", "not one of the computed percentiles"),
        ] {
            fails(json!({"derivative": {"buckets_path": path}}), reason);
        }
        let bucket = &months()[2];
        assert_eq!(resolve("nope", bucket, Gap::Skip).unwrap(), None);
        assert!(resolve("s", bucket, Gap::Skip).unwrap().unwrap().is_nan());
        assert_eq!(resolve("s", bucket, Gap::InsertZeros).unwrap(), Some(0.0));
        assert_eq!(resolve("_key", &months()[4], Gap::Skip).unwrap(), Some(4.0));
    }

    #[mz_ore::test]
    fn moving_averages_use_what_came_before() {
        let of = |options: Json| {
            let mut options = object(&options, "").unwrap().clone();
            options.insert("buckets_path".into(), json!("s"));
            json!({"moving_avg": options})
        };
        check(
            of(json!({"model": "linear", "window": 3})),
            json!([
                "-",
                7.6875,
                "-",
                "-",
                6.34375,
                7.878571428571429,
                46.40714285714286,
                47.989285714285714,
                24.87142857142857
            ]),
        );
        check(
            of(json!({"model": "holt", "window": 4, "predict": 3})),
            json!([
                "-",
                15.375,
                "-",
                "-",
                12.2625,
                11.343374999999998,
                37.67993625,
                38.91066725,
                29.199307749999996,
                52.593039999999995,
                48.45282399999999,
                44.312608
            ]),
        );
        let seasons = |kind: &str| {
            of(json!({
                "model": "holt_winters", "window": 4, "minimize": false,
                "settings": {"period": 2, "type": kind},
            }))
        };
        check(
            seasons("add"),
            json!([
                "-",
                "-",
                "-",
                "-",
                "-",
                "-",
                40.19647904141103,
                69.71916729690116,
                28.072893194507607
            ]),
        );
        check(
            seasons("mult"),
            json!([
                "-",
                "-",
                "-",
                "-",
                "-",
                "-",
                98.66683275997866,
                229.05201397697607,
                28.746542175245782
            ]),
        );
        fails(
            of(json!({"model": "holt_winters", "window": 4})),
            "is not supported by this server",
        );
        fails(
            of(json!({"model": "ewma", "settings": {"alpha": 2}})),
            "must be between 0-1 inclusive",
        );
        fails(of(json!({"window": 0})), "positive, non-zero integer");
    }

    #[mz_ore::test]
    fn moving_functions_need_no_scripts() {
        let of = |script: &str, shift: i64| {
            json!({"moving_fn": {
                "buckets_path": "s", "window": 3, "script": script, "shift": shift,
            }})
        };
        check(
            of("return MovingFunctions.sum(values);", 0),
            json!([0.0, 15.375, "-", "-", 20.375, 30.3, 114.925, 151.925, 138.7]),
        );
        check(
            of("MovingFunctions.max(values)", 1),
            json!([15.375, 15.375, "-", "-", 15.375, 100.0, 100.0, 100.0, 55.5]),
        );
        check(
            of(
                "MovingFunctions.stdDev(values, MovingFunctions.unweightedAvg(values))",
                0,
            ),
            json!([
                null,
                0.0,
                "-",
                "-",
                5.1875,
                4.237383233396133,
                43.66890738525779,
                37.277206693754415,
                42.27815301337349
            ]),
        );
        check(
            of("values.length", 0),
            json!([0.0, 1.0, "-", "-", 2.0, 3.0, 3.0, 3.0, 3.0]),
        );
        let script =
            json!({"source": "MovingFunctions.ewma(values, params.a)", "params": {"a": 1}});
        check(
            json!({"moving_fn": {"buckets_path": "s", "window": 3, "script": script}}),
            json!([null, 15.375, "-", "-", 5.0, 9.925, 100.0, 42.0, -3.3]),
        );
        fails(
            of(
                "MovingFunctions.holtWinters(values, 0.3, 0.1, 0.2, 1, false)",
                0,
            ),
            "Only [1] were provided",
        );
    }

    #[mz_ore::test]
    fn scripts_see_gaps() {
        let script = json!({"source": "params.a * params.f", "params": {"f": 2, "a": 9}});
        check(
            json!({"bucket_script": {"buckets_path": {"a": "s"}, "script": script}}),
            json!([30.75, 10.0, "-", "-", 19.85, 200.0, 84.0, -6.6, 111.0]),
        );
        check(
            json!({"bucket_script": {"buckets_path": "s", "script": "1.0 / 0"}}),
            json!([null, null, "-", "-", null, null, null, null, null]),
        );
        check_keys(
            json!({"bucket_selector": {"buckets_path": "s", "script": "params._value > 10"}}),
            json!([0, 5, 6, 8]),
        );
        check_keys(
            json!({"bucket_selector": {
                "buckets_path": {"a": "t['a']>m"}, "script": "params.a == null",
            }}),
            json!([2, 4, 6, 7, 8]),
        );
        fails(
            json!({"bucket_selector": {"buckets_path": "s", "script": "1"}}),
            "Cannot cast [1] to boolean",
        );
    }

    #[mz_ore::test]
    fn buckets_are_sorted_and_cut() {
        let sort = |options: Json| json!({"bucket_sort": options});
        check_keys(sort(json!({"sort": ["s"]})), json!([7, 1, 4, 0, 6, 8, 5]));
        check_keys(
            sort(json!({"sort": [{"s": "desc"}], "from": 1, "size": 3})),
            json!([8, 6, 0]),
        );
        check_keys(
            sort(json!({"sort": [{"s": {"order": "asc"}}], "gap_policy": "INSERT_ZEROS"})),
            json!([7, 2, 3, 1, 4, 0, 6, 8, 5]),
        );
        check_keys(
            sort(json!({"sort": [{"s": "asc"}, {"_key": "desc"}]})),
            json!([7, 1, 4, 0, 6, 8, 5, 3, 2]),
        );
        check_keys(sort(json!({"size": 2})), json!([0, 1]));
        check_keys(sort(json!({"from": 20})), json!([]));
        fails(sort(json!({})), "configured to perform nothing");
        fails(
            sort(json!({"size": 0})),
            "[size] must be a positive integer",
        );
        fails(
            sort(json!({"sort": ["_score"]})),
            "only supports field based",
        );
    }

    #[mz_ore::test]
    fn siblings_summarize() {
        let run = |json: Json| pipeline(json).unwrap().sibling(&level()).unwrap();
        let of = |kind: &str| run(json!({kind: {"buckets_path": "h>s", "format": "#,##0.0"}}));
        assert_eq!(
            of("avg_bucket"),
            json!({"value": 32.07142857142857, "value_as_string": "32.1"})
        );
        assert_eq!(
            of("sum_bucket"),
            json!({"value": 224.5, "value_as_string": "224.5"})
        );
        assert_eq!(
            of("min_bucket"),
            json!({"value": -3.3, "value_as_string": "-3.3", "keys": ["7"]})
        );
        assert_eq!(
            run(json!({"max_bucket": {"buckets_path": "h>_count"}})),
            json!({"value": 2.0, "keys": ["0", "4"]})
        );
        let stats = of("extended_stats_bucket");
        for (name, expected) in [
            ("count", json!(7)),
            ("sum_of_squares", json!(15215.03625)),
            ("variance_sampling", json!(1335.8334226190475)),
            ("std_deviation", json!(33.837849762220586)),
            ("variance_as_string", json!("1,145.0")),
        ] {
            assert_eq!(stats[name], expected, "{name}");
        }
        assert_eq!(
            stats["std_deviation_bounds"]["lower_sampling"],
            json!(-41.026681462116)
        );
        assert_eq!(
            run(json!({"percentiles_bucket": {
                "buckets_path": "h>s", "percents": [0, 33.3, 100], "keyed": false, "format": "0.0",
            }})),
            json!({"values": [
                {"key": 0.0, "value": -3.3, "0.0_as_string": "-3.3"},
                {"key": 33.3, "value": 9.925, "33.3_as_string": "9.9"},
                {"key": 100.0, "value": 100.0, "100.0_as_string": "100.0"},
            ]})
        );
        let empty = Map::from_iter([("h".into(), json!({"buckets": []}))]);
        for (kind, expected) in [
            ("avg_bucket", json!({"value": null})),
            ("sum_bucket", json!({"value": 0.0})),
            ("max_bucket", json!({"value": null, "keys": []})),
            (
                "stats_bucket",
                json!({"count": 0, "min": null, "max": null, "avg": null, "sum": 0.0}),
            ),
        ] {
            let pipeline = pipeline(json!({kind: {"buckets_path": "h>s"}})).unwrap();
            assert_eq!(pipeline.sibling(&empty).unwrap(), expected);
        }
        fails(
            json!({"max_bucket": {"buckets_path": "h"}}),
            "got: [Bucket]",
        );
        fails(
            json!({"max_bucket": {"buckets_path": "x>s"}}),
            "multi-bucket",
        );
        fails(
            json!({"max_bucket": {"buckets_path": "h['0']>s"}}),
            "aggregation does not exist",
        );
    }

    #[mz_ore::test]
    fn pipelines_run_after_what_they_read() {
        let derivative = |path: &str| pipeline(json!({"derivative": {"buckets_path": path}}));
        let named = |name: &str, path: &str| (name.to_string(), derivative(path).unwrap());
        assert_eq!(
            order(&[named("a", "b.value"), named("b", "c"), named("c", "s")]).unwrap(),
            [2, 1, 0]
        );
        let cycle = order(&[named("a", "b"), named("b", "a")]).unwrap_err();
        assert_eq!(
            cycle.reason,
            "Validation Failed: 1: Cyclical dependency found with pipeline aggregator [a];"
        );
    }

    #[mz_ore::test]
    fn places_are_checked() {
        let exists = |path: &[String]| path.join(">") == "s";
        let check = |path: &str, parent: Parent| {
            let pipeline = pipeline(json!({"derivative": {"buckets_path": path}})).unwrap();
            pipeline
                .validate("z", parent, &exists)
                .map_err(|e| e.reason)
        };
        let failed = |reason: &str| Err(format!("Validation Failed: 1: {reason};"));
        assert_eq!(check("s.value", Parent::Histogram(0)), Ok(()));
        assert_eq!(check("_count", Parent::Histogram(0)), Ok(()));
        assert_eq!(
            check("p.99.0", Parent::Histogram(0)),
            failed("No aggregation found for path [p.99.0]")
        );
        assert_eq!(
            check("s>q", Parent::Histogram(0)),
            failed("No aggregation [q] found for path [s>q]")
        );
        assert_eq!(
            check("s", Parent::Root),
            failed(
                "derivative aggregation [z] must have a histogram, date_histogram or \
                 auto_date_histogram as parent but doesn't have a parent"
            )
        );
    }

    #[mz_ore::test]
    fn options_are_not_ignored() {
        fails(
            json!({"derivative": {"buckets_path": "s", "gap_policy": "SKIP"}}),
            "Invalid gap policy: [SKIP]",
        );
        fails(
            json!({"cumulative_sum": {"buckets_path": "s", "gap_policy": "skip"}}),
            "does not support [gap_policy]",
        );
        fails(
            json!({"avg_bucket": {}}),
            "Missing required field [buckets_path]",
        );
        fails(
            json!({"avg_bucket": {"buckets_path": ["h>s", "h>_count"]}}),
            "must contain a single entry",
        );
        assert!(Pipeline::parse("terms", &Map::new()).unwrap().is_none());
    }

    #[mz_ore::test]
    fn decimals_look_like_in_java() {
        for (pattern, x, expected) in [
            ("0", 2.5, "2"),
            ("0.00", 1.005, "1.00"),
            ("0.00", -0.001, "-0.00"),
            ("#.##", 0.125, "0.12"),
            (".00", 0.5, ".50"),
            ("#", 0.0, "0"),
            ("#,##0.0", -1234.5678, "-1,234.6"),
            ("", 1234.5678, "1,234.5678"),
            ("$0.00", 1e7, "$10000000.00"),
            ("0.0%", 0.125, "12.5%"),
            ("0.00;(0.00)", -1.5, "(1.50)"),
            ("0' o''clock'", 1.0, "1 o'clock"),
            ("0.0", f64::NAN, "NaN"),
            ("0.00E0", 1234.5678, "1.23E3"),
            ("##0.##E0", 12345.0, "12.345E3"),
            ("00.0E00", 0.00012345, "12.3E-05"),
            ("0.####################", 0.1, "0.1"),
        ] {
            assert_eq!(decimal_format(pattern, x).unwrap(), expected, "{pattern}");
        }
        for pattern in ["0.0.0", "0#", "0.#0", "0;;", "%0%", "0E", "0,", "'0"] {
            assert!(decimal_format(pattern, 1.0).is_err(), "{pattern}");
        }
    }

    #[mz_ore::test]
    fn terms_score_like_in_opensearch() {
        for (options, [a, b, c, d], expected) in [
            (json!({}), [64, 80, 97, 400], 1.8391752577319593),
            (json!({"jlh": {}}), [64, 80, 97, 400], 1.8391752577319593),
            (
                json!({"percentage": {}}),
                [64, 80, 97, 400],
                0.6597938144329897,
            ),
            (json!({"gnd": {}}), [64, 80, 97, 400], 0.7723106619760923),
            (
                json!({"gnd": {"background_is_superset": false}}),
                [64, 80, 33, 320],
                0.7723106619760923,
            ),
            (
                json!({"chi_square": {"include_negatives": true, "background_is_superset": true}}),
                [64, 80, 97, 400],
                169.19805382600114,
            ),
            (
                json!({"chi_square": {"include_negatives": true, "background_is_superset": false}}),
                [64, 80, 33, 320],
                169.19805382600114,
            ),
            (
                json!({"chi_square": {"include_negatives": false, "background_is_superset": true}}),
                [64, 80, 97, 400],
                169.19805382600114,
            ),
            (
                json!({"chi_square": {"include_negatives": false, "background_is_superset": false}}),
                [64, 80, 33, 320],
                169.19805382600114,
            ),
            (
                json!({"mutual_information": {"include_negatives": true, "background_is_superset": true}}),
                [64, 80, 97, 400],
                0.27172817291310203,
            ),
            (
                json!({"mutual_information": {"include_negatives": true, "background_is_superset": false}}),
                [64, 80, 33, 320],
                0.27172817291310203,
            ),
            (
                json!({"mutual_information": {"include_negatives": false, "background_is_superset": true}}),
                [64, 80, 97, 400],
                0.27172817291310203,
            ),
            (
                json!({"mutual_information": {"include_negatives": false, "background_is_superset": false}}),
                [64, 80, 33, 320],
                0.27172817291310203,
            ),
            (
                json!({"chi_square": {}}),
                [64, 80, 97, 400],
                169.19805382600114,
            ),
            (
                json!({"mutual_information": {}}),
                [64, 80, 97, 400],
                0.27172817291310203,
            ),
        ] {
            let heuristic = Significance::parse(object(&options, "").unwrap()).unwrap();
            let score = significance(&heuristic, a, b, c, d).unwrap();
            assert!((score / expected - 1.0).abs() < 1e-14, "{options} {score}");
        }
        assert!(
            significance(
                &Significance::Gnd {
                    background_is_superset: true
                },
                3,
                4,
                2,
                9
            )
            .is_err()
        );
        let both = json!({"jlh": {}, "gnd": {}});
        assert!(Significance::parse(object(&both, "").unwrap()).is_err());
    }

    #[mz_ore::test]
    fn power_sums_become_moments() {
        // The points (1, 2), (2, 1), (3, 5), (4, 4) and (10, 13).
        let fields = ["x".to_string(), "y".to_string()];
        let y = Powers {
            center: 0.0,
            sums: [25.0, 215.0, 2395.0, 29459.0],
        };
        let plain = Powers {
            center: 0.0,
            sums: [20.0, 130.0, 1100.0, 10354.0],
        };
        // The same moved by 3.
        let moved = Powers {
            center: 3.0,
            sums: [5.0, 55.0, 335.0, 2419.0],
        };
        for (x, product) in [(plain, 165.0), (moved, 90.0)] {
            let found = matrix_stats(&fields, 5, &[x, y], &[product]);
            assert_eq!(found["doc_count"], json!(5));
            for (path, expected) in [
                ("/mean", 4.0),
                ("/variance", 12.5),
                ("/skewness", 1.1384199576606164),
                ("/kurtosis", 2.788),
                ("/covariance/y", 16.25),
                ("/correlation/y", 0.9689627902499087),
            ] {
                let found = found["fields"][0].pointer(path).unwrap().as_f64().unwrap();
                assert!((found - expected).abs() < 1e-12, "{path} {found}");
            }
        }
        let nothing = Powers {
            center: 0.0,
            sums: [0.0; 4],
        };
        let empty = matrix_stats(&fields[..1], 0, &[nothing], &[]);
        assert_eq!(empty["fields"][0]["mean"], json!(0.0));
        assert_eq!(empty["fields"][0]["correlation"], json!({"x": 1.0}));
    }
}
