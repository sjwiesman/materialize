// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads aggregations.

use mz_search_functions::compute::Compute;
use serde_json::{Value as Json, json};
use std::sync::Arc;

use crate::aggs::rounding::{Interval, LEVELS, Rounding, float, integer};
use crate::aggs::values::{
    Keep, Show, VALUES, Values, constant, double, is_number, java_double, shape,
};
use crate::aggs::{
    Addresses, Bounds, By, Cut, Kind, Metric, Node, Order, Range, Source, Tree, validate,
};
use crate::date_format::{Format, Zone};
use crate::dates::{self, Unit};
use crate::error::{Error, Result};
use crate::functions::{distance, meters_in, point};
use crate::mapping::{Field, FieldType, Keyword, address, addresses};
use crate::metrics::Statistic;
use crate::page::{self, Page};
use crate::pipeline::{Pipeline, Significance};
use crate::query::{
    Context, Object, Query, count, flag, known, many, number, object, single, text,
};
use crate::value;

/// The options that say how to split work and how to approximate, which this does not.
const TUNING: [&str; 4] = ["shard_size", "execution_hint", "collect_mode", "precision"];

impl Tree {
    /// Reads the aggregations of a search for `query`.
    pub fn parse(context: &Context, json: &Json, query: &Query, typed_keys: bool) -> Result<Self> {
        let mut tree = Tree {
            searched: Some(query.clone()),
            typed_keys,
            ..Tree::default()
        };
        let mut ids = 0;
        let nodes = tree.nodes(context, json, &mut ids, &[])?;
        validate(&nodes, crate::pipeline::Parent::Root)?;
        tree.nodes = nodes;
        tree.searched = None;
        Ok(tree)
    }

    /// `above` has the kinds that this is in, the innermost last.
    fn nodes(
        &mut self,
        context: &Context,
        json: &Json,
        ids: &mut usize,
        above: &[&Kind],
    ) -> Result<Vec<Node>> {
        let mut nodes = vec![];
        for (name, body) in object(json, "aggs")? {
            if name.contains(['[', ']', '>']) {
                return Err(Error::parsing(format!("Invalid aggregation name [{name}]")));
            }
            let mut meta = None;
            let mut below = None;
            let mut kind = None;
            for (key, value) in object(body, name)? {
                match key.as_str() {
                    "meta" => meta = Some(value.clone()),
                    "aggs" | "aggregations" => below = Some(value),
                    key => match kind.replace((key, value)) {
                        None => (),
                        Some((other, _)) => {
                            return Err(Error::parsing(format!(
                                "Found two aggregation type definitions in [{name}]: [{other}] and \
                                 [{key}]"
                            )));
                        }
                    },
                }
            }
            let (typ, options) = kind.ok_or_else(|| {
                Error::parsing(format!("Missing definition for aggregation [{name}]"))
            })?;
            let id = *ids;
            *ids += 1;
            let kind = self.kind(context, name, typ, options)?;
            check_place(name, typ, &kind, above)?;
            let scope = match &kind {
                Kind::Nested { to, .. } | Kind::Around { to, .. } => *to,
                _ => context.scope,
            };
            let inner = Context { scope, ..*context };
            let children = match below {
                Some(_) if kind.is_leaf() => {
                    return Err(Error::parsing(format!(
                        "Aggregator [{name}] of type [{typ}] cannot accept sub-aggregations"
                    )));
                }
                Some(json) => {
                    let above: Vec<_> = above.iter().copied().chain([&kind]).collect();
                    self.nodes(&inner, json, ids, &above)?
                }
                None => vec![],
            };
            if matches!(kind, Kind::Sampler { .. }) && children.is_empty() {
                return Err(Error::illegal(
                    "Sampler aggregation must be used with child aggregations.",
                ));
            }
            for (order, _) in kind.order() {
                if let Order::Metric(path) = order {
                    check_order(&children, path)?;
                }
            }
            nodes.push(Node {
                name: name.clone(),
                id,
                kind,
                children,
                meta,
            });
        }
        Ok(nodes)
    }

    fn kind(&mut self, context: &Context, name: &str, kind: &str, json: &Json) -> Result<Kind> {
        if kind == "filter" {
            if context.scope > 0 {
                return Ok(Kind::Within {
                    query: Box::new(context.query(json)?),
                    scope: context.scope,
                });
            }
            self.filters.push(context.query(json)?);
            return Ok(Kind::Filter(self.filters.len() - 1));
        }
        let options = object(json, kind)?;
        if let Some(pipeline) = Pipeline::parse(kind, options)? {
            return Ok(Kind::Pipeline(pipeline));
        }
        if let Some(statistic) = Statistic::parse(context, kind, options)? {
            return Ok(Kind::Statistic(statistic));
        }
        let own = |own: &[&str]| known(options, kind, &[&VALUES[..], &TUNING[..], own].concat());
        let keyword = || FieldType::Keyword(Keyword::default());
        let any = |_: &Field| true;
        let not_a_range = |field: &Field| {
            let spatial = matches!(field.typ, FieldType::Point { .. } | FieldType::Range(..));
            !spatial
        };
        let set = |key: &str, default| options.get(key).map_or(Ok(default), |x| flag(x, key));
        let empty = |name| Kind::Unmapped {
            name,
            result: json!({ "buckets": [] }),
        };
        Ok(match kind {
            "terms" => {
                own(&[
                    "size",
                    "order",
                    "min_doc_count",
                    "shard_min_doc_count",
                    "show_term_doc_count_error",
                    "include",
                    "exclude",
                    "format",
                ])?;
                let cut = Cut::parse(options)?;
                let errors = set("show_term_doc_count_error", false)?;
                let values = Values::parse(context, kind, options, keyword(), &not_a_range)?;
                let Some(values) = values else {
                    return Ok(Kind::Unmapped {
                        name: "umterms",
                        result: json!({
                            "doc_count_error_upper_bound": 0,
                            "sum_other_doc_count": 0,
                            "buckets": [],
                        }),
                    });
                };
                Kind::Terms {
                    show: Show::parse(options, &values.typ, Zone::default())?,
                    keep: Keep::parse(context, name, options, &values.typ)?,
                    values,
                    cut,
                    errors,
                }
            }
            "multi_terms" => {
                let keys = [
                    "terms",
                    "size",
                    "order",
                    "min_doc_count",
                    "shard_size",
                    "shard_min_doc_count",
                    "show_term_doc_count_error",
                    "collect_mode",
                ];
                known(options, kind, &keys)?;
                let parts = options.get("terms").map_or(&[][..], many);
                if parts.len() < 2 {
                    return Err(Error::illegal(
                        "multi term aggregation must has at least 2 terms",
                    ));
                }
                let mut terms = vec![];
                for json in parts {
                    let options = object(json, "terms")?;
                    known(options, "terms", &[&VALUES[..], &["format"]].concat())?;
                    let values = Values::parse(context, kind, options, keyword(), &not_a_range)?;
                    let Some(values) = values else {
                        return Ok(Kind::Unmapped {
                            name: "multi_terms",
                            result: json!({
                                "doc_count_error_upper_bound": 0,
                                "sum_other_doc_count": 0,
                                "buckets": [],
                            }),
                        });
                    };
                    let show = Show::parse(options, &values.typ, Zone::default())?;
                    terms.push((values, show));
                }
                Kind::MultiTerms {
                    terms,
                    cut: Cut::parse(options)?,
                    errors: set("show_term_doc_count_error", false)?,
                }
            }
            "rare_terms" => {
                own(&["max_doc_count", "include", "exclude", "format"])?;
                let most = options.get("max_doc_count");
                let most = most.map_or(Ok(1), |x| count(x, "max_doc_count"))?;
                if !(1..=100).contains(&most) {
                    return Err(Error::illegal(
                        "[max_doc_count] must be greater than 0 and at most 100",
                    ));
                }
                let Some(values) = Values::parse(context, kind, options, keyword(), &not_a_range)?
                else {
                    return Ok(empty("umrareterms"));
                };
                if matches!(values.typ, FieldType::Double { .. }) {
                    return Err(Error::illegal(
                        "RareTerms aggregation does not support floating point fields.",
                    ));
                }
                Kind::Rare {
                    show: Show::parse(options, &values.typ, Zone::default())?,
                    keep: Keep::parse(context, name, options, &values.typ)?,
                    values,
                    most: i64::try_from(most).expect("small"),
                }
            }
            "significant_terms" | "significant_text" => {
                self.significant(context, name, kind, options)?
            }
            "range" | "date_range" | "geo_distance" => ranges(context, kind, options)?,
            "ip_range" => address_ranges(context, options)?,
            "histogram" => {
                own(&[
                    "interval",
                    "offset",
                    "min_doc_count",
                    "extended_bounds",
                    "hard_bounds",
                    "keyed",
                    "order",
                    "format",
                ])?;
                let interval = options.get("interval");
                let interval = interval.map_or(Ok(0.0), |x| number(x, "interval"))?;
                if interval <= 0.0 {
                    return Err(Error::illegal(
                        "[interval] must be >0 for histogram aggregation",
                    ));
                }
                let offset = options.get("offset");
                let rounding = Rounding {
                    interval: Interval::Number(interval),
                    zone: Zone::default(),
                    shift: offset.map_or(Ok(0.0), |x| number(x, "offset"))?,
                };
                let accepts = |field: &Field| is_number(field) || crate::aggs::is_range(&field.typ);
                let values = Values::parse(context, kind, options, double(), &accepts)?;
                let typ = values
                    .as_ref()
                    .map(|values| crate::aggs::element(&values.typ));
                let show = Show::parse(options, &typ.unwrap_or_else(double), Zone::default())?;
                let bound = |x: &Json| number(x, "bounds");
                histogram("histogram", options, values, rounding, show, &bound)?
            }
            "date_histogram" => {
                own(&[
                    "interval",
                    "calendar_interval",
                    "fixed_interval",
                    "time_zone",
                    "offset",
                    "min_doc_count",
                    "extended_bounds",
                    "hard_bounds",
                    "keyed",
                    "order",
                    "format",
                ])?;
                let zone = zone(options)?;
                let rounding = Rounding {
                    interval: calendar(options)?,
                    zone,
                    shift: shift(options)?,
                };
                let values = Values::parse(context, kind, options, FieldType::Date, &is_time)?;
                let typ = values
                    .as_ref()
                    .map(|values| crate::aggs::element(&values.typ));
                let show = Show::parse(options, &typ.unwrap_or(FieldType::Date), zone)?;
                let format = format(options)?;
                let bound = |x: &Json| match x {
                    Json::Number(_) => number(x, "bounds"),
                    x => {
                        let date = format.read(&text(x, "bounds")?, context.now, false, zone);
                        Ok(float(date?))
                    }
                };
                histogram("date_histogram", options, values, rounding, show, &bound)?
            }
            "auto_date_histogram" => {
                own(&["buckets", "time_zone", "format", "minimum_interval"])?;
                let buckets = options.get("buckets");
                let buckets = buckets.map_or(Ok(10), |x| count(x, "buckets"))?;
                let most = crate::aggs::MAX_BUCKETS / 30;
                if buckets == 0 || buckets > most {
                    return Err(Error::illegal(format!(
                        "buckets must be greater than 0 and less than {} for [{name}]",
                        most + 1
                    )));
                }
                let least = options.get("minimum_interval").filter(|x| !x.is_null());
                let least = least.map(|x| text(x, "minimum_interval")).transpose()?;
                let least = match least.as_deref() {
                    None => 0,
                    Some(unit) => {
                        let names = ["second", "minute", "hour", "day", "month", "year"];
                        let found = names.iter().position(|name| *name == unit);
                        found.ok_or_else(|| {
                            Error::illegal(format!(
                                "minimum_interval must be one of [year, month, day, hour, minute, \
                                 second], found [{unit}]"
                            ))
                        })?
                    }
                };
                let zone = zone(options)?;
                let values = Values::parse(context, kind, options, FieldType::Date, &is_time)?;
                let typ = values.as_ref().map(|values| values.typ.clone());
                if typ.as_ref().is_some_and(crate::aggs::is_range) {
                    return Err(Error::illegal(
                        "ranges are not supported for aggregation [auto_date_histogram]",
                    ));
                }
                Kind::Auto {
                    show: Show::parse(options, &typ.unwrap_or(FieldType::Date), zone)?,
                    values,
                    buckets: i64::try_from(buckets).expect("small"),
                    zone,
                    least: least.min(LEVELS.len() - 1),
                }
            }
            "variable_width_histogram" => {
                own(&["buckets", "initial_buffer"])?;
                let buckets = options.get("buckets");
                let buckets = buckets.map_or(Ok(10), |x| count(x, "buckets"))?;
                if buckets == 0 || buckets > 50_000 {
                    return Err(Error::illegal(format!(
                        "buckets must be greater than [0] and at most [50000] for [{name}]"
                    )));
                }
                match Values::parse(context, kind, options, double(), &is_number)? {
                    Some(values) => Kind::Clusters {
                        show: Show::parse(options, &values.typ, Zone::default())?,
                        values,
                        buckets,
                    },
                    None => empty("variable_width_histogram"),
                }
            }
            "missing" => {
                own(&[])?;
                Kind::Missing(Values::parse(context, kind, options, double(), &any)?)
            }
            "filters" => {
                if context.scope > 0 {
                    return Err(Error::unsupported("[filters] of nested documents"));
                }
                known(
                    options,
                    kind,
                    &["filters", "other_bucket", "other_bucket_key"],
                )?;
                let first = self.filters.len();
                let names = match options.get("filters") {
                    Some(Json::Object(filters)) => {
                        let mut named: Vec<_> = filters.iter().collect();
                        named.sort_by_key(|(name, _)| *name);
                        for (_, filter) in &named {
                            self.filters.push(context.query(filter)?);
                        }
                        Some(named.into_iter().map(|(name, _)| name.clone()).collect())
                    }
                    Some(Json::Array(filters)) => {
                        for filter in filters {
                            self.filters.push(context.query(filter)?);
                        }
                        None
                    }
                    _ => return Err(Error::parsing("[filters] cannot be null or empty")),
                };
                let count = self.filters.len() - first;
                if count == 0 {
                    return Err(Error::parsing("[filters] cannot be null or empty"));
                }
                let key = options.get("other_bucket_key").filter(|x| !x.is_null());
                let key = key.map(|x| text(x, "other_bucket_key")).transpose()?;
                let other = set("other_bucket", key.is_some())?;
                Kind::Filters {
                    first,
                    names,
                    count,
                    other: other.then(|| key.unwrap_or_else(|| "_other_".into())),
                }
            }
            "global" => {
                known(options, kind, &[])?;
                Kind::Global
            }
            "sampler" => {
                known(options, kind, &["shard_size"])?;
                Kind::Sampler {
                    size: sample(options)?,
                    diverse: None,
                    scope: context.scope,
                }
            }
            "diversified_sampler" => {
                own(&["max_docs_per_value"])?;
                let most = options.get("max_docs_per_value");
                let most = most.map_or(Ok(1), |x| count(x, "max_docs_per_value"))?;
                if most == 0 {
                    return Err(Error::illegal(
                        "[maxDocsPerValue] must be greater than or equal to 1.",
                    ));
                }
                match Values::parse(context, kind, options, keyword(), &not_a_range)? {
                    Some(values) => Kind::Sampler {
                        size: sample(options)?,
                        diverse: Some((values, most)),
                        scope: context.scope,
                    },
                    None => Kind::Unmapped {
                        name: "unmapped_sampler",
                        result: json!({ "doc_count": 0 }),
                    },
                }
            }
            "composite" => composite(context, options)?,
            "geohash_grid" | "geotile_grid" => {
                known(
                    options,
                    kind,
                    &[
                        "field",
                        "missing",
                        "precision",
                        "size",
                        "shard_size",
                        "bounds",
                    ],
                )?;
                let size = options.get("size");
                let size = size.map_or(Ok(10_000), |x| count(x, "size"))?;
                if size == 0 {
                    return Err(Error::illegal("[size] must be greater than 0."));
                }
                let compute = match kind {
                    "geotile_grid" => Compute::GeoTileKey {
                        precision: zoom(options)?,
                    },
                    _ => Compute::GeoHash {
                        precision: geohash_precision(options)?,
                    },
                };
                let point = FieldType::Point { cartesian: false };
                let accepts = |field: &Field| field.typ == point;
                let bounds = Bounds::parse(options)?;
                match Values::parse(context, kind, options, point.clone(), &accepts)? {
                    Some(values) => Kind::Grid {
                        values,
                        compute,
                        size,
                        bounds,
                    },
                    None if kind == "geotile_grid" => empty("geotile_grid"),
                    None => empty("geohash_grid"),
                }
            }
            "nested" => {
                known(options, kind, &["path"])?;
                let path = options.get("path");
                let path = path.map_or(Ok(String::new()), |x| text(x, "path"))?;
                let from = context.scope;
                let below = |mut scope: usize| {
                    while scope != from && scope > 0 {
                        scope = context.index.nested[scope - 1].parent;
                    }
                    scope == from
                };
                match context.index.scope(&path) {
                    Some(to) if to != from && below(to) => Kind::Nested { from, to },
                    _ => Kind::Empty("nested"),
                }
            }
            "reverse_nested" => {
                known(options, kind, &["path"])?;
                let from = context.scope;
                let path = options.get("path").map(|x| text(x, "path")).transpose()?;
                let to = match path {
                    None => 0,
                    Some(path) => {
                        let scope = context.index.scope(&path);
                        scope.ok_or_else(|| Error::illegal(format!("[{path}] is not nested")))?
                    }
                };
                match from {
                    // The index has no such documents, or the request has no [nested] around this.
                    0 => Kind::Empty("reverse_nested"),
                    from => Kind::Around { from, to },
                }
            }
            "children" | "parent" => {
                known(options, kind, &["type"])?;
                let name = options.get("type");
                let name = name.map_or(Ok(String::new()), |x| text(x, "type"))?;
                let relations = context.index.join().map(|(_, relations)| relations);
                let known = relations.is_some_and(|relations| {
                    relations.values().flatten().any(|child| *child == name)
                });
                match (known && context.scope == 0, kind) {
                    (false, "parent") => Kind::Empty("parent"),
                    (false, _) => Kind::Empty("children"),
                    (true, "parent") => Kind::Parents,
                    (true, _) => Kind::Children(name),
                }
            }
            "adjacency_matrix" => {
                known(options, kind, &["filters", "separator"])?;
                if context.scope > 0 {
                    return Err(Error::unsupported("[adjacency_matrix] of nested documents"));
                }
                let filters = options
                    .get("filters")
                    .and_then(|filters| filters.as_object())
                    .filter(|filters| !filters.is_empty())
                    .ok_or_else(|| Error::parsing("[filters] cannot be null or empty"))?;
                let mut named: Vec<_> = filters.iter().collect();
                named.sort_by_key(|(name, _)| *name);
                let first = self.filters.len();
                let mut names = vec![];
                for (name, filter) in named {
                    names.push(name.clone());
                    self.filters.push(context.query(filter)?);
                }
                let separator = options.get("separator").map(|x| text(x, "separator"));
                Kind::Adjacency {
                    first,
                    names,
                    separator: separator.transpose()?.unwrap_or_else(|| "&".into()),
                }
            }
            "top_hits" => {
                known(options, kind, &page::KEYS)?;
                let searched = self.searched.as_ref().expect("there while parsing");
                let page = Page::parse(context, options, searched, 3)?;
                Kind::Hits(vec![Arc::new(page)])
            }
            "geohex_grid" | "scripted_metric" => {
                return Err(Error::unsupported(format!("the aggregation [{kind}]")));
            }
            _ => return metric(context, kind, options),
        })
    }

    fn significant(
        &self,
        context: &Context,
        name: &str,
        kind: &str,
        options: &Object,
    ) -> Result<Kind> {
        let whole = kind == "significant_terms";
        for refused in ["source_fields", "filter_duplicate_text"] {
            // Without filtering, the second is the default.
            if !whole && options.get(refused).is_some_and(|x| *x != json!(false)) {
                return Err(Error::unsupported(format!("[{refused}] of [{kind}]")));
            }
        }
        let own = [
            "field",
            "size",
            "min_doc_count",
            "shard_min_doc_count",
            "include",
            "exclude",
            "background_filter",
            "shard_size",
        ];
        let more: &[&str] = match whole {
            true => &["format", "execution_hint", "value_type"],
            false => &["source_fields", "filter_duplicate_text"],
        };
        known(
            options,
            kind,
            &[&own[..], more, &Significance::NAMES[..]].concat(),
        )?;
        let heuristic = Significance::parse(options)?;
        let size = options.get("size").map_or(Ok(10), |x| count(x, "size"))?;
        if size == 0 {
            return Err(Error::illegal("[size] must be greater than 0."));
        }
        let least = |key: &str, default| options.get(key).map_or(Ok(default), |x| count(x, key));
        let minimum = least("min_doc_count", 3)?.max(least("shard_min_doc_count", 0)?);
        let background = options.get("background_filter").filter(|x| !x.is_null());
        let background = background.map(|json| context.query(json)).transpose()?;
        let empty = Kind::Unmapped {
            name: "umsigterms",
            result: json!({ "buckets": [] }),
        };
        let values = if whole {
            let keyword = FieldType::Keyword(Keyword::default());
            let accepts = |field: &Field| {
                !matches!(field.typ, FieldType::Point { .. } | FieldType::Range(..))
            };
            match Values::parse(context, kind, options, keyword, &accepts)? {
                Some(values) if matches!(values.typ, FieldType::Double { .. }) => {
                    return Err(Error::illegal(
                        "No support for examining floating point numerics",
                    ));
                }
                Some(values) => values,
                None => return Ok(empty),
            }
        } else {
            let field = options.get("field");
            let field = field.ok_or_else(|| Error::illegal("[field] must not be null"))?;
            let field = text(field, "field")?;
            let found = context.index.field(&field);
            let Some((i, found)) = found.filter(|(_, f)| f.scope == context.scope) else {
                return Ok(empty);
            };
            if !matches!(found.typ, FieldType::Text(_) | FieldType::Keyword(_)) {
                return Err(Error::illegal(format!(
                    "Field [{field}] of type [{}] is not supported for aggregation [{kind}]",
                    found.type_name()
                )));
            }
            if !found.has_column() {
                return Err(Error::unsupported(format!(
                    "[{kind}] on [{field}], whose index has no positions,"
                )));
            }
            Values::words(i, &found.typ, context.scope)
        };
        Ok(Kind::Significant {
            show: Show::parse(options, &values.typ, Zone::default())?,
            keep: Keep::parse(context, name, options, &values.typ)?,
            values,
            size,
            minimum: i64::try_from(minimum).unwrap_or(i64::MAX),
            heuristic,
            background: background.map(|query| (Box::new(query), context.scope)),
            text: !whole,
        })
    }
}

fn metric(context: &Context, kind: &str, options: &Object) -> Result<Kind> {
    let metric = match kind {
        "min" => Metric::Min,
        "max" => Metric::Max,
        "avg" => Metric::Avg,
        "sum" => Metric::Sum,
        "stats" => Metric::Stats,
        "extended_stats" => Metric::ExtendedStats,
        "value_count" => Metric::ValueCount,
        "cardinality" => Metric::Cardinality,
        _ => {
            return Err(Error::parsing(format!("Unknown aggregation type [{kind}]")));
        }
    };
    let own: &[&str] = match metric {
        Metric::Cardinality => &["precision_threshold", "execution_hint"],
        Metric::ExtendedStats => &["format", "sigma"],
        _ => &["format"],
    };
    known(options, kind, &[&VALUES[..], own].concat())?;
    let counts = matches!(metric, Metric::ValueCount | Metric::Cardinality);
    let accepts = |field: &Field| counts || is_number(field);
    let default = match counts {
        true => FieldType::Keyword(Keyword::default()),
        false => double(),
    };
    let values = Values::parse(context, kind, options, default, &accepts)?;
    let show = match (&values, counts) {
        (_, true) => Show::Plain,
        (Some(values), _) => Show::parse(options, &values.typ, Zone::default())?,
        (None, _) => Show::parse(options, &double(), Zone::default())?,
    };
    let sigma = options
        .get("sigma")
        .map_or(Ok(2.0), |x| number(x, "sigma"))?;
    if sigma < 0.0 {
        return Err(Error::illegal(
            "[sigma] must be greater than or equal to 0.",
        ));
    }
    Ok(Kind::Metric {
        metric,
        values,
        show,
        sigma,
    })
}

/// Checks whether an aggregation can be where it is.
fn check_place(name: &str, typ: &str, kind: &Kind, above: &[&Kind]) -> Result<()> {
    let nested = |kind: &&&Kind| matches!(kind, Kind::Nested { .. } | Kind::Empty("nested"));
    match kind {
        Kind::Global if !above.is_empty() => Err(Error::illegal(format!(
            "Aggregation [{name}] cannot have a global sub-aggregation. Global aggregations can \
             only be defined as top level aggregations"
        ))),
        Kind::Around { .. } | Kind::Empty("reverse_nested")
            if above.iter().find(nested).is_none() =>
        {
            Err(Error::illegal(format!(
                "Reverse nested aggregation [{name}] can only be used inside a [nested] aggregation"
            )))
        }
        Kind::Composite { .. } if above.iter().any(|kind| kind.has_many_buckets()) => {
            Err(Error::illegal(
                "[composite] aggregation cannot be used with a parent aggregation that has more \
                 than one bucket",
            ))
        }
        Kind::Clusters { .. } if above.iter().any(|kind| kind.has_many_buckets()) => {
            Err(Error::illegal(format!(
                "[{typ}] cannot be nested inside an aggregation that collects more than a single \
                 bucket."
            )))
        }
        _ => Ok(()),
    }
}

/// Checks that a path leads to a number, from a bucket with these aggregations.
fn check_order(nodes: &[Node], path: &str) -> Result<()> {
    let bad = |reason: String| {
        Err(Error::illegal(format!(
            "Invalid aggregation order path [{path}]. {reason}"
        )))
    };
    let steps: Vec<_> = path.split('>').map(str::trim).collect();
    let mut level = nodes;
    for (i, step) in steps.iter().enumerate() {
        let last = i + 1 == steps.len();
        let split = step
            .strip_suffix(']')
            .and_then(|step| step.split_once('['))
            .or_else(|| step.rsplit_once('.'))
            .filter(|_| last);
        let (name, property) = match split {
            Some((name, property)) => (name, Some(property)),
            None => (*step, None),
        };
        let found = level.iter().find(|node| node.name == name);
        let found = found.filter(|node| !matches!(node.kind, Kind::Pipeline(_)));
        let Some(node) = found else {
            return bad(format!(
                "The provided aggregation [{name}] either does not exist, or is a pipeline \
                 aggregation and cannot be used to sort the buckets."
            ));
        };
        if node.kind.has_many_buckets() || (!last && node.kind.is_leaf()) {
            return bad(format!(
                "Buckets can only be sorted on a sub-aggregator path that is built out of zero or \
                 more single-bucket aggregations within the path and a final single-bucket or a \
                 metrics aggregation at the path end. [{name}] is not single-bucket."
            ));
        }
        if !last {
            level = &node.children;
            continue;
        }
        let several = match &node.kind {
            Kind::Metric { metric, .. } => match metric {
                Metric::Stats => &["count", "min", "max", "avg", "sum"][..],
                Metric::ExtendedStats => &[
                    "count",
                    "min",
                    "max",
                    "avg",
                    "sum",
                    "sum_of_squares",
                    "variance",
                    "variance_population",
                    "variance_sampling",
                    "std_deviation",
                    "std_deviation_population",
                    "std_deviation_sampling",
                ],
                _ => &[],
            },
            Kind::Statistic(Statistic::Percentiles { .. } | Statistic::Ranks { .. }) => {
                if property.and_then(|x| x.parse::<f64>().ok()).is_none() {
                    return bad("A percentile must be specified.".into());
                }
                continue;
            }
            Kind::Statistic(Statistic::MedianDeviation { .. } | Statistic::WeightedAvg { .. }) => {
                &[]
            }
            Kind::Statistic(_) => {
                return bad(format!("[{name}] does not have a number to sort by."));
            }
            _ => {
                if property.is_some_and(|property| property != "doc_count") {
                    return bad(format!(
                        "Ordering on a single-bucket aggregation can only be done on its \
                         doc_count. Either drop the key (a la \"{name}\") or change it to \
                         \"doc_count\" (a la \"{name}.doc_count\")"
                    ));
                }
                continue;
            }
        };
        match property {
            None if several.is_empty() => (),
            Some("value") if several.is_empty() => (),
            None => {
                return bad(
                    "When ordering on a multi-value metrics aggregation a metric name must be \
                     specified."
                        .into(),
                );
            }
            Some(property) if several.contains(&property) => (),
            Some(property) => {
                return bad(format!(
                    "Unknown metric name [{property}] on multi-value metrics aggregation [{name}]"
                ));
            }
        }
    }
    Ok(())
}

impl Cut {
    fn parse(options: &Object) -> Result<Self> {
        let size = options.get("size").map_or(Ok(10), |x| count(x, "size"))?;
        if size == 0 {
            return Err(Error::illegal("[size] must be greater than 0."));
        }
        let least = |key: &str, default| {
            let least = options.get(key).map_or(Ok(default), |x| count(x, key))?;
            i64::try_from(least).map_err(|e| Error::illegal(e.to_string()))
        };
        // The second is for the counts of a shard, of which there is only one here.
        let minimum = least("min_doc_count", 1)?.max(least("shard_min_doc_count", 0)?);
        Ok(Cut {
            size,
            minimum,
            order: orders(options, (Order::Count, false))?,
        })
    }
}

/// Reads the order of buckets, which always ends with the key.
fn orders(options: &Object, default: (Order, bool)) -> Result<Vec<(Order, bool)>> {
    let mut order = vec![];
    for item in options.get("order").map_or(&[][..], many) {
        for (key, direction) in object(item, "order")? {
            let ascending = match text(direction, "order")?.to_lowercase().as_str() {
                "asc" => true,
                "desc" => false,
                other => {
                    return Err(Error::parsing(format!("Unknown order direction [{other}]")));
                }
            };
            let key = match key.as_str() {
                "_count" => Order::Count,
                "_key" | "_term" | "_time" => Order::Key,
                path => Order::Metric(path.into()),
            };
            order.push((key, ascending));
        }
    }
    if order.is_empty() {
        order.push(default);
    }
    if !order.iter().any(|(key, _)| *key == Order::Key) {
        order.push((Order::Key, true));
    }
    Ok(order)
}

fn is_time(field: &Field) -> bool {
    use mz_ddir_client::Bounds;
    matches!(
        field.typ,
        FieldType::Date
            | FieldType::Long(_)
            | FieldType::Double { .. }
            | FieldType::Boolean
            | FieldType::Range(Bounds::Dates, _)
    )
}

fn zone(options: &Object) -> Result<Zone> {
    let zone = options.get("time_zone").filter(|x| !x.is_null());
    let zone = zone.map(|zone| match zone {
        // A number is an offset in milliseconds.
        Json::Number(x) if x.is_i64() => Ok(Zone::Fixed(x.as_i64().expect("just checked"))),
        zone => Zone::parse(&text(zone, "time_zone")?),
    });
    Ok(zone.transpose()?.unwrap_or_default())
}

fn format(options: &Object) -> Result<Format> {
    let format = options.get("format").filter(|x| !x.is_null());
    let format = format.map(|x| Format::parse(&text(x, "format")?));
    Ok(format.transpose()?.unwrap_or_default())
}

/// The `offset` of a histogram of dates, in milliseconds.
fn shift(options: &Object) -> Result<f64> {
    match options.get("offset") {
        None | Some(Json::Null) => Ok(0.0),
        Some(Json::String(text)) => {
            let (sign, length) = match text.strip_prefix('-') {
                Some(length) => (-1.0, length),
                None => (1.0, text.strip_prefix('+').unwrap_or(text)),
            };
            let length = dates::duration(length);
            let length = length.ok_or_else(|| {
                Error::illegal(format!(
                    "failed to parse setting [DateHistogramAggregationBuilder.parseOffset] with \
                     value [{text}] as a time value"
                ))
            })?;
            Ok(sign * float(length))
        }
        Some(x) => number(x, "offset"),
    }
}

/// Reads the interval of a histogram of dates.
fn calendar(options: &Object) -> Result<Interval> {
    let typed = |key: &str| options.get(key).map(|x| text(x, key)).transpose();
    let calendar = typed("calendar_interval")?;
    let fixed = typed("fixed_interval")?;
    let either = typed("interval")?;
    let bad = |name: &str| {
        Error::illegal(format!(
            "The supplied interval [{name}] could not be parsed as a calendar interval."
        ))
    };
    let length = |name: &str| {
        let length = dates::duration(name).filter(|length| *length > 0);
        length.map(Interval::Fixed).ok_or_else(|| bad(name))
    };
    Ok(match (calendar, fixed, either) {
        (Some(name), None, None) => {
            Interval::Calendar(Unit::calendar(&name).ok_or_else(|| bad(&name))?)
        }
        (None, Some(name), None) => length(&name)?,
        (None, None, Some(name)) => match Unit::calendar(&name) {
            Some(unit) => Interval::Calendar(unit),
            None => length(&name)?,
        },
        _ => {
            return Err(Error::illegal(
                "Invalid interval specified, must be non-null and non-empty",
            ));
        }
    })
}

fn histogram(
    name: &'static str,
    options: &Object,
    values: Option<Values>,
    rounding: Rounding,
    show: Show,
    bound: &dyn Fn(&Json) -> Result<f64>,
) -> Result<Kind> {
    let bounds = |key: &str| {
        let Some(json) = options.get(key).filter(|x| !x.is_null()) else {
            return Ok((None, None));
        };
        let bounds = object(json, key)?;
        known(bounds, key, &["min", "max"])?;
        let end = |end: &str| bounds.get(end).filter(|x| !x.is_null()).map(bound);
        let (min, max) = (end("min").transpose()?, end("max").transpose()?);
        if let (Some(min), Some(max)) = (min, max)
            && min > max
        {
            return Err(Error::illegal(format!(
                "[{key}.min][{min}] cannot be greater than [{key}.max][{max}]"
            )));
        }
        Ok::<_, Error>((min, max))
    };
    let (extended, hard) = (bounds("extended_bounds")?, bounds("hard_bounds")?);
    let outside = |x: Option<f64>, hard: Option<f64>, sign: f64| matches!((x, hard), (Some(x), Some(hard)) if x * sign < hard * sign);
    if outside(extended.0, hard.0, 1.0) || outside(extended.1, hard.1, -1.0) {
        let shown = |(min, max): (Option<f64>, Option<f64>)| {
            let end = |x: Option<f64>| x.map_or("null".into(), java_double);
            format!("[{}--{}]", end(min), end(max))
        };
        return Err(Error::illegal(format!(
            "Extended bounds have to be inside hard bounds, hard bounds: {}, extended bounds: {}",
            shown(hard),
            shown(extended)
        )));
    }
    let minimum = options.get("min_doc_count");
    let minimum = minimum.map_or(Ok(0), |x| count(x, "min_doc_count"))?;
    let keyed = options
        .get("keyed")
        .map_or(Ok(false), |x| flag(x, "keyed"))?;
    if values.is_none() {
        return Ok(Kind::Unmapped {
            name,
            result: match keyed {
                true => json!({ "buckets": {} }),
                false => json!({ "buckets": [] }),
            },
        });
    }
    Ok(Kind::Histogram {
        values: values.expect("just checked"),
        hard: rounding.within(hard.0, hard.1),
        rounding,
        extended,
        minimum: i64::try_from(minimum).map_err(|e| Error::illegal(e.to_string()))?,
        order: orders(options, (Order::Key, true))?,
        keyed,
        show,
        name,
    })
}

fn ranges(context: &Context, kind: &str, options: &Object) -> Result<Kind> {
    let far = kind == "geo_distance";
    let own: &[&str] = match kind {
        "range" => &["ranges", "keyed", "format"],
        "date_range" => &["ranges", "keyed", "format", "time_zone"],
        _ => &["ranges", "keyed", "origin", "unit", "distance_type"],
    };
    let from_values: &[&str] = if far { &["field", "missing"] } else { &VALUES };
    known(options, kind, &[from_values, own].concat())?;
    let (values, by) = if far {
        let origin = options
            .get("origin")
            .ok_or_else(|| Error::illegal("[geo_distance] aggregation requires an [origin]"))?;
        let (lat, lon) = point(origin, "origin")?;
        let unit = options.get("unit").map(|x| text(x, "unit")).transpose()?;
        let unit = meters_in(unit.as_deref().unwrap_or("m"))?;
        let plane = options
            .get("distance_type")
            .map(|x| text(x, "distance_type"));
        let plane = match plane.transpose()?.as_deref() {
            None | Some("arc") => false,
            Some("plane") => true,
            Some(other) => {
                return Err(Error::illegal(format!("No geo distance for [{other}]")));
            }
        };
        let compute = Compute::GeoDistance {
            lat,
            lon,
            plane,
            mode: mz_search_functions::compute::Mode::Min,
        };
        let typ = FieldType::Point { cartesian: false };
        let accepts = |field: &Field| field.typ == typ;
        let values = Values::parse(context, kind, options, typ.clone(), &accepts)?;
        (values, Some((compute, unit)))
    } else {
        let default = match kind {
            "range" => double(),
            _ => FieldType::Date,
        };
        (
            Values::parse(context, kind, options, default, &is_number)?,
            None,
        )
    };
    let typ = match (&values, kind) {
        (Some(values), "range" | "date_range") => values.typ.clone(),
        (None, "date_range") => FieldType::Date,
        _ => double(),
    };
    let zone = zone(options)?;
    let show = Show::parse(options, &typ, zone)?;
    let format = match typ {
        FieldType::Date => format(options)?,
        _ => Format::default(),
    };
    let bound = |range: &Object, key: &str| {
        let bound = range.get(key).filter(|x| !x.is_null()).map(|x| match x {
            Json::String(date) if typ == FieldType::Date => {
                let date = format.read(date, context.now, false, zone)?;
                Ok(float(date))
            }
            x => number(x, key),
        });
        bound.transpose()
    };
    let ranges = options.get("ranges").map_or(&[][..], many).iter();
    let ranges = ranges.map(|json| {
        let range = object(json, "ranges")?;
        known(range, "ranges", &["key", "from", "to"])?;
        Ok(Range {
            key: range.get("key").map(|key| text(key, "key")).transpose()?,
            from: bound(range, "from")?,
            to: bound(range, "to")?,
        })
    });
    let mut ranges = ranges.collect::<Result<Vec<_>>>()?;
    if ranges.is_empty() {
        return Err(Error::illegal(format!(
            "No [ranges] specified for the [{kind}] aggregation"
        )));
    }
    let from = |range: &Range| range.from.unwrap_or(f64::NEG_INFINITY);
    let to = |range: &Range| range.to.unwrap_or(f64::INFINITY);
    ranges.sort_by(|a, b| from(a).total_cmp(&from(b)).then(to(a).total_cmp(&to(b))));
    Ok(Kind::Range {
        values,
        by,
        ranges,
        keyed: options
            .get("keyed")
            .map_or(Ok(false), |x| flag(x, "keyed"))?,
        show,
    })
}

fn address_ranges(context: &Context, options: &Object) -> Result<Kind> {
    let kind = "ip_range";
    known(options, kind, &[&VALUES[..], &["ranges", "keyed"]].concat())?;
    let ip = FieldType::Keyword(Keyword {
        kind: crate::mapping::KeywordKind::Ip,
        ..Keyword::default()
    });
    let accepts = |field: &Field| field.type_name() == "ip";
    let values = Values::parse(context, kind, options, ip, &accepts)?;
    let bad = |text: &str| Error::illegal(format!("'{text}' is not an IP string literal."));
    let mut ranges = vec![];
    for json in options.get("ranges").map_or(&[][..], many) {
        let range = object(json, "ranges")?;
        known(range, "ranges", &["key", "from", "to", "mask"])?;
        let get = |key: &str| {
            let value = range.get(key).filter(|x| !x.is_null());
            value.map(|x| text(x, key)).transpose()
        };
        let mut key = get("key")?;
        let (from, to) = match get("mask")? {
            Some(mask) => {
                if range.contains_key("from") || range.contains_key("to") {
                    return Err(Error::illegal("[mask] cannot be with [from] or [to]"));
                }
                let bounds = addresses(&mask).filter(|_| mask.contains('/'));
                let (from, last) = bounds.ok_or_else(|| {
                    Error::illegal(format!("Expected [ip/prefix] but was [{mask}]"))
                })?;
                key = key.or(Some(mask));
                let last = u128::from_str_radix(&last, 16).expect("just made");
                let to = last.checked_add(1).map(|to| format!("{to:032x}"));
                let from = Some(from).filter(|from| from.contains(|c| c != '0'));
                (from, to)
            }
            None => {
                let end = |text: Option<String>| {
                    let ends = text.map(|text| {
                        let ends = addresses(&text).filter(|(from, to)| from == to);
                        ends.map(|(from, _)| from).ok_or_else(|| bad(&text))
                    });
                    ends.transpose()
                };
                (end(get("from")?)?, end(get("to")?)?)
            }
        };
        let end = |x: &Option<String>| x.as_ref().map_or("*".into(), |x| address(x));
        ranges.push(Addresses {
            key: key.unwrap_or_else(|| format!("{}-{}", end(&from), end(&to))),
            from,
            to,
        });
    }
    if ranges.is_empty() {
        return Err(Error::illegal(
            "No [ranges] specified for the [ip_range] aggregation",
        ));
    }
    ranges.sort_by(|a, b| {
        let last = |to: &Option<String>| to.clone().unwrap_or_else(|| "g".into());
        a.from.cmp(&b.from).then(last(&a.to).cmp(&last(&b.to)))
    });
    Ok(Kind::Addresses {
        values,
        ranges,
        keyed: options
            .get("keyed")
            .map_or(Ok(false), |x| flag(x, "keyed"))?,
    })
}

fn sample(options: &Object) -> Result<usize> {
    let size = options.get("shard_size");
    match size.map_or(Ok(100), |x| count(x, "shard_size"))? {
        0 => Err(Error::illegal("[shard_size] must be greater than 0.")),
        size => Ok(size),
    }
}

/// The precision of a grid of map tiles.
fn zoom(options: &Object) -> Result<u32> {
    let precision = options.get("precision");
    let precision = precision.map_or(Ok(7), |x| match x {
        Json::String(text) => text
            .parse()
            .map_err(|_| Error::illegal(format!("For input string: \"{text}\""))),
        x => count(x, "precision"),
    })?;
    if precision > 29 {
        return Err(Error::illegal(format!(
            "Invalid geotile_grid precision of {precision}. Must be between 0 and 29."
        )));
    }
    Ok(u32::try_from(precision).expect("small"))
}

/// The length of geohashes, which can be the size of their cells instead.
fn geohash_precision(options: &Object) -> Result<u32> {
    let precision = match options.get("precision") {
        None => 5,
        Some(Json::String(text)) => match text.parse::<usize>() {
            Ok(length) => length,
            Err(_) => geohash_length(distance(&json!(text), 1.0)?),
        },
        Some(x) => count(x, "precision")?,
    };
    if !(1..=12).contains(&precision) {
        return Err(Error::illegal(format!(
            "Invalid geohash aggregation precision of {precision}. Must be between 1 and 12."
        )));
    }
    Ok(u32::try_from(precision).expect("small"))
}

/// The length of the largest geohashes whose cells are at most this large, in meters.
fn geohash_length(size: f64) -> usize {
    const EQUATOR: f64 = 2.0 * std::f64::consts::PI * 6_378_137.0;
    const POLES: f64 = std::f64::consts::PI * 6_356_752.314_245;
    let fits = |length: &u32| {
        // Each character has 5 bits, which longitude and latitude take turns to use.
        let bits = length * 5;
        let width = EQUATOR / f64::from(1u32 << bits.div_ceil(2));
        let height = POLES / f64::from(1u32 << (bits / 2));
        width.hypot(height) <= size
    };
    let length = (1..12).find(fits).unwrap_or(12);
    usize::try_from(length).expect("small")
}

impl Bounds {
    fn parse(options: &Object) -> Result<Option<Self>> {
        let Some(json) = options.get("bounds").filter(|x| !x.is_null()) else {
            return Ok(None);
        };
        let bounds = object(json, "bounds")?;
        let side = |key: &str| {
            let x = bounds.get(key);
            let x = x.ok_or_else(|| Error::parsing(format!("[bounds] needs [{key}]")))?;
            number(x, key)
        };
        let corner = |key: &str| point(bounds.get(key).expect("just checked"), key);
        if bounds.contains_key("top_left") {
            known(bounds, "bounds", &["top_left", "bottom_right"])?;
            if bounds.contains_key("bottom_right") {
                let ((top, left), (bottom, right)) = (corner("top_left")?, corner("bottom_right")?);
                return Ok(Some(Bounds {
                    top,
                    left,
                    bottom,
                    right,
                }));
            }
        }
        if bounds.contains_key("top_right") && bounds.contains_key("bottom_left") {
            known(bounds, "bounds", &["top_right", "bottom_left"])?;
            let ((top, right), (bottom, left)) = (corner("top_right")?, corner("bottom_left")?);
            return Ok(Some(Bounds {
                top,
                left,
                bottom,
                right,
            }));
        }
        known(bounds, "bounds", &["top", "left", "bottom", "right"])?;
        Ok(Some(Bounds {
            top: side("top")?,
            left: side("left")?,
            bottom: side("bottom")?,
            right: side("right")?,
        }))
    }
}

fn composite(context: &Context, options: &Object) -> Result<Kind> {
    known(options, "composite", &["sources", "size", "after"])?;
    let mut sources = Vec::<Source>::new();
    let mut unmapped = false;
    for json in options.get("sources").map_or(&[][..], many) {
        let (name, body) = single(json, "sources")?;
        if sources.iter().any(|source| source.name == name) {
            return Err(Error::illegal(format!(
                "Composite source names must be unique, found duplicates: [{name}]"
            )));
        }
        let (by, body) = single(body, name)?;
        let options = object(body, by)?;
        let own: &[&str] = match by {
            "terms" => &[],
            "histogram" => &["interval"],
            "date_histogram" => &[
                "interval",
                "calendar_interval",
                "fixed_interval",
                "time_zone",
                "offset",
                "format",
            ],
            "geotile_grid" => &["precision", "bounds"],
            other => {
                return Err(Error::parsing(format!(
                    "invalid source type: {other} for [{name}]"
                )));
            }
        };
        let keys = [
            "field",
            "script",
            "value_type",
            "order",
            "missing_bucket",
            "missing_order",
        ];
        known(options, by, &[&keys[..], own].concat())?;
        let ascending = match options.get("order") {
            None => true,
            Some(order) => match text(order, "order")?.as_str() {
                "asc" => true,
                "desc" => false,
                other => return Err(Error::illegal(format!("Unknown order [{other}]"))),
            },
        };
        let missing = options.get("missing_bucket");
        let missing = missing.map_or(Ok(false), |x| flag(x, "missing_bucket"))?;
        let first = match options.get("missing_order") {
            None => ascending,
            Some(_) if !missing => {
                return Err(Error::illegal(
                    "missing_order can only be set if missing_bucket is true",
                ));
            }
            Some(order) => match text(order, "missing_order")?.as_str() {
                "default" => ascending,
                "first" => true,
                "last" => false,
                other => return Err(Error::illegal(format!("Unknown order [{other}]"))),
            },
        };
        let rounding = |interval, zone, shift| {
            By::Interval(Rounding {
                interval,
                zone,
                shift,
            })
        };
        let point = FieldType::Point { cartesian: false };
        let accepts: &dyn Fn(&Field) -> bool = match by {
            "terms" => {
                &|field| !matches!(field.typ, FieldType::Point { .. } | FieldType::Range(..))
            }
            "histogram" => &is_number,
            "geotile_grid" => &|field| field.typ == FieldType::Point { cartesian: false },
            _ => &|field| {
                matches!(
                    field.typ,
                    FieldType::Date | FieldType::Long(_) | FieldType::Double { .. }
                )
            },
        };
        let (typ, zone, by_what) = match by {
            "terms" => (
                FieldType::Keyword(Keyword::default()),
                Zone::default(),
                By::Value,
            ),
            "histogram" => {
                let interval = options.get("interval");
                let interval = interval.map_or(Ok(0.0), |x| number(x, "interval"))?;
                if interval <= 0.0 {
                    return Err(Error::illegal(
                        "[interval] must be greater than 0 for [histogram] source",
                    ));
                }
                let by = rounding(Interval::Number(interval), Zone::default(), 0.0);
                (double(), Zone::default(), by)
            }
            "geotile_grid" => {
                let by = By::Tile(zoom(options)?, Bounds::parse(options)?);
                (point.clone(), Zone::default(), by)
            }
            _ => {
                let zone = zone(options)?;
                let by = rounding(calendar(options)?, zone, shift(options)?);
                (FieldType::Date, zone, by)
            }
        };
        let values = Values::parse(context, by, options, typ.clone(), accepts)?;
        unmapped |= values.is_none() && !missing;
        let typ = values.as_ref().map_or(typ, |values| values.typ.clone());
        let format = match options.contains_key("format") {
            true => Some(format(options)?),
            false => None,
        };
        let show = match typ {
            FieldType::Point { .. } => Show::Plain,
            ref typ => Show::parse(&Object::new(), typ, zone)?,
        };
        sources.push(Source {
            name: name.into(),
            values,
            typ,
            by: by_what,
            show,
            format,
            zone,
            ascending,
            missing: missing.then_some(first),
        });
    }
    if sources.is_empty() {
        return Err(Error::illegal(
            "Composite [sources] cannot be null or empty",
        ));
    }
    let size = options.get("size").map_or(Ok(10), |x| count(x, "size"))?;
    if size == 0 {
        return Err(Error::illegal("[size] must be greater than 0."));
    }
    let after = options.get("after").filter(|x| !x.is_null()).map(|after| {
        let after = object(after, "after")?;
        if after.len() != sources.len() {
            return Err(Error::illegal(format!(
                "[after] has {} value(s) but [sources] has {}",
                after.len(),
                sources.len()
            )));
        }
        let mut literal = "()".to_string();
        for source in &sources {
            let value = after.get(&source.name).ok_or_else(|| {
                Error::illegal(format!("Missing value for [after.{}]", source.name))
            })?;
            literal = format!("({literal}, {})", source.literal(context, value)?);
        }
        Ok::<_, Error>(literal)
    });
    let after = after.transpose()?;
    if unmapped {
        return Ok(Kind::Unmapped {
            name: "composite",
            result: json!({ "buckets": [] }),
        });
    }
    Ok(Kind::Composite {
        size,
        after,
        sources,
    })
}

/// The name of a map tile, from its [`Compute::GeoTileKey`].
pub fn tile(zoom: u32, key: &value::Value) -> Result<String> {
    let text = key.text()?;
    let parts = text.split('/').map(|part| part.trim_start_matches('0'));
    let parts = parts.map(|part| if part.is_empty() { "0" } else { part });
    let parts: Vec<_> = parts.collect();
    Ok(format!("{zoom}/{}", parts.join("/")))
}

impl Source {
    /// The part of a key for a value that a response had.
    fn literal(&self, context: &Context, json: &Json) -> Result<String> {
        if json.is_null() {
            let first = self.missing.ok_or_else(|| {
                Error::illegal(format!(
                    "Invalid value for [after.{}], expected comparable, got [null]",
                    self.name
                ))
            })?;
            return Ok(self.absent(first));
        }
        let literal = match &self.by {
            By::Value => constant("after", &self.typ, json, context.now)?,
            By::Interval(rounding) => {
                let x = match (json, &self.format) {
                    (Json::String(date), Some(format)) => {
                        float(format.read(date, context.now, false, self.zone)?)
                    }
                    (Json::String(text), None) if self.typ == FieldType::Date => {
                        return Err(Error::illegal(format!("For input string: \"{text}\"")));
                    }
                    (json, _) => number(json, "after")?,
                };
                rounding.key_of(x).to_string()
            }
            By::Tile(..) => {
                let tile = text(json, "after")?;
                let parts = tile.split('/').map(|part| part.parse::<u32>().ok());
                let parts: Option<Vec<_>> = parts.collect();
                let Some([_, x, y]) = parts.as_deref() else {
                    return Err(Error::illegal(format!(
                        "Invalid geotile_grid hash string of {tile}. Must be three integers in a \
                         form \"zoom/x/y\"."
                    )));
                };
                value::list(value::bytes(&format!("{x:09}/{y:09}")))
            }
        };
        Ok(match (self.ascending, self.shape()) {
            (true, _) => format!("(0, {literal})"),
            (false, "List(List(int))") => {
                format!("(0, ({literal} map (c -> (255, c) sub), [256]) append)")
            }
            (false, _) => match literal.strip_prefix('-') {
                Some(positive) => format!("(0, {positive})"),
                None => format!("(0, -{literal})"),
            },
        })
    }

    /// The shape of a list of keys.
    pub fn shape(&self) -> &'static str {
        match &self.by {
            By::Value => shape(&self.typ),
            By::Interval(_) => "List(int)",
            By::Tile(..) => "List(List(int))",
        }
    }

    /// The part of a key for documents without a value.
    pub fn absent(&self, first: bool) -> String {
        let zero = match self.shape() {
            "List(int)" => "0",
            "List(float)" => "0.0",
            _ => "[] : List(int)",
        };
        format!("({}, {zero})", if first { -1 } else { 1 })
    }

    /// The value for a part of a key.
    pub fn shown(&self, part: &value::Value) -> Result<Json> {
        use value::Value;
        let [flag, key] = part.fields()?;
        if flag.int()? != 0 {
            return Ok(Json::Null);
        }
        let key = match (self.ascending, key) {
            (true, key) => key.clone(),
            (false, Value::Int(x)) => Value::Int(-x),
            (false, Value::Float(x)) => Value::Float(-x),
            (false, text) => value::turned(text)?.as_str().into(),
        };
        Ok(match &self.by {
            By::Value => match (&self.typ, &key) {
                (FieldType::Boolean, Value::Int(x)) => json!(*x != 0),
                _ => self.show.key(&key)?.0,
            },
            By::Interval(rounding) => {
                let start = rounding.start(key.int()?);
                match (&self.format, rounding.interval) {
                    (Some(format), _) => json!(format.show(integer(start), self.zone)),
                    (None, Interval::Number(_)) => json!(start),
                    (None, _) => json!(integer(start)),
                }
            }
            By::Tile(zoom, _) => {
                json!(tile(*zoom, &key)?)
            }
        })
    }
}
