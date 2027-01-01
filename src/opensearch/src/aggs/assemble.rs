// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Nests the outputs of a program as a response needs them.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use mz_search_functions::compute::Compute;
use serde_json::{Map, Value as Json, json};

use crate::aggs::compile::{SEVERAL, hits_of};
use crate::aggs::parse::tile;
use crate::aggs::rounding::{LEVELS, integer, level};
use crate::aggs::values::{Show, java_double};
use crate::aggs::{Kind, MAX_BUCKETS, Metric, Node, Order, Tree, pipelines, too_many_buckets};
use crate::error::{Error, Result};
use crate::mapping::{FieldType, address};
use crate::page;
use crate::pipeline::{self, Gap, Scripts, significance};
use crate::query::Context;
use crate::value::{Answer, Value};

type Bucket = Map<String, Json>;

impl Tree {
    /// The part of a response about aggregations.
    ///
    /// The contexts are those that the trees of the indexes were parsed with.
    pub fn assemble(&self, contexts: &[&Context], answer: &Answer) -> Result<Json> {
        let mut outputs = BTreeMap::new();
        for (name, rows) in &answer.outputs {
            if name == SEVERAL && !rows.is_empty() {
                return Err(Error::illegal(
                    "Sample diversifying key must be a single valued-field",
                ));
            }
            let Some(name) = name.strip_prefix("agg_") else {
                continue;
            };
            if rows.len() > MAX_BUCKETS {
                return Err(too_many_buckets());
            }
            let mut by_path = BTreeMap::<Value, Vec<(Value, Value)>>::new();
            for (key, value, _) in rows {
                // A row about a bucket belongs to the parent of the bucket.
                let (path, key) = match name.strip_prefix("buckets") {
                    Some(_) => {
                        let [path, key] = key.fields()?;
                        (path.clone(), key.clone())
                    }
                    None => (key.clone(), root()),
                };
                let rows = by_path.entry(path).or_default();
                rows.push((key, value.clone()));
            }
            outputs.insert(name, by_path);
        }
        let mut hits = BTreeMap::new();
        read_hits(&self.nodes, contexts, answer, &mut hits)?;
        let assembly = Assembly { outputs, hits };
        let mut result = assembly.nodes(&self.nodes, &root(), true, &mut 0)?;
        if self.typed_keys {
            assembly.typed(&self.nodes, &mut result);
        }
        Ok(result)
    }
}

fn root() -> Value {
    Value::unit()
}

impl Scripts for Assembly<'_> {
    fn run(&self, script: &Json, params: &BTreeMap<String, Json>) -> Result<Json> {
        crate::functions::run(script, params)
    }
}

struct Assembly<'a> {
    /// The rows of each output by the path that they belong to, each with a key if it is a bucket.
    outputs: BTreeMap<&'a str, BTreeMap<Value, Vec<(Value, Value)>>>,
    /// The hits of each node by the path that they belong to.
    hits: BTreeMap<usize, BTreeMap<Value, Json>>,
}

fn read_hits(
    nodes: &[Node],
    contexts: &[&Context],
    answer: &Answer,
    hits: &mut BTreeMap<usize, BTreeMap<Value, Json>>,
) -> Result<()> {
    for node in nodes {
        if let Kind::Hits(pages) = &node.kind {
            let parts = pages.iter().zip(contexts).enumerate();
            let parts = parts.map(|(i, (page, context))| (&**page, *context, hits_of(node, i)));
            let found = page::read(&parts.collect::<Vec<_>>(), answer)?;
            hits.insert(node.id, found);
        }
        read_hits(&node.children, contexts, answer, hits)?;
    }
    Ok(())
}

impl Assembly<'_> {
    /// The rows of an output of a node about a path.
    fn rows(&self, output: &str, node: &Node, path: &Value) -> &[(Value, Value)] {
        let rows = self.outputs.get(format!("{output}{}", node.id).as_str());
        rows.and_then(|rows| rows.get(path))
            .map_or(&[], |rows| rows)
    }

    /// The only row of an output of a node about a path.
    fn row(&self, output: &str, node: &Node, path: &Value) -> Option<&Value> {
        self.rows(output, node, path)
            .first()
            .map(|(_, value)| value)
    }

    /// The results of a level. `some` says whether any documents are in the bucket.
    fn nodes(&self, nodes: &[Node], path: &Value, some: bool, buckets: &mut usize) -> Result<Json> {
        let mut out = Map::new();
        for node in nodes {
            if let Kind::Pipeline(_) = node.kind {
                continue;
            }
            let mut result = self.node(node, path, some, buckets)?;
            self.pipelines(&node.children, &mut result)?;
            if let Some(meta) = &node.meta {
                result["meta"] = meta.clone();
            }
            out.insert(node.name.clone(), result);
        }
        for (name, pipeline, meta) in pipelines(nodes)? {
            if pipeline.is_sibling() {
                let mut result = pipeline.sibling(&out)?;
                if let Some(meta) = meta {
                    result["meta"] = meta.clone();
                }
                out.insert(name.clone(), result);
            }
        }
        Ok(Json::Object(out))
    }

    /// Runs what is in the buckets of an aggregation and depends on more than one of them.
    fn pipelines(&self, children: &[Node], result: &mut Json) -> Result<()> {
        const NAME: &str = "\0name";
        let own = pipelines(children)?.into_iter();
        let own: Vec<_> = own
            .filter(|(_, pipeline, _)| !pipeline.is_sibling())
            .collect();
        if own.is_empty() {
            return Ok(());
        }
        let Some(found) = result.get_mut("buckets") else {
            return Ok(());
        };
        let keyed = found.is_object();
        let mut list: Vec<Map<String, Json>> = match found.take() {
            Json::Object(named) => named
                .into_iter()
                .filter_map(|(name, bucket)| match bucket {
                    Json::Object(mut bucket) => {
                        bucket.insert(NAME.into(), json!(name));
                        Some(bucket)
                    }
                    _ => None,
                })
                .collect(),
            Json::Array(list) => list
                .into_iter()
                .filter_map(|bucket| match bucket {
                    Json::Object(bucket) => Some(bucket),
                    _ => None,
                })
                .collect(),
            _ => vec![],
        };
        for (name, pipeline, _) in own {
            pipeline.within(name, &mut list, self)?;
        }
        *found = match keyed {
            false => json!(list),
            true => {
                let named = list.into_iter().map(|mut bucket| {
                    let name = bucket.remove(NAME);
                    let name = name.and_then(|name| name.as_str().map(String::from));
                    (name.unwrap_or_default(), Json::Object(bucket))
                });
                Json::Object(named.collect())
            }
        };
        Ok(())
    }

    /// Adds to all names what they are for.
    fn typed(&self, nodes: &[Node], level: &mut Json) {
        let Some(level) = level.as_object_mut() else {
            return;
        };
        for node in nodes {
            let Some(mut result) = level.remove(&node.name) else {
                continue;
            };
            match result.get_mut("buckets") {
                Some(Json::Array(list)) => {
                    list.iter_mut()
                        .for_each(|bucket| self.typed(&node.children, bucket));
                }
                Some(Json::Object(named)) => {
                    named
                        .values_mut()
                        .for_each(|bucket| self.typed(&node.children, bucket));
                }
                _ => self.typed(&node.children, &mut result),
            }
            level.insert(format!("{}#{}", self.type_name(node), node.name), result);
        }
    }

    fn type_name(&self, node: &Node) -> &'static str {
        match &node.kind {
            Kind::Terms { values, .. } => match values.typ {
                FieldType::Double { .. } => "dterms",
                FieldType::Unsigned => "ulterms",
                _ if values.is_text() => "sterms",
                _ => "lterms",
            },
            Kind::Rare { values, .. } if values.is_text() => "srareterms",
            Kind::Rare { .. } => "lrareterms",
            Kind::Significant { values, .. } if values.is_text() => "sigsterms",
            Kind::Significant { .. } => "siglterms",
            Kind::Range { by: Some(_), .. } => "geo_distance",
            Kind::Range {
                show: Show::Date(..),
                ..
            } => "date_range",
            Kind::Range { .. } => "range",
            Kind::Addresses { .. } => "ip_range",
            Kind::Auto { .. } => "auto_date_histogram",
            Kind::Clusters { .. } => "variable_width_histogram",
            Kind::Missing(_) => "missing",
            Kind::Filter(_) | Kind::Within { .. } => "filter",
            Kind::Filters { .. } => "filters",
            Kind::Global => "global",
            Kind::Composite { .. } => "composite",
            Kind::MultiTerms { .. } => "multi_terms",
            Kind::Grid {
                compute: Compute::GeoHash { .. },
                ..
            } => "geohash_grid",
            Kind::Grid { .. } => "geotile_grid",
            Kind::Hits(_) => "top_hits",
            Kind::Sampler { .. } => "sampler",
            Kind::Nested { .. } => "nested",
            Kind::Around { .. } => "reverse_nested",
            Kind::Children(_) => "children",
            Kind::Parents => "parent",
            Kind::Adjacency { .. } => "adjacency_matrix",
            Kind::Empty(name) | Kind::Unmapped { name, .. } | Kind::Histogram { name, .. } => name,
            Kind::Statistic(statistic) => statistic.type_name(),
            Kind::Pipeline(pipeline) => pipeline.type_name(),
            Kind::Metric { metric, .. } => match metric {
                Metric::Min => "min",
                Metric::Max => "max",
                Metric::Avg => "avg",
                Metric::Sum => "sum",
                Metric::Stats => "stats",
                Metric::ExtendedStats => "extended_stats",
                Metric::ValueCount => "value_count",
                Metric::Cardinality => "cardinality",
            },
        }
    }

    /// A bucket with all that is below it.
    fn bucket(
        &self,
        node: &Node,
        path: &Value,
        key: &Value,
        count: i64,
        buckets: &mut usize,
    ) -> Result<Bucket> {
        *buckets += 1;
        if *buckets > MAX_BUCKETS {
            return Err(too_many_buckets());
        }
        let mut bucket = Map::from_iter([("doc_count".to_string(), json!(count))]);
        let path = below(path, key);
        let below = self.nodes(&node.children, &path, count > 0, buckets)?;
        if let Json::Object(below) = below {
            bucket.extend(below);
        }
        Ok(bucket)
    }

    fn node(&self, node: &Node, path: &Value, some: bool, buckets: &mut usize) -> Result<Json> {
        let rows = || self.rows("buckets", node, path);
        let counts = || {
            let counts = rows()
                .iter()
                .map(|(key, count)| Ok((key.clone(), count.int()?)));
            counts.collect::<Result<Vec<_>>>()
        };
        let count_of = |key: i64| {
            let row = rows().iter().find(|(k, _)| *k == Value::Int(key));
            row.map_or(Ok(0), |(_, count)| count.int())
        };
        Ok(match &node.kind {
            Kind::Pipeline(_) => unreachable!("these run on the results of others"),
            Kind::Unmapped { result, .. } => result.clone(),
            Kind::Hits(_) => {
                let found = self.hits.get(&node.id);
                let found = found.and_then(|found| found.get(path));
                found
                    .cloned()
                    .unwrap_or_else(|| page::listed(0, None, vec![]))
            }
            Kind::Metric {
                metric,
                show,
                sigma,
                ..
            } => metric.result(self.row("metric", node, path), show, *sigma)?,
            Kind::Statistic(statistic) => statistic.result(self.row("metric", node, path))?,
            Kind::Composite { sources, .. } => {
                let mut found = counts()?;
                // Their order is that of the program, with all descending keys turned around.
                found.sort_by(|a, b| compare(&a.0, &b.0));
                let mut out = vec![];
                let mut last = None;
                for (key, count) in found {
                    let parts = parts(&key, sources.len())?;
                    let mut shown = Map::new();
                    for (source, part) in sources.iter().zip(parts) {
                        shown.insert(source.name.clone(), source.shown(part)?);
                    }
                    let mut bucket = self.bucket(node, path, &key, count, buckets)?;
                    last = Some(shown.clone());
                    bucket.insert("key".into(), Json::Object(shown));
                    out.push(bucket);
                }
                let mut result = json!({ "buckets": out });
                if let Some(last) = last {
                    result["after_key"] = Json::Object(last);
                }
                result
            }
            Kind::MultiTerms { terms, errors, .. } => {
                let shown = |bucket: &mut Bucket, key: &Value| {
                    let mut keys = vec![];
                    let mut texts = vec![];
                    for ((_, show), part) in terms.iter().zip(parts(key, terms.len())?) {
                        let (key, text) = show.key(part)?;
                        let key = match (show, text) {
                            (Show::Boolean, _) => json!(part.int()? != 0),
                            (_, Some(text)) => json!(text),
                            (_, None) => key,
                        };
                        texts.push(match &key {
                            Json::String(text) => text.clone(),
                            key => key.to_string(),
                        });
                        keys.push(key);
                    }
                    bucket.insert("key_as_string".into(), json!(texts.join("|")));
                    bucket.insert("key".into(), json!(keys));
                    Ok(())
                };
                self.terms(node, path, some, *errors, &shown, buckets)?
            }
            Kind::Terms { show, errors, .. } => {
                let shown = |bucket: &mut Bucket, key: &Value| show_key(bucket, show, key);
                self.terms(node, path, some, *errors, &shown, buckets)?
            }
            Kind::Rare { show, .. } => {
                let mut found = counts()?;
                found.sort_by(|a, b| a.1.cmp(&b.1).then(compare(&a.0, &b.0)));
                let mut out = vec![];
                for (key, count) in found {
                    let mut bucket = self.bucket(node, path, &key, count, buckets)?;
                    show_key(&mut bucket, show, &key)?;
                    out.push(bucket);
                }
                json!({ "buckets": out })
            }
            Kind::Significant {
                show,
                size,
                heuristic,
                ..
            } => {
                let int = |row: Option<&Value>| row.map_or(Ok(0), |row| row.int());
                let subset = int(self.row("total", node, path))?;
                let superset = int(self.row("background", node, &root()))?;
                let mut found = vec![];
                for (key, counts) in rows() {
                    let [count, all] = counts.fields()?;
                    let (count, all) = (count.int()?, all.int()?);
                    let score = significance(heuristic, count, subset, all, superset)?;
                    if score > 0.0 {
                        found.push((score, key, count, all));
                    }
                }
                found.sort_by(|a, b| b.0.total_cmp(&a.0).then(compare(a.1, b.1)));
                let mut out = vec![];
                for (score, key, count, all) in found.into_iter().take(*size) {
                    let mut bucket = self.bucket(node, path, key, count, buckets)?;
                    show_key(&mut bucket, show, key)?;
                    if *show == Show::Boolean {
                        bucket.insert("key_as_string".into(), json!(key.int()? != 0));
                    }
                    bucket.insert("score".into(), json!(score));
                    bucket.insert("bg_count".into(), json!(all));
                    out.push(bucket);
                }
                json!({ "doc_count": subset, "bg_count": superset, "buckets": out })
            }
            Kind::Grid { compute, .. } => {
                let mut found = counts()?;
                found.sort_by(|a, b| b.1.cmp(&a.1).then(compare(&b.0, &a.0)));
                let mut out = vec![];
                for (key, count) in found {
                    let mut bucket = self.bucket(node, path, &key, count, buckets)?;
                    let name = match compute {
                        Compute::GeoTileKey { precision } => tile(*precision, &key)?,
                        _ => key.text()?.to_string(),
                    };
                    bucket.insert("key".into(), json!(name));
                    out.push(bucket);
                }
                json!({ "buckets": out })
            }
            Kind::Adjacency {
                names, separator, ..
            } => {
                let mut found = vec![];
                for (key, count) in counts()? {
                    let pair = usize::try_from(key.int()?).expect("made from positions");
                    let (i, j) = (pair / names.len(), pair % names.len());
                    let name = match i == j {
                        true => names[i].clone(),
                        false => format!("{}{separator}{}", names[i], names[j]),
                    };
                    found.push((name, self.bucket(node, path, &key, count, buckets)?));
                }
                found.sort_by(|a, b| a.0.cmp(&b.0));
                buckets_json(found, false, true)
            }
            Kind::Filter(_)
            | Kind::Missing(_)
            | Kind::Global
            | Kind::Sampler { .. }
            | Kind::Nested { .. }
            | Kind::Around { .. }
            | Kind::Children(_)
            | Kind::Parents
            | Kind::Within { .. }
            | Kind::Empty(_) => {
                let bucket = self.bucket(node, path, &Value::Int(0), count_of(0)?, buckets)?;
                Json::Object(bucket)
            }
            Kind::Filters {
                names,
                count,
                other,
                ..
            } => {
                let all = count + usize::from(other.is_some());
                let mut found = vec![];
                for i in 0..i64::try_from(all).expect("small") {
                    found.push(self.bucket(node, path, &Value::Int(i), count_of(i)?, buckets)?);
                }
                match names {
                    Some(names) => {
                        let found = found.into_iter().map(Json::Object);
                        let names = names.iter().chain(other).cloned();
                        json!({ "buckets": names.zip(found).collect::<Bucket>() })
                    }
                    None => json!({ "buckets": found }),
                }
            }
            Kind::Range {
                by,
                ranges,
                keyed,
                show,
                ..
            } => {
                let mut found = vec![];
                for (i, range) in (0..).zip(ranges) {
                    let text = |x: Option<f64>| {
                        let Some(x) = x else {
                            return Ok("*".to_string());
                        };
                        let shown = match show {
                            Show::Unsigned => None,
                            show => show.number(x)?,
                        };
                        Ok::<_, Error>(shown.unwrap_or_else(|| java_double(x)))
                    };
                    let name = format!("{}-{}", text(range.from)?, text(range.to)?);
                    let name = range.key.clone().unwrap_or(name);
                    let mut bucket =
                        self.bucket(node, path, &Value::Int(i), count_of(i)?, buckets)?;
                    // Distances start at zero.
                    let from = range.from.or(by.as_ref().map(|_| 0.0));
                    for (key, x) in [("from", from), ("to", range.to)] {
                        if let Some(x) = x {
                            bucket.insert(key.into(), json!(x));
                            let shown = match show {
                                // OpenSearch does not quote these.
                                Show::Boolean => json!(x != 0.0),
                                Show::Unsigned => json!(x),
                                Show::Date(..) | Show::Decimal(_) | Show::UnsignedDecimal(_) => {
                                    json!(text(Some(x))?)
                                }
                                Show::Plain | Show::Ip => continue,
                            };
                            bucket.insert(format!("{key}_as_string"), shown);
                        }
                    }
                    found.push((name, bucket));
                }
                buckets_json(found, *keyed, true)
            }
            Kind::Addresses { ranges, keyed, .. } => {
                let mut found = vec![];
                for (i, range) in (0..).zip(ranges) {
                    let mut bucket =
                        self.bucket(node, path, &Value::Int(i), count_of(i)?, buckets)?;
                    for (key, end) in [("from", &range.from), ("to", &range.to)] {
                        if let Some(end) = end {
                            bucket.insert(key.into(), json!(address(end)));
                        }
                    }
                    found.push((range.key.clone(), bucket));
                }
                buckets_json(found, *keyed, true)
            }
            Kind::Histogram {
                name,
                rounding,
                minimum,
                extended,
                hard,
                order,
                keyed,
                show,
                ..
            } => {
                let mut counts = BTreeMap::new();
                for (key, count) in rows() {
                    counts.insert(key.int()?, count.int()?);
                }
                if *minimum == 0 {
                    let mut ends: Vec<_> = counts.keys().copied().collect();
                    for x in [extended.0, extended.1].into_iter().flatten() {
                        // One bound alone does not make a bucket.
                        if !ends.is_empty() || (extended.0.is_some() && extended.1.is_some()) {
                            ends.push(rounding.key_of(x));
                        }
                    }
                    let last = ends.iter().max().copied();
                    let mut key = ends.iter().min().copied();
                    while let (Some(next), Some(last)) = (key, last)
                        && next <= last
                        // Stopping one too late reports the error.
                        && counts.len() <= MAX_BUCKETS
                    {
                        let inside = hard.0.is_none_or(|first| next >= first)
                            && hard.1.is_none_or(|end| next < end);
                        if inside {
                            counts.entry(next).or_insert(0);
                        }
                        key = Some(rounding.next(next));
                    }
                }
                let found = counts.into_iter().filter(|(_, count)| count >= minimum);
                let found = found.map(|(key, count)| (Value::Int(key), count)).collect();
                let mut out = vec![];
                for (key, count) in self.sorted(node, path, found, order)? {
                    let start = rounding.start(key.int()?);
                    let mut bucket = self.bucket(node, path, &key, count, buckets)?;
                    let text = show.number(start)?;
                    if *name == "date_histogram" {
                        bucket.insert("key".into(), json!(integer(start)));
                    } else {
                        bucket.insert("key".into(), json!(start));
                    }
                    if let Some(text) = &text {
                        bucket.insert("key_as_string".into(), json!(text));
                    }
                    let plain = || match *name {
                        "date_histogram" => integer(start).to_string(),
                        _ => java_double(start),
                    };
                    out.push((text.unwrap_or_else(plain), bucket));
                }
                buckets_json(out, *keyed, false)
            }
            Kind::Auto { zone, show, .. } => {
                let Some(range) = self.row("range", node, path) else {
                    return Ok(json!({ "buckets": [], "interval": "1s" }));
                };
                let [i, inner, first] = range.fields()?;
                let (i, inner, first) = (i.int()?, inner.int()?, first.int()?);
                let i = usize::try_from(i).expect("made from a position");
                let rounding = level(i, *zone);
                let counts = counts()?;
                let keys = counts.iter().map(|(key, _)| key.int());
                let last = keys.collect::<std::result::Result<Vec<_>, _>>()?;
                let last = last.into_iter().max().unwrap_or(-1);
                let mut out = vec![];
                for key in 0..=last {
                    let count = count_of(key)?;
                    let mut bucket = self.bucket(node, path, &Value::Int(key), count, buckets)?;
                    let start = rounding.start(first + key * inner);
                    bucket.insert("key".into(), json!(integer(start)));
                    if let Some(text) = show.number(start)? {
                        bucket.insert("key_as_string".into(), json!(text));
                    }
                    out.push(bucket);
                }
                json!({ "buckets": out, "interval": format!("{inner}{}", LEVELS[i].2) })
            }
            Kind::Clusters { show, .. } => {
                let clusters = self.row("metric", node, path);
                let clusters = clusters.map(|clusters| clusters.items()).transpose()?;
                let clusters = clusters.unwrap_or_default();
                let mut out = vec![];
                for (i, cluster) in (0..).zip(clusters.chunks_exact(3)) {
                    let mut bucket =
                        self.bucket(node, path, &Value::Int(i), count_of(i)?, buckets)?;
                    for (name, x) in ["min", "key", "max"].into_iter().zip(cluster) {
                        let x = x.float()?;
                        bucket.insert(name.into(), json!(x));
                        if let Some(text) = show.number(x)? {
                            bucket.insert(format!("{name}_as_string"), json!(text));
                        }
                    }
                    out.push(bucket);
                }
                json!({ "buckets": out })
            }
        })
    }

    /// The first buckets in an order. `show` adds a key to its bucket.
    fn terms(
        &self,
        node: &Node,
        path: &Value,
        some: bool,
        errors: bool,
        show: &dyn Fn(&mut Bucket, &Value) -> Result<()>,
        buckets: &mut usize,
    ) -> Result<Json> {
        let (Kind::Terms { cut, .. } | Kind::MultiTerms { cut, .. }) = &node.kind else {
            unreachable!("the callers check this");
        };
        let mut found = vec![];
        for (key, count) in self.rows("buckets", node, path) {
            found.push((key.clone(), count.int()?));
        }
        if some {
            let mut have: Vec<_> = found.iter().map(|(key, _)| key.clone()).collect();
            have.sort();
            for (_, key) in self.rows("keys", node, &root()) {
                if have.binary_search(key).is_err() {
                    found.push((key.clone(), 0));
                }
            }
        }
        let total = self.row("total", node, path);
        let mut rest = total.map_or(Ok(0), |n| n.int())?;
        let mut out = vec![];
        let sorted = self.sorted(node, path, found, &cut.order)?;
        for (key, count) in sorted.into_iter().take(cut.size) {
            rest -= count;
            let mut bucket = self.bucket(node, path, &key, count, buckets)?;
            show(&mut bucket, &key)?;
            if errors {
                bucket.insert("doc_count_error_upper_bound".into(), json!(0));
            }
            out.push(bucket);
        }
        Ok(json!({
            "doc_count_error_upper_bound": 0,
            "sum_other_doc_count": rest,
            "buckets": out,
        }))
    }

    /// Sorts the keys of buckets with their counts.
    fn sorted(
        &self,
        node: &Node,
        path: &Value,
        found: Vec<(Value, i64)>,
        order: &[(Order, bool)],
    ) -> Result<Vec<(Value, i64)>> {
        let mut sorted = vec![];
        for (key, count) in found {
            let mut numbers = vec![];
            for (order, _) in order {
                numbers.push(match order {
                    Order::Metric(name) => self.metric(node, name, &below(path, &key), count)?,
                    _ => 0.0,
                });
            }
            sorted.push((key, count, numbers));
        }
        sorted.sort_by(|a, b| {
            let compare = order.iter().enumerate().map(|(i, (order, ascending))| {
                let compared = match order {
                    Order::Count => a.1.cmp(&b.1),
                    Order::Key => compare(&a.0, &b.0),
                    Order::Metric(..) => {
                        let (a, b) = (a.2[i], b.2[i]);
                        // Buckets without a value come last either way.
                        if a.is_nan() || b.is_nan() {
                            return a.is_nan().cmp(&b.is_nan());
                        }
                        a.total_cmp(&b)
                    }
                };
                if *ascending {
                    compared
                } else {
                    compared.reverse()
                }
            });
            compare.fold(Ordering::Equal, |a, b| a.then(b))
        });
        let sorted = sorted.into_iter().map(|(key, count, _)| (key, count));
        Ok(sorted.collect())
    }

    /// The number that an order's path leads to from a bucket, or NaN if there is none.
    fn metric(&self, node: &Node, order: &str, path: &Value, count: i64) -> Result<f64> {
        let first = order.split('>').next().expect("never empty").trim();
        let last = !order.contains('>');
        let child = node.children.iter().find(|child| {
            let rest = first.strip_prefix(child.name.as_str());
            rest.is_some_and(|rest| rest.is_empty() || (last && rest.starts_with(['.', '['])))
        });
        let child = child.expect("the parser checks this");
        let result = self.node(child, path, count > 0, &mut 0)?;
        // The end of the path can be a bucket, which stands for its count.
        let mut end = &result;
        let steps: Vec<_> = order.split('>').map(str::trim).collect();
        for step in &steps[1..] {
            let name = step.strip_suffix(".doc_count").unwrap_or(step);
            match end.get(name) {
                Some(next) => end = next,
                None => break,
            }
        }
        let plain = order
            .trim()
            .strip_suffix(".doc_count")
            .unwrap_or(order.trim());
        let bucket = end.get("doc_count").is_some_and(|_| {
            let last = steps[steps.len() - 1];
            !last.contains(['.', '[']) || last.ends_with(".doc_count")
        });
        let order = match bucket {
            true => format!("{plain}>_count"),
            false => plain.into(),
        };
        let bucket = Map::from_iter([
            ("doc_count".to_string(), json!(count)),
            (child.name.clone(), result),
        ]);
        Ok(pipeline::resolve(&order, &bucket, Gap::Skip)?.unwrap_or(f64::NAN))
    }
}

fn below(path: &Value, key: &Value) -> Value {
    Value::Tuple(vec![path.clone(), key.clone()])
}

/// The parts of a key such as `(((), a), b)`.
fn parts(key: &Value, count: usize) -> Result<Vec<&Value>> {
    let mut parts = vec![];
    let mut rest = key;
    for _ in 0..count {
        let [before, own] = rest.fields()?;
        parts.push(own);
        rest = before;
    }
    parts.reverse();
    Ok(parts)
}

fn show_key(bucket: &mut Bucket, show: &Show, key: &Value) -> Result<()> {
    let (key, text) = show.key(key)?;
    if let Some(text) = text {
        bucket.insert("key_as_string".into(), json!(text));
    }
    bucket.insert("key".into(), key);
    Ok(())
}

fn compare(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Int(a), Value::Int(b)) => a.cmp(b),
        (Value::Float(a), Value::Float(b)) => a.total_cmp(b),
        (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
        (Value::List(_) | Value::Bytes(_), _) | (Value::Tuple(_), Value::Tuple(_)) => {
            let (Ok(a), Ok(b)) = (a.items(), b.items()) else {
                return std::cmp::Ordering::Equal;
            };
            let pairs = a.iter().zip(b.iter()).map(|(a, b)| compare(a, b));
            pairs
                .fold(std::cmp::Ordering::Equal, |a, b| a.then(b))
                .then(a.len().cmp(&b.len()))
        }
        _ => std::cmp::Ordering::Equal,
    }
}

fn buckets_json(found: Vec<(String, Map<String, Json>)>, keyed: bool, named: bool) -> Json {
    if keyed {
        let found: Map<_, _> = found
            .into_iter()
            .map(|(name, bucket)| (name, Json::Object(bucket)))
            .collect();
        return json!({ "buckets": found });
    }
    let found = found.into_iter().map(|(name, mut bucket)| {
        if named {
            bucket.insert("key".into(), json!(name));
        }
        bucket
    });
    json!({ "buckets": found.collect::<Vec<_>>() })
}

impl Metric {
    fn result(self, found: Option<&Value>, show: &Show, sigma: f64) -> Result<Json> {
        if let Metric::ValueCount | Metric::Cardinality = self {
            let count = found.map_or(Ok(0), |value| value.int())?;
            return Ok(json!({ "value": count }));
        }
        let numbers = match found {
            None => None,
            Some(value) => {
                let [count, sum, min, max, squares] = value.fields()?;
                Some([
                    count.float()?,
                    sum.float()?,
                    min.float()?,
                    max.float()?,
                    squares.float()?,
                ])
            }
        };
        let mean = numbers.map(|[count, sum, ..]| sum / count);
        let single = match self {
            Metric::Min => numbers.map(|numbers| numbers[2]),
            Metric::Max => numbers.map(|numbers| numbers[3]),
            Metric::Avg => mean,
            Metric::Sum => Some(numbers.map_or(0.0, |numbers| numbers[1])),
            _ => {
                return stats(
                    numbers,
                    show,
                    (self == Metric::ExtendedStats).then_some(sigma),
                );
            }
        };
        let mut result = json!({ "value": single });
        if let Some(text) = single.map(|x| show.number(x)).transpose()?.flatten() {
            result["value_as_string"] = json!(text);
        }
        Ok(result)
    }
}

/// The result of `stats`, or of `extended_stats` if there is a sigma.
fn stats(numbers: Option<[f64; 5]>, show: &Show, sigma: Option<f64>) -> Result<Json> {
    let mut out = Map::new();
    let shown = |name: &str, x: f64| {
        Ok::<_, Error>(match show {
            // OpenSearch does not quote these, but for deviations.
            Show::Boolean if !name.contains("deviation") => Some(json!(x != 0.0)),
            Show::Unsigned if !name.contains("deviation") => Some(json!(x)),
            show => show.number(x)?.map(|text| json!(text)),
        })
    };
    let mut set = |name: &str, x: Option<f64>| {
        out.insert(name.into(), json!(x));
        let shown = x
            .filter(|_| numbers.is_some())
            .map(|x| shown(name, x))
            .transpose()?;
        if let Some(shown) = shown.flatten() {
            out.insert(format!("{name}_as_string"), shown);
        }
        Ok::<_, Error>(())
    };
    set("min", numbers.map(|x| x[2]))?;
    set("max", numbers.map(|x| x[3]))?;
    set("avg", numbers.map(|[count, sum, ..]| sum / count))?;
    set("sum", Some(numbers.map_or(0.0, |x| x[1])))?;
    let Some(sigma) = sigma else {
        out.insert(
            "count".into(),
            json!(integer(numbers.map_or(0.0, |x| x[0]))),
        );
        return Ok(Json::Object(out));
    };
    let mean = numbers.map(|[count, sum, ..]| sum / count);
    let deviation =
        numbers.map(|[count, sum, _, _, squares]| (squares - sum * sum / count).max(0.0));
    let count = numbers.map_or(0.0, |x| x[0]);
    let population = deviation.map(|deviation| deviation / count);
    let sampling = deviation.filter(|_| count > 1.0);
    let sampling = sampling.map(|deviation| deviation / (count - 1.0));
    set("sum_of_squares", numbers.map(|x| x[4]))?;
    set("variance", population)?;
    set("variance_population", population)?;
    set("variance_sampling", sampling)?;
    set("std_deviation", population.map(f64::sqrt))?;
    set("std_deviation_population", population.map(f64::sqrt))?;
    set("std_deviation_sampling", sampling.map(f64::sqrt))?;
    let mut bounds = Map::new();
    let mut texts = Map::new();
    for (suffix, variance) in [
        ("", population),
        ("_population", population),
        ("_sampling", sampling),
    ] {
        for (name, sign) in [("upper", 1.0), ("lower", -1.0)] {
            let name = format!("{name}{suffix}");
            let x = mean.zip(variance);
            let x = x.map(|(mean, variance)| mean + sign * sigma * variance.sqrt());
            bounds.insert(name.clone(), json!(x));
            if let Some(text) = x.map(|x| shown("deviation", x)).transpose()?.flatten() {
                texts.insert(name, text);
            }
        }
    }
    out.insert("std_deviation_bounds".into(), Json::Object(bounds));
    if !texts.is_empty() {
        out.insert("std_deviation_bounds_as_string".into(), Json::Object(texts));
    }
    out.insert("count".into(), json!(integer(count)));
    Ok(Json::Object(out))
}
