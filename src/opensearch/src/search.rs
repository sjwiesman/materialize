// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The search request.

use std::collections::BTreeMap;

use serde_json::{Value as Json, json};

use crate::aggs::{self, Target, Tree};
use crate::compile::Builder;
use crate::error::{Error, Result};
use crate::explain::Explain;
use crate::host::Host;
use crate::inner::{Collapse, Extras, Rescore};
use crate::mapping::Index;
use crate::page::{self, Hit, Page, Rank, rows};
use crate::query::{Context, Object, Query, count, flag, known, many, named, number, scale};
use crate::query::{object, single};
use crate::sort::By;
use crate::value::{self, Answer, Value};

/// A search of one index.
#[derive(Debug)]
pub struct Search<'a> {
    context: Context<'a>,
    number: usize,
    query: Query,
    post_filter: Option<Query>,
    min_score: Option<f64>,
    pub page: Page,
    track_total: Total,
    /// The most documents to count.
    terminate_after: Option<usize>,
    /// The number of a part of all documents, and how many parts there are.
    slice: Option<(usize, usize)>,
    after: Option<String>,
    aggs: Option<Tree>,
    extras: Extras,
    collapse: Option<Collapse>,
    rescore: Vec<Rescore>,
    explain: Option<Explain>,
}

/// How exactly a response says how many documents match.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Total {
    #[default]
    Exact,
    /// Not beyond this.
    UpTo(i64),
    None,
}

#[derive(Debug, Default)]
pub struct Found {
    pub total: i64,
    pub max_score: Option<f64>,
    pub hits: Vec<Hit>,
    pub aggregations: Option<Json>,
    /// Hits with a sort do not have scores.
    pub sorted: bool,
    pub track_total: Total,
    pub terminated: Option<bool>,
}

/// How to put the results of a `hybrid` query together.
#[derive(Clone, Debug)]
pub struct Fusion {
    scale: Scaling,
    mean: Mean,
    weights: Vec<f64>,
}

/// How to make the scores of different queries comparable.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Scaling {
    /// By rank alone, with this constant.
    Rank(f64),
    MinMax,
    L2,
    ZScore,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mean {
    Sum,
    Arithmetic,
    Geometric,
    Harmonic,
}

const KEYS: &[&str] = &[
    "query",
    "aggs",
    "aggregations",
    "post_filter",
    "min_score",
    "search_after",
    "track_total_hits",
    "terminate_after",
    "timeout",
    "pit",
    "search_pipeline",
    "profile",
    "collapse",
    "rescore",
    "slice",
    "indices_boost",
    "ext",
    "stats",
    // This is from the URL.
    "typed_keys",
];

impl<'a> Search<'a> {
    pub fn parse(position: usize, index: &'a Index, body: &Object, now: i64) -> Result<Self> {
        known(body, "search", &[KEYS, &page::KEYS].concat())?;
        if body.get("profile").is_some_and(|x| *x == json!(true)) {
            return Err(Error::unsupported("[profile]"));
        }
        if body.get("ext").is_some_and(|ext| *ext != json!({})) {
            return Err(Error::unsupported("[ext]"));
        }
        let context = Context {
            index,
            now,
            scope: 0,
        };
        let (mut query, extras) = match body.get("query") {
            None => (Query::All(1.0), Extras::default()),
            Some(json) => (context.query(json)?, Extras::parse(&context, json)?),
        };
        for item in body.get("indices_boost").map_or(&[][..], many) {
            let (name, boost) = single(item, "indices_boost")?;
            let mut names = index.aliases.iter().chain([&index.name]);
            // Only the first one that fits counts.
            if names.any(|own| named(name, own)) {
                query = scale(query, number(boost, "indices_boost")?)?;
                break;
            }
        }
        let page = Page::parse(&context, body, &query, 10)?;
        let collapse = body.get("collapse").filter(|x| !x.is_null());
        let collapse = collapse.map(|json| Collapse::parse(&context, json, &query));
        let collapse = collapse.transpose()?;
        let rescore = body.get("rescore").map_or(&[][..], many).iter();
        let rescore = rescore.map(|json| Rescore::parse(&context, json));
        let rescore = rescore.collect::<Result<Vec<_>>>()?;
        if !rescore.is_empty() && page.sorted {
            return Err(Error::illegal(
                "Cannot use [sort] option in conjunction with [rescore].",
            ));
        }
        if !rescore.is_empty() && collapse.is_some() {
            return Err(Error::illegal(
                "cannot use `collapse` in conjunction with `rescore`",
            ));
        }
        let after = match body.get("search_after").filter(|x| !x.is_null()) {
            None => None,
            Some(_) if page.from > 0 => {
                return Err(Error::illegal(
                    "`from` parameter must be set to 0 when `search_after` is used.",
                ));
            }
            Some(after) => {
                let after = many(after);
                if after.len() != page.sort.len() {
                    return Err(Error::illegal(format!(
                        "search_after has {} value(s) but sort has {}.",
                        after.len(),
                        page.sort.len()
                    )));
                }
                if let Some(collapse) = &collapse {
                    let same = match &page.sort[..] {
                        [sort] => {
                            matches!(sort.by, By::Field { field, .. } if field == collapse.field)
                        }
                        _ => false,
                    };
                    if !same {
                        return Err(Error::illegal(
                            "collapse field and sort field must be the same when use `collapse` in \
                             conjunction with `search_after`",
                        ));
                    }
                }
                let pairs = page.sort.iter().zip(after);
                let after = pairs.map(|(sort, value)| sort.after(index, value));
                let after = after.collect::<Result<Vec<_>>>()?;
                // Nothing comes after this document.
                Some(format!("(({}), {})", after.join(", "), i64::MAX))
            }
        };
        let slice = body.get("slice").map(|json| {
            let options = object(json, "slice")?;
            known(options, "slice", &["id", "max", "field"])?;
            if options.contains_key("field") {
                return Err(Error::unsupported("the [field] of a [slice]"));
            }
            let get = |key: &str| {
                let value = options.get(key);
                let value = value.ok_or_else(|| Error::parsing(format!("[slice] needs [{key}]")));
                count(value?, key)
            };
            let (id, max) = (get("id")?, get("max")?);
            if max < 2 || id >= max {
                return Err(Error::illegal("max must be greater than id"));
            }
            Ok((id, max))
        });
        let typed_keys = body.get("typed_keys");
        let typed_keys = typed_keys.map_or(Ok(false), |x| flag(x, "typed_keys"))?;
        let aggs = body.get("aggs").or(body.get("aggregations"));
        let post_filter = body.get("post_filter").filter(|x| !x.is_null());
        let min_score = body.get("min_score").map(|x| number(x, "min_score"));
        let terminate = body.get("terminate_after");
        let terminate = terminate.map(|x| count(x, "terminate_after")).transpose()?;
        Ok(Search {
            number: position,
            after,
            slice: slice.transpose()?,
            track_total: match body.get("track_total_hits") {
                None | Some(Json::Null | Json::Bool(true)) => Total::Exact,
                Some(Json::Bool(false)) => Total::None,
                Some(json) if json.as_i64() == Some(-1) => Total::None,
                Some(json) => {
                    let most = count(json, "track_total_hits")?;
                    Total::UpTo(i64::try_from(most).unwrap_or(i64::MAX))
                }
            },
            terminate_after: terminate.filter(|most| *most > 0),
            post_filter: post_filter.map(|json| context.query(json)).transpose()?,
            min_score: min_score.transpose()?,
            aggs: aggs
                .map(|json| Tree::parse(&context, json, &query, typed_keys))
                .transpose()?,
            explain: page.explain.then(|| Explain::new(&query)),
            page,
            extras,
            collapse,
            rescore,
            query,
            context,
        })
    }

    /// The query in words.
    pub fn describe(&self) -> String {
        crate::explain::spell(self.context.index, &self.query)
    }

    /// Goes on after a hit of an earlier search.
    pub fn resume(&mut self, cursor: String) {
        self.after = Some(cursor);
    }

    /// The program that answers the search.
    pub fn compile(&self, at: Option<u64>) -> Result<value::Query> {
        let mut builder = Builder::new(self.number, self.context.index);
        builder.conflicts();
        let empty = Tree::default();
        let tree = self.aggs.as_ref().unwrap_or(&empty);
        let mut flags: Vec<_> = tree.filters.iter().collect();
        flags.extend(&self.post_filter);
        let first_name = flags.len();
        flags.extend(self.extras.names.iter().map(|(_, query)| query));
        let mut evaluated = builder.evaluate(&self.query, &flags, self.min_score)?;
        if let Some((id, max)) = self.slice {
            evaluated = builder.define(format!(
                "{evaluated} | map((b, ds) -> (b, ds map ((d, s, f) -> \
                 ((((d hash, {}) and, {max}) rem, {id}) eq, (d, s, f))) filter))",
                i64::MAX
            ));
        }
        tree.compile(&mut builder, &evaluated)?;
        let mut matched = evaluated;
        if self.post_filter.is_some() {
            let bit = 1u64 << tree.filters.len();
            matched = builder.define(format!(
                "{matched} | map((b, ds) -> (b, ds map ((d, s, f) -> ((f, {bit}) and, (d, s, f))) \
                 filter))"
            ));
        }
        builder.output(
            "total",
            "((), int)",
            format!("{matched} | map((_, ds) -> ((), ds len)) | scale | count"),
        );
        let window = self.rescore.iter().map(|rescore| rescore.window).max();
        let limit = self.page.limit();
        if limit > 0 {
            let limit = limit.max(window.unwrap_or(0));
            self.compile_hits(&mut builder, &matched, limit, first_name)?;
        }
        Ok(builder.finish(at))
    }

    /// Whether each sort compares text and not numbers, if the index has the field.
    pub fn sorts_text(&self) -> Vec<Option<bool>> {
        let sorts = self.page.sort.iter();
        sorts.map(|sort| sort.is_text(self.context.index)).collect()
    }

    fn compile_hits(
        &self,
        builder: &mut Builder,
        matched: &str,
        limit: usize,
        first_name: usize,
    ) -> Result<()> {
        let page = &self.page;
        let after = |rows: String| match &self.after {
            Some(after) => format!("{rows} | filter((_, (k, d, _)) -> ((k, d), {after}) gt)"),
            None => rows,
        };
        // Rows are `(group, (sort values, document, score))`.
        let by_score = self.collapse.is_none()
            && page
                .sort
                .iter()
                .all(|sort| matches!(sort.by, By::Score | By::Document));
        let limited = by_score && self.after.is_none();
        let each = "flatmap((_, ds) -> ds map ((d, s, f) -> (d, (s, f))))";
        let rows = if by_score {
            let keys: Vec<_> = page.sort.iter().map(|sort| sort.key("s", "d")).collect();
            let row = format!("(({}), d, s)", keys.join(", "));
            match self.after {
                // The best of a group without a row for every document.
                None => format!(
                    "{matched} | flatmap((b, ds) -> \
                     (b, ds map ((d, s, _) -> {row}) sort_limit {limit}) cap_list)"
                ),
                Some(_) => after(format!(
                    "{matched} | flatmap((b, ds) -> (b, ds map ((d, s, _) -> {row})) cap_list)"
                )),
            }
        } else {
            let members = match &self.collapse {
                None => {
                    format!("{matched} | flatmap((_, ds) -> ds map ((d, s, _) -> (d, (s, ()))))")
                }
                Some(collapse) => {
                    let column = builder.column(collapse.field);
                    format!(
                        "{matched} | {each} | join({column}, (d, ((s, _), vs)) -> (d, (s, vs)))"
                    )
                }
            };
            let keyed = page.keyed(builder, &members)?;
            let mut rows = after(keyed);
            if self.collapse.is_some() {
                rows =
                    format!("{rows} | reduce(limit 1, (_, vals) -> vals map ((v, _) -> (v, 1)))");
            }
            let group = self.context.index.group();
            format!("{rows} | map((_, (k, d, s)) -> (d {group}, (k, d, s)))")
        };
        let take = format!("reduce(limit {limit}, (_, vals) -> vals map ((v, _) -> (v, 1)))");
        let first = if limited {
            String::new()
        } else {
            format!("| {take} ")
        };
        let top = builder.define(format!(
            "{rows} {first}| map((_, row) -> ((), row)) | {take}"
        ));
        builder.output("top", &page.rows("()", self.context.index), &top);
        builder.output(
            "best",
            "((), float)",
            format!("{matched} | map((_, ds) -> ((), ds map ((_, s, _) -> s) fold_max neg)) | min"),
        );
        page.documents(builder, "top", &top);
        let more = !self.extras.names.is_empty()
            || !self.extras.inner.is_empty()
            || !self.rescore.is_empty()
            || self.explain.is_some()
            || self.collapse.is_some();
        if !more {
            return Ok(());
        }
        let hits = builder.define(format!("{top} | map((_, (_, d, _)) -> (d, ()))"));
        if !self.extras.names.is_empty() {
            builder.output(
                "named",
                "(int, int)",
                format!(
                    "{matched} | {each} | join({hits}, (d, ((_, f), _)) -> \
                     (d, (f, {}) div))",
                    1u64 << first_name
                ),
            );
        }
        for (i, inner) in self.extras.inner.iter().enumerate() {
            inner.compile(builder, &format!("inner{i}"), &hits)?;
        }
        for (i, rescore) in self.rescore.iter().enumerate() {
            let found = builder.found(&rescore.query, 0)?;
            builder.output(
                &format!("rescore{i}"),
                "(int, float)",
                format!("{found} | join({hits}, (d, (s, _)) -> (d, s))"),
            );
        }
        if let Some(collapse) = &self.collapse {
            let matched = builder.define(format!("{matched} | {each}"));
            collapse.compile(builder, &matched, &hits)?;
        }
        if let Some(explain) = &self.explain {
            explain.compile(builder, &hits)?;
        }
        Ok(())
    }

    pub async fn run(&self, host: &Host, at: Option<u64>) -> Result<Found> {
        let answer = host.query(&self.compile(at)?).await?;
        self.assemble(&answer)
    }

    /// Makes a result of what the program found.
    pub fn assemble(&self, answer: &Answer) -> Result<Found> {
        check_conflicts(self.context.index, answer)?;
        let page = &self.page;
        let hits = page.hits(&self.context, answer, "top")?;
        let mut hits = hits.into_values().next().unwrap_or_default();
        let mut max_score = None;
        if let Some((_, best, _)) = rows(answer, "best").first()
            && (page.track_scores || page.sort[0].by == By::Score)
        {
            max_score = Some(-best.float()?);
        }
        for (i, rescore) in self.rescore.iter().enumerate() {
            let mut scores = BTreeMap::new();
            for (doc, score, _) in rows(answer, &format!("rescore{i}")) {
                scores.insert(doc.int()?, score.float()?);
            }
            for (rank, hit) in hits.iter_mut().enumerate() {
                let second = scores.get(&hit.doc).copied();
                hit.score = rescore.combine(hit.score, second.filter(|_| rank < rescore.window));
                hit.order = vec![Rank::Int(0), Rank::Float(-hit.score), Rank::Int(hit.doc)];
                hit.json["_score"] = single_precision(hit.score);
            }
            hits.sort_by(|a, b| Rank::compare(&a.order, &b.order));
            max_score = hits.first().map(|hit| hit.score);
        }
        hits.truncate(page.limit());
        hits.drain(..page.from.min(hits.len()));
        if !self.extras.names.is_empty() {
            let mut flags = BTreeMap::new();
            for (doc, bits, _) in rows(answer, "named") {
                flags.insert(doc.int()?, bits.int()?);
            }
            for hit in &mut hits {
                let bits = flags.get(&hit.doc).copied().unwrap_or(0);
                let names = self.extras.names.iter().enumerate();
                let names = names
                    .filter(|(i, _)| bits >> i & 1 == 1)
                    .map(|(_, (name, _))| name);
                let names: Vec<_> = names.collect();
                if !names.is_empty() {
                    hit.json["matched_queries"] = json!(names);
                }
            }
        }
        if let Some(collapse) = &self.collapse {
            collapse.fill(&self.context, answer, &mut hits)?;
        }
        for (i, inner) in self.extras.inner.iter().enumerate() {
            inner.fill(&self.context, answer, &format!("inner{i}"), &mut hits)?;
        }
        if let Some(explain) = &self.explain {
            explain.fill(self.context.index, &self.query, answer, &mut hits)?;
        }
        let aggs = self.aggs.as_ref();
        let matching = total(answer)?;
        let most = self.terminate_after;
        let most = most.map(|most| i64::try_from(most).unwrap_or(i64::MAX));
        Ok(Found {
            total: most.map_or(matching, |most| matching.min(most)),
            terminated: most.map(|most| matching > most),
            max_score,
            hits,
            aggregations: aggs
                .map(|tree| tree.assemble(&[&self.context], answer))
                .transpose()?,
            sorted: page.sorted,
            track_total: self.track_total,
        })
    }
}

/// The aggregations of a search over several indexes.
pub struct Together(Vec<Tree>);

impl Together {
    /// Takes the aggregations of the searches, which then run without.
    pub fn new(searches: &mut [Search]) -> Self {
        let trees = searches.iter_mut().filter_map(|search| search.aggs.take());
        Together(trees.collect())
    }

    /// Runs the aggregations over what these searches find.
    pub async fn run(
        &self,
        searches: &[Search<'_>],
        host: &Host,
        at: Option<u64>,
    ) -> Result<Option<Json>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let targets = searches.iter().zip(&self.0).map(|(search, tree)| Target {
            number: search.number,
            index: search.context.index,
            query: &search.query,
            min_score: search.min_score,
            tree,
        });
        let answer = host
            .query(&aggs::query(&targets.collect::<Vec<_>>(), at)?)
            .await?;
        let contexts: Vec<_> = searches.iter().map(|search| &search.context).collect();
        let tree = Tree::merged(&self.0.iter().collect::<Vec<_>>());
        tree.assemble(&contexts, &answer).map(Some)
    }
}

fn total(answer: &Answer) -> Result<i64> {
    match rows(answer, "total").first() {
        Some((_, total, _)) => Ok(total.int()?),
        None => Ok(0),
    }
}

pub fn check_conflicts(index: &Index, answer: &Answer) -> Result<()> {
    let Some((_, id, _)) = rows(answer, "conflicts").first() else {
        return Ok(());
    };
    let id = id.text()?;
    Err(Error::new(
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "no_shard_available_action_exception",
        format!(
            "the index [{}] has more than one document with the _id [{id}], so the columns {:?} \
             are not a key",
            index.name, index.id
        ),
    ))
}

/// A score with the precision that OpenSearch has.
#[allow(clippy::as_conversions)]
pub fn single_precision(score: f64) -> Json {
    let text = (score as f32).to_string();
    json!(text.parse::<f64>().unwrap_or(score))
}

/// A value as a literal of a program.
pub fn spelled(value: &Value) -> String {
    match value {
        Value::Int(x) => x.to_string(),
        Value::Float(x) => value::float(*x),
        Value::Tuple(items) => {
            let items: Vec<_> = items.iter().map(spelled).collect();
            format!("({})", items.join(", "))
        }
        list => value::list(list.ints().unwrap_or_default()),
    }
}

impl Fusion {
    /// Reads a search pipeline.
    pub fn parse(json: &Json) -> Result<Self> {
        let pipeline = object(json, "search_pipeline")?;
        known(
            pipeline,
            "search_pipeline",
            &["phase_results_processors", "description"],
        )?;
        let processors = pipeline
            .get("phase_results_processors")
            .map_or(&[][..], many);
        let [processor] = processors else {
            return Err(Error::unsupported(
                "a [search_pipeline] without exactly one processor",
            ));
        };
        let (kind, options) = single(processor, "phase_results_processors")?;
        let options = object(options, kind)?;
        known(
            options,
            kind,
            &["normalization", "combination", "tag", "description"],
        )?;
        let empty = json!({});
        let combination = object(options.get("combination").unwrap_or(&empty), "combination")?;
        known(
            combination,
            "combination",
            &["technique", "rank_constant", "parameters"],
        )?;
        let parameters = combination.get("parameters").filter(|p| !p.is_null());
        let parameters = object(parameters.unwrap_or(&empty), "parameters")?;
        known(parameters, "parameters", &["weights"])?;
        let weights = parameters.get("weights").map_or(&[][..], many).iter();
        let weights = weights
            .map(|x| number(x, "weights"))
            .collect::<Result<Vec<_>>>()?;
        let sum: f64 = weights.iter().sum();
        if !weights.is_empty() && (sum - 1.0).abs() > 0.01 {
            return Err(Error::illegal(format!(
                "sum of weights for combination must be equal to 1.0, submitted weights: {weights:?}"
            )));
        }
        let technique = combination
            .get("technique")
            .and_then(|technique| technique.as_str());
        let unknown = |technique: &str| {
            Error::illegal(format!("provided technique [{technique}] is not supported"))
        };
        let (scale, mean) = match kind {
            "score-ranker-processor" => {
                if let Some(other) = technique.filter(|technique| *technique != "rrf") {
                    return Err(unknown(other));
                }
                let constant = combination.get("rank_constant");
                let constant = constant.map_or(Ok(60.0), |x| number(x, "rank_constant"))?;
                (Scaling::Rank(constant), Mean::Sum)
            }
            "normalization-processor" => {
                let normalization = options.get("normalization").unwrap_or(&empty);
                let normalization = object(normalization, "normalization")?;
                // Bounds are parameters of `min_max`.
                known(normalization, "normalization", &["technique"])?;
                let scale = normalization.get("technique").and_then(|x| x.as_str());
                let scale = match scale {
                    None | Some("min_max") => Scaling::MinMax,
                    Some("l2") => Scaling::L2,
                    Some("z_score") => Scaling::ZScore,
                    Some(other) => return Err(unknown(other)),
                };
                let mean = match technique {
                    None | Some("arithmetic_mean") => Mean::Arithmetic,
                    Some("geometric_mean") if scale != Scaling::ZScore => Mean::Geometric,
                    Some("harmonic_mean") if scale != Scaling::ZScore => Mean::Harmonic,
                    Some(other) => return Err(unknown(other)),
                };
                (scale, mean)
            }
            _ => return Err(Error::unsupported(format!("the processor [{kind}]"))),
        };
        Ok(Fusion {
            scale,
            mean,
            weights,
        })
    }

    /// Scales the scores of the hits of one query, best first.
    fn scaled(&self, scores: &[f64]) -> Vec<f64> {
        /// What the least hit gets, which is still more than for one that does not match.
        const LEAST: f64 = 0.001;
        let least = scores.iter().copied().reduce(f64::min).unwrap_or(0.0);
        let most = scores.iter().copied().reduce(f64::max).unwrap_or(0.0);
        #[allow(clippy::as_conversions)]
        let count = scores.len() as f64;
        let mean = scores.iter().sum::<f64>() / count;
        let length = scores.iter().map(|x| x * x).sum::<f64>().sqrt();
        let deviation = scores.iter().map(|x| (x - mean) * (x - mean)).sum::<f64>();
        let deviation = (deviation / (count - 1.0).max(1.0)).sqrt();
        let ranked = (1u32..).zip(scores);
        let scaled = ranked.map(|(rank, score)| match self.scale {
            Scaling::Rank(constant) => 1.0 / (constant + f64::from(rank)),
            Scaling::MinMax if most > least => ((score - least) / (most - least)).max(LEAST),
            Scaling::MinMax => 1.0,
            Scaling::L2 if length > 0.0 => (score / length).max(LEAST),
            Scaling::ZScore if deviation > 0.0 => ((score - mean) / deviation).max(LEAST),
            Scaling::L2 | Scaling::ZScore => LEAST,
        });
        scaled.collect()
    }

    /// Combines the scores of a hit, where the queries that did not find it have none.
    fn combine(&self, scores: &[Option<f64>]) -> f64 {
        let weight = |i: usize| self.weights.get(i).copied().unwrap_or(1.0);
        let all = scores.iter().enumerate();
        let found = all
            .clone()
            .filter_map(|(i, score)| Some((weight(i), (*score)?)));
        let sum: f64 = found.clone().map(|(weight, score)| weight * score).sum();
        let weights: f64 = found.clone().map(|(weight, _)| weight).sum();
        if weights == 0.0 {
            return 0.0;
        }
        match self.mean {
            Mean::Sum => sum,
            Mean::Arithmetic => sum / all.map(|(i, _)| weight(i)).sum::<f64>(),
            Mean::Geometric => {
                let logs = found.map(|(weight, score)| weight * score.ln());
                (logs.sum::<f64>() / weights).exp()
            }
            Mean::Harmonic => weights / found.map(|(weight, score)| weight / score).sum::<f64>(),
        }
    }

    /// Combines the hits of several queries, best first.
    pub fn fuse(&self, lists: Vec<Vec<Hit>>) -> Result<Vec<Hit>> {
        let queries = lists.len();
        if !self.weights.is_empty() && self.weights.len() != queries {
            return Err(Error::illegal(format!(
                "number of weights [{}] must match number of sub-queries [{queries}] in hybrid \
                 query",
                self.weights.len()
            )));
        }
        let mut fused: BTreeMap<(String, String), (Hit, Vec<Option<f64>>)> = BTreeMap::new();
        for (i, hits) in lists.into_iter().enumerate() {
            let scores: Vec<_> = hits.iter().map(|hit| hit.score).collect();
            for (score, hit) in self.scaled(&scores).into_iter().zip(hits) {
                let index = hit.json["_index"].as_str().unwrap_or_default().to_string();
                let entry = fused.entry((index, hit.id.clone()));
                let (_, scores) = entry.or_insert_with(|| (hit, vec![None; queries]));
                scores[i] = Some(score);
            }
        }
        let fused = fused.into_values().map(|(hit, scores)| Hit {
            score: self.combine(&scores),
            ..hit
        });
        let mut fused: Vec<_> = fused.collect();
        fused.sort_by(|a, b| b.score.total_cmp(&a.score));
        for hit in &mut fused {
            hit.json["_score"] = single_precision(hit.score);
        }
        Ok(fused)
    }
}
