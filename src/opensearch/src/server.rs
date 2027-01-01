// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The HTTP interface.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::bail;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Query as Params, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use base64::prelude::*;
use futures::future::{join_all, try_join_all};
use mz_ddir_client::InputDesc;
use mz_text_analysis::{Analyzer, Definitions};
use serde_json::{Map, Value as Json, json};
use subtle::ConstantTimeEq;

use crate::config::Config;
use crate::dates;
use crate::error::{Error, Result};
use crate::host::{Failure, Host};
use crate::mapping::{self, FieldType, Index, Keyword};
use crate::page::{Hit, Rank};
use crate::program;
use crate::query::{Object, count, known, many, named, object, required, text};
use crate::rank;
use crate::reader::Reader;
use crate::rewrite;
use crate::search::{self, Found, Fusion, Search, Total};
use crate::source::Filter;
use crate::suggest;
use crate::template;

/// The version of OpenSearch whose interface this has.
const VERSION: &str = "3.10.1";

/// How often to renew a hold, which lasts for [`mz_ddir_client::HOLD_DURATION`].
const RENEW: Duration = Duration::from_secs(15);

/// How long a refresh waits for the runtime to catch up.
const REFRESH_TIMEOUT: Duration = Duration::from_secs(30);

/// A limit that no search reaches.
const FOREVER: Duration = Duration::from_secs(365 * 24 * 3600);

/// The longest that a scroll or a point in time can go unused, since the runtime has to keep all
/// history from then on.
const MAX_KEEP_ALIVE: i64 = 3_600_000;

/// The most searches of one `_msearch` that run at a time.
const MAX_CONCURRENT: usize = 16;

const MAX_SCROLLS: usize = 500;

const MAX_PITS: usize = 300;

/// The most queries of a `hybrid` one, as in OpenSearch. Each is a search of its own.
const MAX_HYBRID: usize = 5;

#[derive(Clone, Debug)]
pub struct Server(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    host: Host,
    config: Config,
    /// Set once the runtime maintains them.
    indexes: OnceLock<Vec<Index>>,
    contexts: Mutex<Contexts>,
    /// Makes holds reach the host in the order of the contexts that they are for.
    holding: tokio::sync::Mutex<()>,
}

/// The searches that go on at a time in the past, by their ids.
#[derive(Debug, Default)]
struct Contexts {
    scrolls: BTreeMap<String, Scroll>,
    pits: BTreeMap<String, Pit>,
}

impl Contexts {
    fn times(&self) -> impl Iterator<Item = u64> {
        let scrolls = self.scrolls.values().map(|scroll| scroll.at);
        scrolls.chain(self.pits.values().map(|pit| pit.at))
    }

    fn retain(&mut self, keep: impl Fn(u64, i64) -> bool) {
        self.scrolls
            .retain(|_, scroll| keep(scroll.at, scroll.expires));
        self.pits.retain(|_, pit| keep(pit.at, pit.expires));
    }
}

#[derive(Clone, Debug)]
struct Scroll {
    at: u64,
    /// What `now` means in its query, in milliseconds since the epoch.
    started: i64,
    expires: i64,
    targets: Vec<usize>,
    body: Object,
    /// The last hit of each index that a response had.
    cursors: BTreeMap<usize, String>,
}

/// A point in time.
#[derive(Clone, Debug)]
struct Pit {
    at: u64,
    created: i64,
    keep_alive: i64,
    /// In milliseconds since the epoch.
    expires: i64,
    targets: Vec<usize>,
}

type Args = BTreeMap<String, String>;

fn now() -> i64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    let millis = elapsed.unwrap_or_default().as_millis();
    i64::try_from(millis).expect("far in the future")
}

fn keep_alive(value: &str) -> Result<i64> {
    match dates::duration(value) {
        Some(millis) if millis <= MAX_KEEP_ALIVE => Ok(millis),
        Some(_) => Err(Error::illegal(format!(
            "Keep alive for request ({value}) is too large. It must be less than ({}m).",
            MAX_KEEP_ALIVE / 60_000
        ))),
        None => Err(Error::illegal(format!(
            "failed to parse [{value}] as a time value"
        ))),
    }
}

/// An id that nobody can guess.
fn new_id() -> String {
    BASE64_URL_SAFE_NO_PAD.encode(rand::random::<[u8; 24]>())
}

fn no_context(id: &str) -> Error {
    not_found(
        "search_context_missing_exception",
        format!("No search context found for id [{id}]"),
    )
}

fn too_many(kind: &'static str, what: &str, limit: usize) -> Error {
    Error::new(
        StatusCode::TOO_MANY_REQUESTS,
        kind,
        format!(
            "Trying to create too many {what} contexts. Must be less than or equal to: [{limit}]."
        ),
    )
}

fn not_found(kind: &'static str, reason: String) -> Error {
    Error::new(StatusCode::NOT_FOUND, kind, reason)
}

impl Server {
    pub fn new(host: Host, config: Config) -> std::result::Result<Self, anyhow::Error> {
        if config.users.is_empty() && !config.allow_anonymous {
            bail!("the config has no users and does not allow anonymous access either");
        }
        Ok(Server(Arc::new(Inner {
            host,
            config,
            indexes: OnceLock::new(),
            contexts: Mutex::default(),
            holding: tokio::sync::Mutex::default(),
        })))
    }

    /// Makes the runtime maintain the indexes. Requests fail until this is done.
    pub async fn install(&self) -> std::result::Result<(), anyhow::Error> {
        let inputs: BTreeMap<String, InputDesc> = loop {
            match self.0.host.inputs().await {
                Ok(inputs) => break inputs,
                Err(Failure::NotReady(e)) => {
                    tracing::info!("waiting for the runtime: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(e) => return Err(e.into()),
            }
        };
        let indexes = mapping::indexes(&inputs, &self.0.config.indexes)?;
        self.0.host.install(&program::manifest(&indexes)).await?;
        let names: Vec<_> = indexes.iter().map(|index| index.name.as_str()).collect();
        tracing::info!(?names, "the runtime maintains the indexes");
        self.0.indexes.set(indexes).expect("only set here");
        Ok(())
    }

    /// Keeps points in time readable for as long as clients asked for. Never returns.
    pub async fn hold(&self) {
        let mut interval = tokio::time::interval(RENEW);
        loop {
            interval.tick().await;
            if let Err(e) = self.renew().await {
                tracing::warn!("cannot hold a point in time: {e:?}");
            }
        }
    }

    /// Makes the host keep everything since the earliest context.
    async fn renew(&self) -> Result<()> {
        // The host only knows the last hold of each process, so an older request must not come after a
        // newer one.
        let _turn = self.0.holding.lock().await;
        loop {
            let now = now();
            let earliest = {
                let mut contexts = self.contexts();
                contexts.retain(|_, expires| expires > now);
                contexts.times().min()
            };
            let Some(earliest) = earliest else {
                return Ok(());
            };
            match self.0.host.hold(earliest).await {
                // It is lost, but this must not keep others from being held.
                Err(Failure::TooOld) => self.contexts().retain(|at, _| at > earliest),
                result => return Ok(result?),
            }
        }
    }

    fn contexts(&self) -> std::sync::MutexGuard<'_, Contexts> {
        self.0.contexts.lock().expect("not poisoned")
    }

    pub fn router(self) -> Router {
        Router::new().fallback(handle).with_state(self)
    }

    fn authorized(&self, headers: &HeaderMap) -> bool {
        let given = headers.get(header::AUTHORIZATION);
        let given = given.and_then(|value| value.to_str().ok()?.strip_prefix("Basic "));
        let given = given.and_then(|value| BASE64_STANDARD.decode(value).ok());
        let Some(given) = given else {
            return self.0.config.allow_anonymous;
        };
        // Looks at every user, so that the time does not say which ones exist.
        let users = self.0.config.users.iter().map(|(name, password)| {
            let expected = format!("{name}:{password}");
            bool::from(given.ct_eq(expected.as_bytes()))
        });
        users.fold(false, |found, matches| found | matches)
    }

    fn indexes(&self) -> Result<&[Index]> {
        let indexes = self.0.indexes.get().map(|indexes| indexes.as_slice());
        indexes.ok_or_else(|| {
            Error::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "cluster_block_exception",
                "the indexes are not ready yet",
            )
        })
    }

    /// The indexes that a comma-separated list of names and patterns stands for.
    fn targets(&self, names: &str, args: &Args) -> Result<Vec<usize>> {
        let indexes = self.indexes()?;
        let mut found = vec![];
        for name in names.split(',').filter(|name| !name.is_empty()) {
            let all = name == "_all";
            let pattern = if all { "*" } else { name };
            let matching = indexes.iter().enumerate().filter(|(_, index)| {
                let mut names = index.aliases.iter().chain([&index.name]);
                names.any(|name| named(pattern, name))
            });
            let before = found.len();
            found.extend(matching.map(|(i, _)| i));
            let is = |key: &str, value: &str| args.get(key).is_some_and(|x| x == value);
            let lenient = match all || name.contains('*') {
                true => !is("allow_no_indices", "false"),
                false => is("ignore_unavailable", "true"),
            };
            if found.len() == before && !lenient {
                return Err(not_found(
                    "index_not_found_exception",
                    format!("no such index [{name}]"),
                ));
            }
        }
        found.sort();
        found.dedup();
        Ok(found)
    }

    fn one(&self, name: &str) -> Result<usize> {
        match self.targets(name, &Args::new())?[..] {
            [index] => Ok(index),
            _ => Err(Error::illegal(format!("[{name}] is not a single index"))),
        }
    }

    /// The time to read at for a request that reads more than once.
    async fn latest(&self) -> Result<Option<u64>> {
        Ok(Some(self.0.host.latest().await?).filter(|at| *at != u64::MAX))
    }

    fn reader(&self, number: usize, at: Option<u64>) -> Result<Reader<'_>> {
        Ok(Reader {
            host: &self.0.host,
            number,
            index: &self.indexes()?[number],
            at,
        })
    }

    /// Runs a search on some indexes.
    async fn run(
        &self,
        targets: &[usize],
        body: &Object,
        at: Option<u64>,
        time: i64,
        cursors: &BTreeMap<usize, String>,
    ) -> Result<(Found, Vec<usize>)> {
        let indexes = self.indexes()?;
        let mut at = at;
        let rewrites = rewrite::needed(body);
        if at.is_none() && (targets.len() > 1 || rewrites) {
            at = self.latest().await?;
        }
        let mut searches = vec![];
        for i in targets {
            let rewritten = match rewrites {
                true => Some(rewrite::rewrite(self.reader(*i, at)?, indexes, body, time).await?),
                false => None,
            };
            let body = rewritten.as_ref().unwrap_or(body);
            let mut search = Search::parse(*i, &indexes[*i], body, time)?;
            if let Some(cursor) = cursors.get(i) {
                search.resume(cursor.clone());
            }
            searches.push(search);
        }
        let Some(first) = searches.first() else {
            let found = Found {
                max_score: Some(0.0),
                ..Found::default()
            };
            return Ok((found, vec![]));
        };
        let (from, size) = (first.page.from, first.page.size);
        if searches.len() == 1 {
            let found = searches[0].run(&self.0.host, at).await?;
            let sources = vec![targets[0]; found.hits.len()];
            return Ok((found, sources));
        }
        // Which hits to skip only shows once all of them are together.
        let sorts: Vec<_> = searches.iter().map(|search| search.sorts_text()).collect();
        for i in 0..sorts[0].len() {
            let mut kinds = sorts.iter().filter_map(|sorts| sorts[i]);
            if let Some(first) = kinds.next()
                && kinds.any(|kind| kind != first)
            {
                return Err(Error::illegal(
                    "Can't sort on a field that has incompatible sort types in the indexes",
                ));
            }
        }
        searches.iter_mut().for_each(|search| {
            search.page.size += search.page.from;
            search.page.from = 0;
        });
        let trees = search::Together::new(&mut searches);
        let found = try_join_all(searches.iter().map(|search| search.run(&self.0.host, at)));
        let aggregations = trees.run(&searches, &self.0.host, at);
        let (found, aggregations) = tokio::try_join!(found, aggregations)?;
        let mut hits = vec![];
        let mut all = Found {
            total: 0,
            max_score: None,
            hits: vec![],
            aggregations,
            sorted: found[0].sorted,
            track_total: found[0].track_total,
            terminated: found[0].terminated.map(|_| false),
        };
        for (i, found) in targets.iter().zip(found) {
            all.total += found.total;
            all.terminated = all.terminated.max(found.terminated);
            all.max_score = [all.max_score, found.max_score]
                .into_iter()
                .flatten()
                .reduce(f64::max);
            hits.extend(found.hits.into_iter().map(|hit| (*i, hit)));
        }
        hits.sort_by(|(_, a), (_, b)| Rank::compare(&a.order, &b.order));
        let hits = hits.into_iter().skip(from).take(size);
        let (sources, hits) = hits.unzip();
        all.hits = hits;
        Ok((all, sources))
    }

    /// Runs the queries of a `hybrid` query and puts their hits together.
    async fn hybrid(
        &self,
        targets: &[usize],
        body: &Object,
        hybrid: &Json,
        fusion: &Fusion,
        at: Option<u64>,
        time: i64,
    ) -> Result<Found> {
        let hybrid = object(hybrid, "hybrid")?;
        known(hybrid, "hybrid", &["queries", "pagination_depth", "filter"])?;
        for key in ["sort", "search_after", "min_score", "post_filter"] {
            if body.contains_key(key) {
                return Err(Error::unsupported(format!("[{key}] with a [hybrid] query")));
            }
        }
        let limit = |key: &str, default| body.get(key).map_or(Ok(default), |x| count(x, key));
        let (from, size) = (limit("from", 0)?, limit("size", 10)?);
        let depth = hybrid.get("pagination_depth");
        let depth = depth.map_or(Ok(from + size), |x| count(x, "pagination_depth"))?;
        let mut queries = hybrid.get("queries").map_or(&[][..], many).to_vec();
        if queries.is_empty() {
            return Err(Error::parsing(
                "[hybrid] requires 'queries' field with at least one clause",
            ));
        }
        if queries.len() > MAX_HYBRID {
            return Err(Error::illegal(format!(
                "Number of sub-queries exceeds maximum supported by [hybrid] query [{MAX_HYBRID}]"
            )));
        }
        if let Some(filter) = hybrid.get("filter") {
            for query in &mut queries {
                // The nearest neighbors are those among what the filter lets through.
                let near = query.get_mut("knn").and_then(|knn| knn.as_object_mut());
                match near.and_then(|knn| knn.values_mut().next()?.as_object_mut()) {
                    Some(options) => {
                        let mut filters = vec![filter.clone()];
                        filters.extend(options.remove("filter"));
                        options.insert("filter".into(), json!({"bool": {"filter": filters}}));
                    }
                    None => *query = json!({"bool": {"must": [query], "filter": filter}}),
                }
            }
        }
        let at = match at {
            Some(at) => Some(at),
            None => self.latest().await?,
        };
        let mut bodies = vec![];
        for query in &queries {
            let mut body = body.clone();
            body.remove("aggs");
            body.remove("aggregations");
            body.insert("query".into(), query.clone());
            body.insert("from".into(), json!(0));
            body.insert("size".into(), json!(depth.max(from + size)));
            bodies.push(body);
        }
        // Counts and aggregates whatever any of the queries matches.
        let mut any = body.clone();
        any.insert("query".into(), json!({"bool": {"should": queries}}));
        any.insert("size".into(), json!(0));
        any.insert("from".into(), json!(0));
        any.remove("highlight");
        bodies.push(any);
        let none = BTreeMap::new();
        let runs = bodies
            .iter()
            .map(|body| self.run(targets, body, at, time, &none));
        let mut found = try_join_all(runs).await?;
        let (mut all, _) = found.pop().expect("one more than queries");
        let lists = found.into_iter().map(|(found, _)| found.hits).collect();
        let hits: Vec<Hit> = fusion.fuse(lists)?;
        all.max_score = hits.first().map(|hit| hit.score);
        all.hits = hits.into_iter().skip(from).take(size).collect();
        Ok(all)
    }

    async fn search(&self, names: &str, args: &Args, mut body: Object) -> Result<Json> {
        let started = std::time::Instant::now();
        let own = body.remove("timeout");
        let own = own.map(|time| text(&time, "timeout")).transpose()?;
        let limit = |time: Option<&String>| {
            let time = time.filter(|time| *time != "-1").map(|time| {
                let millis = dates::duration(time).and_then(|millis| u64::try_from(millis).ok());
                let bad = || Error::illegal(format!("failed to parse [{time}] as a time value"));
                millis.map(Duration::from_millis).ok_or_else(bad)
            });
            Ok::<_, Error>(time.transpose()?.unwrap_or(FOREVER))
        };
        let partial = limit(own.as_ref().or(args.get("timeout")))?;
        let cancel = limit(args.get("cancel_after_time_interval"))?;
        let search = self.search_all(names, args, body);
        // The host leaves out searches that nobody waits for any more.
        match tokio::time::timeout(partial.min(cancel), search).await {
            Ok(found) => found,
            Err(_) if cancel <= partial => Err(Error::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "task_cancelled_exception",
                "the search took longer than [cancel_after_time_interval]",
            )),
            Err(_) => {
                let found = Found {
                    total: 0,
                    max_score: None,
                    hits: vec![],
                    aggregations: None,
                    sorted: false,
                    track_total: Total::Exact,
                    terminated: None,
                };
                let mut response = Map::new();
                fill(&mut response, found, 1, started.elapsed(), args);
                response["timed_out"] = json!(true);
                Ok(Json::Object(response))
            }
        }
    }

    async fn search_all(&self, names: &str, args: &Args, mut body: Object) -> Result<Json> {
        let started = std::time::Instant::now();
        merge_args(&mut body, args)?;
        let mut at = None;
        let mut targets = None;
        let mut pit_id = None;
        if let Some(pit) = body.remove("pit") {
            let pit = object(&pit, "pit")?;
            known(pit, "pit", &["id", "keep_alive"])?;
            let id = text(pit.get("id").unwrap_or(&Json::Null), "id")?;
            if !names.is_empty() {
                return Err(Error::illegal(
                    "[indices] cannot be used with point in time. Do not specify any index with \
                     point in time.",
                ));
            }
            let keep = pit
                .get("keep_alive")
                .map(|time| keep_alive(&text(time, "keep_alive")?));
            let keep = keep.transpose()?;
            let mut contexts = self.contexts();
            let found = contexts.pits.get_mut(&id).filter(|pit| pit.expires > now());
            let found = found.ok_or_else(|| no_context(&id))?;
            if let Some(keep) = keep {
                found.expires = now() + keep;
                found.keep_alive = keep;
            }
            at = Some(found.at);
            targets = Some(found.targets.clone());
            pit_id = Some(id);
        }
        let targets = match targets {
            Some(targets) => targets,
            None => self.targets(if names.is_empty() { "_all" } else { names }, args)?,
        };
        let pipeline = body.remove("search_pipeline");
        let hybrid = body
            .get("query")
            .and_then(|query| query.get("hybrid"))
            .cloned();

        let mut response = Map::new();
        if let Some(scroll) = args.get("scroll") {
            if hybrid.is_some() || body.contains_key("search_after") || body.contains_key("from") {
                return Err(Error::illegal(
                    "a scroll cannot have a [hybrid] query, [search_after] or [from]",
                ));
            }
            let keep = keep_alive(scroll)?;
            let scroll = Scroll {
                at: self.0.host.latest().await?,
                started: now(),
                expires: now() + keep,
                targets,
                body,
                cursors: BTreeMap::new(),
            };
            let id = new_id();
            {
                let mut contexts = self.contexts();
                if contexts.scrolls.len() >= MAX_SCROLLS {
                    let kind = "too_many_scroll_contexts_exception";
                    return Err(too_many(kind, "scroll", MAX_SCROLLS));
                }
                contexts.scrolls.insert(id.clone(), scroll.clone());
            }
            let page = async {
                self.renew().await?;
                self.scroll(scroll, &id, args).await
            };
            let page = page.await;
            if page.is_err() {
                self.contexts().scrolls.remove(&id);
            }
            return page;
        }
        let time = now();
        let suggest = body.remove("suggest").filter(|x| !x.is_null());
        if suggest.is_some() && at.is_none() {
            at = self.latest().await?;
        }
        let source = Filter::parse(body.get("_source"))?;
        let suggest = async {
            let Some(suggest) = &suggest else {
                return Ok(None);
            };
            let all = targets.iter().map(async |i| {
                suggest::suggest(self.reader(*i, at)?, suggest, &source, time).await
            });
            let all = try_join_all(all).await?;
            Ok::<_, Error>(Some(suggest::merge(suggest, all)))
        };
        let suggested = suggest.await?;
        let asks = ["query", "aggs", "aggregations", "sort", "knn"];
        let found = match (hybrid, pipeline) {
            // Without anything else to do, no document is a hit.
            (None, None)
                if suggested.is_some() && !asks.iter().any(|key| body.contains_key(*key)) =>
            {
                Found::default()
            }
            (None, None) => {
                self.run(&targets, &body, at, time, &BTreeMap::new())
                    .await?
                    .0
            }
            (Some(hybrid), Some(pipeline)) => {
                let fusion = Fusion::parse(&pipeline)?;
                self.hybrid(&targets, &body, &hybrid, &fusion, at, time)
                    .await?
            }
            (Some(_), None) => {
                return Err(Error::illegal(
                    "a [hybrid] query needs a [search_pipeline] in the request, which says how to \
                     combine scores",
                ));
            }
            (None, Some(_)) => {
                return Err(Error::unsupported(
                    "a [search_pipeline] without a [hybrid] query",
                ));
            }
        };
        if let Some(id) = pit_id {
            response.insert("pit_id".into(), json!(id));
        }
        fill(&mut response, found, targets.len(), started.elapsed(), args);
        response.extend(suggested.map(|suggested| ("suggest".to_string(), json!(suggested))));
        Ok(Json::Object(response))
    }

    /// Reads the next page of a scroll.
    async fn scroll(&self, mut scroll: Scroll, id: &str, args: &Args) -> Result<Json> {
        let started = std::time::Instant::now();
        let at = Some(scroll.at);
        let time = scroll.started;
        let run = self.run(&scroll.targets, &scroll.body, at, time, &scroll.cursors);
        let (found, sources) = run.await?;
        for (i, hit) in sources.iter().zip(&found.hits) {
            scroll.cursors.insert(*i, hit.cursor.clone());
        }
        // Only the first page has these.
        scroll.body.remove("aggs");
        scroll.body.remove("aggregations");
        let shards = scroll.targets.len();
        // A client may have cleared it in the meantime.
        if let Some(stored) = self.contexts().scrolls.get_mut(id) {
            *stored = scroll;
        }
        let mut response = Map::new();
        response.insert("_scroll_id".into(), json!(id));
        fill(&mut response, found, shards, started.elapsed(), args);
        Ok(Json::Object(response))
    }

    async fn next_scroll(&self, id: &str, keep: Option<&str>, args: &Args) -> Result<Json> {
        let keep = keep.map(keep_alive).transpose()?;
        let scroll = {
            let mut contexts = self.contexts();
            let found = contexts
                .scrolls
                .get_mut(id)
                .filter(|scroll| scroll.expires > now());
            let found = found.ok_or_else(|| no_context(id))?;
            if let Some(keep) = keep {
                found.expires = now() + keep;
            }
            found.clone()
        };
        self.scroll(scroll, id, args).await
    }

    /// Runs several searches. Their bodies are templates if `rendered` is false.
    async fn multi(&self, names: &str, args: &Args, body: &[u8], rendered: bool) -> Result<Json> {
        let started = std::time::Instant::now();
        let lines = std::str::from_utf8(body).map_err(|e| Error::parsing(e.to_string()))?;
        let lines: Vec<_> = lines
            .lines()
            .filter(|line| !line.trim().is_empty())
            .collect();
        if lines.is_empty() || lines.len() % 2 == 1 {
            return Err(Error::illegal(
                "The msearch request must have a header and a body for each \
                                       search and be terminated by a newline [\\n]",
            ));
        }
        let parse = |line: &str| {
            let json: Json =
                serde_json::from_str(line).map_err(|e| Error::parsing(e.to_string()))?;
            object(&json, "msearch").cloned()
        };
        let mut requests = vec![];
        for pair in lines.chunks(2) {
            requests.push((parse(pair[0])?, parse(pair[1])?));
        }
        let run = async |(head, body): &(Object, Object)| {
            let mut args = args.clone();
            let mut names = names.to_string();
            for (key, value) in head {
                match key.as_str() {
                    "index" | "indices" => {
                        let list = many(value).iter().map(|name| text(name, "index"));
                        names = list.collect::<Result<Vec<_>>>()?.join(",");
                    }
                    key => {
                        args.insert(key.into(), text(value, key)?);
                    }
                }
            }
            let body = match rendered {
                true => body.clone(),
                false => object(&template::render(body)?, "template")?.clone(),
            };
            self.search(&names, &args, body).await
        };
        let mut responses = vec![];
        for chunk in requests.chunks(MAX_CONCURRENT) {
            for result in join_all(chunk.iter().map(&run)).await {
                responses.push(match result {
                    Ok(mut response) => {
                        response["status"] = json!(200);
                        response
                    }
                    Err(e) => e.body(),
                });
            }
        }
        Ok(json!({"took": millis(started.elapsed()), "responses": responses}))
    }

    async fn document(&self, name: &str, id: &str, args: &Args) -> Result<(bool, Json)> {
        let i = self.one(name)?;
        let index = &self.indexes()?[i];
        let ids = [id.to_string()];
        let mut found = self.reader(i, None)?.documents(&ids).await?;
        let mut out = Map::new();
        out.insert("_index".into(), json!(index.name));
        out.insert("_id".into(), json!(id));
        let source = found.remove(id);
        let exists = source.is_some();
        if let Some(source) = source {
            out.extend(existing(&source, &source_filter(args)?));
        } else {
            out.insert("found".into(), json!(false));
        }
        Ok((exists, Json::Object(out)))
    }

    async fn documents(&self, name: &str, args: &Args, body: &Object) -> Result<Json> {
        known(body, "mget", &["docs", "ids"])?;
        let mut wanted = vec![];
        for id in body.get("ids").map_or(&[][..], many) {
            wanted.push((name.to_string(), text(id, "ids")?, source_filter(args)?));
        }
        for doc in body.get("docs").map_or(&[][..], many) {
            let doc = object(doc, "docs")?;
            known(doc, "docs", &["_index", "_id", "_source"])?;
            let index = doc
                .get("_index")
                .map(|index| text(index, "_index"))
                .transpose()?;
            let id = text(doc.get("_id").unwrap_or(&Json::Null), "_id")?;
            let filter = match doc.get("_source") {
                None => source_filter(args)?,
                filter => Filter::parse(filter)?,
            };
            wanted.push((index.unwrap_or_else(|| name.into()), id, filter));
        }
        if wanted.is_empty() {
            return Err(Error::illegal("Validation Failed: 1: no documents to get;"));
        }
        let mut ids: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for (name, id, _) in &wanted {
            if let Ok(i) = self.one(name) {
                ids.entry(i).or_default().push(id.clone());
            }
        }
        let indexes = self.indexes()?;
        let reads = ids.iter_mut().map(async |(i, ids)| {
            ids.sort();
            ids.dedup();
            let found = self.reader(*i, None)?.documents(ids).await?;
            Ok::<_, Error>((*i, found))
        });
        let found: BTreeMap<_, _> = try_join_all(reads).await?.into_iter().collect();
        let docs = wanted
            .iter()
            .map(|(name, id, filter)| match self.one(name) {
                Err(e) => {
                    let mut error = e.body();
                    json!({"_index": name, "_id": id, "error": error["error"].take()})
                }
                Ok(i) => {
                    let mut out = Map::new();
                    out.insert("_index".into(), json!(indexes[i].name));
                    out.insert("_id".into(), json!(id));
                    match found[&i].get(id) {
                        Some(source) => out.extend(existing(source, filter)),
                        None => {
                            out.insert("found".into(), json!(false));
                        }
                    }
                    Json::Object(out)
                }
            });
        Ok(json!({ "docs": docs.collect::<Vec<_>>() }))
    }

    /// Says whether the indexes understand a query.
    async fn validate(&self, names: &str, args: &Args, mut body: Object) -> Result<Json> {
        merge_args(&mut body, args)?;
        known(&body, "validate", &["query"])?;
        let wanted = |key: &str| args.get(key).is_some_and(|x| x != "false");
        let targets = self.targets(names, args)?;
        let time = now();
        let mut valid = true;
        let mut explanations = vec![];
        let at = match rewrite::needed(&body) {
            true => self.latest().await?,
            false => None,
        };
        for i in &targets {
            let reader = self.reader(*i, at)?;
            let parsed = async {
                let body = rewrite::rewrite(reader, self.indexes()?, &body, time).await?;
                Search::parse(*i, reader.index, &body, time).map(|search| search.describe())
            };
            let name = &reader.index.name;
            explanations.push(match parsed.await {
                Ok(text) => json!({"index": name, "valid": true, "explanation": text}),
                Err(e) => {
                    valid = false;
                    let error = e.body()["error"]["reason"].take();
                    json!({"index": name, "valid": false, "error": error})
                }
            });
        }
        let count = targets.len();
        let mut out = json!({
            "_shards": {"total": count, "successful": count, "failed": 0},
            "valid": valid,
        });
        if ["explain", "rewrite", "all_shards"].into_iter().any(wanted) {
            out["explanations"] = json!(explanations);
        }
        Ok(out)
    }

    /// Says how a query scores one document.
    async fn explain(
        &self,
        name: &str,
        id: &str,
        args: &Args,
        mut body: Object,
    ) -> Result<Response> {
        let mut own = args.clone();
        let filter = source_filter(args)?;
        own.retain(|key, _| !key.starts_with("_source") && key != "stored_fields");
        merge_args(&mut body, &own)?;
        known(&body, "explain", &["query"])?;
        if !body.contains_key("query") {
            return Err(Error::illegal("Validation Failed: 1: query is missing;"));
        }
        let i = self.one(name)?;
        let at = self.latest().await?;
        let ids = [id.to_string()];
        let document = self.reader(i, at)?.documents(&ids).await?.remove(id);
        let mut out = json!({"_index": self.indexes()?[i].name, "_id": id, "matched": false});
        let Some(document) = document else {
            return Ok((StatusCode::NOT_FOUND, axum::Json(out)).into_response());
        };
        body.insert("post_filter".into(), json!({"ids": {"values": [id]}}));
        body.insert("size".into(), json!(1));
        body.insert("explain".into(), json!(true));
        let (mut found, _) = self.run(&[i], &body, at, now(), &BTreeMap::new()).await?;
        out["explanation"] = match found.hits.pop() {
            Some(mut hit) => {
                out["matched"] = json!(true);
                hit.json["_explanation"].take()
            }
            None => json!({"value": 0.0, "description": "no matching clause", "details": []}),
        };
        if args.keys().any(|key| key.starts_with("_source")) {
            out["get"] = Json::Object(existing(&document, &filter));
        }
        Ok(axum::Json(out).into_response())
    }

    /// Measures how good the hits of searches are.
    async fn rank(&self, names: &str, body: &Object) -> Result<Json> {
        let (metric, requests) = rank::parse(body)?;
        let none = Args::new();
        let mut results = vec![];
        let mut requests = requests.into_iter().peekable();
        while requests.peek().is_some() {
            let some: Vec<_> = requests.by_ref().take(MAX_CONCURRENT).collect();
            let found = some
                .iter()
                .map(|rated| self.search(names, &none, rated.body.clone()));
            let found = join_all(found).await;
            for (rated, found) in some.into_iter().zip(found) {
                let hits = found.map(|mut found| match found["hits"]["hits"].take() {
                    Json::Array(hits) => hits,
                    _ => vec![],
                });
                results.push((rated, hits));
            }
        }
        Ok(rank::respond(&metric, results))
    }

    /// Waits until searches see everything that was written before.
    async fn refresh(&self) -> Result<()> {
        let now = self.0.host.now().await?;
        let deadline = tokio::time::Instant::now() + REFRESH_TIMEOUT;
        while self.0.host.latest().await? < now {
            if tokio::time::Instant::now() > deadline {
                return Err(Error::new(
                    StatusCode::GATEWAY_TIMEOUT,
                    "timeout_exception",
                    "the runtime does not keep up with its inputs",
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }

    fn describe(&self, names: &str, args: &Args, parts: &[&str]) -> Result<Json> {
        let mut out = Map::new();
        for i in self.targets(names, args)? {
            let index = &self.indexes()?[i];
            let mut described = Map::new();
            for part in parts {
                let value = match *part {
                    "aliases" => {
                        let aliases = index.aliases.iter().map(|name| (name.clone(), json!({})));
                        Json::Object(aliases.collect())
                    }
                    "mappings" => index.mappings(),
                    _ => json!({"index": {
                        "number_of_shards": "1",
                        "number_of_replicas": "0",
                        "provided_name": index.name,
                        "blocks": {"write": "true"},
                    }}),
                };
                described.insert(part.to_string(), value);
            }
            out.insert(index.name.clone(), Json::Object(described));
        }
        Ok(Json::Object(out))
    }

    fn capabilities(&self, names: &str, args: &Args, body: &Object) -> Result<Json> {
        let targets = self.targets(names, args)?;
        let patterns = match (args.get("fields"), body.get("fields")) {
            (Some(fields), _) => fields.split(',').map(String::from).collect(),
            (None, Some(fields)) => {
                let fields = many(fields).iter().map(|field| text(field, "fields"));
                fields.collect::<Result<Vec<_>>>()?
            }
            (None, None) => return Err(Error::illegal("specified fields can't be null or empty")),
        };
        let mut fields: BTreeMap<&str, Map<String, Json>> = BTreeMap::new();
        let indexes = self.indexes()?;
        for i in &targets {
            for field in &indexes[*i].fields {
                let mut patterns = patterns.iter();
                let wanted = !field.hidden && patterns.any(|pattern| named(pattern, &field.name));
                if !wanted {
                    continue;
                }
                let typ = field.type_name();
                fields.entry(&field.name).or_default().insert(
                    typ.into(),
                    json!({"type": typ, "searchable": field.indexed, "aggregatable": field.has_doc_values()}),
                );
            }
        }
        let names: Vec<_> = targets.iter().map(|i| &indexes[*i].name).collect();
        Ok(json!({"indices": names, "fields": fields}))
    }

    fn analyze(&self, name: Option<&str>, body: &Object) -> Result<Json> {
        let chain = ["tokenizer", "filter", "char_filter"];
        known(
            body,
            "analyze",
            &[&chain[..], &["analyzer", "normalizer", "field", "text"]].concat(),
        )?;
        let index = name.map(|name| self.one(name)).transpose()?;
        let index = index
            .map(|i| Ok::<_, Error>(&self.indexes()?[i]))
            .transpose()?;
        let built_in = Definitions::default();
        let definitions = index.map_or(&built_in, |index| &index.definitions);
        let get = |key: &str| body.get(key).map(|json| text(json, key)).transpose();
        let own = body.iter().filter(|(key, _)| chain.contains(&key.as_str()));
        let own: Object = own
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let analyzer = if let Some(name) = get("analyzer")? {
            definitions.analyzer(&name).map_err(Error::illegal)?
        } else if let Some(name) = get("normalizer")? {
            definitions.normalizer(&name).map_err(Error::illegal)?
        } else if !own.is_empty() {
            let custom = definitions.custom(&Json::Object(own));
            custom.map_err(Error::illegal)?
        } else if let (Some(name), Some(index)) = (get("field")?, index) {
            match index.field(&name).map(|(_, field)| &field.typ) {
                Some(FieldType::Text(text)) => text.analyzer.clone(),
                Some(FieldType::Keyword(Keyword {
                    normalizer: Some(normalizer),
                    ..
                })) => normalizer.clone(),
                _ => Analyzer::Keyword,
            }
        } else {
            definitions.analyzer("default").unwrap_or_default()
        };
        let mut tokens = vec![];
        let (mut offset, mut start) = (0, 0);
        for value in required(body, "analyze", "text").map(many)? {
            let value = text(value, "text")?;
            // Offsets count what Java calls characters.
            let units = |end: usize| value[..end].encode_utf16().count();
            let mut last = 0;
            for token in analyzer.tokens(&value) {
                last = start + token.position;
                let mut shown = json!({
                    "token": token.term,
                    "start_offset": offset + units(token.span.start),
                    "end_offset": offset + units(token.span.end),
                    "type": token.kind,
                    "position": last,
                });
                if token.position_length > 1 {
                    shown["positionLength"] = json!(token.position_length);
                }
                tokens.push(shown);
            }
            offset += units(value.len()) + 1;
            start = last + 1 + analyzer.position_increment_gap();
        }
        Ok(json!({ "tokens": tokens }))
    }

    async fn cat(&self, args: &Args) -> Result<Response> {
        let mut rows = vec![];
        for (i, index) in self.indexes()?.iter().enumerate() {
            let all = Object::from_iter([("size".to_string(), json!(0))]);
            let count = self.run(&[i], &all, None, now(), &BTreeMap::new()).await;
            let (health, count) = match count {
                Ok((found, _)) => ("green", found.total.to_string()),
                Err(_) => ("red", String::new()),
            };
            rows.push((health, &index.name, count));
        }
        if args.get("format").is_some_and(|format| format == "json") {
            let rows = rows.into_iter().map(|(health, name, count)| {
                json!({"health": health, "status": "open", "index": name, "pri": "1", "rep": "0",
                       "docs.count": count, "docs.deleted": "0"})
            });
            return Ok(axum::Json(rows.collect::<Vec<_>>()).into_response());
        }
        let mut out = String::new();
        if args.contains_key("v") {
            out.push_str("health status index pri rep docs.count docs.deleted\n");
        }
        for (health, name, count) in rows {
            out.push_str(&format!("{health} open {name} 1 0 {count} 0\n"));
        }
        Ok(out.into_response())
    }

    async fn health(&self) -> Json {
        let (status, count) = match self.0.host.latest().await {
            Ok(_) => match self.indexes() {
                Ok(indexes) => ("green", indexes.len()),
                Err(_) => ("red", 0),
            },
            Err(_) => ("red", 0),
        };
        json!({
            "cluster_name": "materialize",
            "status": status,
            "timed_out": false,
            "number_of_nodes": 1,
            "number_of_data_nodes": 1,
            "discovered_master": true,
            "discovered_cluster_manager": true,
            "active_primary_shards": count,
            "active_shards": count,
            "relocating_shards": 0,
            "initializing_shards": 0,
            "unassigned_shards": 0,
            "delayed_unassigned_shards": 0,
            "number_of_pending_tasks": 0,
            "number_of_in_flight_fetch": 0,
            "task_max_waiting_in_queue_millis": 0,
            "active_shards_percent_as_number": if status == "green" { 100.0 } else { 0.0 },
        })
    }

    async fn route(
        &self,
        method: &Method,
        path: &[&str],
        args: &Args,
        body: &[u8],
    ) -> Result<Response> {
        let json = || -> Result<Object> {
            let body = match args.get("source") {
                Some(source) if body.is_empty() => source.as_bytes(),
                _ => body,
            };
            if body.iter().all(|b| b.is_ascii_whitespace()) {
                return Ok(Object::new());
            }
            let json: Json =
                serde_json::from_slice(body).map_err(|e| Error::parsing(e.to_string()))?;
            object(&json, "request body").cloned()
        };
        let reply = |json: Json| {
            let json = match args.get("filter_path") {
                None => json,
                Some(paths) => {
                    let (without, with): (Vec<_>, Vec<_>) =
                        paths.split(',').partition(|path| path.starts_with('-'));
                    let without: Vec<_> = without.iter().map(|path| &path[1..]).collect();
                    let filter = json!({"includes": with, "excludes": without});
                    Filter::parse(Some(&filter))?.apply(&json)
                }
            };
            Ok(axum::Json(json).into_response())
        };
        let shards = json!({"total": 1, "successful": 1, "skipped": 0, "failed": 0});
        let read = method == Method::GET || method == Method::HEAD;
        let ask = read || method == Method::POST;
        match path {
            [] if read => reply(json!({
                "name": "materialize",
                "cluster_name": "materialize",
                "cluster_uuid": "_na_",
                "version": {
                    "distribution": "opensearch",
                    "number": VERSION,
                    "build_type": "docker",
                    "build_hash": "unknown",
                    "build_date": "1970-01-01T00:00:00Z",
                    "build_snapshot": false,
                    "lucene_version": "10.1.0",
                    "minimum_wire_compatibility_version": "2.19.0",
                    "minimum_index_compatibility_version": "2.0.0",
                },
                "tagline": "The OpenSearch Project: https://opensearch.org/",
            })),
            ["_cluster", "health", ..] if read => reply(self.health().await),
            ["_cat", "indices", ..] if read => self.cat(args).await,
            ["_search"] if ask => reply(self.search("", args, json()?).await?),
            [names, "_search"] if ask => reply(self.search(names, args, json()?).await?),
            ["_search", "template"] | [_, "_search", "template"] if ask => {
                let names = if path.len() == 2 { "" } else { path[0] };
                let body = template::render(&json()?)?;
                let body = object(&body, "template")?.clone();
                reply(self.search(names, args, body).await?)
            }
            ["_render", "template"] if ask => {
                reply(json!({"template_output": template::render(&json()?)?}))
            }
            ["_render", "template", _] if ask => Err(Error::unsupported("a stored template")),
            ["_validate", "query"] if ask => reply(self.validate("_all", args, json()?).await?),
            [names, "_validate", "query"] if ask => {
                reply(self.validate(names, args, json()?).await?)
            }
            [name, "_explain", id] if ask => self.explain(name, id, args, json()?).await,
            ["_rank_eval"] if ask => reply(self.rank("", &json()?).await?),
            [names, "_rank_eval"] if ask => reply(self.rank(names, &json()?).await?),
            ["_search", "point_in_time", "_all"] if method == Method::GET => {
                let time = now();
                let contexts = self.contexts();
                let live = contexts.pits.iter().filter(|(_, pit)| pit.expires > time);
                let live = live.map(|(id, pit)| {
                    json!({
                        "pit_id": id,
                        "creation_time": pit.created,
                        "keep_alive": pit.keep_alive,
                    })
                });
                reply(json!({ "pits": live.collect::<Vec<_>>() }))
            }
            ["_search", "scroll", rest @ ..] if ask => {
                let body = json()?;
                known(&body, "scroll", &["scroll", "scroll_id"])?;
                let field = |key: &str| match body.get(key) {
                    Some(value) => text(value, key).map(Some),
                    None => Ok(args.get(key).cloned()),
                };
                let id = field("scroll_id")?.or(rest.first().map(|id| id.to_string()));
                let id = id.ok_or_else(|| Error::illegal("scrollId is missing"))?;
                reply(
                    self.next_scroll(&id, field("scroll")?.as_deref(), args)
                        .await?,
                )
            }
            ["_search", "scroll", rest @ ..] if method == Method::DELETE => {
                let body = json()?;
                let mut ids: Vec<_> = rest
                    .iter()
                    .flat_map(|ids| ids.split(','))
                    .map(String::from)
                    .collect();
                for id in body.get("scroll_id").map_or(&[][..], many) {
                    ids.push(text(id, "scroll_id")?);
                }
                let scrolls = &mut self.contexts().scrolls;
                let before = scrolls.len();
                scrolls.retain(|id, _| ids != ["_all"] && !ids.contains(id));
                reply(json!({"succeeded": true, "num_freed": before - scrolls.len()}))
            }
            [names, "_search", "point_in_time"] if method == Method::POST => {
                let missing = || Error::illegal("[keep_alive] is missing");
                let keep = keep_alive(args.get("keep_alive").ok_or_else(missing)?)?;
                let targets = self.targets(names, args)?;
                let pit = Pit {
                    at: self.0.host.latest().await?,
                    created: now(),
                    keep_alive: keep,
                    expires: now() + keep,
                    targets,
                };
                let id = new_id();
                {
                    let pits = &mut self.contexts().pits;
                    if pits.len() >= MAX_PITS {
                        let kind = "rejected_execution_exception";
                        return Err(too_many(kind, "point in time", MAX_PITS));
                    }
                    pits.insert(id.clone(), pit);
                }
                if let Err(e) = self.renew().await {
                    self.contexts().pits.remove(&id);
                    return Err(e);
                }
                reply(json!({"pit_id": id, "_shards": shards, "creation_time": now()}))
            }
            ["_search", "point_in_time", rest @ ..] if method == Method::DELETE => {
                let body = json()?;
                let ids = body.get("pit_id").map_or(&[][..], many);
                let ids = ids.iter().map(|id| text(id, "pit_id"));
                let mut ids = ids.collect::<Result<Vec<_>>>()?;
                let live = &mut self.contexts().pits;
                if rest == ["_all"] {
                    ids.extend(live.keys().cloned());
                }
                let delete = |id: &String| {
                    let known = live.remove(id).is_some();
                    json!({"successful": known, "pit_id": id})
                };
                let pits: Vec<_> = ids.iter().map(delete).collect();
                reply(json!({ "pits": pits }))
            }
            ["_msearch"] if ask => reply(self.multi("", args, body, true).await?),
            [names, "_msearch"] if ask => reply(self.multi(names, args, body, true).await?),
            ["_msearch", "template"] if ask => reply(self.multi("", args, body, false).await?),
            [names, "_msearch", "template"] if ask => {
                reply(self.multi(names, args, body, false).await?)
            }
            ["_count"] | [_, "_count"] if ask => {
                let names = if path.len() == 1 { "_all" } else { path[0] };
                let mut body = json()?;
                merge_args(&mut body, args)?;
                known(&body, "count", &["query", "min_score", "terminate_after"])?;
                body.insert("size".into(), json!(0));
                let targets = self.targets(names, args)?;
                let none = BTreeMap::new();
                let (found, _) = self.run(&targets, &body, None, now(), &none).await?;
                let total = found.total;
                reply(json!({"count": total, "_shards": shards}))
            }
            [name, "_doc", id] if read => {
                let (found, doc) = self.document(name, id, args).await?;
                let status = if found {
                    StatusCode::OK
                } else {
                    StatusCode::NOT_FOUND
                };
                Ok((status, axum::Json(doc)).into_response())
            }
            [name, "_source", id] if read => match self.document(name, id, args).await? {
                (true, mut doc) => reply(doc["_source"].take()),
                (false, _) => Err(not_found(
                    "resource_not_found_exception",
                    format!("Document not found [{name}]/[{id}]"),
                )),
            },
            ["_mget"] if ask => reply(self.documents("", args, &json()?).await?),
            [name, "_mget"] if ask => reply(self.documents(name, args, &json()?).await?),
            ["_refresh"] | [_, "_refresh"] if ask => {
                if let [name, _] = path {
                    self.targets(name, args)?;
                }
                self.refresh().await?;
                reply(json!({"_shards": {"total": 1, "successful": 1, "failed": 0}}))
            }
            ["_analyze"] if ask => reply(self.analyze(None, &json()?)?),
            [name, "_analyze"] if ask => reply(self.analyze(Some(name), &json()?)?),
            ["_field_caps"] if ask => reply(self.capabilities("_all", args, &json()?)?),
            [names, "_field_caps"] if ask => reply(self.capabilities(names, args, &json()?)?),
            ["_mapping" | "_mappings"] if read => {
                reply(self.describe("_all", args, &["mappings"])?)
            }
            [names, "_mapping" | "_mappings"] if read => {
                reply(self.describe(names, args, &["mappings"])?)
            }
            ["_settings"] if read => reply(self.describe("_all", args, &["settings"])?),
            [names, "_settings"] if read => reply(self.describe(names, args, &["settings"])?),
            ["_alias" | "_aliases"] if read => reply(self.describe("_all", args, &["aliases"])?),
            ["_alias", name] if read => reply(self.describe(name, args, &["aliases"])?),
            [names, "_alias" | "_aliases"] if read => {
                reply(self.describe(names, args, &["aliases"])?)
            }
            [names] if read && !names.starts_with('_') || path == ["_all"] && read => {
                reply(self.describe(names, args, &["aliases", "mappings", "settings"])?)
            }
            ["_bulk"]
            | [
                _,
                "_bulk" | "_doc" | "_create" | "_update" | "_delete_by_query" | "_update_by_query"
                | "_mapping" | "_settings" | "_alias" | "_aliases",
                ..,
            ] => Err(read_only()),
            [name] if !name.starts_with('_') => Err(read_only()),
            _ => Err(Error::illegal(format!(
                "no handler found for uri [/{}] and method [{method}]",
                path.join("/")
            ))),
        }
    }
}

fn read_only() -> Error {
    Error::new(
        StatusCode::FORBIDDEN,
        "cluster_block_exception",
        "blocked by: [FORBIDDEN/8/index write (api)]. Materialize maintains the documents of this \
         index",
    )
}

fn source_filter(args: &Args) -> Result<Filter> {
    let includes = args.get("_source_includes").or(args.get("_source_include"));
    let excludes = args.get("_source_excludes").or(args.get("_source_exclude"));
    match args.get("_source").map(|x| x.as_str()) {
        Some("false") => Filter::parse(Some(&json!(false))),
        Some("true") | None => {
            Filter::of_lists(includes.map(|x| x.as_str()), excludes.map(|x| x.as_str()))
        }
        list => Filter::of_lists(list, excludes.map(|x| x.as_str())),
    }
}

/// What a response says about a document that exists.
fn existing(source: &Json, filter: &Filter) -> Map<String, Json> {
    let mut out = Map::new();
    out.insert("_version".into(), json!(1));
    out.insert("_seq_no".into(), json!(0));
    out.insert("_primary_term".into(), json!(1));
    out.insert("found".into(), json!(true));
    if !filter.none {
        out.insert("_source".into(), filter.apply(source));
    }
    out
}

/// Adds what the URL says to the body of a search.
fn merge_args(body: &mut Object, args: &Args) -> Result<()> {
    for (key, value) in args {
        let value = match key.as_str() {
            "q" => {
                let mut query = json!({"query": value});
                for (arg, option) in [
                    ("df", "default_field"),
                    ("default_operator", "default_operator"),
                    ("analyzer", "analyzer"),
                    ("lenient", "lenient"),
                    ("analyze_wildcard", "analyze_wildcard"),
                ] {
                    if let Some(value) = args.get(arg) {
                        query[option] = json!(value);
                    }
                }
                body.insert("query".into(), json!({ "query_string": query }));
                continue;
            }
            "sort" => value.split(',').collect(),
            "docvalue_fields" | "stored_fields" => value.split(',').collect(),
            "size" | "from" | "terminate_after" => {
                let number = value.parse::<usize>();
                json!(number.map_err(|e| Error::illegal(format!("[{key}]: {e}")))?)
            }
            "track_scores" | "version" | "seq_no_primary_term" | "typed_keys" | "explain" => {
                json!(value == "true")
            }
            "track_total_hits" => match value.as_str() {
                "false" => json!(false),
                "true" | "" => json!(true),
                most => {
                    let most = most.parse::<i64>();
                    json!(most.map_err(|e| Error::illegal(format!("[{key}]: {e}")))?)
                }
            },
            "_source" => match value.as_str() {
                "true" => json!(true),
                "false" => json!(false),
                list => list.split(',').collect(),
            },
            "_source_includes" | "_source_excludes" => {
                let list = |key: &str| args.get(key).map_or(vec![], |x| x.split(',').collect());
                let (includes, excludes) = (list("_source_includes"), list("_source_excludes"));
                let filter = json!({"includes": includes, "excludes": excludes});
                body.insert("_source".into(), filter);
                continue;
            }
            "search_pipeline" => return Err(Error::unsupported("a [search_pipeline] by name")),
            // The rest are for others to read, or say how to spread work that this does not have.
            "df"
            | "default_operator"
            | "analyzer"
            | "scroll"
            | "timeout"
            | "cancel_after_time_interval"
            | "rest_total_hits_as_int"
            | "filter_path"
            | "source"
            | "source_content_type"
            | "pretty"
            | "human"
            | "error_trace"
            | "ignore_unavailable"
            | "allow_no_indices"
            | "expand_wildcards"
            | "ignore_throttled"
            | "preference"
            | "routing"
            | "search_type"
            | "request_cache"
            | "batched_reduce_size"
            | "max_concurrent_shard_requests"
            | "pre_filter_shard_size"
            | "ccs_minimize_roundtrips"
            | "max_concurrent_searches"
            | "phase_took"
            | "lenient"
            | "analyze_wildcard" => {
                continue;
            }
            other => {
                return Err(Error::illegal(format!(
                    "request [/_search] contains unrecognized parameter: [{other}]"
                )));
            }
        };
        body.insert(key.clone(), value);
    }
    Ok(())
}

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

/// Writes the response of a search.
fn fill(out: &mut Map<String, Json>, found: Found, shards: usize, took: Duration, args: &Args) {
    out.insert("took".into(), json!(millis(took)));
    out.insert("timed_out".into(), json!(false));
    if let Some(terminated) = found.terminated {
        out.insert("terminated_early".into(), json!(terminated));
    }
    out.insert(
        "_shards".into(),
        json!({"total": shards, "successful": shards, "skipped": 0, "failed": 0}),
    );
    let mut hits = Map::new();
    let as_int = args
        .get("rest_total_hits_as_int")
        .is_some_and(|x| x == "true");
    if as_int {
        hits.insert("total".into(), json!(found.total));
    } else if let Some(total) = match found.track_total {
        Total::None => None,
        Total::UpTo(most) if found.total > most => Some(json!({"value": most, "relation": "gte"})),
        _ => Some(json!({"value": found.total, "relation": "eq"})),
    } {
        hits.insert("total".into(), total);
    }
    let max = found.max_score.map(search::single_precision);
    hits.insert("max_score".into(), json!(max));
    let all: Vec<_> = found.hits.into_iter().map(|hit| hit.json).collect();
    hits.insert("hits".into(), json!(all));
    out.insert("hits".into(), Json::Object(hits));
    if let Some(aggregations) = found.aggregations {
        out.insert("aggregations".into(), aggregations);
    }
}

async fn handle(
    State(server): State<Server>,
    method: Method,
    uri: Uri,
    Params(args): Params<Args>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !server.authorized(&headers) {
        let error = Error::new(
            StatusCode::UNAUTHORIZED,
            "security_exception",
            "missing or wrong authentication credentials",
        );
        let mut response = error.into_response();
        let realm = HeaderValue::from_static("Basic realm=\"OpenSearch\"");
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, realm);
        return response;
    }
    let mut path = vec![];
    for part in uri.path().split('/').filter(|part| !part.is_empty()) {
        path.push(decode(part));
    }
    let path: Vec<_> = path.iter().map(|part| part.as_str()).collect();
    let mut response = match server.route(&method, &path, &args, &body).await {
        Ok(response) => response,
        Err(e) => e.into_response(),
    };
    if method == Method::HEAD {
        *response.body_mut() = axum::body::Body::empty();
    }
    response
}

/// Undoes the percent encoding of a part of a path.
fn decode(part: &str) -> String {
    let mut out = vec![];
    let bytes = part.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let hex = part.get(i + 1..i + 3).filter(|_| bytes[i] == b'%');
        match hex.and_then(|hex| u8::from_str_radix(hex, 16).ok()) {
            Some(byte) => {
                out.push(byte);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
