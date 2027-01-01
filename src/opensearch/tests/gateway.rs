// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Sends requests to a gateway, and compares its responses with those of OpenSearch 3.10.1.
//!
//! `gateway/record.py` records what OpenSearch says in `gateway/reference.json`. A case that
//! `differs` says why, and only has to get a response.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post, put};
use axum::{Json as Body, Router};
use mz_ddir_client::{Answer, Bytes, Clock, Collection, Query, Status};
use mz_ddir_host::metrics::Metrics;
use mz_ddir_host::{Host, Live, describe, shard};
use mz_opensearch::config::Config;
use mz_opensearch::mapping;
use mz_opensearch::program;
use mz_opensearch::server::Server;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::task;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_client::{PersistLocation, ShardId};
use mz_repr::adt::jsonb::Jsonb;
use mz_repr::{Datum, RelationDesc, Row, SqlScalarType};
use serde_json::{Map, Value as Json, json};
use tokio::net::TcpListener;

/// Serves a router, and returns its URL.
async fn serve(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    task::spawn(|| "serve", async move {
        axum::serve(listener, router).await.unwrap();
    });
    url
}

/// Starts a host with the documents and a gateway for it, and returns the URL of the gateway.
async fn start(reference: &Json) -> String {
    let name = reference["index"].as_str().unwrap();
    let fields = reference["mappings"]["properties"].as_object().unwrap();
    let mut desc = RelationDesc::builder().with_column("id", SqlScalarType::Int64.nullable(false));
    let names: Vec<_> = fields.keys().filter(|field| *field != "id").collect();
    for field in &names {
        desc = desc.with_column(field.as_str(), SqlScalarType::Jsonb.nullable(true));
    }
    let source = Collection {
        shard: ShardId::new(),
        desc: desc.finish(),
        txns: None,
    };
    let config: Config = serde_json::from_value(json!({
        "allow_anonymous": true,
        "indexes": {name: {
            "id": ["id"],
            "settings": reference["settings"],
            "mappings": reference["mappings"],
        }},
    }))
    .unwrap();
    let inputs = BTreeMap::from([(name.to_string(), describe(&source))]);
    let indexes = mapping::indexes(&inputs, &config.indexes).unwrap();
    let manifest = program::manifest(&indexes);

    let cache = PersistClientCache::new(
        PersistConfig::new_for_tests(),
        &MetricsRegistry::new(),
        |_, _| mz_persist_client::rpc::PubSubClientConnection::noop(),
    );
    let client = cache.open(PersistLocation::new_in_mem()).await.unwrap();
    let documents = reference["documents"].as_array().unwrap().iter();
    let updates = documents.map(|document| {
        let mut row = Row::default();
        let mut packer = row.packer();
        packer.push(Datum::Int64(document["id"].as_i64().unwrap()));
        for field in &names {
            match document.get(field.as_str()) {
                None => packer.push(Datum::Null),
                Some(value) => {
                    let value = Jsonb::from_serde_json(value.clone()).unwrap();
                    packer.push(value.as_ref().into_datum());
                }
            }
        }
        (row, 0, 1)
    });
    let mut writer = shard::appender(&client, &source).await.unwrap();
    writer.append(updates.collect(), Some(1)).await.unwrap();
    let host = mz_ddir_host::Config {
        program: manifest.program,
        collections: BTreeMap::from([(name.into(), source)]),
        columns: manifest.inputs,
        events: BTreeMap::new(),
        outputs: BTreeMap::new(),
        lookups: BTreeSet::new(),
        queries: manifest.queries,
        log: ShardId::new(),
        state: ShardId::new(),
        slack: 0,
        workers: NonZero::new(2).unwrap(),
        metrics: Metrics::register_into(&MetricsRegistry::new()),
        live: Live::default(),
        clock: Clock::Host,
        start: 0,
    };
    let mut host = Host::start(&client, host).await.unwrap();
    host.settle(0).await.unwrap();

    // Answers what the gateway asks of a runtime.
    let query = |State(host): State<Arc<Host>>, query: Bytes| async move {
        let query = Query::from_binary(&query).unwrap();
        let answer: Result<Answer, _> = host.asker().query(query).await;
        answer
            .map(|answer| answer.to_binary())
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
    };
    let runtime = Router::new()
        .route("/query", post(query))
        .route("/inputs", get(|| async { Body(inputs) }))
        .route("/program", put(|| async {}))
        .route("/hold", post(|| async {}))
        .route("/now", get(|| async { Body(json!({"now": 0})) }))
        .route(
            "/status",
            get(|| async {
                Body(Status::Running {
                    upper: Some(1),
                    committed: None,
                })
            }),
        )
        .with_state(Arc::new(host));
    let host = mz_opensearch::host::Host::new(&serve(runtime).await, "token".into()).unwrap();
    let gateway = Server::new(host, config).unwrap();
    gateway.install().await.unwrap();
    serve(gateway.router()).await
}

fn score(hit: &Json) -> f64 {
    hit["_score"].as_f64().unwrap_or(0.0)
}

fn near(a: f64, b: f64) -> bool {
    (a - b).abs() <= 3e-5 * a.abs().max(b.abs()).max(1.0)
}

/// Leaves out what may differ, and orders what comes in any order.
fn clean(json: &mut Json) {
    match json {
        Json::Array(items) => items.iter_mut().for_each(clean),
        Json::Object(object) => {
            for key in ["took", "_shards", "_shard", "_node", "status", "timed_out"] {
                object.remove(key);
            }
            // Only how the score came about differs.
            for key in ["_explanation", "explanation"] {
                if let Some(Json::Object(explained)) = object.get_mut(key) {
                    explained.retain(|key, _| key == "value");
                }
            }
            if let Some(Json::Object(source)) = object.get_mut("_source") {
                // A column is null where a document lacks the field.
                source.retain(|_, value| !value.is_null());
            }
            if let Some(Json::Array(names)) = object.get_mut("matched_queries") {
                names.sort_by_key(|name| name.to_string());
            }
            object.values_mut().for_each(clean);
            let total = object
                .get("total")
                .and_then(|total| total["value"].as_u64());
            if let Some(Json::Array(hits)) = object.get_mut("hits") {
                let mut scored = hits.iter().map(|hit| hit.get("sort").is_none());
                if scored.all(|scored| scored) {
                    order(hits, total);
                }
            }
        }
        _ => {}
    }
}

/// Orders hits with the same score, which come in any order, by their ids. If there are more than
/// these, any of those with the last score can be past the end.
fn order(hits: &mut [Json], total: Option<u64>) {
    let mut start = 0;
    while start < hits.len() {
        let same = hits[start..].iter();
        let same = same.take_while(|hit| near(score(hit), score(&hits[start])));
        let end = start + same.count();
        hits[start..end].sort_by_key(|hit| hit["_id"].to_string());
        if end == hits.len() && total.is_some_and(|total| total > u64::try_from(end).unwrap()) {
            for hit in &mut hits[start..] {
                *hit = Json::Object(Map::from_iter([("_score".into(), hit["_score"].clone())]));
            }
        }
        start = end;
    }
}

/// Where two answers differ.
fn difference(ours: &Json, theirs: &Json, path: &str) -> Option<String> {
    match (ours, theirs) {
        (Json::Object(a), Json::Object(b)) => {
            let keys: BTreeSet<_> = a.keys().chain(b.keys()).collect();
            keys.into_iter().find_map(|key| {
                let path = format!("{path}.{key}");
                match (a.get(key), b.get(key)) {
                    (Some(a), Some(b)) => difference(a, b, &path),
                    (Some(a), None) => Some(format!("{path}: {a} is too much")),
                    (_, b) => Some(format!("{path}: no {}", b.unwrap_or(&Json::Null))),
                }
            })
        }
        (Json::Array(a), Json::Array(b)) if a.len() == b.len() => {
            let mut pairs = a.iter().zip(b).enumerate();
            pairs.find_map(|(i, (a, b))| difference(a, b, &format!("{path}[{i}]")))
        }
        (Json::Number(a), Json::Number(b)) => {
            let (a, b) = (a.as_f64().unwrap(), b.as_f64().unwrap());
            (!near(a, b)).then(|| format!("{path}: {a} is not {b}"))
        }
        (a, b) if a == b => None,
        (a, b) => Some(format!("{path}: {a} is not {b}")),
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn responses_are_those_of_opensearch() {
    let reference = include_str!("gateway/reference.json");
    let mut reference: Json = serde_json::from_str(reference).unwrap();
    let url = start(&reference).await;
    let client = reqwest::Client::new();
    let mut wrong = vec![];
    let cases = reference["cases"].as_array_mut().unwrap();
    let count = cases.len();
    for case in cases {
        let request = client.post(format!("{url}{}", case["path"].as_str().unwrap()));
        let response = request.json(&case["body"]).send().await.unwrap();
        let status = response.status();
        let mut ours: Json = response.json().await.unwrap();
        let difference = match (status.as_u16(), &case["status"]) {
            _ if case.get("differs").is_some() => None,
            (ours, theirs) if json!(ours) != *theirs => Some(format!("{ours} is not {theirs}")),
            _ if !status.is_success() => None,
            _ => {
                clean(&mut ours);
                clean(&mut case["answer"]);
                difference(&ours, &case["answer"], "")
            }
        };
        if let Some(difference) = difference {
            let name = &case["name"];
            wrong.push(format!("{name}: {}\n    {difference}", case["body"]));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {count}:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
