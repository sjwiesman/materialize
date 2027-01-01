// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Compares aggregations with what OpenSearch 3.10.1 answered.
//!
//! `aggregations/reference.json` has documents of some indexes, and requests with the answers that
//! OpenSearch gave with one shard for each index. A case that `differs` says why, and only has to
//! run. The fields of `matrix_stats` are sorted, since OpenSearch has them in no order.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;

use mz_ddir_client::{Clock, Collection};
use mz_ddir_host::metrics::Metrics;
use mz_ddir_host::{Host, Live, describe, shard};
use mz_opensearch::aggs::{self, Target, Tree};
use mz_opensearch::config::IndexConfig;
use mz_opensearch::mapping::Index;
use mz_opensearch::program;
use mz_opensearch::query::{Context, Query};
use mz_ore::metrics::MetricsRegistry;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_client::{PersistLocation, ShardId};
use mz_repr::adt::jsonb::Jsonb;
use mz_repr::{Datum, RelationDesc, Row, SqlScalarType};
use serde_json::{Value as Json, json};

mod support;

struct Fixture {
    host: Host,
    indexes: Vec<Index>,
}

impl Fixture {
    async fn new(reference: &Json) -> Self {
        let cache = PersistClientCache::new(
            PersistConfig::new_for_tests(),
            &MetricsRegistry::new(),
            |_, _| mz_persist_client::rpc::PubSubClientConnection::noop(),
        );
        let client = cache.open(PersistLocation::new_in_mem()).await.unwrap();
        let mut indexes = vec![];
        let mut collections = BTreeMap::new();
        for (input, name) in [("a", "aggs-a"), ("b", "aggs-b"), ("c", "aggs-c")] {
            let desc = RelationDesc::builder()
                .with_column("id", SqlScalarType::Int64.nullable(false))
                .with_column("doc", SqlScalarType::Jsonb.nullable(false))
                .with_column("rel", SqlScalarType::Jsonb.nullable(true))
                .finish();
            let source = Collection {
                shard: ShardId::new(),
                desc,
                txns: None,
            };
            let config: IndexConfig = serde_json::from_value(json!({
                "name": name,
                "id": ["id"],
                "mappings": reference["mappings"][name],
            }))
            .unwrap();
            indexes.push(Index::new(input, &describe(&source), &config).unwrap());
            let jsonb = |json: &Json| Jsonb::from_serde_json(json.clone()).unwrap();
            let documents = reference["documents"][name].as_array().unwrap().iter();
            let updates = documents.map(|document| {
                let doc = jsonb(&document["doc"]);
                let rel = document.get("rel").map(jsonb);
                let row = Row::pack_slice(&[
                    Datum::Int64(document["id"].as_i64().unwrap()),
                    doc.as_ref().into_datum(),
                    rel.as_ref()
                        .map_or(Datum::Null, |rel| rel.as_ref().into_datum()),
                ]);
                (row, 0, 1)
            });
            let mut writer = shard::appender(&client, &source).await.unwrap();
            writer.append(updates.collect(), Some(1)).await.unwrap();
            collections.insert(input.to_string(), source);
        }
        let manifest = program::manifest(&indexes);
        let config = mz_ddir_host::Config {
            program: manifest.program,
            collections,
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
        let mut host = Host::start(&client, config).await.unwrap();
        host.settle(0).await.unwrap();
        Fixture { host, indexes }
    }

    async fn aggregate(&self, names: &str, body: &Json) -> Result<Json, String> {
        let mut parsed = vec![];
        for name in names.split(',') {
            let indexes = self.indexes.iter().enumerate();
            let mut indexes = indexes.filter(|(_, index)| index.name == name);
            let (i, index) = indexes.next().unwrap();
            let context = Context {
                index,
                now: 0,
                scope: 0,
            };
            let query = body.get("query").map(|query| context.query(query));
            let query = query.unwrap_or(Ok(Query::All(1.0)));
            let query = query.map_err(|e| format!("{e:?}"))?;
            let tree = Tree::parse(
                &context,
                &body["aggs"],
                &mz_opensearch::query::Query::All(1.0),
                false,
            );
            parsed.push((i, index, query, tree.map_err(|e| format!("{e:?}"))?));
        }
        let targets: Vec<_> = parsed
            .iter()
            .map(|(number, index, query, tree)| Target {
                number: *number,
                index,
                query,
                min_score: None,
                tree,
            })
            .collect();
        let query = aggs::query(&targets, None).map_err(|e| format!("{e:?}"))?;
        let answer = support::ask(&self.host, query).await;
        let answer = answer.map_err(|e| format!("HOST {e:#}"))?;
        let trees: Vec<_> = parsed.iter().map(|(_, _, _, tree)| tree).collect();
        let context = Context {
            index: parsed[0].1,
            now: 0,
            scope: 0,
        };
        let tree = Tree::merged(&trees);
        tree.assemble(&[&context], &answer)
            .map_err(|e| format!("{e:?}"))
    }
}

/// Where two results differ. Numbers can differ by what additions in another order make.
fn difference(ours: &Json, theirs: &Json, path: &str) -> Option<String> {
    match (ours, theirs) {
        (Json::Object(a), Json::Object(b)) => {
            let keys: BTreeSet<_> = a.keys().chain(b.keys()).collect();
            keys.into_iter().find_map(|key| {
                let (a, b) = (
                    a.get(key).unwrap_or(&Json::Null),
                    b.get(key).unwrap_or(&Json::Null),
                );
                difference(a, b, &format!("{path}.{key}"))
            })
        }
        (Json::Array(a), Json::Array(b)) if a.len() == b.len() => {
            let pairs = a.iter().zip(b).enumerate();
            let mut pairs = pairs.map(|(i, (a, b))| difference(a, b, &format!("{path}[{i}]")));
            pairs.find_map(|difference| difference)
        }
        (Json::Number(a), Json::Number(b)) => {
            let (x, y) = (a.as_f64().unwrap(), b.as_f64().unwrap());
            let close = (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1e-3);
            (!close).then(|| format!("{path}: {x} is not {y}"))
        }
        (a, b) if a == b => None,
        (a, b) => Some(format!("{path}: {a} is not {b}")),
    }
}

/// Compares the cases that have a script, or those without.
async fn compare(scripts: bool) {
    let reference = include_str!("aggregations/reference.json");
    let reference: Json = serde_json::from_str(reference).unwrap();
    let fixture = Fixture::new(&reference).await;
    let mut wrong = vec![];
    for case in reference["cases"].as_array().unwrap() {
        let (names, body) = (case["index"].as_str().unwrap(), &case["body"]);
        if body.to_string().contains("\"script\"") != scripts {
            continue;
        }
        let found = fixture.aggregate(names, body).await;
        let failed = found.as_ref().is_err_and(|e| e.starts_with("HOST"));
        if case.get("differs").is_some() && !failed {
            continue;
        }
        let difference = match (found, case.get("aggregations")) {
            (Ok(ours), Some(theirs)) => difference(&ours, theirs, ""),
            (Err(ours), None) if !ours.starts_with("HOST") => None,
            (Err(ours), _) => Some(format!("failed: {ours}")),
            (Ok(ours), None) => Some(format!("{ours} instead of the error {}", case["error"])),
        };
        if let Some(difference) = difference {
            wrong.push(format!("{names} {body}\n    {difference}"));
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn aggregations_are_those_of_opensearch() {
    compare(false).await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn scripts_of_aggregations_are_those_of_opensearch() {
    compare(true).await;
}
