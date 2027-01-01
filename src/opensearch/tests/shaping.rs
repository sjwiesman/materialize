// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Checks what hits have and how they are chosen, on a host in this process.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;

use mz_ddir_client::{Clock, Collection};
use mz_ddir_host::metrics::Metrics;
use mz_ddir_host::{Host, Live, describe, shard};
use mz_opensearch::config::IndexConfig;
use mz_opensearch::mapping::Index;
use mz_opensearch::program;
use mz_opensearch::search::Search;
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
    index: Index,
}

impl Fixture {
    /// An index of JSON documents, whose fields are all below `d`.
    async fn new(properties: Json, docs: &[Json]) -> Self {
        let desc = RelationDesc::builder()
            .with_column("id", SqlScalarType::Int64.nullable(false))
            .with_column("d", SqlScalarType::Jsonb.nullable(false))
            .finish();
        let source = Collection {
            shard: ShardId::new(),
            desc,
            txns: None,
        };
        let config: IndexConfig = serde_json::from_value(json!({
            "id": ["id"],
            "mappings": {"properties": {"d": {"properties": properties}}},
        }))
        .unwrap();
        let index = Index::new("t", &describe(&source), &config).unwrap();
        let manifest = program::manifest(std::slice::from_ref(&index));
        let cache = PersistClientCache::new(
            PersistConfig::new_for_tests(),
            &MetricsRegistry::new(),
            |_, _| mz_persist_client::rpc::PubSubClientConnection::noop(),
        );
        let client = cache.open(PersistLocation::new_in_mem()).await.unwrap();
        let updates = (1..).zip(docs).map(|(id, doc)| {
            let doc = Jsonb::from_serde_json(doc.clone()).unwrap();
            let row = Row::pack_slice(&[Datum::Int64(id), doc.as_ref().into_datum()]);
            (row, 0, 1)
        });
        let mut writer = shard::appender(&client, &source).await.unwrap();
        writer.append(updates.collect(), Some(1)).await.unwrap();
        let config = mz_ddir_host::Config {
            program: manifest.program,
            collections: BTreeMap::from([("t".into(), source)]),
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
        Fixture { host, index }
    }

    async fn hits(&self, body: Json) -> Vec<Json> {
        let search = Search::parse(0, &self.index, body.as_object().unwrap(), 0).unwrap();
        let answer = support::ask(&self.host, search.compile(None).unwrap()).await;
        let answer = answer.unwrap_or_else(|e| panic!("{body}: {e}"));
        let found = search.assemble(&answer).unwrap();
        found.hits.into_iter().map(|hit| hit.json).collect()
    }

    async fn sorted(&self, sort: Json) -> (Vec<String>, Vec<Json>) {
        let hits = self.hits(json!({"sort": [sort, "_id"]})).await;
        let sorts = hits.iter().map(|hit| hit["sort"][0].clone()).collect();
        (ids(&hits), sorts)
    }
}

fn ids(hits: &[Json]) -> Vec<String> {
    hits.iter()
        .map(|hit| hit["_id"].as_str().unwrap().into())
        .collect()
}

/// Orders with lines, and returns that name an order as their parent.
async fn orders() -> Fixture {
    let properties = json!({
        "name": {"type": "text"},
        "kind": {"type": "keyword"},
        "ns": {"type": "integer"},
        "x": {"type": "double"},
        "at": {"type": "date"},
        "place": {"type": "geo_point"},
        "rel": {"type": "join", "relations": {"order": "return"}},
        "lines": {"type": "nested", "properties": {
            "sku": {"type": "keyword"},
            "count": {"type": "integer"},
            "notes": {"type": "nested", "properties": {"text": {"type": "text"}}},
        }},
    });
    Fixture::new(
        properties,
        &[
            json!({"name": "red shoes", "kind": "a", "ns": [3, 1, 8], "x": 1.5, "rel": "order",
                   "at": "2024-01-02", "place": {"lat": 0, "lon": 0},
                   "lines": [{"sku": "s1", "count": 2, "notes": [{"text": "gift wrap"}]},
                             {"sku": "s2", "count": 9}]}),
            json!({"name": "red hat", "kind": "a", "ns": [4], "x": 0.5, "rel": "order",
                   "at": "2024-01-01", "place": {"lat": 0, "lon": 1},
                   "lines": {"sku": "s2", "count": 1, "notes": [{"text": "no"}, {"text": "gift"}]}}),
            json!({"name": "blue hat", "kind": "b", "ns": [], "x": 2.5, "rel": "order",
                   "place": {"lat": 0, "lon": 3}}),
            json!({"name": "too small", "rel": {"name": "return", "parent": "1"}}),
            json!({"name": "too red", "rel": {"name": "return", "parent": "1"}}),
        ],
    )
    .await
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn sorts_have_modes() {
    let t = orders().await;
    let all = |ids: [i32; 5]| ids.map(|id| id.to_string()).to_vec();
    let (max, min) = (json!(i32::MAX), json!(i32::MIN));
    for (sort, expected, values) in [
        (
            json!({"d.ns": "asc"}),
            [1, 2, 3, 4, 5],
            vec![json!(1), json!(4), max.clone(), max.clone(), max.clone()],
        ),
        (
            json!({"d.ns": {"order": "desc", "mode": "sum"}}),
            [1, 2, 3, 4, 5],
            vec![json!(12), json!(4), min.clone(), min.clone(), min.clone()],
        ),
        (
            json!({"d.ns": {"mode": "median", "missing": 0}}),
            [3, 4, 5, 1, 2],
            vec![json!(0), json!(0), json!(0), json!(3), json!(4)],
        ),
        (
            json!({"d.ns": {"mode": "avg", "missing": "_first"}}),
            [3, 4, 5, 1, 2],
            vec![min.clone(), min.clone(), min.clone(), json!(4), json!(4)],
        ),
        (
            json!({"d.kind": "desc"}),
            [3, 1, 2, 4, 5],
            vec![json!("b"), json!("a"), json!("a"), json!(null), json!(null)],
        ),
        (
            json!({"d.lines.count": {"order": "desc", "nested": {"path": "d.lines"}}}),
            [1, 2, 3, 4, 5],
            vec![json!(9), json!(1), min.clone(), min.clone(), min.clone()],
        ),
        (
            json!({"d.lines.count": {"nested": {
                "path": "d.lines", "filter": {"term": {"d.lines.sku": "s2"}}}}}),
            [2, 1, 3, 4, 5],
            vec![json!(1), json!(9), max.clone(), max.clone(), max.clone()],
        ),
        (
            json!({"d.x": {"numeric_type": "long"}}),
            [2, 1, 3, 4, 5],
            vec![
                json!(0),
                json!(1),
                json!(2),
                json!(i64::MAX),
                json!(i64::MAX),
            ],
        ),
    ] {
        let (ids, found) = t.sorted(sort.clone()).await;
        assert_eq!(ids, all(expected), "{sort}");
        assert_eq!(found, values, "{sort}");
    }
    let near = json!({"_geo_distance": {"d.place": [3, 0], "unit": "km"}});
    let (ids, found) = t.sorted(near).await;
    assert_eq!(ids, all([3, 2, 1, 4, 5]));
    assert_eq!(found[4], json!("Infinity"));
    assert!(
        (found[1].as_f64().unwrap() - 222.39).abs() < 0.01,
        "{found:?}"
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn pages_go_on_after_any_sort() {
    let t = orders().await;
    for sort in [
        json!([{"d.ns": {"mode": "sum"}}, "_id"]),
        json!([{"d.kind": "desc"}, {"_id": "desc"}]),
        json!([{"d.at": {"missing": "_first"}}, "_id"]),
        json!([{"_geo_distance": {"d.place": "0,3"}}, "_id"]),
    ] {
        let all = t.hits(json!({ "sort": sort })).await;
        let mut paged = vec![];
        let mut body = json!({"sort": sort, "size": 2});
        loop {
            let page = t.hits(body.clone()).await;
            let Some(last) = page.last() else {
                break;
            };
            body["search_after"] = last["sort"].clone();
            paged.extend(page);
        }
        assert_eq!(ids(&paged), ids(&all), "{sort}");
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn hits_have_inner_hits() {
    let t = orders().await;
    let lines = |query: Json, inner: Json| json!({"query": {"nested": {"path": "d.lines", "query": query, "inner_hits": inner}}});
    let hits = t
        .hits(lines(
            json!({"range": {"d.lines.count": {"gte": 1}}}),
            json!({"size": 1, "sort": {"d.lines.count": "desc"}}),
        ))
        .await;
    let first = hits.iter().find(|hit| hit["_id"] == json!("1")).unwrap();
    let inner = &first["inner_hits"]["d.lines"]["hits"];
    assert_eq!(inner["total"]["value"], json!(2));
    assert_eq!(
        inner["hits"],
        json!([{
            "_index": "t",
            "_id": "1",
            "_nested": {"field": "d.lines", "offset": 1},
            "_score": null,
            "_source": {"sku": "s2", "count": 9},
            "sort": [9],
        }])
    );

    // The documents inside of others that are inside.
    let hits = t
        .hits(json!({"query": {"nested": {
            "path": "d.lines.notes",
            "query": {"match": {"d.lines.notes.text": "gift"}},
            "inner_hits": {"name": "notes"},
        }}}))
        .await;
    let second = hits.iter().find(|hit| hit["_id"] == json!("2")).unwrap();
    let inner = &second["inner_hits"]["notes"]["hits"]["hits"][0];
    assert_eq!(
        inner["_nested"],
        json!({"field": "d.lines", "offset": 0, "_nested": {"field": "notes", "offset": 1}})
    );
    assert_eq!(inner["_source"], json!({"text": "gift"}));

    let hits = t
        .hits(json!({"query": {"has_child": {
            "type": "return", "query": {"match": {"d.name": "red"}}, "inner_hits": {},
        }}}))
        .await;
    assert_eq!(ids(&hits), ["1"]);
    let inner = hits[0]["inner_hits"]["return"]["hits"]["hits"].as_array();
    assert_eq!(ids(inner.unwrap()), ["5"]);

    let hits = t
        .hits(json!({"query": {"has_parent": {
            "parent_type": "order", "query": {"match": {"d.name": "red"}}, "inner_hits": {},
        }}}))
        .await;
    assert_eq!(hits.len(), 2);
    let inner = hits[1]["inner_hits"]["order"]["hits"]["hits"].as_array();
    assert_eq!(ids(inner.unwrap()), ["1"]);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn collapse_keeps_the_best_of_each_group() {
    let t = orders().await;
    let hits = t
        .hits(json!({
            "sort": [{"d.x": "desc"}],
            "collapse": {"field": "d.kind", "inner_hits": {"name": "all", "sort": "d.x"}},
        }))
        .await;
    assert_eq!(ids(&hits), ["3", "1", "4"]);
    let kinds: Vec<_> = hits.iter().map(|hit| &hit["fields"]["d.kind"]).collect();
    assert_eq!(kinds, [&json!(["b"]), &json!(["a"]), &Json::Null]);
    let inner = &hits[1]["inner_hits"]["all"]["hits"];
    assert_eq!(ids(inner["hits"].as_array().unwrap()), ["2", "1"]);
    assert_eq!(
        hits[2]["inner_hits"]["all"]["hits"]["total"]["value"],
        json!(2)
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn second_scores_change_the_order() {
    let t = orders().await;
    let first = json!({"constant_score": {"filter": {"match_all": {}}, "boost": 2}});
    let second = json!({"constant_score": {"filter": {"term": {"d.kind": "b"}}, "boost": 5}});
    let rescore = |window: usize, mode: &str| {
        json!({
            "query": first,
            "rescore": {"window_size": window, "query": {
                "rescore_query": second, "rescore_query_weight": 0.5, "score_mode": mode}},
        })
    };
    let order = t.hits(json!({ "query": first })).await;
    let hits = t.hits(rescore(5, "total")).await;
    assert_eq!(ids(&hits)[0], "3");
    assert_eq!(hits[0]["_score"], json!(4.5));
    assert_eq!(hits[1]["_score"], json!(2.0));
    let hits = t.hits(rescore(5, "min")).await;
    assert_eq!(
        hits.iter()
            .filter(|hit| hit["_score"] == json!(2.0))
            .count(),
        5
    );
    // Nothing in the window matches.
    let outside = ids(&order).iter().position(|id| id == "3").unwrap();
    if outside > 0 {
        assert_eq!(ids(&t.hits(rescore(outside, "total")).await), ids(&order));
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn hits_say_why_they_match() {
    let t = orders().await;
    let query = json!({"bool": {
        "should": [
            {"match": {"d.name": {"query": "red", "_name": "colour"}}},
            {"term": {"d.kind": {"value": "a", "_name": "kind"}}},
            {"range": {"d.x": {"gt": 2, "_name": "large"}}},
        ],
        "filter": {"exists": {"field": "d.kind"}},
    }});
    let hits = t
        .hits(json!({"query": query, "explain": true, "sort": "_id", "track_scores": true}))
        .await;
    let names: Vec<_> = hits.iter().map(|hit| &hit["matched_queries"]).collect();
    let two = json!(["colour", "kind"]);
    assert_eq!(names, [&two, &two, &json!(["large"])]);
    for hit in &hits {
        assert_eq!(hit["_explanation"]["value"], hit["_score"], "{hit}");
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn hits_have_values_of_fields() {
    let t = orders().await;
    let hits = t
        .hits(json!({
            "query": {"ids": {"values": ["1"]}},
            "_source": false,
            "docvalue_fields": ["d.ns", {"field": "d.at", "format": "epoch_millis"}],
            "fields": ["d.kin*"],
        }))
        .await;
    assert_eq!(
        hits[0]["fields"],
        json!({"d.ns": [1, 3, 8], "d.at": ["1704153600000"], "d.kind": ["a"]})
    );
    let mut parts = BTreeSet::new();
    for id in 0..3 {
        parts.extend(ids(&t.hits(json!({"slice": {"id": id, "max": 3}})).await));
    }
    assert_eq!(parts.len(), 5);
}
