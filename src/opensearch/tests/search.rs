// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Runs searches on a host in this process.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;

use mz_ddir_client::{Clock, Collection};
use mz_ddir_host::metrics::Metrics;
use mz_ddir_host::{Host, Live, describe, shard};
use mz_opensearch::config::IndexConfig;
use mz_opensearch::mapping::Index;
use mz_opensearch::program;
use mz_opensearch::search::{Found, Search};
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
    /// An index of these rows with an id, a text, a number and JSON.
    async fn new(rows: &[(i64, Option<&str>, Option<i64>, Json)]) -> Self {
        let desc = RelationDesc::builder()
            .with_column("id", SqlScalarType::Int64.nullable(false))
            .with_column("title", SqlScalarType::String.nullable(true))
            .with_column("n", SqlScalarType::Int64.nullable(true))
            .with_column("doc", SqlScalarType::Jsonb.nullable(false))
            .finish();
        let source = Collection {
            shard: ShardId::new(),
            desc,
            txns: None,
        };
        let config: IndexConfig = serde_json::from_value(json!({
            "id": ["id"],
            "mappings": {"properties": {"doc": {"type": "flat_object", "properties": {
                "v": {"type": "knn_vector", "dimension": 2},
                "at": {"type": "date"},
            }}}},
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
        let updates = rows.iter().map(|(id, title, n, doc)| {
            let doc = Jsonb::from_serde_json(doc.clone()).unwrap();
            let row = Row::pack_slice(&[
                Datum::Int64(*id),
                Datum::from(*title),
                Datum::from(*n),
                doc.as_ref().into_datum(),
            ]);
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

    async fn search(&self, body: Json) -> Found {
        let search = Search::parse(0, &self.index, body.as_object().unwrap(), 0).unwrap();
        let answer = support::ask(&self.host, search.compile(None).unwrap()).await;
        search
            .assemble(&answer.unwrap_or_else(|e| panic!("{body}: {e}")))
            .unwrap()
    }

    /// The ids of the documents that a query finds, best first.
    async fn ids(&self, query: Json) -> Vec<i64> {
        let found = self.search(json!({ "query": query })).await;
        found
            .hits
            .iter()
            .map(|hit| hit.id.parse().unwrap())
            .collect()
    }
}

async fn animals() -> Fixture {
    Fixture::new(&[
        (
            1,
            Some("The quick brown fox"),
            Some(1),
            json!({"color": "red", "v": [1, 0], "at": "2024-02-29T10:00:00Z"}),
        ),
        (
            2,
            Some("quick quick dog"),
            Some(5),
            json!({"color": "blue", "v": [0, 1], "at": "2024-03-01"}),
        ),
        (
            3,
            Some("a lazy café cat"),
            None,
            json!({"color": "dark red", "size": {"w": 3}}),
        ),
        (4, None, Some(-7), json!({})),
    ])
    .await
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn queries_find_documents() {
    let t = animals().await;
    let title = |kind: &str, body: Json| json!({kind: {"title": body}});
    for (query, mut expected) in [
        (title("match", json!("quick fox")), vec![1, 2]),
        (
            title("match", json!({"query": "quick fox", "operator": "and"})),
            vec![1],
        ),
        (
            title("match", json!({"query": "qiuck", "fuzziness": "AUTO"})),
            vec![1, 2],
        ),
        (title("match_phrase", json!("quick brown fox")), vec![1]),
        (title("match_phrase", json!("brown quick")), vec![]),
        (title("match_phrase", json!("quick quick")), vec![2]),
        (title("match_phrase", json!("quick ".repeat(100))), vec![]),
        (title("match_phrase_prefix", json!("lazy ca")), vec![3]),
        (title("match_phrase_prefix", json!("quick b")), vec![1]),
        (
            title(
                "match_phrase_prefix",
                json!({"query": "quick b", "max_expansions": 1}),
            ),
            vec![1],
        ),
        (
            title(
                "match_phrase_prefix",
                json!({"query": "quick ", "max_expansions": 1}),
            ),
            vec![1, 2],
        ),
        (
            json!({"query_string": {"query": format!("{}fox", "title:".repeat(50_000))}}),
            vec![1],
        ),
        (
            (0..40).fold(
                title("match", json!("fox")),
                |query, _| json!({"bool": {"must": [query]}}),
            ),
            vec![1],
        ),
        (title("wildcard", json!("ca??")), vec![3]),
        (title("wildcard", json!("ca?")), vec![3]),
        (title("wildcard", json!("*o*")), vec![1, 2]),
        (title("prefix", json!("ca")), vec![3]),
        // Terms are looked up by up to three bytes, which can end within a character.
        (title("prefix", json!("c")), vec![3]),
        (title("prefix", json!("caf")), vec![3]),
        (title("prefix", json!("café")), vec![3]),
        (title("prefix", json!("cafés")), vec![]),
        (title("prefix", json!("")), vec![1, 2, 3]),
        (title("wildcard", json!("*")), vec![1, 2, 3]),
        (title("wildcard", json!("c*t")), vec![3]),
        (title("wildcard", json!("quick*")), vec![1, 2]),
        (
            title("range", json!({"gte": "fox", "lt": "quick"})),
            vec![1, 3],
        ),
        (
            json!({"term": {"title.keyword": "quick quick dog"}}),
            vec![2],
        ),
        (json!({"term": {"doc.color": "red"}}), vec![1]),
        (json!({"term": {"doc.size.w": 3}}), vec![3]),
        (json!({"exists": {"field": "doc.size"}}), vec![3]),
        (json!({"exists": {"field": "title"}}), vec![1, 2, 3]),
        (json!({"range": {"n": {"gt": 0}}}), vec![1, 2]),
        (json!({"range": {"doc.at": {"gte": "2024-03"}}}), vec![2]),
        (json!({"ids": {"values": ["4", "9"]}}), vec![4]),
        (json!({"match_all": {}}), vec![1, 2, 3, 4]),
        (json!({"match_none": {}}), vec![]),
        (
            json!({"bool": {"must_not": [title("match", json!("quick"))]}}),
            vec![3, 4],
        ),
        (
            json!({"bool": {"must": title("match", json!("quick")), "filter": {"term": {"n": 5}}}}),
            vec![2],
        ),
        (
            json!({"bool": {"should": [{"match_all": {}}, {"term": {"n": 5}}], "minimum_should_match": 2}}),
            vec![2],
        ),
        (
            json!({"query_string": {"query": "title:quick AND NOT fox"}}),
            vec![2],
        ),
        (
            json!({"knn": {"doc.v": {"vector": [0.9, 0.1], "k": 1}}}),
            vec![1],
        ),
        (
            json!({"knn": {"doc.v": {"vector": [0.9, 0.1], "k": 1, "filter": {"term": {"n": 5}}}}}),
            vec![2],
        ),
    ] {
        let mut found = t.ids(query.clone()).await;
        found.sort();
        expected.sort();
        assert_eq!(found, expected, "{query}");
    }
}

/// Phrases of frequent terms in long texts use the positions of terms, and not the texts.
#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn frequent_terms_make_phrases() {
    let more = "one two three four five six seven eight nine ten eleven twelve thirteen";
    let texts = [
        format!("red blue {more} red blue red"),
        format!("blue red {more}"),
        format!("{more} blue x red blue"),
        format!("red x blue {more} {more}"),
        format!("red bluish {more} {more} red black"),
    ];
    let rows = (1..).zip(&texts);
    let rows: Vec<_> = rows
        .map(|(id, text)| (id, Some(text.as_str()), None, json!({})))
        .collect();
    let t = Fixture::new(&rows).await;
    for (kind, text, expected) in [
        ("match_phrase", "red blue", vec![1, 3]),
        ("match_phrase", "blue red", vec![1, 2]),
        ("match_phrase", "x blue", vec![4]),
        ("match_phrase", "red blue red", vec![1]),
        ("match_phrase", "red red", vec![]),
        (
            "match_phrase",
            "one two three four five",
            vec![1, 2, 3, 4, 5],
        ),
        ("match_phrase", "one two four", vec![]),
        ("match_phrase_prefix", "red bl", vec![1, 3, 5]),
        ("match_phrase_prefix", "thirteen r", vec![1, 5]),
    ] {
        let mut ids = t.ids(json!({kind: {"title": text}})).await;
        ids.sort();
        assert_eq!(ids, expected, "{kind} {text}");
    }
    // Two occurrences count more than one in a text that is hardly longer.
    let ids = t.ids(json!({"match_phrase": {"title": "red blue"}})).await;
    assert_eq!(ids, [1, 3]);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn searches_share_programs() {
    let t = animals().await;
    // Queries can run as one if nothing but numbers and lists of them differ.
    let program = |kind: &str, text: Json| {
        let body = json!({"query": {kind: {"title": text}}});
        let search = Search::parse(0, &t.index, body.as_object().unwrap(), 0).unwrap();
        let mut program = search.compile(None).unwrap().query.program;
        program.retain(|c| !(c.is_ascii_digit() || ", ".contains(c)));
        program
    };
    for kind in ["match_phrase", "match_phrase_prefix"] {
        let two = program(kind, json!("quick fox"));
        assert_eq!(two, program(kind, json!("quick quick")));
        assert_eq!(two, program(kind, json!("the quick brown fox")));
    }
    assert_eq!(
        program("prefix", json!("a")),
        program("wildcard", json!("*quick"))
    );
    assert_eq!(
        program("fuzzy", json!("quick")),
        program(
            "fuzzy",
            json!({"value": "lazy", "prefix_length": 1, "max_expansions": 3})
        )
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn scores_are_those_of_opensearch() {
    let t = Fixture::new(&[
        (1, Some("The quick brown fox"), None, json!({})),
        (2, Some("quick quick dog"), None, json!({})),
        (3, Some("lazy cat"), None, json!({})),
    ])
    .await;
    // OpenSearch 3.10 has these scores for these documents.
    for (query, expected) in [
        (
            json!({"match": {"title": "quick fox"}}),
            vec![0.5803332, 0.29375225],
        ),
        (
            json!({"match_phrase": {"title": "quick brown"}}),
            vec![0.5803332],
        ),
        (
            json!({"match": {"title": {"query": "quikc", "fuzziness": "AUTO"}}}),
            vec![0.2350018, 0.15040118],
        ),
    ] {
        let found = t.search(json!({"query": query})).await;
        assert_eq!(found.hits.len(), expected.len(), "{query}");
        for (hit, expected) in found.hits.iter().zip(expected) {
            assert!(
                (hit.score - expected).abs() < 1e-6,
                "{query}: {} {expected}",
                hit.score
            );
        }
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn sorts_continue_after_any_hit() {
    let t = animals().await;
    for (sort, expected) in [
        (json!([{"n": "asc"}]), [4, 1, 2, 3]),
        (
            json!([{"n": {"order": "desc", "missing": "_first"}}]),
            [3, 2, 1, 4],
        ),
        (json!([{"title.keyword": "asc"}]), [1, 3, 2, 4]),
        (json!([{"title.keyword": "desc"}]), [2, 3, 1, 4]),
        (json!([{"_id": "desc"}]), [4, 3, 2, 1]),
    ] {
        let mut after = None;
        for id in expected {
            let mut body = json!({"size": 1, "sort": sort});
            if let Some(after) = after {
                body["search_after"] = after;
            }
            let found = t.search(body.clone()).await;
            assert_eq!(found.total, 4);
            assert_eq!(found.hits[0].id, id.to_string(), "{body}");
            after = Some(found.hits[0].json["sort"].clone());
        }
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn aggregations_nest() {
    let t = animals().await;
    let found = t
        .search(json!({"size": 0, "aggs": {
            "months": {
                "date_histogram": {"field": "doc.at", "calendar_interval": "month"},
                "aggs": {"n": {"stats": {"field": "n"}}},
            },
            "sign": {
                "range": {"field": "n", "ranges": [{"to": 0}, {"from": 0}]},
                "aggs": {"quick": {"filter": {"match": {"title": "quick"}}}},
            },
            "none": {"missing": {"field": "n"}},
        }}))
        .await;
    assert_eq!(
        found.aggregations.unwrap(),
        json!({
            "months": {"buckets": [
                {"key": 1706745600000i64, "key_as_string": "2024-02-01T00:00:00.000Z", "doc_count": 1,
                 "n": {"count": 1, "min": 1.0, "max": 1.0, "avg": 1.0, "sum": 1.0}},
                {"key": 1709251200000i64, "key_as_string": "2024-03-01T00:00:00.000Z", "doc_count": 1,
                 "n": {"count": 1, "min": 5.0, "max": 5.0, "avg": 5.0, "sum": 5.0}},
            ]},
            "sign": {"buckets": [
                {"key": "*-0.0", "to": 0.0, "doc_count": 1, "quick": {"doc_count": 0}},
                {"key": "0.0-*", "from": 0.0, "doc_count": 2, "quick": {"doc_count": 2}},
            ]},
            "none": {"doc_count": 1},
        })
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn duplicate_ids_are_errors() {
    let t = Fixture::new(&[
        (1, Some("a"), None, json!({})),
        (1, Some("b"), None, json!({})),
    ])
    .await;
    let search = Search::parse(0, &t.index, &Default::default(), 0).unwrap();
    let answer = support::ask(&t.host, search.compile(None).unwrap())
        .await
        .unwrap();
    let error = search.assemble(&answer).unwrap_err();
    assert!(
        error
            .reason
            .contains("more than one document with the _id [1]"),
        "{error:?}"
    );
}
