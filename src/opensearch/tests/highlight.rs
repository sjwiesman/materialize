// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Compares highlights with those that OpenSearch 3.10.1 gave for the same requests.

use mz_ddir_client::Collection;
use mz_ddir_host::describe;
use mz_opensearch::config::IndexConfig;
use mz_opensearch::highlight::Highlight;
use mz_opensearch::mapping::Index;
use mz_opensearch::query::Context;
use mz_persist_client::ShardId;
use mz_repr::{RelationDesc, SqlScalarType};
use serde_json::{Value as Json, json};

/// An index whose fields are all below `d`.
fn index() -> Index {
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
        "settings": {"analysis": {
            "filter": {
                "syn": {"type": "synonym_graph", "synonyms": [
                    "quick, fast, very speedy", "fox => fox, red vixen",
                    "over the => across", "lazy dog, sleeper",
                ]},
                "syni": {"type": "synonym", "synonyms": [
                    "quick, fast", "fox => fox, vixen", "dog, hound",
                ]},
            },
            "analyzer": {
                "syn": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "syn"]},
                "syni": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "syni"]},
            },
        }},
        "mappings": {"properties": {"d": {"properties": {
            "t": {"type": "text", "fields": {
                "s": {"type": "text", "analyzer": "simple"},
                "w": {"type": "text", "analyzer": "whitespace"},
                "k": {"type": "keyword"},
            }},
            "y": {"type": "text", "analyzer": "standard", "search_analyzer": "syn"},
            "s": {"type": "text", "analyzer": "english", "position_increment_gap": 0},
            // Those that begin with a "v" have term vectors with positions and offsets.
            "v": {"type": "text", "fields": {"s": {"type": "text", "analyzer": "simple"}}},
            "vy": {"type": "text", "analyzer": "syni", "search_analyzer": "syn"},
            "vs": {"type": "text", "analyzer": "english", "position_increment_gap": 3},
            "k": {"type": "keyword", "ignore_above": 60, "null_value": "none"},
            "n": {"type": "integer"},
        }}}},
    }))
    .unwrap();
    Index::new("t", &describe(&source), &config).unwrap()
}

fn run(index: &Index, case: &Json) -> Json {
    let context = Context {
        index,
        now: 0,
        scope: 0,
    };
    let query = context.query(&case["query"]).unwrap();
    let vectors = |field: &mz_opensearch::mapping::Field| field.name.starts_with("d.v");
    match Highlight::parse_with(&context, &case["highlight"], &query, &vectors) {
        Ok(highlight) => Json::Object(highlight.apply(&index.fields, &json!({"d": case["doc"]}))),
        Err(e) => json!({"error": e.reason}),
    }
}

fn lines(cases: &str) -> impl Iterator<Item = Json> + '_ {
    let lines = cases.lines().filter(|line| !line.is_empty());
    lines.map(|line| serde_json::from_str(line).unwrap())
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn texts_and_queries() {
    let index = index();
    for case in lines(TEXTS) {
        assert_eq!(run(&index, &case), case["expected"], "{case}");
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn options() {
    let index = index();
    let same: Json = serde_json::from_str(DOCUMENT).unwrap();
    for mut case in lines(OPTIONS) {
        case["doc"] = same["doc"].clone();
        case["query"] = same["query"].clone();
        let found = run(&index, &case);
        match case.get("error") {
            None => assert_eq!(found, case["expected"], "{case}"),
            // The text of some errors differs, such as where it says which line is wrong.
            Some(Json::Null) => assert!(found.get("error").is_some(), "{case}: {found}"),
            Some(error) => assert_eq!(found["error"], *error, "{case}"),
        }
    }
}

const TEXTS: &str = r##"
{"doc": {"k": ["", "Quick. \"brown foxes"]}, "query": {"prefix": {"d.k": "q"}}, "highlight": {"type": "unified", "fields": {"d.k": {}}}, "expected": {}}
{"doc": {"s": ["the"]}, "query": {"wildcard": {"d.s": "?ox"}}, "highlight": {"type": "plain", "fields": {"d.s": {"fragment_size": 80}}}, "expected": {}}
{"doc": {"k": "Fox "}, "query": {"wildcard": {"d.k": "*fox*"}}, "highlight": {"type": "unified", "fields": {"d.k": {}}, "encoder": "html"}, "expected": {}}
{"doc": {"t": "50%."}, "query": {"wildcard": {"d.t": "q*"}}, "highlight": {"type": "unified", "fields": {"d.t": {"number_of_fragments": 0}}}, "expected": {}}
{"doc": {"t": ["\u00b2"]}, "query": {"terms": {"d.t.k": ["zz"]}}, "highlight": {"type": "plain", "fields": {"d.t.k": {"number_of_fragments": 5}}}, "expected": {}}
{"doc": {"t": "over.\u03a9m!"}, "query": {"wildcard": {"d.t.k": "*fox*"}}, "highlight": {"type": "plain", "fields": {"d.t.k": {"order": "score"}}}, "expected": {}}
{"doc": {"k": ["quick"]}, "query": {"term": {"d.k": "quick"}}, "highlight": {"type": "plain", "fields": {"d.k": {}}}, "expected": {"d.k": ["<em>quick</em>"]}}
{"doc": {"y": "across!"}, "query": {"prefix": {"d.y": {"value": "fo", "boost": 0.5}}}, "highlight": {"type": "unified", "fields": {"d.y": {}}}, "expected": {}}
{"doc": {"k": ["quick dog "]}, "query": {"wildcard": {"d.k": "*fox*"}}, "highlight": {"type": "unified", "fields": {"d.k": {"order": "score"}}}, "expected": {}}
{"doc": {"t": ["\uff21\uff42"]}, "query": {"wildcard": {"d.t.s": "*o*"}}, "highlight": {"type": "plain", "fields": {"d.t.s": {"number_of_fragments": 2}}}, "expected": {}}
{"doc": {"t": "quick"}, "query": {"wildcard": {"d.t.k": "*fox*"}}, "highlight": {"type": "unified", "fields": {"d.t.k": {"fragment_size": 100}}}, "expected": {}}
{"doc": {"k": ["lazy Mr."]}, "query": {"wildcard": {"d.k": "*fox*"}}, "highlight": {"type": "plain", "fields": {"d.k": {"fragmenter": "simple"}}}, "expected": {}}
{"doc": {"v": ["\ud55c\uad6d\uc5b4 - fox!"]}, "query": {"wildcard": {"d.v": "j*s"}}, "highlight": {"type": "fvh", "fields": {"d.v": {"boundary_scanner": "chars"}}}, "expected": {}}
{"doc": {"vy": "over dog red vixen"}, "query": {"wildcard": {"d.vy": "j*s"}}, "highlight": {"type": "plain", "fields": {"d.vy": {}}, "encoder": "html"}, "expected": {}}
{"doc": {"k": "\u00b2 $5."}, "query": {"wildcard": {"d.k": "*fox*"}}, "highlight": {"type": "plain", "fields": {"d.k": {"no_match_size": 60}}}, "expected": {"d.k": ["\u00b2 $5."]}}
{"doc": {"t": ["="]}, "query": {"prefix": {"d.t.k": "="}}, "highlight": {"type": "plain", "fields": {"d.t.k": {"order": "score"}}}, "expected": {"d.t.k": ["<em>=</em>"]}}
{"doc": {"v": [""]}, "query": {"wildcard": {"d.v": "*o*"}}, "highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": 0, "no_match_size": 30}}}, "expected": {}}
{"doc": {"k": "Fox"}, "query": {"prefix": {"d.k": "Fo"}}, "highlight": {"type": "unified", "fields": {"d.k": {"fragment_size": 20}}}, "expected": {"d.k": ["<em>Fox</em>"]}}
{"doc": {"t": ["\u2116"]}, "query": {"term": {"d.t.k": "\u2116"}}, "highlight": {"type": "unified", "fields": {"d.t.k": {"number_of_fragments": 3}}}, "expected": {"d.t.k": ["<em>\u2116</em>"]}}
{"doc": {"k": [""]}, "query": {"term": {"d.k": ""}}, "highlight": {"type": "unified", "fields": {"d.k": {"boundary_scanner": "word", "max_analyzer_offset": 50}}}, "expected": {}}
{"doc": {"v": "( brown.over ...  1,000 "}, "query": {"terms": {"d.v.s": ["the", "lazy"]}}, "highlight": {"type": "fvh", "fields": {"d.v.s": {"fragment_size": 150}}}, "expected": {}}
{"doc": {"s": "fox"}, "query": {"wildcard": {"d.s": "q*"}}, "highlight": {"type": "plain", "fields": {"d.s": {"order": "score", "no_match_size": 30}}}, "expected": {"d.s": ["fox"]}}
{"doc": {"v": ["over!"]}, "query": {"terms": {"d.v.s": ["jumps", "brown"]}}, "highlight": {"type": "fvh", "fields": {"d.v.s": {"phrase_limit": 2}}, "encoder": "html"}, "expected": {}}
{"doc": {"t": "3.14 Fox."}, "query": {"match_phrase_prefix": {"d.t.w": "lazy l"}}, "highlight": {"type": "unified", "fields": {"d.t.w": {"require_field_match": false}}}, "expected": {}}
{"doc": {"t": "fox brown Quick"}, "query": {"prefix": {"d.t": {"value": "o", "boost": 1}}}, "highlight": {"type": "plain", "fields": {"d.t": {"number_of_fragments": 5}}}, "expected": {}}
{"doc": {"t": ["x1 \u0645\u0631\u062d\u0628\u0627. \"=!"]}, "query": {"wildcard": {"d.t": "q*"}}, "highlight": {"type": "unified", "fields": {"d.t.s": {"fragment_size": 0, "number_of_fragments": 5}}}, "expected": {}}
{"doc": {"s": "over. the. dog foxes"}, "query": {"match_phrase_prefix": {"d.s": "vixen qu"}}, "highlight": {"type": "unified", "fields": {"d.s": {"number_of_fragments": 10}}}, "expected": {}}
{"doc": {"y": ["the", "jumps."]}, "query": {"terms": {"d.y": ["fast", "the"]}}, "highlight": {"type": "unified", "fields": {"d.y": {"order": "score"}}}, "expected": {"d.y": ["<em>the</em>"]}}
{"doc": {"y": "brown lazy"}, "query": {"terms": {"d.y": ["foxes", "dog"]}}, "highlight": {"type": "plain", "fields": {"d.y": {"fragment_size": 40, "number_of_fragments": 3}}}, "expected": {}}
{"doc": {"y": ["fox.", ""]}, "query": {"range": {"d.y": {"gte": "f", "lt": "k"}}}, "highlight": {"type": "plain", "fields": {"d.y": {"order": "score"}}}, "expected": {"d.y": ["<em>fox</em>."]}}
{"doc": {"vy": ["fox."]}, "query": {"match": {"d.vy": {"query": "red sleeper foxes", "boost": 1}}}, "highlight": {"type": "fvh", "fields": {"d.vy": {"number_of_fragments": 0}}}, "expected": {}}
{"doc": {"t": "^ \u00b2brown!"}, "query": {"match_bool_prefix": {"d.t.w": "fox f"}}, "highlight": {"type": "plain", "fields": {"d.t.w": {"fragment_size": 100, "fragmenter": "span"}}}, "expected": {}}
{"doc": {"vs": "quick fox.brown a.b "}, "query": {"match_phrase_prefix": {"d.vs": "vixen j"}}, "highlight": {"type": "plain", "fields": {"d.vs": {"require_field_match": false}}}, "expected": {}}
{"doc": {"t": "\u3001"}, "query": {"match_phrase_prefix": {"d.t": "fox j"}}, "highlight": {"type": "unified", "fields": {"d.t": {"fragment_size": 40, "no_match_size": 5}}}, "expected": {"d.t": ["\u3001"]}}
{"doc": {"v": ["quick"]}, "query": {"prefix": {"d.v": {"value": "qu", "boost": 1}}}, "highlight": {"type": "fvh", "fields": {"d.v": {"no_match_size": 10}}}, "expected": {"d.v": ["<em>quick</em>"]}}
{"doc": {"v": "over \u6771\u4eac, jumps lazy"}, "query": {"wildcard": {"d.v.s": "?ox"}}, "highlight": {"type": "fvh", "fields": {"d.v.s": {"number_of_fragments": 10, "boundary_max_scan": 5}}}, "expected": {}}
{"doc": {"v": ["", "]", ""]}, "query": {"range": {"d.v.s": {"gte": "f", "lt": "k"}}}, "highlight": {"type": "fvh", "fields": {"d.v.s": {"number_of_fragments": 2, "order": "score"}}}, "expected": {}}
{"doc": {"k": ["over \ufb01 "]}, "query": {"wildcard": {"d.k": "*fox*"}}, "highlight": {"type": "unified", "fields": {"d.k": {"number_of_fragments": 2, "matched_fields": ["d.t", "d.t.w"]}}}, "expected": {}}
{"doc": {"v": ["the "]}, "query": {"match_phrase": {"d.v": {"query": "the over", "boost": 0.5}}}, "highlight": {"type": "plain", "fields": {"d.v": {"no_match_size": 17}}}, "expected": {"d.v": ["the"]}}
{"doc": {"k": "Fox!"}, "query": {"terms": {"d.k": ["zz", "Fox!"]}}, "highlight": {"type": "plain", "fields": {"d.k": {"fragment_size": 100, "no_match_size": 5}}}, "expected": {"d.k": ["<em>Fox!</em>"]}}
{"doc": {"k": "lazy"}, "query": {"wildcard": {"d.k": "*fox*"}}, "highlight": {"type": "plain", "fields": {"d.k": {"fragment_size": 0, "number_of_fragments": 0, "max_analyzer_offset": 5}}}, "expected": {}}
{"doc": {"t": "the.^ fox \u30fb!"}, "query": {"terms": {"d.t": ["brown", "fox"]}}, "highlight": {"type": "plain", "fields": {"d.t": {"number_of_fragments": 10}}}, "expected": {"d.t": ["the.^ <em>fox</em> \u30fb!"]}}
{"doc": {"t": "the? lazy fox "}, "query": {"range": {"d.t.s": {"gte": "f", "lt": "k"}}}, "highlight": {"type": "unified", "fields": {"d.t.s": {"order": "score"}}}, "expected": {"d.t.s": ["lazy <em>fox</em>"]}}
{"doc": {"k": ["dog"]}, "query": {"wildcard": {"d.k": "*fox*"}}, "highlight": {"type": "unified", "fields": {"d.k": {"number_of_fragments": 1, "order": "score", "boundary_scanner": "sentence"}}}, "expected": {}}
{"doc": {"v": ["", "jumps \u30fb.dog.", "\u6f22\u5b57. \u20ac3 "]}, "query": {"match": {"d.v": {"query": "dog", "boost": 1}}}, "highlight": {"type": "unified", "fields": {"d.v": {}}}, "expected": {"d.v": ["jumps \u30fb.<em>dog</em>."]}}
{"doc": {"vs": "over \ud835\udcb3y fox; Fox."}, "query": {"term": {"d.vs": {"value": "the", "boost": 2}}}, "highlight": {"type": "fvh", "fields": {"d.vs": {"number_of_fragments": 2, "boundary_chars": " "}}}, "expected": {}}
{"doc": {"t": ["over."]}, "query": {"fuzzy": {"d.t": {"value": "foy", "boost": 1}}}, "highlight": {"type": "unified", "fields": {"d.t.w": {"fragment_size": 30, "no_match_size": 5}}}, "expected": {"d.t.w": ["over."]}}
{"doc": {"v": "\u0663\u0664. \u3001."}, "query": {"fuzzy": {"d.v": {"value": "quik", "boost": 0.5}}}, "highlight": {"type": "plain", "fields": {"d.v": {"fragment_size": 60, "number_of_fragments": 1, "fragmenter": "span"}}}, "expected": {}}
{"doc": {"vy": ["the"]}, "query": {"match_phrase_prefix": {"d.vy": "quick l"}}, "highlight": {"type": "plain", "fields": {"d.vy": {"fragment_size": 50, "order": "score", "no_match_size": 10}}}, "expected": {"d.vy": ["the"]}}
{"doc": {"s": "Fox. brown across jumps."}, "query": {"wildcard": {"d.s": "?ox"}}, "highlight": {"type": "unified", "fields": {"d.s": {"fragment_size": 150, "boundary_scanner": "word"}}}, "expected": {"d.s": ["<em>Fox</em>"]}}
{"doc": {"v": ["\u03a9m (!"]}, "query": {"match": {"d.v": {"query": "jumps lazy", "boost": 1}}}, "highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": 100, "number_of_fragments": 3, "boundary_chars": "."}}}, "expected": {}}
{"doc": {"vs": "lazy; quick!"}, "query": {"match": {"d.vs": {"query": "the sleeper foxes", "boost": 2}}}, "highlight": {"type": "plain", "fields": {"d.vs": {"no_match_size": 5}}, "encoder": "html"}, "expected": {"d.vs": ["lazy"]}}
{"doc": {"v": [""]}, "query": {"prefix": {"d.v.s": {"value": "fo", "boost": 1}}}, "highlight": {"type": "fvh", "fields": {"d.v.s": {"number_of_fragments": 5, "phrase_limit": 5, "matched_fields": ["d.v.s", "d.v"]}}}, "expected": {}}
{"doc": {"t": "\u3001 \u3001!"}, "query": {"match_bool_prefix": {"d.t.s": "brown f"}}, "highlight": {"type": "plain", "fields": {"d.t.w": {"number_of_fragments": 10, "no_match_size": 60}}, "encoder": "html"}, "expected": {"d.t.w": ["\u3001 \u3001!"]}}
{"doc": {"vy": ["Fox", "quick\nFox "]}, "query": {"terms": {"d.vy": ["fast", "dog", "jumps"]}}, "highlight": {"type": "fvh", "fields": {"d.vy": {"fragment_size": 30, "order": "score"}}}, "expected": {"d.vy": ["<em>quick</em>\nFox "]}}
{"doc": {"vs": ["lazy"]}, "query": {"span_first": {"match": {"span_term": {"d.vs": "foxes"}}, "end": 9}}, "highlight": {"type": "unified", "fields": {"d.vs": {"fragment_size": 18, "no_match_size": 30}}}, "expected": {"d.vs": ["lazy"]}}
{"doc": {"t": "brown a.b fox jumps!"}, "query": {"wildcard": {"d.t": "*o*"}}, "highlight": {"type": "unified", "fields": {"d.t": {"fragment_size": 50, "boundary_scanner": "word"}}}, "expected": {"d.t": ["<em>brown</em>", "<em>fox</em>"]}}
{"doc": {"vy": ["foxes. \"over."]}, "query": {"match_bool_prefix": {"d.vy": "fox f"}}, "highlight": {"type": "unified", "fields": {"d.vy": {"number_of_fragments": 1, "boundary_scanner": "word"}}}, "expected": {"d.vy": ["<em>foxes</em>"]}}
{"doc": {"vs": "jumps"}, "query": {"match": {"d.vs": {"query": "brown lazy", "boost": 2}}}, "highlight": {"type": "fvh", "fields": {"d.vs": {"fragment_size": 30, "number_of_fragments": 1, "boundary_scanner": "sentence"}}}, "expected": {}}
{"doc": {"v": "the!"}, "query": {"prefix": {"d.v": {"value": "l", "boost": 0.5}}}, "highlight": {"type": "fvh", "fields": {"d.v": {"boundary_chars": "fx ", "pre_tags": ["<1>", "<2>", "<3>"], "post_tags": ["</1>", "</2>"]}}}, "expected": {}}
{"doc": {"v": "\u00c9a \u6f22\u5b57.\uff21\uff42."}, "query": {"term": {"d.v.s": {"value": "dog", "boost": 2}}}, "highlight": {"type": "fvh", "fields": {"d.v.s": {"fragment_size": 50, "no_match_size": 1, "boundary_scanner": "word"}}}, "expected": {"d.v.s": ["\u00c9a"]}}
{"doc": {"v": "Fox dog dog/the jumps"}, "query": {"wildcard": {"d.v": "q*"}}, "highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": 60, "no_match_size": 1000, "boundary_chars": " "}}}, "expected": {"d.v": ["Fox dog dog/the jumps"]}}
{"doc": {"t": "\u0645\u0631\u062d\u0628\u0627 the."}, "query": {"match_phrase": {"d.t.w": {"query": "fox brown", "slop": 3}}}, "highlight": {"type": "unified", "fields": {"d.t.w": {"no_match_size": 1, "boundary_scanner": "sentence"}}}, "expected": {"d.t.w": ["\u0645\u0631\u062d\u0628\u0627"]}}
{"doc": {"t": "the (brown - \u0414a!"}, "query": {"function_score": {"query": {"intervals": {"d.t": {"prefix": {"prefix": "qu"}}}}, "boost": 3.3}}, "highlight": {"type": "plain", "fields": {"d.t": {"no_match_size": 10}}}, "expected": {"d.t": ["the (brown"]}}
{"doc": {"t": ["Fox. \u6f22\u5b57 Fox.", "\ud83d\udc68\u200d\ud83d\udc69"]}, "query": {"match_phrase": {"d.t.s": {"query": "jumps fox", "slop": 4}}}, "highlight": {"type": "plain", "fields": {"d.t.s": {"number_of_fragments": 2, "order": "score", "no_match_size": 5}}}, "expected": {"d.t.s": ["Fox"]}}
{"doc": {"t": ["1x fox \u2018\u2029\u3001 1,000 Fox"]}, "query": {"span_first": {"match": {"span_term": {"d.t": "the"}}, "end": 1}}, "highlight": {"type": "plain", "fields": {"d.t": {"number_of_fragments": 5, "order": "score", "no_match_size": 5}}}, "expected": {"d.t": ["1x"]}}
{"doc": {"v": "[. Fox (\uff76\uff80 well-known."}, "query": {"match_bool_prefix": {"d.v": "foxes f"}}, "highlight": {"type": "fvh", "fields": {"d.v": {"order": "score", "require_field_match": false, "phrase_limit": 1}}}, "expected": {"d.v": ["[. <em>Fox</em> (\uff76\uff80 well-known."]}}
{"doc": {"v": "dog na\u00efve. dog!"}, "query": {"match_phrase": {"d.v.s": {"query": "dog over quick", "slop": 5}}}, "highlight": {"type": "fvh", "fields": {"d.v.s": {"no_match_size": 1, "phrase_limit": 1, "matched_fields": ["d.v.s", "d.v"]}}}, "expected": {"d.v.s": ["dog"]}}
{"doc": {"v": ["\"."]}, "query": {"span_first": {"match": {"span_term": {"d.v": "brown"}}, "end": 8}}, "highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": 50, "number_of_fragments": 2, "no_match_size": 10, "boundary_scanner": "sentence"}}}, "expected": {"d.v": ["\"."]}}
{"doc": {"t": ["fox - lazy"]}, "query": {"function_score": {"query": {"intervals": {"d.t.w": {"prefix": {"prefix": "qu"}}}}, "boost": 1}}, "highlight": {"type": "unified", "fields": {"d.t.w": {"fragment_size": 100, "order": "score", "no_match_size": 5}}}, "expected": {"d.t.w": ["fox -"]}}
{"doc": {"vy": "Fox. dog jumps over"}, "query": {"fuzzy": {"d.vy": {"value": "foy", "boost": 1}}}, "highlight": {"type": "fvh", "fields": {"d.vy": {"fragment_size": 25, "number_of_fragments": 3, "order": "score", "fragment_offset": 6}}}, "expected": {"d.vy": ["<em>Fox</em>. dog jumps over"]}}
{"doc": {"t": "lazy. \u2018. the |"}, "query": {"bool": {"must_not": [{"fuzzy": {"d.t.w": {"value": "jumsp", "boost": 3.3}}}], "must": [{"match_bool_prefix": {"d.t.w": "jumps f"}}]}}, "highlight": {"type": "plain", "fields": {"d.t.s": {"fragment_size": 40, "no_match_size": 10}}}, "expected": {"d.t.s": ["lazy"]}}
{"doc": {"t": "quick!"}, "query": {"dis_max": {"queries": [{"term": {"d.t": {"value": "dog", "boost": 1}}}, {"bool": {"must_not": [{"wildcard": {"d.t": "q*"}}], "must": [{"fuzzy": {"d.t": {"value": "quik", "boost": 0.5}}}]}}]}}, "highlight": {"type": "unified", "fields": {"d.t": {"number_of_fragments": 1}}}, "expected": {"d.t": ["<em>quick</em>!"]}}
{"doc": {"vs": "the lazy dog\nFox. brown!"}, "query": {"match_phrase_prefix": {"d.vs": "fox f"}}, "highlight": {"type": "fvh", "fields": {"d.vs": {"number_of_fragments": 3, "order": "score", "no_match_size": 30, "phrase_limit": 5, "pre_tags": ["<1>", "<2>", "<3>"], "post_tags": ["</1>", "</2>"]}}}, "expected": {"d.vs": ["the lazy dog\nFox. brown!"]}}
{"doc": {"v": ["x1 \u00c9a\rlazy\u00a0\u2019\u2013", "Fox\u2029\u03a9m!", "jumps `"]}, "query": {"range": {"d.v.s": {"gte": "f", "lt": "k"}}}, "highlight": {"type": "fvh", "fields": {"d.v": {"number_of_fragments": 2, "order": "score", "require_field_match": false, "boundary_scanner": "word", "boundary_max_scan": 5}}}, "expected": {"d.v": [" <em>Fox</em>\u2029\u03a9m!", " <em>jumps</em> `"]}}
{"doc": {"t": ["<b>  Fox ", "e\u0301t brown dog. <b> the (dog. quick!"]}, "query": {"boosting": {"positive": {"terms": {"d.t.s": ["fox", "dog"]}}, "negative": {"term": {"d.t.s": "dog"}}, "negative_boost": 0.5}}, "highlight": {"type": "unified", "fields": {"d.t.s": {"boundary_scanner": "word"}}}, "expected": {"d.t.s": ["<em>Fox</em>", "<em>dog</em>", "<em>dog</em>"]}}
{"doc": {"t": ["jumps \u6771\u4eac!"]}, "query": {"span_not": {"include": {"span_term": {"d.t": "jumps"}}, "exclude": {"span_near": {"clauses": [{"span_term": {"d.t": "dog"}}, {"span_term": {"d.t": "foxes"}}], "slop": 0, "in_order": false}}}}, "highlight": {"type": "unified", "fields": {"d.t": {"fragment_size": 80, "no_match_size": 5}}}, "expected": {"d.t": ["<em>jumps</em> \u6771\u4eac!"]}}
{"doc": {"y": ["foxes the"]}, "query": {"span_not": {"include": {"span_term": {"d.y": "dog"}}, "exclude": {"span_near": {"clauses": [{"span_term": {"d.y": "sleeper"}}, {"span_term": {"d.y": "the"}}], "slop": 0, "in_order": true}}}}, "highlight": {"type": "plain", "fields": {"d.y": {"fragment_size": 20, "number_of_fragments": 2, "no_match_size": 60}}}, "expected": {"d.y": ["foxes the"]}}
{"doc": {"vy": ["quick fox. \"lazy. \"foxes. foxes.", "quick ", "", "across, dog!"]}, "query": {"boosting": {"positive": {"prefix": {"d.vy": {"value": "fo", "boost": 1}}}, "negative": {"term": {"d.vy": "dog"}}, "negative_boost": 0.5}}, "highlight": {"type": "plain", "fields": {"d.vy": {"fragment_size": 0}}}, "expected": {"d.vy": [" <em>fox</em>", ". \"<em>foxes</em>", ". <em>foxes</em>."]}}
{"doc": {"v": ["the \u3072\u3089\u304c\u306a."]}, "query": {"span_not": {"include": {"span_term": {"d.v": "over"}}, "exclude": {"span_near": {"clauses": [{"span_term": {"d.v": "jumps"}}, {"span_term": {"d.v": "brown"}}], "slop": 0, "in_order": false}}}}, "highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": 100, "number_of_fragments": 0, "no_match_size": 5, "boundary_scanner": "word"}}}, "expected": {"d.v": ["the \u3072\u3089\u304c\u306a"]}}
{"doc": {"t": ["U.S.#a the"]}, "query": {"term": {"d.t.k": "U.S.#a the"}}, "highlight": {"type": "unified", "fields": {"d.t.k": {"max_analyzer_offset": 50}}}, "expected": {"d.t.k": ["<em>U.S.#a the</em>"]}}
{"doc": {"k": ["fox \u201d", "\uff01", "(foxes\u200b50% x1 lazy \u20ac3 \"said \u00b2...\u2026 >. ^ e.g. \uff76\uff80 the\ufb01.  (quick\r\n/ x&y.) e.g. \ud83c\udde9\ud83c\uddea \u3002  ] quick! ;"]}, "query": {"wildcard": {"d.k": "*fox*"}}, "highlight": {"type": "unified", "fields": {"d.k": {}}}, "expected": {"d.k": ["<em>fox \u201d</em>"]}}
{"doc": {"t": ["the!", "\u0663\u0664. = jumps.", "brown.\u201d A.B."]}, "query": {"term": {"d.t.k": "the!"}}, "highlight": {"type": "unified", "fields": {"d.t.k": {"number_of_fragments": 0, "no_match_size": 60, "matched_fields": ["d.t.s"]}}}, "expected": {"d.t.k": ["<em>the!</em>"]}}
{"doc": {"t": ["3.14. \u201d\t\uff01 \u00b2 ", "\u2082 brown U.S. \u2018 the. =  ; e.g. \u3072\u3089\u304c\u306a.", "` foxes dog \uff01brown "]}, "query": {"prefix": {"d.t": {"value": "qu", "boost": 0.5}}}, "highlight": {"type": "unified", "fields": {"d.t": {"fragment_size": 0, "no_match_size": 5}}}, "expected": {"d.t": ["3.14."]}}
{"doc": {"t": ["\u20ac3", "U.S./\u00b2. \ud83d\udc68\u200d\ud83d\udc69 Fox/=."]}, "query": {"match": {"d.t": {"query": "over fox", "boost": 0.5}}}, "highlight": {"type": "unified", "fields": {"d.t": {"number_of_fragments": 2, "order": "score", "matched_fields": ["d.t"]}}}, "expected": {"d.t": [". \ud83d\udc68\u200d\ud83d\udc69 <em>Fox</em>/=."]}}
{"doc": {"v": ["a.b\u03a9m jumps. #a"]}, "query": {"function_score": {"query": {"range": {"d.v": {"gte": "f", "lt": "k"}}}, "boost": 1}}, "highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": 30, "number_of_fragments": 1}}}, "expected": {"d.v": ["a.b\u03a9m <em>jumps</em>. #a"]}}
"##;

/// What all of `OPTIONS` are about.
const DOCUMENT: &str = r##"
{"doc": {"t": ["Quick brown <fox> & \"dog\". It jumps, over the lazy fox/dog's back. Then nothing else.", "Another fox here, again and again."], "v": ["Quick brown <fox> & \"dog\". It jumps, over the lazy fox/dog's back. Then nothing else.", "Another fox here, again and again."], "k": ["fox", "none"], "n": 5}, "query": {"bool": {"should": [{"match": {"d.t": "fox quick"}}, {"match": {"d.v": "fox quick"}}, {"match_phrase": {"d.v": "the lazy"}}, {"terms": {"d.k": ["fox", "zz"]}}, {"term": {"d.n": 5}}]}}}
"##;

const OPTIONS: &str = r##"
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": "30"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\".", "It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's", "Another <em>fox</em> here, again and again"]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": -1}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": -2}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\".", "It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": 5}}}, "expected": {"d.v": ["<em>Quick</em>", "brown <<em>fox</em>", "over <em>the</em>", "<em>lazy</em>", "<em>fox</em>/dog's"]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": 17}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>>", "It jumps, over <em>the</em>", "<em>lazy</em> <em>fox</em>/dog's back", "Another <em>fox</em> here,"]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": 18}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> &", "It jumps, over <em>the</em>", "<em>lazy</em> <em>fox</em>/dog's back", "Another <em>fox</em> here, again"]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": true}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": "x"}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": 10000000000}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": [1]}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"number_of_fragments": -2}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"number_of_fragments": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"no_match_size": -1, "highlight_query": {"term": {"d.v": "zzz"}}}}}, "expected": {}}
{"highlight": {"type": "unified", "fields": {"d.v": {"no_match_size": "7", "highlight_query": {"term": {"d.v": "zzz"}}}}}, "expected": {"d.v": ["Quick brown"]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"no_match_size": null, "highlight_query": {"term": {"d.v": "zzz"}}}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"order": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"order": 5}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"boundary_scanner": "word"}}}, "expected": {"d.v": ["<em>Quick</em>", "<em>fox</em>", "<em>the</em>", "<em>lazy</em>", "<em>fox</em>"]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"boundary_scanner": "chars"}}}, "error": "Invalid boundary scanner type: chars"}
{"highlight": {"type": "unified", "fields": {"d.v": {"boundary_scanner": "x"}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"boundary_scanner": ""}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"boundary_scanner": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"boundary_chars": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"boundary_chars": 5}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"max_analyzer_offset": 0}}}, "error": "the value [0] of max_analyzer_offset is invalid"}
{"highlight": {"type": "unified", "fields": {"d.v": {"max_analyzer_offset": -1}}}, "error": "the value [-1] of max_analyzer_offset is invalid"}
{"highlight": {"type": "unified", "fields": {"d.v": {"max_analyzer_offset": -5}}}, "error": "the value [-5] of max_analyzer_offset is invalid"}
{"highlight": {"type": "unified", "fields": {"d.v": {"max_analyzer_offset": 1000001}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"max_analyzer_offset": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragmenter": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"require_field_match": "x"}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"force_source": "x"}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"highlight_filter": "x"}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"require_field_match": 1}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"force_source": 1}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"highlight_filter": 1}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"require_field_match": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"force_source": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"highlight_filter": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "encoder": "html"}, "expected": {"d.v": ["<em>Quick</em> brown &lt;<em>fox</em>&gt; &amp; &quot;dog&quot;. It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>&#x2F;dog&#x27;s back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "encoder": null}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"encoder": "html"}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"tags_schema": "styled"}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "fragment_offset": 3}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "matched_fields": ["d.v"]}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "tags_schema": "styled"}, "expected": {"d.v": ["<em class=\"hlt1\">Quick</em> brown <<em class=\"hlt1\">fox</em>> & \"dog\". It jumps, over <em class=\"hlt1\">the</em> <em class=\"hlt1\">lazy</em> <em class=\"hlt1\">fox</em>/dog's back. Then nothing else.", "Another <em class=\"hlt1\">fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "tags_schema": "x"}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "tags_schema": "Styled"}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "tags_schema": null}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "tags_schema": "styled", "pre_tags": ["<x>"], "post_tags": ["</x>"]}, "expected": {"d.v": ["<x>Quick</x> brown <<x>fox</x>> & \"dog\". It jumps, over <x>the</x> <x>lazy</x> <x>fox</x>/dog's back. Then nothing else.", "Another <x>fox</x> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"pre_tags": ["<a>", "<b>"], "post_tags": ["</a>", "</b>"]}}}, "expected": {"d.v": ["<a>Quick</a> brown <<a>fox</a>> & \"dog\". It jumps, over <a>the</a> <a>lazy</a> <a>fox</a>/dog's back. Then nothing else.", "Another <a>fox</a> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"pre_tags": [], "post_tags": []}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"pre_tags": [5], "post_tags": [true]}}}, "expected": {"d.v": ["5Quicktrue brown <5foxtrue> & \"dog\". It jumps, over 5thetrue 5lazytrue 5foxtrue/dog's back. Then nothing else.", "Another 5foxtrue here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"pre_tags": null, "post_tags": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"pre_tags": [["a"]], "post_tags": ["b"]}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"pre_tags": {"a": 1}, "post_tags": ["x"]}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"pre_tags": ["<a>"]}}}, "error": "pre_tags are set but post_tags are not set"}
{"highlight": {"type": "unified", "fields": {"d.v": {"post_tags": ["</a>"]}}}, "expected": {"d.v": ["<em>Quick</a> brown <<em>fox</a>> & \"dog\". It jumps, over <em>the</a> <em>lazy</a> <em>fox</a>/dog's back. Then nothing else.", "Another <em>fox</a> here, again and again."]}}
{"highlight": {"type": "unified", "pre_tags": ["<g>"], "post_tags": ["</g>"], "fields": {"d.v": {"post_tags": ["!"]}}}, "expected": {"d.v": ["<g>Quick! brown <<g>fox!> & \"dog\". It jumps, over <g>the! <g>lazy! <g>fox!/dog's back. Then nothing else.", "Another <g>fox! here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"options": []}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"matched_fields": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"foo": 1}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {}}, "foo": 1}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"fragment_size": 30, "number_of_fragments": 1, "order": "score"}}}, "expected": {"d.v": ["It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's"]}}
{"highlight": {"type": "unified", "fragment_size": 30, "number_of_fragments": 1, "fields": {"d.v": {"number_of_fragments": 3}, "d.t": {"type": "plain"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\".", "It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's", "Another <em>fox</em> here, again and again"], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It"]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"highlight_query": {"term": {"d.v": "jumps"}}}}}, "expected": {"d.v": ["It <em>jumps</em>, over the lazy fox/dog's back. Then nothing else."]}}
{"highlight": {"type": "unified", "fields": {"d.v": {"highlight_query": null}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"highlight_query": {}}}}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": {"highlight_query": {"nope": {}}}}}, "error": "unknown query [nope]"}
{"highlight": {"type": "unified", "fields": {"*": {}}}, "expected": {"d.k": ["<em>fox</em>"], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over the lazy <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"*": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.k": ["<em>fox</em>"], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.t.k": ["Quick brown <fox> & \""], "d.t.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.t.w": ["It jumps, over <em>the</em> <em>lazy</em> fox/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.v.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.v*": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.v.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.t": {}}}, "expected": {"d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over the lazy <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.t": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.t*": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.t.k": ["Quick brown <fox> & \""], "d.t.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.t.w": ["It jumps, over <em>the</em> <em>lazy</em> fox/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.k": {}}}, "expected": {"d.k": ["<em>fox</em>"]}}
{"highlight": {"type": "unified", "fields": {"d.n": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.n": ["5"]}}
{"highlight": {"type": "unified", "fields": {"d.v.*": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.v.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"*.s": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.t.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.v.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": {"d.t.k": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.t.k": ["Quick brown <fox> & \""]}}
{"highlight": {"type": "unified", "fields": [{"d.v": {}}, {"d.t": {"type": "unified"}}]}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over the lazy <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": [{"d.v": {}, "d.t": {}}]}, "error": null}
{"highlight": {"type": "unified", "fields": ["d.v"]}, "error": null}
{"highlight": {"type": "unified", "fields": "d.v"}, "error": null}
{"highlight": {"type": "unified", "fields": {"d.v": null}}, "error": null}
{"highlight": {"type": "unified", "fields": [{"d.v": {"fragment_size": 18}}, {"d.v": {"fragment_size": 60}}]}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\".", "It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "unified", "fields": [{"d.v": {"fragment_size": 18}}, {"d.*": {"fragment_size": 60}}]}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\".", "It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.k": ["<em>fox</em>"], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\".", "It jumps, over the lazy <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "plain", "fields": {"d.v": {"fragment_size": "30"}}}, "expected": {"d.v": [" jumps, over <em>the</em> <em>lazy</em> <em>fox</em>", "<em>Quick</em> brown <<em>fox</em>> & \"dog\". It", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "plain", "fields": {"d.v": {"fragment_size": 0}}}, "expected": {"d.v": [" <em>lazy</em> <em>fox</em>", "<em>Quick</em>", " <<em>fox</em>", " <em>the</em>", " <em>fox</em>"]}}
{"highlight": {"type": "plain", "fields": {"d.v": {"fragment_size": 17}}}, "expected": {"d.v": [" jumps, over <em>the</em> <em>lazy</em> <em>fox</em>", "<em>Quick</em> brown <<em>fox</em>", "Another <em>fox</em> here"]}}
{"highlight": {"type": "plain", "fields": {"d.v": {"fragment_size": 18}}}, "expected": {"d.v": [", over <em>the</em> <em>lazy</em> <em>fox</em>", "<em>Quick</em> brown <<em>fox</em>", "Another <em>fox</em> here"]}}
{"highlight": {"type": "plain", "fields": {"d.v": {"no_match_size": "7", "highlight_query": {"term": {"d.v": "zzz"}}}}}, "expected": {"d.v": ["Quick"]}}
{"highlight": {"type": "plain", "fields": {"d.v": {"max_analyzer_offset": 10}}}, "expected": {"d.v": ["<em>Quick</em> brow"]}}
{"highlight": {"type": "plain", "fields": {"d.v": {"max_analyzer_offset": "20"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & ", "Another <em>fox</em> here, ag"]}}
{"highlight": {"type": "plain", "fields": {"d.v": {"fragmenter": "x"}}}, "error": "unknown fragmenter option [x] for the field [d.v]"}
{"highlight": {"type": "plain", "fields": {"d.v": {"fragmenter": "Simple"}}}, "error": "unknown fragmenter option [Simple] for the field [d.v]"}
{"highlight": {"type": "plain", "fields": {"d.v": {"fragment_size": 30, "number_of_fragments": 1, "order": "score"}}}, "expected": {"d.v": [" jumps, over <em>the</em> <em>lazy</em> <em>fox</em>"]}}
{"highlight": {"type": "plain", "fragment_size": 30, "number_of_fragments": 1, "fields": {"d.v": {"number_of_fragments": 3}, "d.t": {"type": "plain"}}}, "expected": {"d.v": [" jumps, over <em>the</em> <em>lazy</em> <em>fox</em>", "<em>Quick</em> brown <<em>fox</em>> & \"dog\". It", "Another <em>fox</em> here, again and again."], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It"]}}
{"highlight": {"type": "plain", "fields": {"d.v": {"highlight_query": {"term": {"d.v": "jumps"}}}}}, "expected": {"d.v": ["Quick brown <fox> & \"dog\". It <em>jumps</em>, over the lazy fox/dog's back. Then nothing else."]}}
{"highlight": {"type": "plain", "fields": {"*": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.k": ["<em>fox</em>"], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.t.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.t.w": ["Quick brown <fox> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> fox/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.v.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "plain", "fields": {"d.t*": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.t.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.t.w": ["Quick brown <fox> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> fox/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "plain", "fields": [{"d.v": {"fragment_size": 18}}, {"d.*": {"fragment_size": 60}}]}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the</em> <em>lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."], "d.k": ["<em>fox</em>"], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over the lazy <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": "30"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps", "jumps, over <em>the lazy</em> <em>fox</em>/dog's back", "Another <em>fox</em> here, again and"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": -1}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": -2}}}, "error": "fragCharSize(-2) is too small. It must be 18 or higher."}
{"highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": 0}}}, "error": "fragCharSize(0) is too small. It must be 18 or higher."}
{"highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": 5}}}, "error": "fragCharSize(5) is too small. It must be 18 or higher."}
{"highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": 17}}}, "error": "fragCharSize(17) is too small. It must be 18 or higher."}
{"highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": 18}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> &", "over <em>the lazy</em> <em>fox</em>/dog's", "Another <em>fox</em> here, again"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"number_of_fragments": 0}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"boundary_scanner": "word"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", " Another <em>fox</em> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"boundary_scanner": "word", "number_of_fragments": 0}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", " Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"boundary_scanner": "sentence"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Then nothing else. Another <em>fox</em> here, again and again. "]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"boundary_scanner": "sentence", "number_of_fragments": 0}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Then nothing else. Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"boundary_chars": ""}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> he"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"boundary_chars": " "}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here,"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"boundary_chars": "aeiou"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", ". Another <em>fox</em> her"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"fragment_offset": -2}}}, "error": "margin(-2) is too small. It must be 0 or higher."}
{"highlight": {"type": "fvh", "fields": {"d.v": {"phrase_limit": 3}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> fox/dog's back. Then nothing else."]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"phrase_limit": "4"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else."]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {}}, "encoder": "html"}, "expected": {"d.v": ["<em>Quick</em> brown &lt;<em>fox</em>&gt; &amp; &quot;dog&quot;. It jumps, over <em>the lazy</em> <em>fox</em>&#x2F;dog&#x27;s back. Then nothing else.", "Another <em>fox</em> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {}}, "phrase_limit": 1}, "expected": {"d.v": ["<em>Quick</em> brown <fox> & \"dog\". It jumps, over the lazy fox/dog's back. Then nothing else."]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {}}, "tags_schema": "styled"}, "expected": {"d.v": ["<em class=\"hlt4\">Quick</em> brown <<em class=\"hlt3\">fox</em>> & \"dog\". It jumps, over <em class=\"hlt5\">the lazy</em> <em class=\"hlt3\">fox</em>/dog's back. Then nothing else.", "Another <em class=\"hlt3\">fox</em> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {}}, "tags_schema": "styled", "pre_tags": ["<x>"], "post_tags": ["</x>"]}, "expected": {"d.v": ["<x>Quick</x> brown <<x>fox</x>> & \"dog\". It jumps, over <x>the lazy</x> <x>fox</x>/dog's back. Then nothing else.", "Another <x>fox</x> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"pre_tags": ["<a>", "<b>"], "post_tags": ["</a>", "</b>"]}}}, "expected": {"d.v": ["<b>Quick</b> brown <<a>fox</a>> & \"dog\". It jumps, over <a>the lazy</a> <a>fox</a>/dog's back. Then nothing else.", "Another <a>fox</a> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"pre_tags": ["<a>"], "post_tags": ["</a>", "</b>"]}}}, "expected": {"d.v": ["<a>Quick</b> brown <<a>fox</a>> & \"dog\". It jumps, over <a>the lazy</a> <a>fox</a>/dog's back. Then nothing else.", "Another <a>fox</a> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"pre_tags": ["<a>", "<b>"], "post_tags": ["</a>"]}}}, "expected": {"d.v": ["<b>Quick</a> brown <<a>fox</a>> & \"dog\". It jumps, over <a>the lazy</a> <a>fox</a>/dog's back. Then nothing else.", "Another <a>fox</a> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"pre_tags": "<a>", "post_tags": "</a>"}}}, "expected": {"d.v": ["<a>Quick</a> brown <<a>fox</a>> & \"dog\". It jumps, over <a>the lazy</a> <a>fox</a>/dog's back. Then nothing else.", "Another <a>fox</a> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"pre_tags": [5], "post_tags": [true]}}}, "expected": {"d.v": ["5Quicktrue brown <5foxtrue> & \"dog\". It jumps, over 5the lazytrue 5foxtrue/dog's back. Then nothing else.", "Another 5foxtrue here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"post_tags": ["</a>"]}}}, "expected": {"d.v": ["<em>Quick</a> brown <<em>fox</a>> & \"dog\". It jumps, over <em>the lazy</a> <em>fox</a>/dog's back. Then nothing else.", "Another <em>fox</a> here"]}}
{"highlight": {"type": "fvh", "pre_tags": ["<g>"], "post_tags": ["</g>"], "fields": {"d.v": {"post_tags": ["!"]}}}, "expected": {"d.v": ["<g>Quick! brown <<g>fox!> & \"dog\". It jumps, over <g>the lazy! <g>fox!/dog's back. Then nothing else.", "Another <g>fox! here"]}}
{"highlight": {"type": "fvh", "fields": {"d.v": {"fragment_size": 30, "number_of_fragments": 1, "order": "score"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps"]}}
{"highlight": {"type": "fvh", "fragment_size": 30, "number_of_fragments": 1, "fields": {"d.v": {"number_of_fragments": 3}, "d.t": {"type": "plain"}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps", "jumps, over <em>the lazy</em> <em>fox</em>/dog's back", "Another <em>fox</em> here, again and"], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It"]}}
{"highlight": {"type": "fvh", "fields": {"*": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here"], "d.v.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.t": {}}}, "error": "the field [d.t] should be indexed with term vector with position offsets to be used with fast vector highlighter"}
{"highlight": {"type": "fvh", "fields": {"d.k": {}}}, "error": "the field [d.k] should be indexed with term vector with position offsets to be used with fast vector highlighter"}
{"highlight": {"type": "fvh", "fields": {"d.n": {}}}, "error": "the field [d.n] should be indexed with term vector with position offsets to be used with fast vector highlighter"}
{"highlight": {"type": "fvh", "fields": {"d.v.*": {"require_field_match": false, "no_match_size": 20}}}, "expected": {"d.v.s": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here"]}}
{"highlight": {"type": "fvh", "fields": {"d.t.k": {}}}, "error": "the field [d.t.k] should be indexed with term vector with position offsets to be used with fast vector highlighter"}
{"highlight": {"type": "fvh", "fields": [{"d.v": {}}, {"d.t": {"type": "unified"}}]}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here"], "d.t": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over the lazy <em>fox</em>/dog's back. Then nothing else.", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "fvh", "fields": [{"d.v": {"fragment_size": 18}}, {"d.v": {"fragment_size": 60}}]}, "expected": {"d.v": ["<em>Quick</em> brown <<em>fox</em>> & \"dog\". It jumps, over <em>the lazy</em> <em>fox</em>/dog's", "Another <em>fox</em> here, again and again."]}}
{"highlight": {"type": "x", "fields": {"d.v": {}}}, "error": "unknown highlighter type [x] for the field [d.v]"}
{"highlight": {"type": "x", "fields": {"nope": {}}}, "error": "unknown highlighter type [x] for the field [nope]"}
{"highlight": {"type": "", "fields": {"d.v": {}}}, "error": "unknown highlighter type [] for the field [d.v]"}
{"highlight": {"type": "", "fields": {"nope": {}}}, "error": "unknown highlighter type [] for the field [nope]"}
{"highlight": {"type": null, "fields": {"d.v": {}}}, "error": null}
{"highlight": {"type": "experimental", "fields": {"d.v": {}}}, "error": "unknown highlighter type [experimental] for the field [d.v]"}
{"highlight": {"type": "experimental", "fields": {"nope": {}}}, "error": "unknown highlighter type [experimental] for the field [nope]"}
{"highlight": {"type": "semantic", "fields": {"d.v": {}}}, "error": null}
{"highlight": {"type": "Plain", "fields": {"d.v": {}}}, "error": "unknown highlighter type [Plain] for the field [d.v]"}
{"highlight": {"type": "Plain", "fields": {"nope": {}}}, "error": "unknown highlighter type [Plain] for the field [nope]"}
{"highlight": {"type": 5, "fields": {"d.v": {}}}, "error": null}
{"highlight": {"fields": {"d.v": {"use_explicit_field_order": true}}}, "error": null}
{"highlight": {"fields": {"d.v": {"x": 1}}}, "error": null}
{"highlight": {"fields": {"d.v": {}}, "use_explicit_field_order": true}, "error": null}
"##;
