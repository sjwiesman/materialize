// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Compares with what OpenSearch 3.10.1 returned, and checks what it has no counterpart for.

use mz_text_analysis::{Analyzer, Definitions};
use serde_json::{Value, json};

/// Tokens as in `opensearch.json`, where offsets count UTF-16 units: the start, the end, the
/// position, the length in positions and the term.
fn tokens(analyzer: &Analyzer, text: &str) -> Vec<String> {
    let units = |end| text[..end].encode_utf16().count();
    let tokens = analyzer.tokens(text).into_iter().map(|token| {
        let (start, end) = (units(token.span.start), units(token.span.end));
        let (position, length) = (token.position, token.position_length);
        format!("{start} {end} {position} {length} {}", token.term)
    });
    tokens.collect()
}

fn terms(analyzer: &Analyzer, text: &str) -> Vec<String> {
    let tokens = analyzer.tokens(text).into_iter();
    tokens.map(|token| token.term).collect()
}

#[mz_ore::test]
fn tokens_are_those_of_opensearch() {
    let cases: Vec<(Value, String, Vec<String>)> =
        serde_json::from_str(include_str!("opensearch.json")).unwrap();
    let definitions = Definitions::default();
    for (spec, text, expected) in cases {
        let analyzer = match &spec {
            Value::String(name) => definitions.analyzer(name),
            custom => definitions.custom(custom),
        };
        let analyzer = analyzer.unwrap();
        assert_eq!(tokens(&analyzer, &text), expected, "{spec} of {text:?}");
        let copy = Analyzer::from_definition(&analyzer.definition()).unwrap();
        assert_eq!(copy, analyzer);
        assert_eq!(tokens(&copy, &text), expected, "copy of {spec}");
    }
}

#[mz_ore::test]
fn definitions_stand_alone() {
    let definitions = Definitions::parse(&json!({
        "analyzer": {
            "names": {"tokenizer": "words", "char_filter": ["and"], "filter": ["lowercase", "same"]},
            "other": {"type": "standard", "stopwords": ["x"]},
            "stop.type": "stop",
        },
        "normalizer": {"folded": {"filter": ["lowercase", "asciifolding"]}},
        "tokenizer": {"words": {"type": "pattern", "pattern": "[ ,]+"}},
        "char_filter": {"and": {"type": "mapping", "mappings": ["& => and"]}},
        "filter": {
            "same": {"type": "synonym_graph", "synonyms": ["new york, ny"]},
            "unused": {"type": "length", "min": 2},
        },
    }))
    .unwrap();
    let names = definitions.analyzer("names").unwrap();
    assert_eq!(names.name(), "names");
    let definition = names.definition();
    assert!(!definition.contains("unused") && !definition.contains("other"));
    let copy = Analyzer::from_definition(&definition).unwrap();
    assert_eq!(copy.definition(), definition);
    let expected = ["new", "ny", "york", "and", "x"];
    assert_eq!(terms(&copy, "NY & X"), expected);

    assert_eq!(
        terms(&definitions.analyzer("stop").unwrap(), "The Fox"),
        ["fox"]
    );
    let folded = definitions.normalizer("folded").unwrap();
    assert_eq!(terms(&folded, "Été à"), ["ete a"]);
    assert_eq!(terms(&folded, ""), [""]);
    assert_eq!(Analyzer::from_definition(&folded.definition()), Ok(folded));

    assert_eq!(Analyzer::default().definition(), "standard");
    assert_eq!(
        "english".parse::<Analyzer>().unwrap().definition(),
        "english"
    );
}

#[mz_ore::test]
fn unknown_and_unsupported_parts_are_refused() {
    let refused = |custom: Value, expected: &str| {
        let error = Definitions::default().custom(&custom).unwrap_err();
        assert!(error.contains(expected), "{custom}: {error}");
    };
    for (filter, expected) in [
        (json!("nope"), "failed to find"),
        (json!("min_hash"), "[min_hash] is not supported"),
        (json!({"type": "nope"}), "nope"),
        (json!({"type": "stop", "stopword": "a"}), "unknown setting"),
        (
            json!({"type": "stop", "stopwords_path": "a.txt"}),
            "stopwords_path",
        ),
        (
            json!({"type": "stemmer", "language": "klingon"}),
            "Invalid stemmer class specified",
        ),
        (
            json!({"type": "ngram", "min_gram": 1, "max_gram": 9}),
            "max_ngram_diff",
        ),
        (
            json!({"type": "edge_ngram", "max_gram": 1_000_000}),
            "max_gram",
        ),
        (
            json!({"type": "synonym", "synonyms": ["a => b => c"]}),
            "Failed to build synonyms",
        ),
        (
            json!({"type": "pattern_replace", "pattern": "("}),
            "Unclosed group",
        ),
        (
            json!({"type": "pattern_replace", "pattern": "(a)\\1"}),
            "not supported",
        ),
        (
            json!({"type": "pattern_replace", "pattern": "(?=a)"}),
            "lookaround",
        ),
        (
            json!({"type": "pattern_replace", "pattern": "((a{999}){999}){999}"}),
            "",
        ),
    ] {
        refused(
            json!({"tokenizer": "standard", "filter": [filter]}),
            expected,
        );
    }
    refused(
        json!({"tokenizer": "thai"}),
        "tokenizer [thai] is not supported",
    );
    refused(
        json!({"tokenizer": "keyword", "char_filter": ["nope"]}),
        "nope",
    );

    let definitions = Definitions::default();
    for name in ["nope", "default", "default_search"] {
        let error = definitions.analyzer(name).unwrap_err();
        assert!(error.starts_with("failed to find"), "{error}");
    }
    for invalid in [
        json!({"analyzer": {"a": {"tokenizer": "nope"}}}),
        json!({"filter": {"f": {"type": "nope"}}}),
        json!({"normalizer": {"n": {"filter": ["porter_stem"]}}}),
        json!({"filter": {"m": {"type": "multiplexer", "filters": ["m"]}}}),
    ] {
        assert!(Definitions::parse(&invalid).is_err(), "{invalid}");
    }
}
