// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The program that maintains the indexes.
//!
//! For each index it keeps these outputs for queries, whose names all start with the index's number:
//!
//! * `docs`: `(document, (_id, _source))`. The document is a hash of its `_id`.
//! * `nested` and the number of a scope: `(nested document, (document, document around it,
//!   position))`. Such a document is one everywhere else too, but only in fields of its scope.
//! * `inside` and the number of a scope: `(document around it, nested document)`.
//! * `children`: `(document, child)` for each document that names another as its parent.
//! * `column` and the number of a field: `(document, values)`, with a row for every document.
//! * `frequency`: `((field, term), documents)`.
//! * `vocabulary`: `((field, first), term)` with the first [`FIRST`] bytes of each term.
//! * `starts`: `((field, start), first)` with all that such a `first` starts with, which are nothing
//!   and itself too. So a pattern finds its terms in the same way however much of their start it
//!   fixes.
//! * `stats`: `(field, (documents, tokens))` for the documents with any tokens. Fields without words
//!   have as many tokens as documents, since their scores do not depend on lengths.
//! * `blocks`: `((field, term), (block, [(document, length, occurrences)], [positions]))`. Queries
//!   work on whole blocks, which is much faster than on single documents. The block of a document
//!   does not depend on the term, so blocks can be scored apart from each other. Positions are a
//!   list of their own, as joins only copy what a query reads. They are empty for fields that are
//!   not [simple](crate::mapping::Text::is_simple).
//! * `conflicts`: `(document, _id)` for each `_id` that is not unique, or that has the hash of
//!   another. Queries fail as long as there is any, since documents would be mixed up.

use std::collections::BTreeSet;
use std::fmt::Write;

use mz_ddir_client::Manifest;

use crate::mapping::{FieldType, Index, Keyword, KeywordKind};
use crate::value;

/// The rows of [`docs`](self).
pub const DOCS: &str = "(int, (List(int), List(int)))";
pub const FREQUENCY: &str = "((int, List(int)), int)";
pub const VOCABULARY: &str = "((int, List(int)), List(int))";
pub const STARTS: &str = "((int, List(int)), List(int))";
pub const STATS: &str = "(int, (int, int))";
pub const BLOCKS: &str = "((int, List(int)), (int, List((int, int, int)), List(List(int))))";
pub const CONFLICTS: &str = "(int, List(int))";
pub const NESTED: &str = "(int, (int, int, int))";
/// The rows of `inside` and `children`.
pub const PAIRS: &str = "(int, int)";

/// How many bytes of a term are the key of the vocabulary. More would make patterns that start with a
/// wildcard go through more keys.
pub const FIRST: usize = 3;

/// The name of an output of the index with this number.
pub fn output(index: usize, name: &str) -> String {
    format!("i{index}_{name}")
}

/// What to install in the runtime.
pub fn manifest(indexes: &[Index]) -> Manifest {
    let mut manifest = Manifest::default();
    for (i, index) in indexes.iter().enumerate() {
        add(&mut manifest, i, index);
    }
    manifest
}

fn add(manifest: &mut Manifest, number: usize, index: &Index) {
    let mut queries = BTreeSet::new();
    let program = &mut manifest.program;
    let mut line = |line: String| writeln!(program, "{line}").expect("infallible");
    let mut publish = |name: &str| {
        let name = output(number, name);
        queries.insert(name.clone());
        format!("output {name}")
    };
    let rows = output(number, "rows");
    let terms = output(number, "terms");

    let tuple = |fields: Vec<String>| format!("({})", fields.join(", "));
    let names = |prefix: &str, n: usize| (0..n).map(|i| format!("{prefix}{i}")).collect();
    let id_shape = tuple(vec!["List(List(int))".into(); index.id.len()]);
    // One for each path of a field, as in `Index::columns`.
    let mut columns = vec![];
    for (i, field) in index.fields.iter().enumerate() {
        let paths = field.paths.iter().filter(|_| !field.is_constant());
        columns.extend(paths.map(|_| i));
    }
    let shapes = columns.iter().map(|i| {
        let field = &index.fields[*i];
        match field.scope {
            0 => field.shape().to_string(),
            _ => format!("List({})", field.shape()),
        }
    });
    let parents = index.nested.iter().map(|_| "List(int)".to_string());
    let shapes = ["List(int)".to_string()]
        .into_iter()
        .chain(parents)
        .chain(shapes);
    let shapes = tuple(shapes.collect());
    let input = output(number, "input");
    line(format!(
        "input {} as {input} : ({id_shape}, {shapes});",
        index.input
    ));

    let ids: Vec<String> = names("k", index.id.len());
    let id = ids.iter().map(|k| format!("{k} flatten"));
    let id = id.reduce(|a, b| format!("(({a}, \":\") append, {b}) append"));
    let id = id.expect("an _id has a column");
    let nests: Vec<String> = names("n", index.nested.len());
    let values: Vec<String> = names("v", columns.len());
    let values = [vec!["src".to_string()], nests, values].concat();
    let ids = tuple(ids);
    let bound = tuple(values.clone());
    let kept = tuple([vec!["id".to_string()], values].concat());
    line(format!(
        "let {rows} = {input} | map(({ids}, {bound}) -> let id = {id} in (id hash, {kept}));"
    ));
    line(format!(
        "{} = {rows} | map((d, {kept}) -> (d, (id, src)));",
        publish("docs")
    ));
    line(format!(
        "{} = {rows} | map((d, {kept}) -> (d, id)) | reduce(limit 2, (_, vals) -> \
         (((vals len, 1) gt, (vals head .1, 1) gt) or, (vals head .0, 1)) enlist filter);",
        publish("conflicts")
    ));

    // The document that is at a position in the list of a scope.
    let nested_id = |scope: usize, i: &str| match scope {
        0 => "d".to_string(),
        _ => format!("(d, {scope}, {i}) hash"),
    };
    for (i, nested) in index.nested.iter().enumerate() {
        let scope = i + 1;
        let all = publish(&format!("nested{scope}"));
        let around = nested_id(nested.parent, "p");
        line(format!(
            "{all} = {rows} | flatmap((d, {kept}) -> (d, ((0, n{i} len) range, n{i}) zip) cap_list \
             map ((d, (i, p)) -> ({}, (d, {around}, i))));",
            nested_id(scope, "i")
        ));
        line(format!(
            "{} = {} | map((n, (_, around, _)) -> (around, n));",
            publish(&format!("inside{scope}")),
            output(number, &format!("nested{scope}"))
        ));
    }

    let mut postings = vec![];
    let mut counted = vec![];
    for (i, field) in index.fields.iter().enumerate() {
        // Defines `(document, values)`.
        let own = output(number, &format!("values{i}"));
        let mut inputs = (0..columns.len()).filter(|j| columns[*j] == i);
        let text = matches!(field.typ, FieldType::Text(_));
        line(match (&field.typ, field.scope) {
            (
                FieldType::Keyword(Keyword {
                    kind: KeywordKind::Constant(value),
                    ..
                }),
                _,
            ) => format!(
                "let {own} = {rows} | map((d, {kept}) -> (d, {} enlist));",
                value::list(value::bytes(value))
            ),
            (_, 0) => {
                let values = inputs.map(|j| format!("v{j}"));
                // Separated like the values of one field.
                let values = values.reduce(|a, b| match text {
                    true => format!("(({a}, [0] enlist) append, {b}) append"),
                    false => format!("({a}, {b}) append"),
                });
                let values = values.unwrap_or_else(|| format!("[] : {}", field.shape()));
                format!("let {own} = {rows} | map((d, {kept}) -> (d, {values}));")
            }
            (_, scope) => {
                let j = inputs.next().expect("no copies in nested fields");
                format!(
                    "let {own} = {rows} | flatmap((d, {kept}) -> \
                     (d, ((0, v{j} len) range, v{j}) zip) cap_list \
                     map ((d, (i, v)) -> ({}, v)));",
                    nested_id(scope, "i")
                )
            }
        });
        if field.has_column() {
            let name = publish(&format!("column{i}"));
            line(format!("{name} = {own};"));
        }
        if let FieldType::Keyword(Keyword {
            kind: KeywordKind::JoinParent,
            ..
        }) = field.typ
        {
            line(format!(
                "{} = {own} | flatmap((d, vs) -> (d, vs) cap_list map ((d, v) -> (v hash, d)));",
                publish("children")
            ));
        }
        if !field.has_postings() {
            continue;
        }
        let of = output(number, &format!("terms{i}"));
        if let FieldType::Text(options) = &field.typ {
            let clean = output(number, &format!("words{i}"));
            // Tokens can have zeros for the reasons in `mz_ddir_client::Values::Tokens`.
            let (words, length) = match options.overlaps {
                // Each has its position too.
                false if options.is_simple() => (
                    "((0, vs len) range, vs) zip \
                     map ((i, w) -> (((0, w) get, 0) ne, (w, i))) filter",
                    "ws len".to_string(),
                ),
                false => (
                    "vs map (w -> (((0, w) get, 0) ne, w)) filter",
                    "ws len".to_string(),
                ),
                true => (
                    "vs map (w -> let w = (((0, w) get, 0) ne, w, \
                     ((1, (w len, 1) max) range, w) gather) select in (w len, w)) filter",
                    "n".to_string(),
                ),
            };
            line(format!(
                "let {clean} = {own} | map((d, vs) -> \
                 (d, (vs map (w -> ((0, w) get, 0) ne) fold_add, {words})));"
            ));
            let length = quantized(&length);
            let (pair, at) = match options.is_simple() {
                true => ("w", "same"),
                false => ("(w, ())", "[] : List(int)"),
            };
            line(format!(
                "let {of} = {clean} | flatmap((d, (n, ws)) -> \
                 ((d, {length}), ws map (w -> {pair}) group) cap_list \
                 map (((d, n), (w, same)) -> (({i}, w), (d, n, same len, {at}))));"
            ));
            counted.push(format!(
                "({clean} | filter((_, (_, ws)) -> ws len) | map((_, (_, ws)) -> ({i}, (1, ws len))))"
            ));
        } else {
            let values = match field.typ {
                FieldType::Boolean => "vs map (v -> v enlist)",
                _ => "vs",
            };
            let entries = match &field.typ {
                // Only these have a length that counts.
                FieldType::Keyword(Keyword {
                    kind: KeywordKind::Completion,
                    ..
                }) => format!(
                    "((d, vs len), vs dedup) cap_list \
                     map (((d, n), w) -> (({i}, w), (d, n, 1, [] : List(int))))"
                ),
                _ => format!(
                    "(d, {values} dedup) cap_list \
                     map ((d, w) -> (({i}, w), (d, 1, 1, [] : List(int))))"
                ),
            };
            line(format!("let {of} = {own} | flatmap((d, vs) -> {entries});"));
            if field.typ != FieldType::FlatObject {
                counted.push(format!(
                    "({own} | filter((_, vs) -> vs len) | map((_, vs) -> ({i}, (1, {values} dedup len))))"
                ));
            }
        }
        postings.push(of);
    }
    if !postings.is_empty() {
        line(format!("let {terms} = {};", postings.join(" + ")));
        line(format!(
            "{} = {terms} | map((term, _) -> term) | count;",
            publish("frequency")
        ));
        let vocabulary = output(number, "vocabulary");
        line(format!(
            "{} = {} | map(((f, t), _) -> ((f, ((0, (t len, {FIRST}) min) range, t) gather), t));",
            publish("vocabulary"),
            output(number, "frequency")
        ));
        line(format!(
            "{} = {vocabulary} | map((key, _) -> key) | distinct \
             | flatmap((f, t) -> ((f, t), (0, (t len, 1) add) range) cap_list \
             map (((f, t), n) -> ((f, ((0, n) range, t) gather), t)));",
            publish("starts")
        ));
        line(format!(
            "{} = {terms} | map((term, entry) -> ((term, entry.0 {}), entry)) \
             | reduce((_, vals) -> ((vals map (((d, n, times, _), _) -> (d, n, times)), \
             vals map (((_, _, _, at), _) -> at)), 1) enlist) \
             | map(((term, block), (entries, spots)) -> (term, (block, entries, spots)));",
            publish("blocks"),
            index.block()
        ));
    }
    if !counted.is_empty() {
        line(format!(
            "{} = ({}) | scale | count;",
            publish("stats"),
            counted.join(" + ")
        ));
    }
    manifest.queries.extend(queries);
    manifest.inputs.insert(index.input.clone(), index.columns());
}

/// The length of a text with the precision that Lucene keeps, so that scores are the same. It is
/// exact below 40 and has four significant bits of what exceeds 24 from there on.
pub fn quantized(length: &str) -> String {
    let steps = (1..=20).rev().map(|shift| {
        let unit = 1u32 << shift;
        let from = 24 + 8 * unit;
        format!("((n, {from}) ge, ((((n, 24) sub, {unit}) div, {unit}) mul, 24) add, ")
    });
    let steps: Vec<_> = steps.collect();
    let close = ") select".repeat(steps.len());
    format!("let n = {length} in {}n{close}", steps.concat())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::mapping::tests::{config, desc};

    #[mz_ore::test]
    fn only_what_a_field_needs_is_kept() {
        let desc = desc(&[("a", "text"), ("b", "bigint"), ("c", "text")], &[]);
        let config = config(json!({"id": ["a", "b"], "mappings": {"properties": {
            "a": {"type": "keyword"}, "c": {"type": "text", "index_options": "freqs"},
        }}}));
        let index = Index::new("t", &desc, &config).unwrap();
        let manifest = manifest(&[index]);
        let queries: Vec<_> = manifest.queries.iter().map(|q| q.as_str()).collect();
        assert_eq!(
            queries,
            [
                "i0_blocks",
                "i0_column0",
                "i0_column1",
                "i0_conflicts",
                "i0_docs",
                "i0_frequency",
                "i0_starts",
                "i0_stats",
                "i0_vocabulary"
            ]
        );
    }
}
