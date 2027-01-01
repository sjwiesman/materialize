// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Turns queries into programs.
//!
//! Every leaf of a query gets a slot. What the leaf finds are hits: `(document, (slot, word, tag,
//! score))`, where the tag tells apart terms that one pattern of a word found. All hits of a
//! document come together in a reduction, which works out whether the whole query matches and with
//! which score. It takes a block of documents at a time, since that is much faster.

use std::collections::BTreeMap;
use std::fmt::Write;

use mz_ddir_client::Bytes;
use mz_search_functions::evaluate::{Evaluation, Exact, Node, is_too_deep};
use mz_search_functions::pattern::literal_prefix;
use mz_search_functions::phrase::Phrase;
use mz_search_functions::positions::{self, Candidate, Positional};

use crate::error::{Error, Result};
use crate::functions::{Combine, Computed, Function, Modifier, Number, Several, With};
use crate::mapping::{Field, FieldType, GROUP_BITS, Index, KeywordKind, Scoring, Space};
use crate::program::{
    self, BLOCKS, DOCS, FIRST, FREQUENCY, NESTED, PAIRS, STARTS, STATS, VOCABULARY, quantized,
};
use crate::query::{Leaf, Limit, Pattern, Query, Relation, ScoreMode, Test, Word, any};
use crate::value::{self, Shape, Value};

/// The states of a pattern are bits of an integer.
const MAX_STATES: usize = 60;

/// Keeps the first `most` of `vals`. Unlike `reduce(limit ...)`, this can have another limit for each
/// of several queries that run as one.
const FIRST_ONES: &str = "((0, (vals len, most) min) range, vals) gather map ((v, _) -> (v, 1))";

/// How many tokens one can read in the time that a position takes.
const OCCURRENCE_COST: &str = "5.0";

fn number(x: impl TryInto<i64, Error: std::fmt::Debug>) -> Value {
    Value::Int(x.try_into().expect("a small number"))
}

/// The key of a term of a field.
pub fn posting(field: usize, term: &str) -> Value {
    Value::Tuple(vec![number(field), term.into()])
}

/// What to do with a term of a word.
fn probe(
    slot: usize,
    word: usize,
    boost: f64,
    kind: impl TryInto<i64, Error: std::fmt::Debug>,
) -> Value {
    Value::Tuple(vec![
        number(slot),
        number(word),
        Value::Float(boost),
        number(kind),
    ])
}

/// The output that has a row if a script failed.
pub const FAILED: &str = "failed";

/// A program under construction that reads one index.
#[derive(Debug)]
pub struct Builder<'a> {
    pub index: &'a Index,
    pub number: usize,
    text: String,
    names: usize,
    inputs: BTreeMap<String, String>,
    params: BTreeMap<String, Vec<(Bytes, Bytes)>>,
    shapes: BTreeMap<String, Shape>,
    /// Which documents to evaluate queries on, as in [`crate::mapping::Field::scope`].
    pub scope: usize,
    /// Collections that only have rows if a script failed.
    failures: Vec<String>,
}

struct Part {
    node: Node,
    /// Whether it matches documents that no leaf does.
    without_hits: bool,
    /// The slots of leaves that must all match for this to match.
    needed: Vec<usize>,
}

/// A test of the values `vs` that a document has in a field.
struct Check {
    field: usize,
    condition: String,
    boost: f64,
}

impl<'a> Builder<'a> {
    pub fn new(number: usize, index: &'a Index) -> Self {
        Builder {
            index,
            number,
            text: String::new(),
            names: 0,
            inputs: BTreeMap::new(),
            params: BTreeMap::new(),
            shapes: BTreeMap::new(),
            scope: 0,
            failures: vec![],
        }
    }

    /// Goes on with another index.
    pub fn switch(&mut self, number: usize, index: &'a Index) {
        self.number = number;
        self.index = index;
    }

    /// The finished program as a query.
    pub fn finish(mut self, at: Option<u64>) -> value::Query {
        if !self.failures.is_empty() {
            let failures = self.failures.join(" + ");
            let failures = format!("({failures}) | map(_ -> ((), 0)) | distinct");
            self.output(FAILED, "((), int)", failures);
        }
        let query = mz_ddir_client::Query {
            program: self.text,
            inputs: self.inputs,
            params: self.params,
            at,
        };
        value::Query {
            query,
            shapes: self.shapes,
        }
    }

    /// Adds an output that says whether documents are mixed up.
    pub fn conflicts(&mut self) {
        let conflicts = self.read("conflicts", program::CONFLICTS);
        self.output(
            "conflicts",
            "((), List(int))",
            format!("{conflicts} | map((_, id) -> ((), id)) | min"),
        );
    }

    fn fresh(&mut self) -> usize {
        self.names += 1;
        self.names
    }

    /// Names a collection.
    pub fn define(&mut self, expression: impl std::fmt::Display) -> String {
        let name = format!("c{}", self.fresh());
        writeln!(self.text, "let {name} = {expression};").expect("infallible");
        name
    }

    /// Fails the request if there are any such rows.
    pub fn fails(&mut self, rows: String) {
        let rows = self.define(rows);
        self.failures.push(rows);
    }

    /// Adds an output whose rows have this shape.
    pub fn output(&mut self, name: &str, shape: &str, expression: impl std::fmt::Display) {
        let shape = Shape::parse(shape).expect("written by this crate");
        self.shapes.insert(name.into(), shape);
        writeln!(self.text, "output {name} = {expression};").expect("infallible");
    }

    /// Reads an output of the program that maintains the indexes.
    pub fn read(&mut self, output: &str, shape: &str) -> String {
        let name = format!("t{}_{output}", self.number);
        if !self.inputs.contains_key(&name) {
            writeln!(self.text, "input {name} : {shape};").expect("infallible");
            let output = program::output(self.number, output);
            self.inputs.insert(name.clone(), output);
        }
        name
    }

    pub fn docs(&mut self) -> String {
        self.read("docs", DOCS)
    }

    /// Reads `(document, _)` with the documents of the current scope.
    pub fn all(&mut self) -> String {
        match self.scope {
            0 => self.docs(),
            scope => self.nested(scope),
        }
    }

    /// Reads where nested documents are.
    pub fn nested(&mut self, scope: usize) -> String {
        self.read(&format!("nested{scope}"), NESTED)
    }

    /// Defines `(document, score)` of what a query finds in a scope.
    pub fn found(&mut self, query: &Query, scope: usize) -> Result<String> {
        let own = std::mem::replace(&mut self.scope, scope);
        let evaluated = self.evaluate(query, &[], None);
        self.scope = own;
        Ok(format!(
            "{} | flatmap((_, ds) -> ds map ((d, s, _) -> (d, s)))",
            evaluated?
        ))
    }

    /// Gives each row about a document of a scope to the one of the current scope around it.
    pub fn around(&mut self, mut rows: String, mut scope: usize) -> String {
        while scope != self.scope {
            let nested = self.nested(scope);
            let to = if self.scope == 0 { "root" } else { "around" };
            rows = format!("{rows} | join({nested}, (_, (x, (root, around, _))) -> ({to}, x))");
            scope = match self.scope {
                0 => 0,
                _ => self.index.nested[scope - 1].parent,
            };
        }
        rows
    }

    /// Reads the values of each document.
    pub fn column(&mut self, field: usize) -> String {
        let shape = self.index.fields[field].shape();
        self.read(&format!("column{field}"), &format!("(int, {shape})"))
    }

    /// Adds an input with these rows.
    pub fn param(&mut self, shape: &str, rows: impl IntoIterator<Item = (Value, Value)>) -> String {
        let name = format!("p{}", self.fresh());
        writeln!(self.text, "input {name} : {shape};").expect("infallible");
        let rows = rows.into_iter();
        let rows = rows.map(|(key, val)| (key.to_bytes(), val.to_bytes()));
        self.params.insert(name.clone(), rows.collect());
        name
    }

    /// Defines `(group, [(document, score, flags)])` with the documents that match the query. Bit
    /// `i` of the flags says whether `flags[i]` matches as well.
    pub fn evaluate(
        &mut self,
        query: &Query,
        flags: &[&Query],
        min_score: Option<f64>,
    ) -> Result<String> {
        if flags.len() > MAX_STATES {
            return Err(Error::illegal("the request has too many filters"));
        }
        let mut leaves = vec![];
        let main = self.part(query, &mut leaves);
        let flags = flags.iter().map(|flag| self.part(flag, &mut leaves).node);
        let flags = flags.collect();
        let hits = self.hits(&leaves, &main)?;
        let evaluation = Evaluation {
            query: main.node,
            flags,
            min_score: min_score.map(Exact::from),
        };
        let json = serde_json::to_vec(&evaluation).expect("has no maps");
        if is_too_deep(&json) {
            return Err(Error::illegal("the query is nested too deeply"));
        }
        let evaluation = code(&evaluation);
        Ok(self.define(format!(
            "{hits} | reduce((_, vals) -> let ds = ({evaluation}, vals) call search_evaluate in \
             (ds len, (ds, 1)) enlist filter)"
        )))
    }

    /// Defines `(document, (score, flags))` from what [`Builder::evaluate`] does.
    pub fn each(&mut self, evaluated: &str) -> String {
        self.define(format!(
            "{evaluated} | flatmap((_, ds) -> ds map ((d, s, f) -> (d, (s, f))))"
        ))
    }

    /// Defines `(field, (term, similarity, extra))` with the terms of each field that match its
    /// pattern.
    pub fn terms<'p>(
        &mut self,
        patterns: impl IntoIterator<Item = (usize, &'p Pattern, Value)>,
        extra: &str,
    ) -> String {
        let rows = patterns.into_iter().map(|(field, pattern, extra)| {
            let start = literal_prefix(pattern);
            let start = &start.as_bytes()[..start.len().min(FIRST)];
            let json = serde_json::to_string(pattern).expect("has no maps");
            (
                Value::Tuple(vec![number(field), start.into()]),
                Value::Tuple(vec![json.as_str().into(), extra]),
            )
        });
        let shape = format!("((int, List(int)), (List(int), {extra}))");
        let probes = self.param(&shape, rows);
        let starts = self.read("starts", STARTS);
        let vocabulary = self.read("vocabulary", VOCABULARY);
        self.define(format!(
            "{probes} | join({starts}, ((f, _), (probe, first)) -> ((f, first), probe)) \
             | join({vocabulary}, ((f, _), ((pattern, extra), t)) -> \
             (f, (t, (pattern, t) call search_term, extra))) \
             | filter((_, (_, similarity, _)) -> (similarity, 0.0) gt)"
        ))
    }

    /// Defines `(field, (term, documents))` with the first terms that start with this.
    fn first_terms(&mut self, field: usize, start: &str, expansions: usize) -> String {
        let pattern = Pattern::Prefix {
            text: start.into(),
            fold: false,
        };
        let found = self.terms([(field, &pattern, number(expansions))], "int");
        let frequency = self.read("frequency", FREQUENCY);
        self.define(format!(
            "{found} | map((f, (t, _, most)) -> ((f, t), most)) \
             | join({frequency}, ((f, t), (most, n)) -> ((f, most), (t, n))) \
             | reduce(((_, most), vals) -> {FIRST_ONES}) \
             | map(((f, _), v) -> (f, v))"
        ))
    }

    fn part<'q>(&self, query: &'q Query, leaves: &mut Vec<&'q Leaf>) -> Part {
        let mut all = |queries: &'q [Query]| {
            let parts = queries.iter().map(|query| self.part(query, leaves));
            parts.collect::<Vec<_>>()
        };
        let nodes = |parts: Vec<Part>| parts.into_iter().map(|part| part.node).collect();
        let (node, without_hits, needed) = match query {
            Query::All(boost) => (Node::All((*boost).into()), true, vec![]),
            // This finds nothing, and no leaf could check the documents that it finds.
            Query::Leaf(Leaf::Words { words, .. }) if words.is_empty() => {
                (Node::None, false, vec![])
            }
            Query::None => (Node::None, false, vec![]),
            Query::Leaf(leaf) => {
                let slot = leaves.len();
                leaves.push(leaf);
                let minimum = match leaf {
                    Leaf::Words { minimum, .. } => *minimum,
                    _ => 1,
                };
                let node = Node::Leaf {
                    slot: i64::try_from(slot).expect("few leaves"),
                    minimum,
                };
                (node, false, vec![slot])
            }
            Query::Bool {
                must,
                filter,
                should,
                must_not,
                minimum,
                boost,
            } => {
                let [must, filter] = [all(must), all(filter)];
                let [should, must_not] = [all(should), all(must_not)];
                let empty = should.iter().filter(|p| p.without_hits).count() >= *minimum
                    && must.iter().chain(&filter).all(|p| p.without_hits)
                    && !must_not.iter().any(|p| p.without_hits);
                let only = match (&should[..], *minimum) {
                    ([only], 1..) => Some(only),
                    _ => None,
                };
                let needed = must.iter().chain(&filter).chain(only);
                let needed = needed.flat_map(|p| p.needed.clone()).collect();
                let node = Node::Bool {
                    must: nodes(must),
                    filter: nodes(filter),
                    should: nodes(should),
                    must_not: nodes(must_not),
                    minimum: *minimum,
                    boost: (*boost).into(),
                };
                (node, empty, needed)
            }
            Query::DisMax {
                queries,
                tie,
                boost,
            } => {
                let parts = all(queries);
                let empty = parts.iter().any(|p| p.without_hits);
                let needed = match &parts[..] {
                    [only] => only.needed.clone(),
                    _ => vec![],
                };
                let node = Node::DisMax {
                    queries: nodes(parts),
                    tie: (*tie).into(),
                    boost: (*boost).into(),
                };
                (node, empty, needed)
            }
            Query::Constant(query, boost) => {
                let part = self.part(query, leaves);
                let node = Node::Constant(Box::new(part.node), (*boost).into());
                (node, part.without_hits, part.needed)
            }
            Query::Boosting {
                positive,
                negative,
                factor,
                boost,
            } => {
                let positive = self.part(positive, leaves);
                let negative = self.part(negative, leaves);
                let node = Node::Boosting {
                    positive: Box::new(positive.node),
                    negative: Box::new(negative.node),
                    factor: (*factor).into(),
                    boost: (*boost).into(),
                };
                (node, positive.without_hits, positive.needed)
            }
        };
        Part {
            node,
            without_hits,
            needed,
        }
    }

    /// Defines `(group, ((slot, word, tag, weight, (base, slope)), [(document, length, times)]))`
    /// with everything that the leaves find. See [`Hits`](mz_search_functions::evaluate::Hits).
    fn hits(&mut self, leaves: &[&Leaf], main: &Part) -> Result<String> {
        // Only what this leaf finds can match, so there is no need to look at anything else. It
        // does not go through all documents, and preferably is one that nothing else can check.
        let finds = |slot: &&usize| !matches!(leaves[**slot], Leaf::Column { .. });
        let hard = |slot: &&usize| finds(slot) && self.check(leaves[**slot]).is_none();
        let needed = &main.needed;
        let driver = needed.iter().find(hard).or(needed.iter().find(finds));
        let driver = driver.copied();
        // What a check of the documents' values can do instead of postings, which can be many more
        // than what the driver finds.
        let checks: BTreeMap<_, _> = leaves
            .iter()
            .enumerate()
            .filter(|(slot, leaf)| match leaf {
                Leaf::Column { .. } => true,
                _ => driver.is_some_and(|driver| driver != *slot),
            })
            .filter_map(|(slot, leaf)| Some((slot, self.check(leaf)?)))
            .collect();
        let mut found = self.words(leaves, &checks)?;
        for (slot, leaf) in leaves.iter().enumerate() {
            match leaf {
                Leaf::Phrase {
                    field,
                    terms,
                    prefix: Some(expansions),
                    boost,
                } if terms.len() == 1 => {
                    let first = self.first_terms(*field, &terms[0], *expansions);
                    let expanded = self.define(format!(
                        "{first} | map((f, (t, n)) -> (f, (t, {slot}, 0, {}, n)))",
                        value::float(*boost)
                    ));
                    found.extend(self.postings(&[expanded], vec![]));
                }
                Leaf::Phrase {
                    field,
                    terms,
                    prefix,
                    boost,
                } => found.push(self.phrase(slot, *field, terms, *prefix, *boost)?),
                Leaf::Combined {
                    fields,
                    terms,
                    boost,
                } => found.push(self.combined(slot, fields, terms, *boost)),
                Leaf::Positions {
                    field,
                    query,
                    boost,
                } => found.push(self.positions(slot, *field, query, *boost)?),
                Leaf::Nested {
                    scope,
                    query,
                    mode,
                    boost,
                } => {
                    let rows = self.found(query, *scope)?;
                    let rows = self.around(rows, *scope);
                    let boost = match mode {
                        ScoreMode::None => 0.0,
                        _ => *boost,
                    };
                    found.push(self.together(slot, &rows, *mode, (1, usize::MAX), boost));
                }
                Leaf::Parents {
                    query,
                    mode,
                    children,
                    boost,
                } => {
                    let rows = self.found(query, 0)?;
                    let column = self.parents();
                    let rows = format!(
                        "{rows} | join({column}, (d, (s, vs)) -> (s, vs)) \
                         | flatmap((s, vs) -> (s, vs) cap_list map ((s, v) -> (v hash, s)))"
                    );
                    found.push(self.together(slot, &rows, *mode, *children, *boost));
                }
                Leaf::Children {
                    query,
                    scored,
                    boost,
                } => {
                    let rows = self.found(query, 0)?;
                    let children = self.read("children", PAIRS);
                    let score = format!("(s, {}) mul", value::float(*boost));
                    let score = if *scored { score } else { value::float(*boost) };
                    found.push(self.define(format!(
                        "{rows} | join({children}, (_, (s, d)) -> {})",
                        hit(&self.index.group(), slot, &score)
                    )));
                }
                Leaf::Computed(computed) => found.push(self.computed(slot, computed)?),
                Leaf::Ids(ids, boost) => {
                    let ids = ids
                        .iter()
                        .map(|id| (Value::from(id.as_str()), Value::unit()));
                    let ids = self.param("(List(int), ())", ids);
                    let docs = self.docs();
                    let score = value::float(*boost);
                    found.push(self.define(format!(
                        "{ids} | map((id, _) -> (id hash, ())) | join({docs}, (d, _) -> {})",
                        hit(&self.index.group(), slot, &score)
                    )));
                }
                Leaf::Knn {
                    field,
                    vector,
                    limit,
                    filter,
                    boost,
                } => {
                    found.push(self.nearest(
                        slot,
                        *field,
                        vector,
                        *limit,
                        filter.as_deref(),
                        *boost,
                    )?);
                }
                Leaf::Words { .. } | Leaf::Column { .. } => (),
            }
        }
        let mut among = driver.map(|driver| {
            let hits = found.join(" + ");
            self.define(format!(
                "({hits}) | filter((_, ((k, _, _, _, _), _)) -> (k, {driver}) eq) \
                 | flatmap((_, (_, entries)) -> entries map ((d, _, _) -> (d, ())))"
            ))
        });
        // Each check that must succeed leaves less for the ones after it.
        let (first, rest): (Vec<_>, Vec<_>) = checks
            .iter()
            .partition(|(slot, _)| main.needed.contains(slot));
        for (slot, check) in first.into_iter().chain(rest) {
            let column = self.column(check.field);
            let values = match &among {
                Some(among) => format!("{among} | join({column}, (d, (_, vs)) -> (d, vs))"),
                None => column,
            };
            let passed = self.define(format!(
                "{values} | filter((_, vs) -> {}) | map((d, _) -> (d, ()))",
                check.condition
            ));
            let hit = hit(&self.index.group(), *slot, &value::float(check.boost));
            found.push(self.define(format!("{passed} | map((d, _) -> {hit})")));
            if among.is_some() && main.needed.contains(slot) {
                among = Some(passed);
            }
        }
        if main.without_hits || found.is_empty() {
            let docs = self.all();
            let hit = hit(&self.index.group(), leaves.len(), "0.0");
            found.push(self.define(format!("{docs} | map((d, _) -> {hit})")));
        }
        Ok(format!("({})", found.join(" + ")))
    }

    /// The check that finds the same documents as this leaf, if one does.
    fn check(&self, leaf: &Leaf) -> Option<Check> {
        match leaf {
            Leaf::Column { field, test, boost } => Some(Check {
                field: *field,
                condition: condition(test),
                boost: *boost,
            }),
            Leaf::Words {
                field,
                words,
                minimum: 0..=1,
                scored: false,
            } => {
                let FieldType::Keyword(_) = self.index.fields[*field].typ else {
                    return None;
                };
                let [Word { pattern, boost, .. }] = &words[..] else {
                    return None;
                };
                let Pattern::Exact { text: term } = pattern else {
                    return None;
                };
                let term = value::list(value::bytes(term));
                Some(Check {
                    field: *field,
                    condition: format!(
                        "({term}, vs) cap_list map ((term, v) -> (v, term) eq) fold_any"
                    ),
                    boost: *boost,
                })
            }
            _ => None,
        }
    }

    /// Defines the hits of all words but those of leaves with checks.
    fn words(&mut self, leaves: &[&Leaf], checks: &BTreeMap<usize, Check>) -> Result<Vec<String>> {
        let mut probes = vec![];
        let mut scored = vec![];
        let mut constant = vec![];
        let mut blended = vec![];
        let mut exact = (false, false);
        let (mut fuzzy, mut patterns) = (vec![], vec![]);
        for (slot, leaf) in leaves.iter().enumerate() {
            let Leaf::Words {
                field,
                words,
                scored: leaf_scored,
                ..
            } = leaf
            else {
                continue;
            };
            if checks.contains_key(&slot) {
                continue;
            }
            let boolean = match &self.index.fields[*field].typ {
                FieldType::Text(text) => text.scoring == Scoring::Boolean,
                _ => false,
            };
            let leaf_scored = &(*leaf_scored && !boolean);
            for word in words {
                let number = word.number;
                match &word.pattern {
                    Pattern::Exact { text: term }
                        if let (Some(blend), true) = (word.blend, *leaf_scored) =>
                    {
                        blended.push((
                            posting(*field, term),
                            probe(slot, number, word.boost, blend),
                        ));
                    }
                    Pattern::Exact { text: term } => {
                        let kind = i32::from(*leaf_scored);
                        *(if *leaf_scored {
                            &mut exact.0
                        } else {
                            &mut exact.1
                        }) = true;
                        probes.push((posting(*field, term), probe(slot, number, word.boost, kind)));
                    }
                    pattern @ Pattern::Fuzzy { .. } if *leaf_scored => {
                        // The first tells patterns apart that are for the same word.
                        let extra = Value::Tuple(vec![
                            self::number(fuzzy.len()),
                            self::number(slot),
                            self::number(number),
                            Value::Float(word.boost),
                            self::number(word.expansions),
                        ]);
                        fuzzy.push((*field, pattern, extra));
                    }
                    pattern => {
                        let extra = Value::Tuple(vec![
                            self::number(slot),
                            self::number(number),
                            Value::Float(word.boost),
                        ]);
                        patterns.push((*field, pattern, extra));
                    }
                }
            }
        }
        if !fuzzy.is_empty() {
            let found = self.terms(fuzzy, "(int, int, int, float, int)");
            let frequency = self.read("frequency", FREQUENCY);
            // All terms count as if they were as frequent as the most frequent one.
            scored.push(self.define(format!(
                "{found} | map((f, (t, s, word)) -> ((f, t), (s, word))) \
                 | join({frequency}, ((f, t), ((s, word), n)) -> ((f, word), (s neg, t, n))) \
                 | reduce(((_, (_, _, _, _, most)), vals) -> let terms = {FIRST_ONES} in \
                 let most = terms map (((_, _, n), _) -> n) fold_max in \
                 (most, terms) cap_list map ((most, ((s, t, _), _)) -> ((s, t, most), 1))) \
                 | map(((f, (_, k, w, b, _)), (s, t, n)) -> (f, (t, k, w, (s neg, b) mul, n)))"
            )));
        }
        if !patterns.is_empty() {
            let found = self.terms(patterns, "(int, int, float)");
            constant.push(self.define(format!(
                "{found} | map((f, (t, _, (k, w, b))) -> ((f, t), (k, w, 0, b, (0.0, 0.0))))"
            )));
        }
        if !blended.is_empty() {
            let frequency = self.read("frequency", FREQUENCY);
            let stats = self.read("stats", STATS);
            let probes = self.param("((int, List(int)), (int, int, float, int))", blended);
            // As in Lucene, the most frequent field sets how frequent a term is, each field where
            // it is less frequent adds one, and the shortest field is the limit.
            scored.push(self.define(format!(
                "{probes} | join({frequency}, ((f, t), ((k, w, b, g), n)) -> \
                 (g, (n neg, f, (t, k, w, b)))) \
                 | join({probes} | map(((f, _), (_, _, _, g)) -> (f, g)) \
                 | join({stats}, (_, (g, (_, length))) -> (g, length)) \
                 | reduce((_, vals) -> (vals head .0, 1) enlist), \
                 (g, (term, length)) -> (g, (length, term))) \
                 | reduce((_, vals) -> let ns = vals map (((_, (n, _, _)), _) -> n) dedup in \
                 let least = vals head .0 .0 in \
                 ((least, (ns head neg, least) min, ns), vals) cap_list \
                 map (((least, most, ns), ((_, (n, f, (t, k, w, b))), _)) -> ((f, (t, k, w, b, \
                 (least, (most, (n, ns) cap_list map ((n, other) -> (other, n) lt) fold_add) add) \
                 min)), 1))) | map((_, (f, term)) -> (f, term))"
            )));
        }
        if !probes.is_empty() {
            let probes = self.param("((int, List(int)), (int, int, float, int))", probes);
            if exact.0 {
                let frequency = self.read("frequency", FREQUENCY);
                scored.push(self.define(format!(
                    "{probes} | filter((_, (_, _, _, scored)) -> scored) \
                     | join({frequency}, ((f, t), ((k, w, b, _), n)) -> (f, (t, k, w, b, n)))"
                )));
            }
            if exact.1 {
                constant.push(self.define(format!(
                    "{probes} | filter((_, (_, _, _, scored)) -> (scored, 0) eq) \
                     | map((term, (k, w, b, _)) -> (term, (k, w, 0, b, (0.0, 0.0))))"
                )));
            }
        }
        Ok(self.postings(&scored, constant))
    }

    /// Defines the hits of terms: `scored` has `(field, (term, slot, word, boost, documents))`, and
    /// `constant` has `(term, (slot, word, tag, score, (0.0, 0.0)))`.
    fn postings(&mut self, scored: &[String], mut constant: Vec<String>) -> Vec<String> {
        if !scored.is_empty() {
            let stats = self.read("stats", STATS);
            constant.push(self.define(format!(
                "({}) | join({stats}, (f, ((t, k, w, b, n), (docs, length))) -> \
                 ((f, t), (k, w, t hash, (b, {}) mul, let mean = (length to_float, docs to_float) \
                 div in {})))",
                scored.join(" + "),
                idf(),
                self.damping()
            )));
        }
        if constant.is_empty() {
            return vec![];
        }
        let blocks = self.read("blocks", BLOCKS);
        let group = self.index.group_of_block();
        vec![self.define(format!(
            "({}) | join({blocks}, (_, (word, (block, entries, _))) -> \
             (block {group}, (word, entries)))",
            constant.join(" + ")
        ))]
    }

    /// What [`damped`] is for the field with the number `f`.
    fn damping(&self) -> String {
        let default = Scoring::default();
        let fields = self.index.fields.iter().enumerate();
        let others = fields.filter_map(|(i, field)| match &field.typ {
            FieldType::Text(text) if text.scoring != default => Some((i, text.scoring)),
            _ => None,
        });
        others.fold(damped(default), |rest, (i, scoring)| {
            format!("((f, {i}) eq, {}, {rest}) select", damped(scoring))
        })
    }

    fn phrase(
        &mut self,
        slot: usize,
        field: usize,
        terms: &[String],
        prefix: Option<usize>,
        boost: f64,
    ) -> Result<String> {
        let group = self.index.group();
        let FieldType::Text(options) = &self.index.fields[field].typ else {
            unreachable!("the parser checks this");
        };
        let frequency = self.read("frequency", FREQUENCY);
        let stats = self.read("stats", STATS);
        let blocks = self.read("blocks", BLOCKS);
        let column = self.column(field);

        // NOTE: Phrases only share work if their programs differ in nothing but literals, so all that
        // depends on the number of terms is in rows or in the code.
        let (exact, open) = terms.split_at(terms.len() - usize::from(prefix.is_some()));
        let mut times: BTreeMap<&str, i64> = BTreeMap::new();
        for term in exact {
            *times.entry(term).or_default() += 1;
        }
        let needed = number(times.len() + open.len());
        let rows = times.iter().map(|(term, times)| {
            let row = Value::Tuple(vec![Value::Int(*times), needed.clone()]);
            (posting(field, term), row)
        });
        let probes = self.param("((int, List(int)), (int, int))", rows);
        let places = exact.iter().enumerate().map(|(place, term)| {
            let term = Value::from(term.as_str());
            let row = vec![term, number(place), number(terms.len())];
            (Value::unit(), Value::Tuple(row))
        });
        let mut places = vec![self.param("((), (List(int), int, int))", places)];
        let mut weights = vec![self.define(format!(
            "{probes} | join({frequency}, ((f, t), (row, n)) -> (f, (n, t, row))) \
             | join({stats}, (f, ((n, t, (times, needed)), (docs, length))) -> \
             ((), (n, t, ({}, times to_float) mul, (length to_float, docs to_float) div, \
             [] : List(int), needed, n)))",
            idf()
        ))];
        for (term, expansions) in open.iter().zip(prefix) {
            let expanded = self.first_terms(field, term, expansions);
            places.push(format!(
                "({expanded} | map((_, (t, _)) -> ((), (t, {}, {}))))",
                exact.len(),
                terms.len()
            ));
            // The largest frequency keeps this from being the rarest term. The terms that count are
            // the first ones, so they end with the last of those.
            weights.push(self.define(format!(
                "{expanded} | join({stats}, (_, ((t, n), (docs, length))) -> \
                 ((), (t, {}, (length to_float, docs to_float) div, n))) \
                 | reduce((_, vals) -> let mean = vals head .0 .2 in \
                 (vals len, (({}, [] : List(int), \
                 vals map (((_, w, _, _), _) -> w) fold_add, mean, \
                 ((vals len, 1) sub enlist, vals map (((t, _, _, _), _) -> t)) gather head, 0, \
                 vals map (((_, _, _, n), _) -> n) fold_add), 1)) \
                 enlist filter)",
                idf(),
                i64::MAX
            )));
        }
        // There are two ways to find the phrase. One reads all tokens of the documents with the
        // rarest term, and the other one the positions of all terms. An occurrence costs more than a
        // token, as its document has to be found in each list.
        let plan = self.define(format!(
            "({}) | reduce((_, vals) -> \
             ((vals len, vals map (((_, _, _, _, _, needed, _), _) -> needed) fold_max) eq, \
             let (least, t, _, mean, _, _, _) = vals head .0 in \
             let all = vals map (((_, _, _, _, _, _, n), _) -> n) fold_add in \
             ((t, vals map (((_, _, w, _, _, _, _), _) -> w) fold_add, mean, \
             vals map (((_, _, _, _, last, _, _), _) -> last) flatten, \
             ((least to_float, mean) mul, (all to_float, {OCCURRENCE_COST}) mul) gt), 1)) \
             enlist filter)",
            weights.join(" + ")
        ));
        let phrase = code(&Phrase {
            terms: terms.to_vec(),
            open: prefix.is_some(),
        });
        let word = format!(
            "({slot}, 0, 0, (w, {}) mul, {})",
            value::float(boost),
            damped(options.scoring)
        );
        let from_tokens = self.define(format!(
            "{plan} | filter((_, (_, _, _, _, common)) -> (common, 0) eq) \
             | map((_, (t, w, mean, last, _)) -> (({field}, t), (w, mean, last))) \
             | join({blocks}, (_, (word, (_, entries, _))) -> (word, entries)) \
             | flatmap((word, entries) -> (word, entries) cap_list \
             map (((w, mean, last), (d, n, _)) -> (d, (w, mean, n, last)))) \
             | join({column}, (d, ((w, mean, n, last), ts)) -> \
             (d, (w, mean, n, ({phrase}, last, ts) call search_phrase))) \
             | filter((_, (_, _, _, times)) -> times) \
             | map((d, (w, mean, n, times)) -> (d {group}, ({word}, (d, n, times) enlist)))"
        ));
        let group = self.index.group_of_block();
        let from_positions = self.define(format!(
            "({}) | join({plan} | filter((_, (_, _, _, _, common)) -> common), \
             (_, ((t, place, places), (_, w, mean, _, _))) -> \
             (({field}, t), (place, places, w, mean))) \
             | join({blocks}, (_, (term, (block, entries, spots))) -> \
             (block {group}, (term, block, entries, spots))) \
             | reduce((_, vals) -> let (_, places, w, mean) = vals head .0 .0 in \
             let ds = (places, vals map ((((place, _, _, _), _, entries, spots), _) -> \
             (place, entries, spots))) call search_adjacent in \
             (ds len, (({word}, ds), 1)) enlist filter)",
            places.join(" + ")
        ));
        Ok(format!("({from_tokens} + {from_positions})"))
    }

    fn combined(
        &mut self,
        slot: usize,
        fields: &[(usize, f64)],
        terms: &[String],
        boost: f64,
    ) -> String {
        let frequency = self.read("frequency", FREQUENCY);
        let stats = self.read("stats", STATS);
        let blocks = self.read("blocks", BLOCKS);
        let each = fields
            .iter()
            .map(|(i, weight)| (number(*i), Value::Float(*weight)));
        let weights = self.param("(int, float)", each);
        let probes = fields.iter().flat_map(|(i, weight)| {
            let weight = Value::Float(*weight);
            terms
                .iter()
                .map(move |term| (posting(*i, term), weight.clone()))
        });
        let probes = self.param("((int, List(int)), float)", probes);
        let FieldType::Text(options) = &self.index.fields[fields[0].0].typ else {
            unreachable!("the parser checks this");
        };
        let damped = damped(options.scoring);
        let times = self.define(format!(
            "{probes} | join({blocks}, (_, (weight, (block, entries, _))) -> (block, (weight, entries))) \
             | flatmap((_, (weight, entries)) -> (weight, entries) cap_list \
             map ((weight, (d, _, times)) -> (d, (weight, times to_float) mul))) \
             | reduce((_, vals) -> (vals map ((x, n) -> (x, n to_float) mul) fold_add, 1) enlist)"
        ));
        let mut rows = format!("{times} | map((d, times) -> (d, (times, 0.0)))");
        for (i, weight) in fields {
            let column = self.column(*i);
            // As in the index, tokens at the position of another do not count.
            let length = quantized("vs map (w -> ((0, w) get, 0) ne) fold_add");
            rows = format!(
                "{rows} | join({column}, (d, ((times, length), vs)) -> \
                 (d, (times, (length, (let words = {length} in words to_float, {}) mul) add)))",
                value::float(*weight)
            );
        }
        let group = self.index.group();
        let score = format!("(s, {}) mul", value::float(boost));
        // Every group has the weight, so that all workers share the documents.
        let weight = self.define(format!(
            "({probes} | join({frequency}, (_, (_, n)) -> ((), (0, n, 0.0)))) \
             + ({weights} | join({stats}, (_, (w, (docs, length))) -> \
             ((), (docs, 0, (w, length to_float) mul)))) \
             | reduce((_, vals) -> let docs = vals map (((docs, _, _), _) -> docs) fold_max in \
             let n = vals map (((_, n, _), _) -> n) fold_max in \
             let length = vals map (((_, _, x), n) -> (x, n to_float) mul) fold_add in \
             let mean = (length, docs to_float) div in (({}, {damped}), 1) enlist) \
             | flatmap((_, w) -> (w, (0, {}) range) cap_list map ((w, i) -> (i, w)))",
            idf(),
            1 << GROUP_BITS
        ));
        self.define(format!(
            "{rows} | map((d, (times, length)) -> (d {group}, (d, times, \
             (length, 0.5) add call ffloor call fint))) \
             | join({weight}, (_, ((d, times, length), (weight, (base, slope)))) -> \
             (d, let n = {} in (weight, (times, (times, (base, (slope, n to_float) mul) add) add) \
             div) mul)) | map((d, s) -> {})",
            quantized("length"),
            hit(&group, slot, &score)
        ))
    }

    fn positions(
        &mut self,
        slot: usize,
        field: usize,
        query: &Positional,
        boost: f64,
    ) -> Result<String> {
        let possible = candidates(field, positions::candidates(&query.query));
        let possible = self.evaluate(&possible, &[], None)?;
        let column = self.column(field);
        let stats = self.read("stats", STATS);
        let mut times: BTreeMap<Pattern, usize> = BTreeMap::new();
        for term in positions::terms(&query.query) {
            *times.entry(term).or_default() += 1;
        }
        // The weight of intervals does not depend on their terms, nor does that of a field whose
        // similarity ignores how rare they are.
        let FieldType::Text(options) = &self.index.fields[field].typ else {
            unreachable!("the parser checks this");
        };
        let weights = if times.is_empty() || options.scoring == Scoring::Boolean {
            self.define(format!(
                "{stats} | filter((f, _) -> (f, {field}) eq) | map((_, (docs, length)) -> \
                 ((), (1.0, (length to_float, docs to_float) div)))"
            ))
        } else {
            let frequency = self.read("frequency", FREQUENCY);
            let patterns = times
                .iter()
                .map(|(pattern, times)| (field, pattern, number(*times)));
            let found = self.terms(patterns, "int");
            self.define(format!(
                "{found} | map((f, (t, _, times)) -> ((f, t), times)) | scale | count \
                 | join({frequency}, ((f, _), (times, n)) -> (f, (n, times))) \
                 | join({stats}, (_, ((n, times), (docs, length))) -> \
                 ((), (({}, times to_float) mul, (length to_float, docs to_float) div))) \
                 | reduce((_, vals) -> ((vals map (((w, _), n) -> (w, n to_float) mul) fold_add, \
                 vals head .0 .1), 1) enlist)",
                idf()
            ))
        };
        let group = self.index.group();
        let score = format!("(s, {}) mul", value::float(boost));
        // Every group has the weights, so that all workers share the documents.
        Ok(self.define(format!(
            "{possible} | flatmap((_, ds) -> ds map ((d, _, _) -> (d, ()))) \
             | join({column}, (d, (_, vs)) -> (d {group}, (d, vs))) \
             | join({weights} | flatmap((_, w) -> \
             (w, (0, {}) range) cap_list map ((w, i) -> (i, w))), \
             (_, ((d, vs), (w, mean))) -> \
             (d, (({}, mean, vs) call search_positions, w) mul)) \
             | filter((_, s) -> (s, 0.0) gt) | map((d, s) -> {})",
            1 << GROUP_BITS,
            code(query),
            hit(&group, slot, &score)
        )))
    }

    /// Reads what each document names as its parent.
    pub fn parents(&mut self) -> String {
        let hidden = |field: &Field| {
            let FieldType::Keyword(keyword) = &field.typ else {
                return false;
            };
            keyword.kind == KeywordKind::JoinParent
        };
        let field = self.index.fields.iter().position(hidden);
        self.column(field.expect("the parser checks this"))
    }

    /// Defines the hits of documents that have between `least` and `most` of the rows
    /// `(document, score)`.
    fn together(
        &mut self,
        slot: usize,
        rows: &str,
        mode: ScoreMode,
        (least, most): (usize, usize),
        boost: f64,
    ) -> String {
        let sum = "vals map ((s, n) -> (s, n to_float) mul) fold_add";
        let count = "vals map ((_, n) -> n) fold_add";
        let boost = value::float(boost);
        let score = match mode {
            ScoreMode::Avg => format!("(({sum}, {count} to_float) div, {boost}) mul"),
            ScoreMode::Sum => format!("({sum}, {boost}) mul"),
            ScoreMode::Max => format!("(vals map ((s, _) -> s) fold_max, {boost}) mul"),
            ScoreMode::Min => format!("(vals map ((s, _) -> s) fold_min, {boost}) mul"),
            ScoreMode::None => boost,
        };
        let most = i64::try_from(most).unwrap_or(i64::MAX);
        self.define(format!(
            "{rows} | reduce((_, vals) -> let n = {count} in \
             (((n, {least}) ge, (n, {most}) le) and, ({score}, 1)) enlist filter) \
             | map((d, s) -> {})",
            hit(&self.index.group(), slot, "s")
        ))
    }

    fn computed(&mut self, slot: usize, computed: &Computed) -> Result<String> {
        let filters: Vec<_> = computed.filters.iter().collect();
        let evaluated = self.evaluate(&computed.query, &filters, None)?;
        let mut rows = self.define(format!(
            "{evaluated} | flatmap((_, ds) -> ds map ((d, s, f) -> (d, (s, f, ()))))"
        ));
        let mut names = "()".to_string();
        let mut bad = vec![];
        let applies = |function: &Function| {
            let filter = function.filter.map(|i| 1u64 << i);
            filter.map_or("1".into(), |bit| format!("((f, {bit}) and, 0) gt"))
        };
        for (i, function) in computed.functions.iter().enumerate() {
            rows = self.number(&rows, &function.number);
            names = format!("({names}, x{i})");
            let fails = match computed.combine {
                // Scores must not be negative. What is not a number fails this too.
                Combine::Functions { .. } | Combine::Replace => {
                    format!("((x{i}, 0.0) call fge, 0) eq")
                }
                // Only what is not a number differs from itself.
                _ => format!("(x{i}, x{i}) call fne"),
            };
            bad.push(format!("({}, {fails}) and", applies(function)));
        }
        let failed = nest(bad, "or", "0");
        let fails = self.define(format!("{rows} | filter((_, (_, f, {names})) -> {failed})"));
        self.failures.push(fails);
        let boost = value::float(computed.boost);
        let (keep, score) = match &computed.combine {
            Combine::Functions { several, with, max } => {
                let parts: Vec<_> = computed.functions.iter().enumerate().collect();
                let each = |otherwise: &str| {
                    let each = parts.iter().map(|(i, function)| {
                        let weight = value::float(function.weight);
                        format!(
                            "({}, (x{i}, {weight}) mul, {otherwise}) select",
                            applies(function)
                        )
                    });
                    each.collect::<Vec<_>>()
                };
                let factor = match several {
                    Several::Multiply => nest(each("1.0"), "mul", "1.0"),
                    Several::Sum => nest(each("0.0"), "add", "0.0"),
                    Several::Avg => {
                        let weights = parts.iter().map(|(_, function)| {
                            let weight = value::float(function.weight);
                            format!("({}, {weight}, 0.0) select", applies(function))
                        });
                        let sum = nest(each("0.0"), "add", "0.0");
                        format!("({sum}, {}) div", nest(weights, "add", "0.0"))
                    }
                    Several::Max => nest(each(&value::float(f64::MIN)), "max", "1.0"),
                    Several::Min => nest(each(&value::float(f64::MAX)), "min", "1.0"),
                    Several::First => {
                        parts
                            .iter()
                            .rev()
                            .fold("1.0".into(), |rest, (i, function)| {
                                let weight = value::float(function.weight);
                                format!(
                                    "({}, (x{i}, {weight}) mul, {rest}) select",
                                    applies(function)
                                )
                            })
                    }
                };
                let some = nest(
                    parts.iter().map(|(_, function)| applies(function)),
                    "or",
                    "0",
                );
                let factor = format!(
                    "(({some}, {factor}, 1.0) select, {}) min",
                    value::float(*max)
                );
                let own = format!("(s, {boost}) mul");
                let score = match with {
                    _ if parts.is_empty() => own,
                    With::Multiply => format!("({own}, {factor}) mul"),
                    With::Replace => factor,
                    With::Sum => format!("({own}, {factor}) add"),
                    With::Avg => format!("(({own}, {factor}) add, 2.0) div"),
                    With::Max => format!("({own}, {factor}) max"),
                    With::Min => format!("({own}, {factor}) min"),
                };
                ("1".to_string(), score)
            }
            Combine::Replace => ("1".into(), format!("(x0, {boost}) mul")),
            Combine::Between(from, to) => {
                let (from, to) = (value::float(*from), value::float(*to));
                (
                    format!("((x0, {from}) call fge, (x0, {to}) call fle) and"),
                    boost,
                )
            }
            Combine::AtLeast => {
                let bits = (0..filters.len()).map(|i| format!("((f, {}) and, 0) gt", 1u64 << i));
                let count = nest(bits, "add", "0");
                let keep = format!("({count} to_float, x0) call fge");
                (keep, format!("(s, {boost}) mul"))
            }
            Combine::Near(pivot) => {
                let pivot = value::float(*pivot);
                (
                    "1".into(),
                    format!("({boost}, ({pivot}, ({pivot}, x0) add) div) mul"),
                )
            }
            Combine::Saturation(pivot) => {
                let pivot = value::float(*pivot);
                (
                    "1".into(),
                    format!("({boost}, (x0, (x0, {pivot}) add) div) mul"),
                )
            }
            Combine::Log(scale) => {
                let scale = value::float(*scale);
                (
                    "1".into(),
                    format!("({boost}, ({scale}, x0) add call fln) mul"),
                )
            }
            Combine::Sigmoid(pivot, exponent) => {
                let pivot = value::float(pivot.powf(*exponent));
                let x = format!("(x0, {}) call fpow", value::float(*exponent));
                (
                    "1".into(),
                    format!("let x = {x} in ({boost}, (x, (x, {pivot}) add) div) mul"),
                )
            }
            Combine::Linear => ("1".into(), format!("({boost}, x0) mul")),
        };
        let mut found = self.define(format!(
            "{rows} | filter((_, (_, f, {names})) -> {keep}) \
             | map((d, (s, f, {names})) -> (d, {score}))"
        ));
        if let Some(min) = computed.min_score {
            let min = value::float(min);
            found = self.define(format!("{found} | filter((_, s) -> (s, {min}) call fge)"));
        }
        let group = self.index.group();
        Ok(self.define(format!(
            "{found} | map((d, s) -> {})",
            hit(&group, slot, "s")
        )))
    }

    /// Adds a number to each of the rows `(document, (score, flags, numbers))`, outside of those
    /// that are there.
    pub fn number(&mut self, rows: &str, number: &Number) -> String {
        let fields = match number {
            Number::One | Number::Random(_) => &[][..],
            Number::Field { field, .. } => std::slice::from_ref(field),
            Number::Compute(_, fields) => fields,
        };
        let mut joined = format!("{rows} | map((d, (s, f, xs)) -> (d, (s, f, xs, ())))");
        let mut names = "()".to_string();
        for (i, field) in fields.iter().enumerate() {
            let column = self.column(*field);
            joined = format!(
                "{joined} | join({column}, (d, ((s, f, xs, vs), v)) -> (d, (s, f, xs, (vs, v))))"
            );
            names = format!("({names}, v{i})");
        }
        let x = match number {
            Number::One => "1.0".to_string(),
            Number::Random(seed) => "(((d, SEED) hash, 16777215) and to_float, 16777216.0) div"
                .replace("SEED", &seed.to_string()),
            Number::Field {
                field,
                factor,
                modifier,
                missing,
            } => {
                let long = self.index.fields[*field].shape() == "List(int)";
                let least = if long {
                    "v0 fold_min to_float"
                } else {
                    "v0 fold_min"
                };
                let missing = missing.map_or("(0.0, 0.0) div".into(), value::float);
                let x = format!(
                    "((v0 len, {least}, {missing}) select, {}) mul",
                    value::float(*factor)
                );
                let log = |add: f64, base: f64| {
                    let (add, base) = (value::float(add), value::float(base.ln()));
                    format!("((x, {add}) add call fln, {base}) div")
                };
                let changed = match modifier {
                    Modifier::None => "x".into(),
                    Modifier::Log => log(0.0, 10.0),
                    Modifier::Log1p => log(1.0, 10.0),
                    Modifier::Log2p => log(2.0, 10.0),
                    Modifier::Ln => log(0.0, std::f64::consts::E),
                    Modifier::Ln1p => log(1.0, std::f64::consts::E),
                    Modifier::Ln2p => log(2.0, std::f64::consts::E),
                    Modifier::Square => "(x, x) mul".into(),
                    Modifier::Sqrt => "x call fsqrt".into(),
                    Modifier::Reciprocal => "(1.0, x) div".into(),
                };
                format!("let x = {x} in {changed}")
            }
            Number::Compute(compute, fields) => {
                let args = self.arguments(fields);
                format!("({}, s, {args}) call search_number", code(compute))
            }
        };
        self.define(format!(
            "{joined} | map((d, (s, f, xs, {names})) -> (d, (s, f, (xs, {x}))))"
        ))
    }

    /// The values `v0` and so on of fields, as the lists that functions of the host take.
    pub fn arguments(&self, fields: &[usize]) -> String {
        let lists = ["List(int)", "List(float)", "List(List(int))"].map(|shape| {
            let of = fields.iter().enumerate();
            let of = of.filter(|(_, field)| self.index.fields[**field].shape() == shape);
            let of = of.map(|(i, _)| format!("v{i} enlist"));
            let lists = of.reduce(|a, b| format!("({a}, {b}) append"));
            lists.unwrap_or_else(|| format!("[] : List({shape})"))
        });
        lists.join(", ")
    }

    fn nearest(
        &mut self,
        slot: usize,
        field: usize,
        vector: &[f64],
        limit: Limit,
        filter: Option<&Query>,
        boost: f64,
    ) -> Result<String> {
        let FieldType::Vector { dimension, space } = self.index.fields[field].typ else {
            unreachable!("the parser checks this");
        };
        let mut values = self.column(field);
        if let Some(filter) = filter {
            let matched = self.evaluate(filter, &[], None)?;
            values = self.define(format!(
                "{matched} | flatmap((_, ds) -> ds map ((d, _, _) -> (d, ()))) \
                 | join({values}, (d, (_, vs)) -> (d, vs))"
            ));
        }
        let literal: Vec<_> = vector.iter().map(|x| value::float(*x)).collect();
        let pairs = format!("(vs, [{}]) zip", literal.join(","));
        let dot = format!("{pairs} map ((a, b) -> (a, b) mul) fold_add");
        let score = match space {
            Space::L2 => format!(
                "(1.0, (1.0, {pairs} map ((a, b) -> let c = (a, b) sub in (c, c) mul) fold_add) \
                 add) div"
            ),
            Space::Cosine => {
                let norm = vector.iter().map(|x| x * x).sum::<f64>().sqrt();
                if norm == 0.0 {
                    return Err(Error::illegal(
                        "zero vector is not supported when space type is [cosinesimil]",
                    ));
                }
                format!(
                    "((1.0, ({dot}, (vs map (a -> (a, a) mul) fold_add call fsqrt, {}) mul) div) \
                     add, 2.0) div",
                    value::float(norm)
                )
            }
            Space::InnerProduct => format!(
                "let dot = {dot} in \
                 ((dot, 0.0) ge, (dot, 1.0) add, (1.0, (1.0, dot) sub) div) select"
            ),
        };
        // A vector without a direction has no angle to others.
        let usable = match space {
            Space::Cosine => "vs map (a -> (a, 0.0) call fne) fold_any",
            _ => "1",
        };
        let group = self.index.group();
        let k = match limit {
            Limit::Count(k) => k,
            Limit::Score(least) => {
                let hit = hit(&group, slot, &format!("(s, {}) mul", value::float(boost)));
                return Ok(self.define(format!(
                    "{values} | filter((_, vs) -> ((vs len, {dimension}) eq, {usable}) and) \
                     | map((d, vs) -> (d, {score})) | filter((_, s) -> (s, {}) call fge) \
                     | map((d, s) -> {hit})",
                    value::float(least)
                )));
            }
        };
        let take = format!("reduce(limit {k}, (_, vals) -> vals map ((v, _) -> (v, 1)))");
        let hit = hit(
            &group,
            slot,
            &format!("(s neg, {}) mul", value::float(boost)),
        );
        Ok(self.define(format!(
            "{values} | filter((_, vs) -> ((vs len, {dimension}) eq, {usable}) and) \
             | map((d, vs) -> (d {group}, ({score} neg, d))) | {take} \
             | map((_, found) -> ((), found)) | {take} | map((_, (s, d)) -> {hit})"
        )))
    }
}

/// A query that every document meets whose terms are where they should be.
fn candidates(field: usize, candidate: Candidate) -> Query {
    let all = |inner: Vec<Candidate>| {
        let inner = inner.into_iter().map(|inner| candidates(field, inner));
        inner.collect::<Vec<_>>()
    };
    match candidate {
        Candidate::Pattern(pattern) => Query::Leaf(Leaf::Words {
            field,
            words: vec![Word::new(0, pattern, 1.0)],
            minimum: 1,
            scored: false,
        }),
        Candidate::Any(inner) => any(all(inner)),
        Candidate::All(inner) => Query::Bool {
            must: vec![],
            filter: all(inner),
            should: vec![],
            must_not: vec![],
            minimum: 0,
            boost: 1.0,
        },
    }
}

/// The hit of a leaf without words, as a row.
fn hit(group: &str, slot: usize, score: &str) -> String {
    format!("(d {group}, (({slot}, 0, 0, {score}, (0.0, 0.0)), (d, 0, 0) enlist))")
}

/// Combines expressions with an operation on two.
fn nest(items: impl IntoIterator<Item = String>, op: &str, none: &str) -> String {
    let mut items: Vec<_> = items.into_iter().collect();
    // Halving keeps the expression shallow, however many there are.
    while items.len() > 1 {
        let pairs = items.chunks(2).map(|pair| match pair {
            [a, b] => format!("({a}, {b}) {op}"),
            pair => pair[0].clone(),
        });
        items = pairs.collect();
    }
    items.pop().unwrap_or_else(|| none.into())
}

/// How much a term says about a document, from `docs`, which have the field, and `n`, which have
/// the term.
fn idf() -> &'static str {
    "((((docs, n) sub to_float, 0.5) add, (n to_float, 0.5) add) div, 1.0) add call fln"
}

/// How many occurrences give half of the most that a term can score, as `(base, slope)` of the
/// length of a field whose mean length is `mean`.
fn damped(scoring: Scoring) -> String {
    let Scoring::Bm25 { k1, b, norms } = scoring else {
        return "(0.0, 0.0)".into();
    };
    let base = value::float(k1 * (1.0 - b));
    let slope = format!("({}, mean) div", value::float(k1 * b));
    match norms {
        true => format!("({base}, {slope})"),
        // Every field then counts as if it had one token.
        false => format!("(({base}, {slope}) add, 0.0)"),
    }
}

/// The test of a document's values `vs`.
///
/// Its literals are outside of the lambda on each value, where the host can still replace them to
/// run queries together that have different ones.
fn condition(test: &Test) -> String {
    if let Test::Ranges { relation, from, to } = test {
        let related = match relation {
            Relation::Intersects => "((low, to) le, (v, from) ge) and",
            Relation::Within => "((low, from) ge, (v, to) le) and",
            Relation::Contains => "((low, from) le, (v, to) ge) and",
        };
        // Every second value is the end of the range that the one before it starts.
        return format!(
            "(({from}, {to}, {from}, 0, 0), vs) fold (((from, to, low, second, found), v) -> \
             (from, to, v, (1, second) sub, (found, (second, {related}) and) or)) .4"
        );
    }
    let (from, to, test) = match test {
        Test::Exists => return "(vs len, 0) gt".into(),
        Test::Longs(from, to) if from > to => return "0".into(),
        // The extremes have no literal, and all values are beyond them anyway.
        Test::Longs(i64::MIN, i64::MAX) => return "(vs len, 0) gt".into(),
        Test::Longs(i64::MIN, to) => ("0".into(), to.to_string(), "(v, to) le".into()),
        Test::Longs(from, i64::MAX) => (from.to_string(), "0".into(), "(v, from) ge".into()),
        Test::Longs(from, to) => {
            let test = "((v, from) ge, (v, to) le) and".to_string();
            (from.to_string(), to.to_string(), test)
        }
        Test::Doubles((from, from_included), (to, to_included)) => {
            let from_op = if *from_included { "fge" } else { "fgt" };
            let to_op = if *to_included { "fle" } else { "flt" };
            let test = format!("((v, from) call {from_op}, (v, to) call {to_op}) and");
            (value::float(*from), value::float(*to), test)
        }
        Test::Ranges { .. } => unreachable!("returned above"),
    };
    format!("(({from}, {to}), vs) cap_list map (((from, to), v) -> {test}) fold_any")
}

/// The test for a prefix of the term `t`. Terms have no zeros, which stand for what is past the end.
fn starts_with(prefix: &str) -> String {
    if prefix.is_empty() {
        return "1".into();
    }
    format!(
        "(((0, {}) range, t) gather, {}) eq",
        prefix.len(),
        value::list(value::bytes(prefix))
    )
}

/// The test of the term `t`.
pub fn matches(pattern: &Pattern) -> String {
    match pattern {
        Pattern::Exact { text } => format!("(t, {}) eq", value::list(value::bytes(text))),
        Pattern::Prefix { text, fold: false } => starts_with(text),
        Pattern::Between { from, to } => {
            let bound = |bound: &Option<(String, bool)>, included, excluded| {
                bound.as_ref().map(|(term, inclusive)| {
                    let op = if *inclusive { included } else { excluded };
                    format!("(t, {}) {op}", value::list(value::bytes(term)))
                })
            };
            let tests = [bound(from, "ge", "gt"), bound(to, "le", "lt")];
            nest(tests.into_iter().flatten(), "and", "1")
        }
        pattern => format!("({}, 0.0) gt", likeness(pattern)),
    }
}

/// How well the term `t` matches, from 0 for not at all to 1.
fn likeness(pattern: &Pattern) -> String {
    format!("({}, t) call search_term", code(pattern))
}

/// The argument that tells a function of the host what to compute.
pub fn code(what: &impl serde::Serialize) -> String {
    let json = serde_json::to_string(what).expect("has no maps with other keys than strings");
    value::list(value::bytes(&json))
}
