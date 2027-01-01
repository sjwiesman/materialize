// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! How the score of a hit comes about.
//!
//! The program reports the score of each part of the query that looks something up, and the numbers
//! above those are what [`Builder::evaluate`] makes of them.

use std::collections::BTreeMap;

use serde_json::{Value as Json, json};

use crate::compile::Builder;
use crate::error::Result;
use crate::mapping::Index;
use crate::page::{Hit, rows};
use crate::query::{Leaf, Query};
use crate::search::single_precision;
use crate::value::Answer;

#[derive(Debug)]
pub struct Explain {
    leaves: Vec<Query>,
}

/// The scores of the leaves that match a document, by their place in the query.
type Scores = BTreeMap<usize, f64>;

/// The score of a query with its explanation, or nothing if it does not match.
type Explained = Option<(f64, Json)>;

fn leaves(query: &Query, found: &mut Vec<Query>) {
    match query {
        Query::All(_) | Query::None => (),
        Query::Leaf(_) => found.push(query.clone()),
        Query::Bool {
            must,
            filter,
            should,
            must_not,
            ..
        } => {
            let all = must.iter().chain(filter).chain(should).chain(must_not);
            all.for_each(|query| leaves(query, found));
        }
        Query::DisMax { queries, .. } => queries.iter().for_each(|query| leaves(query, found)),
        Query::Constant(query, _) => leaves(query, found),
        Query::Boosting {
            positive, negative, ..
        } => {
            leaves(positive, found);
            leaves(negative, found);
        }
    }
}

impl Explain {
    pub fn new(query: &Query) -> Self {
        let mut found = vec![];
        leaves(query, &mut found);
        Explain { leaves: found }
    }

    pub fn compile(&self, builder: &mut Builder, hits: &str) -> Result<()> {
        for (i, leaf) in self.leaves.iter().enumerate() {
            let found = builder.found(leaf, 0)?;
            builder.output(
                &format!("explain{i}"),
                "(int, float)",
                format!("{found} | join({hits}, (d, (s, _)) -> (d, s))"),
            );
        }
        Ok(())
    }

    pub fn fill(
        &self,
        index: &Index,
        query: &Query,
        answer: &Answer,
        hits: &mut [Hit],
    ) -> Result<()> {
        let mut scores: BTreeMap<i64, Scores> = BTreeMap::new();
        for i in 0..self.leaves.len() {
            for (doc, score, _) in rows(answer, &format!("explain{i}")) {
                let own = scores.entry(doc.int()?).or_default();
                own.insert(i, score.float()?);
            }
        }
        for hit in hits {
            let own = scores.remove(&hit.doc).unwrap_or_default();
            let explained = explain(index, query, &own, &mut 0);
            let (_, explanation) =
                explained.unwrap_or_else(|| (0.0, node(0.0, "no match", vec![])));
            hit.json["_explanation"] = explanation;
        }
        Ok(())
    }
}

fn node(value: f64, description: &str, details: Vec<Json>) -> Json {
    json!({
        "value": single_precision(value),
        "description": description,
        "details": details,
    })
}

/// `next` is the place of the next leaf.
fn explain(index: &Index, query: &Query, scores: &Scores, next: &mut usize) -> Explained {
    match query {
        Query::All(boost) => Some((*boost, node(*boost, "*:*", vec![]))),
        Query::None => None,
        Query::Leaf(leaf) => {
            let score = scores.get(next).copied();
            *next += 1;
            let score = score?;
            Some((score, node(score, &describe(index, leaf), vec![])))
        }
        Query::Bool {
            must,
            filter,
            should,
            must_not,
            minimum,
            boost,
        } => {
            // Every part moves `next`, whether it matters or not.
            let mut all = |queries: &[Query]| {
                let explained = queries
                    .iter()
                    .map(|query| explain(index, query, scores, next));
                explained.collect::<Vec<_>>()
            };
            let (must, filter) = (all(must), all(filter));
            let (should, must_not) = (all(should), all(must_not));
            let missing = must.iter().chain(&filter).any(|part| part.is_none());
            let enough = should.iter().flatten().count() >= *minimum;
            if missing || !enough || must_not.iter().any(|part| part.is_some()) {
                return None;
            }
            let mut parts: Vec<_> = must.into_iter().chain(should).flatten().collect();
            let sum = parts.iter().map(|(score, _)| *score).sum::<f64>() * boost;
            if let ([_], true, true) = (&parts[..], filter.is_empty(), *boost == 1.0) {
                return parts.pop();
            }
            let mut details: Vec<_> = parts.into_iter().map(|(_, detail)| detail).collect();
            for _ in filter {
                details.push(node(0.0, "match on required clause, product of:", vec![]));
            }
            Some((sum, node(sum, "sum of:", details)))
        }
        Query::DisMax {
            queries,
            tie,
            boost,
        } => {
            let parts = queries
                .iter()
                .map(|query| explain(index, query, scores, next));
            // This has to look at all of them, too.
            let parts: Vec<_> = parts.collect();
            let parts: Vec<_> = parts.into_iter().flatten().collect();
            let best = parts.iter().map(|(score, _)| *score).reduce(f64::max)?;
            let sum = parts.iter().map(|(score, _)| *score).sum::<f64>();
            let score = (best + (sum - best) * tie) * boost;
            let details = parts.into_iter().map(|(_, detail)| detail).collect();
            let description = match *tie {
                0.0 => "max of:".to_string(),
                tie => format!("max plus {tie} times others of:"),
            };
            Some((score, node(score, &description, details)))
        }
        Query::Constant(query, boost) => {
            explain(index, query, scores, next)?;
            Some((*boost, node(*boost, "ConstantScore", vec![])))
        }
        Query::Boosting {
            positive,
            negative,
            factor,
            boost,
        } => {
            let positive = explain(index, positive, scores, next);
            let negative = explain(index, negative, scores, next);
            let (score, detail) = positive?;
            let factor = if negative.is_some() { *factor } else { 1.0 };
            let score = score * boost * factor;
            let details = vec![
                detail,
                node(factor, "boost of a match on the negative query", vec![]),
            ];
            Some((score, node(score, "product of:", details)))
        }
    }
}

/// Spells a query much like Lucene does.
pub fn spell(index: &Index, query: &Query) -> String {
    match query {
        Query::All(_) => "*:*".into(),
        Query::None => "MatchNoDocsQuery(\"\")".into(),
        Query::Leaf(leaf) => describe(index, leaf),
        Query::Bool {
            must,
            filter,
            should,
            must_not,
            minimum,
            ..
        } => {
            let mut parts = vec![];
            for (sign, queries) in [("+", must), ("#", filter), ("", should), ("-", must_not)] {
                parts.extend(
                    queries
                        .iter()
                        .map(|query| format!("{sign}({})", spell(index, query))),
                );
            }
            let least = if *minimum > 1 {
                format!("~{minimum}")
            } else {
                String::new()
            };
            format!("({}){least}", parts.join(" "))
        }
        Query::DisMax { queries, .. } => {
            let parts = queries.iter().map(|query| spell(index, query));
            format!("({})", parts.collect::<Vec<_>>().join(" | "))
        }
        Query::Constant(query, _) => format!("ConstantScore({})", spell(index, query)),
        Query::Boosting {
            positive, negative, ..
        } => format!(
            "FunctionScoreQuery({}, scored by boost({}))",
            spell(index, positive),
            spell(index, negative)
        ),
    }
}

fn describe(index: &Index, leaf: &Leaf) -> String {
    let name = |field: &usize| &index.fields[*field].name;
    match leaf {
        Leaf::Words {
            field,
            words,
            scored,
            ..
        } => {
            let words = words.iter().map(|word| match &word.pattern {
                crate::query::Pattern::Exact { text } => format!("{}:{text}", name(field)),
                pattern => format!("{}:{pattern:?}", name(field)),
            });
            let words = words.collect::<Vec<_>>().join(" ");
            match scored {
                true => format!("weight({words}) [BM25]"),
                false => format!("ConstantScore({words})"),
            }
        }
        Leaf::Column { field, .. } => format!("ConstantScore({})", name(field)),
        Leaf::Phrase { field, terms, .. } => {
            format!("weight({}:\"{}\") [BM25]", name(field), terms.join(" "))
        }
        Leaf::Positions { field, .. } => format!("weight(positions of {}) [BM25]", name(field)),
        Leaf::Computed(_) => "computed score".into(),
        Leaf::Nested { scope, .. } => {
            format!(
                "Score based on nested documents of {}",
                index.nested[scope - 1].path
            )
        }
        Leaf::Parents { .. } => "Score based on child documents".into(),
        Leaf::Children { .. } => "Score based on the parent document".into(),
        Leaf::Ids(..) => "ConstantScore(_id)".into(),
        Leaf::Combined { fields, terms, .. } => {
            let names = fields.iter().map(|(i, _)| index.fields[*i].name.as_str());
            let names: Vec<_> = names.collect();
            format!(
                "CombinedFieldQuery(({}) ({}))",
                names.join(" "),
                terms.join(" ")
            )
        }
        Leaf::Knn { field, .. } => format!("similarity of the vector {}", name(field)),
    }
}
