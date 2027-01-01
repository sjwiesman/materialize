// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Decides which documents match a query, and how well, from what its leaves found.

use std::cell::RefCell;
use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::cache::Cache;

/// A float that has the same bits after a trip through JSON.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Exact(u64);

impl From<f64> for Exact {
    fn from(x: f64) -> Self {
        Exact(x.to_bits())
    }
}

impl From<Exact> for f64 {
    fn from(x: Exact) -> Self {
        f64::from_bits(x.0)
    }
}

/// A query. What does not match scores 0.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Node {
    All(Exact),
    None,
    /// Matches if so many different words of the leaf hit, and at least one. The score is the sum
    /// of those of the hits.
    Leaf {
        slot: i64,
        minimum: usize,
    },
    Bool {
        must: Vec<Node>,
        filter: Vec<Node>,
        should: Vec<Node>,
        must_not: Vec<Node>,
        /// How many of `should` have to match.
        minimum: usize,
        boost: Exact,
    },
    DisMax {
        queries: Vec<Node>,
        tie: Exact,
        boost: Exact,
    },
    Constant(Box<Node>, Exact),
    Boosting {
        positive: Box<Node>,
        negative: Box<Node>,
        factor: Exact,
        boost: Exact,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Evaluation {
    pub query: Node,
    /// Bit `i` of a document's flags says whether the `i`th of these matches.
    pub flags: Vec<Node>,
    pub min_score: Option<Exact>,
}

/// What a leaf found for one of its words.
#[derive(Clone, Copy, Debug)]
pub struct Hits {
    pub slot: i64,
    pub word: i64,
    /// Tells hits apart that are otherwise the same. Equal hits count once.
    pub tag: i64,
    pub weight: f64,
    /// How many occurrences give half of the weight, as a part that is fixed and one for each token
    /// of the field. Every hit has the whole weight if both are 0.
    pub damping: (f64, f64),
}

#[derive(Clone, Copy, Debug)]
pub struct Hit {
    document: i64,
    slot: i64,
    word: i64,
    tag: i64,
    score: f64,
}

impl Hits {
    /// The hit for a document with a number of tokens, `times` of which are the word.
    #[allow(clippy::as_conversions)]
    pub fn hit(&self, document: i64, tokens: i64, times: i64) -> Hit {
        let (base, slope) = self.damping;
        let times = times as f64;
        let score = match base > 0.0 || slope > 0.0 {
            true => self.weight * (times / (times + (base + slope * tokens as f64))),
            false => self.weight,
        };
        Hit {
            document,
            slot: self.slot,
            word: self.word,
            tag: self.tag,
            score: canonical(score),
        }
    }
}

impl Hit {
    fn order(&self, other: &Self) -> Ordering {
        let key = |hit: &Hit| (hit.document, hit.slot, hit.word, hit.tag);
        let order = key(self).cmp(&key(other));
        order.then_with(|| self.score.total_cmp(&other.score))
    }
}

/// A document that matches, with its score and flags.
pub type Match = (i64, f64, i64);

impl Evaluation {
    /// Adds the documents that match in ascending order. The hits can be in any order, and runs
    /// that ascend make this faster.
    pub fn run(&self, hits: &mut Vec<Hit>, matches: &mut Vec<Match>) {
        // This sort finds the runs and merges them.
        hits.sort_by(Hit::order);
        hits.dedup_by(|a, b| a.order(b).is_eq());
        for hits in hits.chunk_by(|a, b| a.document == b.document) {
            let (matched, score) = self.query.evaluate(hits);
            let enough = self.min_score.is_none_or(|min| score >= min.into());
            if matched && enough {
                let flags = self.flags.iter().enumerate();
                let flags = flags.filter(|(_, flag)| flag.evaluate(hits).0);
                let flags = flags.fold(0, |flags, (i, _)| flags | 1 << i);
                matches.push((hits[0].document, score, flags));
            }
        }
    }
}

impl Node {
    /// Whether the document with these hits matches, and its score.
    fn evaluate(&self, hits: &[Hit]) -> (bool, f64) {
        let all = |nodes: &[Node]| nodes.iter().all(|node| node.evaluate(hits).0);
        let scores = |nodes: &[Node]| -> Vec<(bool, f64)> {
            nodes.iter().map(|node| node.evaluate(hits)).collect()
        };
        let (matched, score) = match self {
            Node::All(boost) => (true, f64::from(*boost)),
            Node::None => (false, 0.0),
            Node::Leaf { slot, minimum } => {
                let (mut words, mut last, mut sum) = (0, None, 0.0);
                for hit in hits.iter().filter(|hit| hit.slot == *slot) {
                    words += usize::from(last != Some(hit.word));
                    last = Some(hit.word);
                    sum += hit.score;
                }
                (words >= (*minimum).max(1), sum)
            }
            Node::Bool {
                must,
                filter,
                should,
                must_not,
                minimum,
                boost,
            } => {
                let mut parts = scores(must);
                if !parts.iter().all(|(matched, _)| *matched)
                    || !all(filter)
                    || must_not.iter().any(|node| node.evaluate(hits).0)
                {
                    return (false, 0.0);
                }
                let optional = scores(should);
                let count = optional.iter().filter(|(matched, _)| *matched).count();
                parts.extend(optional);
                let sum = halved(parts.iter().map(|(_, score)| *score), |a, b| a + b);
                (count >= *minimum, sum * f64::from(*boost))
            }
            Node::DisMax {
                queries,
                tie,
                boost,
            } => {
                let parts = scores(queries);
                let values = || parts.iter().map(|(_, score)| *score);
                let best = halved(values(), |a, b| if b.total_cmp(&a).is_gt() { b } else { a });
                let tie = f64::from(*tie);
                let score = match tie == 0.0 {
                    true => best,
                    false => best + (halved(values(), |a, b| a + b) - best) * tie,
                };
                let matched = parts.iter().any(|(matched, _)| *matched);
                (matched, score * f64::from(*boost))
            }
            Node::Constant(query, boost) => (query.evaluate(hits).0, (*boost).into()),
            Node::Boosting {
                positive,
                negative,
                factor,
                boost,
            } => {
                let (matched, score) = positive.evaluate(hits);
                let factor = match negative.evaluate(hits).0 {
                    true => (*factor).into(),
                    false => 1.0,
                };
                (matched, score * f64::from(*boost) * factor)
            }
        };
        (matched, if matched { canonical(score) } else { 0.0 })
    }
}

/// Makes all NaNs the same one, which comparisons would otherwise tell apart.
fn canonical(x: f64) -> f64 {
    if x.is_nan() { f64::NAN } else { x }
}

/// Combines neighbors until one is left, or 0. Sums of floats depend on the order of additions.
fn halved(values: impl Iterator<Item = f64>, combine: impl Fn(f64, f64) -> f64) -> f64 {
    let mut values: Vec<_> = values.collect();
    while values.len() > 1 {
        let pairs = values.chunks(2).map(|pair| match pair {
            [a, b] => combine(*a, *b),
            pair => pair[0],
        });
        values = pairs.collect();
    }
    values.pop().unwrap_or(0.0)
}

thread_local! {
    static EVALUATIONS: RefCell<Cache<Option<Evaluation>>> = const { RefCell::new(Cache::new()) };
}

/// How deep the JSON of an [`Evaluation`] can be. Each level of a query takes up to three.
const MAX_DEPTH: usize = 384;

/// Whether the JSON of an [`Evaluation`] is deeper than [`evaluate`] takes.
pub fn is_too_deep(code: &[u8]) -> bool {
    let mut depth = 0_usize;
    // No names or values of an evaluation have brackets in them.
    code.iter().any(|byte| {
        match byte {
            b'{' | b'[' => depth += 1,
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => (),
        }
        depth > MAX_DEPTH
    })
}

fn parse(code: &[u8]) -> Option<Evaluation> {
    // NOTE: Nothing catches a stack overflow, which would end the process with all its dataflows.
    if is_too_deep(code) {
        return None;
    }
    let mut json = serde_json::Deserializer::from_slice(code);
    json.disable_recursion_limit();
    Evaluation::deserialize(&mut json).ok()
}

/// Runs an [`Evaluation`] as JSON. Panics if that is not valid.
pub fn evaluate(code: &[u8], hits: &mut Vec<Hit>, matches: &mut Vec<Match>) {
    let evaluation = EVALUATIONS
        .with_borrow_mut(|evaluations| evaluations.get(code, |code| (parse(code), code.len())));
    let evaluation = evaluation.as_ref().as_ref();
    evaluation.expect("a valid code").run(hits, matches);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(document: i64, slot: i64, word: i64, score: f64) -> Hit {
        Hit {
            document,
            slot,
            word,
            tag: word,
            score,
        }
    }

    fn leaf(slot: i64, minimum: usize) -> Node {
        Node::Leaf { slot, minimum }
    }

    fn run(
        query: Node,
        flags: Vec<Node>,
        min_score: Option<f64>,
        mut hits: Vec<Hit>,
    ) -> Vec<Match> {
        let evaluation = Evaluation {
            query,
            flags,
            min_score: min_score.map(Exact::from),
        };
        let code = serde_json::to_vec(&evaluation).unwrap();
        let mut matches = vec![];
        evaluate(&code, &mut hits, &mut matches);
        matches
    }

    #[mz_ore::test]
    fn words_count_once_and_equal_hits_too() {
        let hits = || {
            vec![
                hit(2, 0, 1, 0.5),
                hit(1, 0, 0, 1.0),
                hit(2, 0, 0, 1.0),
                hit(1, 0, 0, 1.0),
                hit(1, 0, 0, 2.0),
            ]
        };
        assert_eq!(
            run(leaf(0, 1), vec![], None, hits()),
            [(1, 3.0, 0), (2, 1.5, 0)]
        );
        assert_eq!(run(leaf(0, 2), vec![], None, hits()), [(2, 1.5, 0)]);
        assert_eq!(run(leaf(0, 1), vec![], Some(3.0), hits()), [(1, 3.0, 0)]);
        assert_eq!(
            run(leaf(0, 1), vec![Node::None, leaf(0, 2)], None, hits()),
            [(1, 3.0, 0), (2, 1.5, 2)]
        );
    }

    #[mz_ore::test]
    fn lengths_can_be_all_that_damps() {
        let score = |damping, tokens| {
            let hits = Hits {
                slot: 0,
                word: 0,
                tag: 0,
                weight: 2.0,
                damping,
            };
            hits.hit(1, tokens, 1).score
        };
        assert_eq!(score((0.0, 0.5), 2), 1.0);
        assert_eq!(score((0.0, 0.5), 6), 0.5);
        assert_eq!(score((0.0, 0.0), 6), 2.0);
    }

    #[mz_ore::test]
    fn queries_can_be_deep() {
        let nested = |levels| {
            (0..levels).fold(leaf(0, 1), |query, _| Node::Bool {
                must: vec![query],
                filter: vec![],
                should: vec![],
                must_not: vec![],
                minimum: 0,
                boost: 1.0.into(),
            })
        };
        assert_eq!(
            run(nested(120), vec![], None, vec![hit(1, 0, 0, 1.0)]),
            [(1, 1.0, 0)]
        );
        let evaluation = Evaluation {
            query: nested(130),
            flags: vec![],
            min_score: None,
        };
        assert!(is_too_deep(&serde_json::to_vec(&evaluation).unwrap()));
    }

    #[mz_ore::test]
    fn clauses_combine() {
        let hits = || {
            vec![
                hit(1, 0, 0, 1.0),
                hit(1, 1, 0, 2.0),
                hit(2, 0, 0, 4.0),
                hit(3, 2, 0, 8.0),
            ]
        };
        let query = |must: Vec<Node>, should: Vec<Node>, must_not: Vec<Node>, minimum| Node::Bool {
            must,
            filter: vec![],
            should,
            must_not,
            minimum,
            boost: 2.0.into(),
        };
        let found = |query| run(query, vec![], None, hits());
        assert_eq!(
            found(query(vec![leaf(0, 1)], vec![leaf(1, 1)], vec![], 0)),
            [(1, 6.0, 0), (2, 8.0, 0)]
        );
        assert_eq!(
            found(query(vec![], vec![leaf(0, 1), leaf(1, 1)], vec![], 2)),
            [(1, 6.0, 0)]
        );
        assert_eq!(
            found(query(
                vec![Node::All(0.5.into())],
                vec![],
                vec![leaf(0, 1)],
                0
            )),
            [(3, 1.0, 0)]
        );
        let best = Node::DisMax {
            queries: vec![leaf(0, 1), leaf(1, 1)],
            tie: 0.5.into(),
            boost: 1.0.into(),
        };
        assert_eq!(found(best), [(1, 2.5, 0), (2, 4.0, 0)]);
        let demoted = Node::Boosting {
            positive: Box::new(leaf(0, 1)),
            negative: Box::new(leaf(1, 1)),
            factor: 0.25.into(),
            boost: 1.0.into(),
        };
        assert_eq!(found(demoted), [(1, 0.25, 0), (2, 4.0, 0)]);
    }
}
