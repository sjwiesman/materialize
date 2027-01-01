// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What a query looks for, as the highlighters see it.
//!
//! The highlighters of OpenSearch walk the query on their own, and each knows different kinds of
//! queries. So this keeps what tells these kinds apart, in the order that Lucene has them.

use std::collections::BTreeSet;

use mz_search_functions::pattern::{Matcher, TermPattern};
use mz_search_functions::positions::{Filter, Intervals, PhraseTerm, PositionQuery, Rule, Span};

use super::spans::Node;
use crate::error::{Error, Result};
use crate::functions::Combine;
use crate::query::{Leaf, Query};

#[derive(Debug)]
pub struct Wanted {
    pub field: usize,
    pub boost: f32,
    pub depth: Depth,
    pub what: What,
}

/// How much of a query a highlighter can see.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Depth {
    Open,
    /// Inside of `function_score`. The unified highlighter only finds the terms there.
    Function,
    /// All highlighters only find the terms, or nothing at all.
    Closed,
}

#[derive(Debug)]
pub enum What {
    Term(String),
    /// A term of `cross_fields`.
    Blended(String),
    /// Any of the terms of `terms`.
    Set(Vec<String>),
    Matching {
        label: String,
        matcher: Matcher,
    },
    Phrase {
        terms: Vec<PhraseTerm>,
        slop: u32,
        node: Node,
        /// If it ends with the start of a word, the phrase in front of that.
        rest: Option<Node>,
    },
    Span(Node),
    /// Parts of the query that highlighters do not know, but whose terms they can ask for.
    Unknown {
        terms: Vec<String>,
        matching: Vec<(String, Matcher)>,
    },
}

impl Wanted {
    /// All terms that this names.
    pub fn named<'a>(&'a self, terms: &mut BTreeSet<&'a str>) {
        match &self.what {
            What::Term(term) | What::Blended(term) => {
                terms.insert(term);
            }
            What::Set(set) if set.len() == 1 => terms.extend(set.iter().map(String::as_str)),
            What::Set(_) | What::Matching { .. } => (),
            What::Phrase { node, .. } | What::Span(node) => node.named(terms),
            What::Unknown { terms: own, .. } => terms.extend(own.iter().map(String::as_str)),
        }
    }
}

/// Everything that a query looks for, but for what must not be there.
pub fn collect(query: &Query) -> Result<Vec<Wanted>> {
    let mut collector = Collector {
        depth: Depth::Open,
        found: vec![],
    };
    collector.query(query, 1.0).map_err(Error::illegal)?;
    Ok(collector.found)
}

struct Collector {
    depth: Depth,
    found: Vec<Wanted>,
}

/// Lucene keeps boosts in single precision.
#[allow(clippy::as_conversions)]
fn single(boost: f64) -> f32 {
    boost as f32
}

fn matching(pattern: &TermPattern) -> std::result::Result<(String, Matcher), String> {
    Ok((format!("{pattern:?}"), Matcher::new(pattern)?))
}

impl Collector {
    fn add(&mut self, field: usize, boost: f32, what: What) {
        self.found.push(Wanted {
            field,
            boost,
            depth: self.depth,
            what,
        });
    }

    fn all(&mut self, queries: &[Query], boost: f32) -> std::result::Result<(), String> {
        queries
            .iter()
            .try_for_each(|query| self.query(query, boost))
    }

    fn query(&mut self, query: &Query, outer: f32) -> std::result::Result<(), String> {
        match query {
            Query::All(_) | Query::None => Ok(()),
            Query::Bool {
                must,
                filter,
                should,
                boost,
                ..
            } => {
                let boost = outer * single(*boost);
                self.all(must, boost)?;
                self.all(should, boost)?;
                self.all(filter, boost)
            }
            Query::DisMax { queries, boost, .. } => self.all(queries, outer * single(*boost)),
            Query::Constant(inner, boost) => {
                let boost = outer * single(*boost);
                if let Query::Leaf(Leaf::Words {
                    field,
                    words,
                    scored: false,
                    ..
                }) = &**inner
                {
                    let terms = words.iter().map(|word| match &word.pattern {
                        TermPattern::Exact { text } => Some(text.clone()),
                        _ => None,
                    });
                    if let Some(terms) = terms.collect::<Option<_>>() {
                        self.add(*field, boost, What::Set(terms));
                        return Ok(());
                    }
                }
                self.query(inner, boost)
            }
            Query::Boosting {
                positive, boost, ..
            } => self.query(positive, outer * single(*boost)),
            Query::Leaf(leaf) => self.leaf(leaf, outer),
        }
    }

    fn leaf(&mut self, leaf: &Leaf, outer: f32) -> std::result::Result<(), String> {
        match leaf {
            Leaf::Words { field, words, .. } => {
                for word in words {
                    let what = match &word.pattern {
                        TermPattern::Exact { text } if word.blend.is_some() => {
                            What::Blended(text.clone())
                        }
                        TermPattern::Exact { text } => What::Term(text.clone()),
                        // This is how `exists` asks for any term.
                        TermPattern::Prefix { text, fold: false } if text.is_empty() => continue,
                        pattern => {
                            let (label, matcher) = matching(pattern)?;
                            What::Matching { label, matcher }
                        }
                    };
                    self.add(*field, outer * single(word.boost), what);
                }
            }
            Leaf::Phrase {
                field,
                terms,
                prefix,
                boost,
            } => {
                let last = terms.len().saturating_sub(1);
                let terms = (0..).zip(terms).map(|(position, text)| {
                    let text = text.clone();
                    let any = match prefix {
                        Some(_) if usize::try_from(position) == Ok(last) => {
                            TermPattern::Prefix { text, fold: false }
                        }
                        _ => TermPattern::Exact { text },
                    };
                    PhraseTerm {
                        position,
                        any: vec![any],
                    }
                });
                self.phrase(*field, outer * single(*boost), terms.collect(), 0)?;
            }
            Leaf::Positions {
                field,
                query,
                boost,
            } => {
                let boost = outer * single(*boost);
                match &query.query {
                    PositionQuery::Phrase { terms, slop } => {
                        self.phrase(*field, boost, terms.clone(), *slop)?;
                    }
                    PositionQuery::Span(span) => {
                        // Lucene does not know this as a span.
                        let what = match span {
                            Span::Gap(_) => return Ok(()),
                            span => What::Span(Node::span(span)?),
                        };
                        self.add(*field, boost, what);
                    }
                    PositionQuery::Intervals(intervals) => {
                        let mut terms = vec![];
                        let mut matchers = vec![];
                        visit(intervals, &mut terms, &mut matchers)?;
                        self.add(
                            *field,
                            boost,
                            What::Unknown {
                                terms,
                                matching: matchers,
                            },
                        );
                    }
                }
            }
            Leaf::Combined {
                fields,
                terms,
                boost,
            } => {
                for (field, _) in fields {
                    let what = What::Unknown {
                        terms: terms.clone(),
                        matching: vec![],
                    };
                    self.add(*field, outer * single(*boost), what);
                }
            }
            Leaf::Computed(computed) => {
                let depth = match computed.combine {
                    Combine::Functions { .. } => Depth::Function,
                    Combine::Replace | Combine::AtLeast => Depth::Closed,
                    _ => return Ok(()),
                };
                let before = self.depth;
                self.depth = before.max(depth);
                self.query(&computed.query, outer * single(computed.boost))?;
                self.depth = before;
            }
            Leaf::Nested { query, boost, .. } => self.query(query, outer * single(*boost))?,
            Leaf::Column { .. }
            | Leaf::Parents { .. }
            | Leaf::Children { .. }
            | Leaf::Ids(..)
            | Leaf::Knn { .. } => (),
        }
        Ok(())
    }

    fn phrase(
        &mut self,
        field: usize,
        boost: f32,
        terms: Vec<PhraseTerm>,
        slop: u32,
    ) -> std::result::Result<(), String> {
        let node = Node::phrase(&terms, slop)?;
        let named = |term: &&PhraseTerm| {
            let mut any = term.any.iter();
            any.all(|pattern| matches!(pattern, TermPattern::Exact { .. }))
        };
        let rest: Vec<_> = terms.iter().filter(named).cloned().collect();
        let rest = match rest.len() {
            0 => None,
            count if count == terms.len() => None,
            _ => Some(Node::phrase(&rest, slop)?),
        };
        let what = What::Phrase {
            terms,
            slop,
            node,
            rest,
        };
        self.add(field, boost, what);
        Ok(())
    }
}

fn visit(
    intervals: &Intervals,
    terms: &mut Vec<String>,
    matchers: &mut Vec<(String, Matcher)>,
) -> std::result::Result<(), String> {
    let mut pattern = |pattern: &TermPattern| {
        match pattern {
            TermPattern::Exact { text } => terms.push(text.clone()),
            pattern => matchers.push(matching(pattern)?),
        }
        Ok::<_, String>(())
    };
    let filter = match intervals {
        Intervals::Pattern(own) => return pattern(own),
        Intervals::Match {
            terms: own, filter, ..
        } => {
            own.iter()
                .flat_map(|term| &term.any)
                .try_for_each(pattern)?;
            filter
        }
        Intervals::AnyOf { intervals, filter }
        | Intervals::AllOf {
            intervals, filter, ..
        } => {
            for inner in intervals {
                visit(inner, terms, matchers)?;
            }
            filter
        }
    };
    match filter.as_deref() {
        None
        | Some(Filter {
            rule: Rule::NotContainedBy | Rule::NotContaining | Rule::NotOverlapping,
            ..
        }) => Ok(()),
        Some(filter) => visit(&filter.by, terms, matchers),
    }
}
