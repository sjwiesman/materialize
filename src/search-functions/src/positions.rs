// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Queries over the positions of terms in one field of one document.
//!
//! The tokens of a document are in the order of their positions. A token is the bytes of its
//! term. An empty token is a position without a term. A token `[0]` separates two values of the
//! field. A token of 0 and a term has the position of the token before it.

mod interval;
mod phrase;
mod span;

use std::cell::RefCell;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::cache::Cache;
use crate::pattern::{Matcher, TermPattern};
use interval::{Relation, Source};
use phrase::Slot;
use span::Node;

const MAX_DEPTH: usize = 40;
const MAX_CLAUSES: usize = 1024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Positional {
    pub query: PositionQuery,
    /// How many positions lie between two values of the field.
    pub gap: u32,
    pub k1: f64,
    pub b: f64,
    pub norms: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum PositionQuery {
    /// `any` of a term are alternatives at the same position.
    Phrase {
        terms: Vec<PhraseTerm>,
        slop: u32,
    },
    Span(Span),
    Intervals(Intervals),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PhraseTerm {
    pub position: u32,
    pub any: Vec<TermPattern>,
}

/// OpenSearch refuses a boost on a span inside of another, so there is none here.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Span {
    Term(String),
    Multi(TermPattern),
    /// Only valid as a clause of an ordered [`Span::Near`].
    Gap(u32),
    Near {
        clauses: Vec<Span>,
        slop: i32,
        in_order: bool,
    },
    First {
        inner: Box<Span>,
        end: i32,
    },
    Or(Vec<Span>),
    Not {
        include: Box<Span>,
        exclude: Box<Span>,
        pre: i32,
        post: i32,
    },
    Containing {
        big: Box<Span>,
        little: Box<Span>,
    },
    Within {
        big: Box<Span>,
        little: Box<Span>,
    },
}

/// A negative `max_gaps` is no limit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Intervals {
    Match {
        terms: Vec<PhraseTerm>,
        max_gaps: i32,
        ordered: bool,
        filter: Option<Box<Filter>>,
    },
    /// A prefix, a wildcard, a regular expression, a fuzzy or an exact term.
    Pattern(TermPattern),
    AnyOf {
        intervals: Vec<Intervals>,
        filter: Option<Box<Filter>>,
    },
    AllOf {
        intervals: Vec<Intervals>,
        max_gaps: i32,
        ordered: bool,
        filter: Option<Box<Filter>>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Filter {
    pub rule: Rule,
    pub by: Intervals,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rule {
    After,
    Before,
    ContainedBy,
    Containing,
    NotContainedBy,
    NotContaining,
    NotOverlapping,
    Overlapping,
}

/// A condition on the terms of a document that every match meets.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Candidate {
    Pattern(TermPattern),
    All(Vec<Candidate>),
    Any(Vec<Candidate>),
}

impl Positional {
    pub fn check(&self) -> Result<(), String> {
        Plan::new(self).map(|_| ())
    }
}

/// A [`Positional`] that is ready to evaluate.
struct Plan {
    matchers: Vec<Matcher>,
    query: Query,
    gap: i64,
    k1: f64,
    b: f64,
    norms: bool,
}

/// A query whose patterns are numbers of matchers.
enum Query {
    Phrase { terms: Vec<Term>, slop: u32 },
    Span(Node),
    Intervals { source: Source, min_extent: i64 },
}

struct Term {
    position: i64,
    any: Vec<usize>,
    word: Option<String>,
}

/// Numbers the distinct patterns of a query.
#[derive(Default)]
struct Patterns {
    numbers: BTreeMap<TermPattern, usize>,
    matchers: Vec<Matcher>,
    depth: usize,
    clauses: usize,
}

impl Patterns {
    fn number(&mut self, pattern: &TermPattern) -> Result<usize, String> {
        if let Some(number) = self.numbers.get(pattern) {
            return Ok(*number);
        }
        self.matchers.push(Matcher::new(pattern)?);
        self.numbers
            .insert(pattern.clone(), self.matchers.len() - 1);
        Ok(self.matchers.len() - 1)
    }

    fn nested<T>(&mut self, of: impl FnOnce(&mut Self) -> Result<T, String>) -> Result<T, String> {
        self.depth += 1;
        self.clauses += 1;
        if self.depth > MAX_DEPTH {
            return Err(format!("a query has more than {MAX_DEPTH} levels"));
        }
        if self.clauses > MAX_CLAUSES {
            return Err(format!("a query has more than {MAX_CLAUSES} clauses"));
        }
        let result = of(self)?;
        self.depth -= 1;
        Ok(result)
    }

    fn span(&mut self, span: &Span) -> Result<Node, String> {
        self.nested(|own| {
            Ok(match span {
                Span::Term(text) => {
                    let text = text.clone();
                    Node::Term(own.number(&TermPattern::Exact { text })?)
                }
                Span::Multi(pattern) => Node::Term(own.number(pattern)?),
                Span::Gap(width) => Node::Gap((*width).into()),
                Span::Near {
                    clauses,
                    slop,
                    in_order,
                } => {
                    let gaps = clauses.iter().filter(|c| matches!(c, Span::Gap(_))).count();
                    if gaps == clauses.len() {
                        return Err("span_near needs a clause that is not a gap".to_owned());
                    }
                    if gaps > 0 && !in_order {
                        return Err("Gaps can only be added to ordered near queries".to_owned());
                    }
                    if let [clause] = &clauses[..] {
                        return own.span(clause);
                    }
                    let nodes = clauses.iter().map(|clause| own.span(clause));
                    let nodes = nodes.collect::<Result<_, _>>()?;
                    if *in_order {
                        Node::Ordered(nodes, (*slop).into())
                    } else {
                        Node::Unordered(nodes, (*slop).into())
                    }
                }
                Span::First { inner, end } => {
                    Node::First(Box::new(own.inner_span(inner)?), (*end).into())
                }
                Span::Or(clauses) => {
                    let nodes = clauses.iter().map(|clause| own.inner_span(clause));
                    Node::Or(nodes.collect::<Result<_, _>>()?)
                }
                Span::Not {
                    include,
                    exclude,
                    pre,
                    post,
                } => Node::Not {
                    include: Box::new(own.inner_span(include)?),
                    exclude: Box::new(own.inner_span(exclude)?),
                    pre: (*pre).into(),
                    post: (*post).into(),
                },
                Span::Containing { big, little } => Node::Containing(
                    Box::new(own.inner_span(big)?),
                    Box::new(own.inner_span(little)?),
                ),
                Span::Within { big, little } => Node::Within(
                    Box::new(own.inner_span(big)?),
                    Box::new(own.inner_span(little)?),
                ),
            })
        })
    }

    fn inner_span(&mut self, span: &Span) -> Result<Node, String> {
        match span {
            Span::Gap(_) => Err("a gap can only be a clause of span_near".to_owned()),
            span => self.span(span),
        }
    }

    fn intervals(&mut self, intervals: &Intervals) -> Result<Source, String> {
        self.nested(|own| {
            let (source, filter) = match intervals {
                Intervals::Pattern(pattern) => return Ok(Source::Term(own.number(pattern)?)),
                Intervals::Match {
                    terms,
                    max_gaps,
                    ordered,
                    filter,
                } => {
                    let mut sources = Vec::new();
                    let mut before = -1;
                    for term in terms {
                        let any = term.any.iter().map(|p| own.number(p).map(Source::Term));
                        let any = Source::or(any.collect::<Result<Vec<_>, _>>()?);
                        let position = i64::from(term.position);
                        let holes = position - before - 1;
                        before = position;
                        if holes < 0 {
                            return Err("the terms are not in the order of positions".to_owned());
                        }
                        // OpenSearch does not look at the position of a single word.
                        let single = terms.len() == 1 && term.any.len() == 1;
                        sources.push(if holes == 0 || single {
                            any
                        } else {
                            any.extend(holes, 0)
                        });
                    }
                    (combined(sources, *max_gaps, *ordered)?, filter)
                }
                Intervals::AnyOf { intervals, filter } => {
                    let sources = intervals.iter().map(|inner| own.intervals(inner));
                    (Source::or(sources.collect::<Result<Vec<_>, _>>()?), filter)
                }
                Intervals::AllOf {
                    intervals,
                    max_gaps,
                    ordered,
                    filter,
                } => {
                    let sources = intervals.iter().map(|inner| own.intervals(inner));
                    let sources = sources.collect::<Result<_, _>>()?;
                    (combined(sources, *max_gaps, *ordered)?, filter)
                }
            };
            let Some(filter) = filter else {
                return Ok(source);
            };
            let by = own.intervals(&filter.by)?;
            match filter.rule {
                Rule::After => source.after(by),
                Rule::Before => source.before(by),
                Rule::ContainedBy => source.filter(Relation::ContainedBy, by),
                Rule::Containing => source.filter(Relation::Containing, by),
                Rule::NotContainedBy => source.filter(Relation::NotContainedBy, by),
                Rule::NotContaining => source.filter(Relation::NotContaining, by),
                Rule::NotOverlapping => source.filter(Relation::NotOverlapping, by),
                Rule::Overlapping => source.filter(Relation::Overlapping, by),
            }
        })
    }
}

fn combined(mut sources: Vec<Source>, max_gaps: i32, ordered: bool) -> Result<Source, String> {
    match sources.len() {
        0 => return Ok(Source::or([])),
        1 => return Ok(sources.remove(0)),
        _ => {}
    }
    if max_gaps == 0 && ordered {
        return Source::block(sources);
    }
    let source = if ordered {
        Source::ordered(sources)
    } else {
        Source::unordered(sources)
    };
    if max_gaps < 0 {
        Ok(source)
    } else {
        source.max_gaps(max_gaps.into())
    }
}

impl Plan {
    fn new(positional: &Positional) -> Result<Plan, String> {
        let Positional { k1, b, .. } = *positional;
        if !(k1 >= 0.0 && k1.is_finite()) {
            return Err(format!(
                "illegal k1 value: {k1}, must be a non-negative finite value"
            ));
        }
        if !(0.0..=1.0).contains(&b) {
            return Err(format!("illegal b value: {b}, must be between 0 and 1"));
        }
        let mut patterns = Patterns::default();
        let query = match &positional.query {
            PositionQuery::Phrase { terms, slop } => {
                if terms.len() > MAX_CLAUSES {
                    return Err(format!("a phrase has more than {MAX_CLAUSES} terms"));
                }
                let terms = terms.iter().map(|term| {
                    let any = term.any.iter().map(|pattern| patterns.number(pattern));
                    Ok(Term {
                        position: term.position.into(),
                        any: any.collect::<Result<_, String>>()?,
                        word: match &term.any[..] {
                            [TermPattern::Exact { text }] => Some(text.clone()),
                            _ => None,
                        },
                    })
                });
                Query::Phrase {
                    terms: terms.collect::<Result<_, String>>()?,
                    slop: *slop,
                }
            }
            PositionQuery::Span(span) => Query::Span(patterns.inner_span(span)?),
            PositionQuery::Intervals(intervals) => {
                let source = patterns.intervals(intervals)?;
                Query::Intervals {
                    min_extent: source.min_extent(),
                    source,
                }
            }
        };
        Ok(Plan {
            matchers: patterns.matchers,
            query,
            gap: positional.gap.into(),
            k1,
            b,
            norms: positional.norms,
        })
    }

    fn weight(&self) -> usize {
        let query = match &self.query {
            Query::Intervals { source, .. } => 64 * source.size(),
            _ => 0,
        };
        query + self.matchers.iter().map(Matcher::weight).sum::<usize>()
    }

    fn evaluate(&self, mean_length: f64, tokens: &[&[u8]]) -> f64 {
        let mut length = 0u32;
        let mut position = -1i64;
        // The positions of each matcher, and for phrases also the numbers of the tokens.
        let mut lists = vec![Vec::new(); self.matchers.len()];
        let mut numbers = vec![Vec::new(); self.matchers.len()];
        for (number, token) in tokens.iter().enumerate() {
            let term = match token {
                [0] => {
                    position += self.gap;
                    continue;
                }
                [0, term @ ..] => {
                    position = position.max(0);
                    term
                }
                term => {
                    position += 1;
                    if term.is_empty() {
                        continue;
                    }
                    length = length.saturating_add(1);
                    term
                }
            };
            for (i, matcher) in self.matchers.iter().enumerate() {
                if matcher.matches(term) > 0.0 {
                    lists[i].push(position);
                    numbers[i].push(number);
                }
            }
        }
        let frequency = match &self.query {
            Query::Phrase { terms, slop } => {
                let slots = terms.iter().map(|term| {
                    let mut found: Vec<_> = term
                        .any
                        .iter()
                        .flat_map(|i| lists[*i].iter().copied().zip(numbers[*i].iter().copied()))
                        .collect();
                    found.sort_unstable();
                    found.dedup();
                    let (at, tokens) = found.into_iter().unzip();
                    Slot {
                        offset: term.position,
                        at,
                        tokens,
                        word: term.word.as_deref(),
                    }
                });
                phrase::frequency(&slots.collect::<Vec<_>>(), *slop)
            }
            Query::Span(node) => span::frequency(&span::find(node, &lists)),
            Query::Intervals { source, min_extent } => {
                for (list, matcher) in lists.iter_mut().zip(&self.matchers) {
                    // Different terms of a pattern at a position are one interval.
                    if !matcher.is_exact() {
                        list.dedup();
                    }
                }
                let frequency = interval::frequency(&source.find(&lists), *min_extent);
                let frequency = f64::from(frequency);
                return frequency / (frequency + 1.0);
            }
        };
        if frequency <= 0.0 {
            return 0.0;
        }
        let length = if self.norms { quantized(length) } else { 1 };
        let relative = if mean_length > 0.0 {
            f64::from(length) / mean_length
        } else {
            1.0
        };
        let frequency = f64::from(frequency);
        frequency / (frequency + self.k1 * (1.0 - self.b + self.b * relative))
    }
}

/// The length with the precision that Lucene keeps. It is exact below 40 and has four significant
/// bits of what exceeds 24 from there on.
fn quantized(length: u32) -> u32 {
    match length.checked_sub(24) {
        Some(more) if more >= 16 => {
            let shift = more.ilog2() - 3;
            ((more >> shift) << shift) + 24
        }
        _ => length,
    }
}

impl Candidate {
    fn all(mut list: Vec<Candidate>) -> Candidate {
        if list.len() == 1 {
            return list.remove(0);
        }
        Candidate::All(list)
    }

    fn any(mut list: Vec<Candidate>) -> Candidate {
        if list.len() == 1 {
            return list.remove(0);
        }
        Candidate::Any(list)
    }

    fn terms(terms: &[PhraseTerm]) -> Candidate {
        let mut list = Vec::new();
        for term in terms {
            let any = term.any.iter().cloned().map(Candidate::Pattern);
            let any = Candidate::any(any.collect());
            if !list.contains(&any) {
                list.push(any);
            }
        }
        match list.len() {
            0 => Candidate::Any(list),
            _ => Candidate::all(list),
        }
    }

    fn span(span: &Span) -> Candidate {
        match span {
            Span::Term(text) => Candidate::Pattern(TermPattern::Exact { text: text.clone() }),
            Span::Multi(pattern) => Candidate::Pattern(pattern.clone()),
            Span::Gap(_) => Candidate::All(Vec::new()),
            Span::Near { clauses, .. } => {
                let clauses = clauses.iter().filter(|c| !matches!(c, Span::Gap(_)));
                Candidate::all(clauses.map(Candidate::span).collect())
            }
            Span::First { inner, .. } => Candidate::span(inner),
            Span::Or(clauses) => Candidate::any(clauses.iter().map(Candidate::span).collect()),
            Span::Not { include, .. } => Candidate::span(include),
            Span::Containing { big, little } | Span::Within { big, little } => {
                Candidate::All(vec![Candidate::span(big), Candidate::span(little)])
            }
        }
    }

    fn intervals(intervals: &Intervals) -> Candidate {
        let each = |inner: &[Intervals]| inner.iter().map(Candidate::intervals).collect();
        let (own, filter) = match intervals {
            Intervals::Pattern(pattern) => return Candidate::Pattern(pattern.clone()),
            Intervals::Match { terms, filter, .. } => (Candidate::terms(terms), filter),
            Intervals::AnyOf { intervals, filter } => (Candidate::any(each(intervals)), filter),
            Intervals::AllOf {
                intervals, filter, ..
            } => match intervals.len() {
                0 => (Candidate::Any(Vec::new()), filter),
                _ => (Candidate::all(each(intervals)), filter),
            },
        };
        match filter {
            Some(filter) if filter.rule.needs_reference() => {
                Candidate::All(vec![own, Candidate::intervals(&filter.by)])
            }
            _ => own,
        }
    }
}

impl Rule {
    fn needs_reference(self) -> bool {
        !matches!(
            self,
            Rule::NotContainedBy | Rule::NotContaining | Rule::NotOverlapping
        )
    }
}

pub fn candidates(query: &PositionQuery) -> Candidate {
    match query {
        PositionQuery::Phrase { terms, .. } => Candidate::terms(terms),
        PositionQuery::Span(span) => Candidate::span(span),
        PositionQuery::Intervals(intervals) => Candidate::intervals(intervals),
    }
}

/// The patterns whose terms' idf make up the weight of the query. A phrase counts a term as often
/// as it has it. A span query counts each distinct term once, also if several patterns match it.
/// The weight of intervals is 1, and they have none.
pub fn terms(query: &PositionQuery) -> Vec<TermPattern> {
    fn collect(span: &Span, terms: &mut Vec<TermPattern>) {
        let pattern = match span {
            Span::Term(text) => TermPattern::Exact { text: text.clone() },
            Span::Multi(pattern) => pattern.clone(),
            Span::Gap(_) => return,
            Span::Near { clauses, .. } | Span::Or(clauses) => {
                return clauses.iter().for_each(|clause| collect(clause, terms));
            }
            Span::First { inner, .. } => return collect(inner, terms),
            Span::Not { include, .. } => return collect(include, terms),
            Span::Containing { big, little } | Span::Within { big, little } => {
                collect(big, terms);
                return collect(little, terms);
            }
        };
        if !terms.contains(&pattern) {
            terms.push(pattern);
        }
    }
    match query {
        PositionQuery::Phrase { terms, .. } => {
            terms.iter().flat_map(|term| term.any.clone()).collect()
        }
        PositionQuery::Span(span) => {
            let mut terms = Vec::new();
            collect(span, &mut terms);
            terms
        }
        PositionQuery::Intervals(_) => Vec::new(),
    }
}

thread_local! {
    static PLANS: RefCell<Cache<Option<Plan>>> = const { RefCell::new(Cache::new()) };
}

/// Evaluates a [`Positional`] as JSON. 0 is no match, else the result times the sum of the idf of
/// [`terms`] is the score. The length of the document counts its terms, but not those at the
/// position of another.
pub fn positions(code: &[u8], mean_length: f64, tokens: &[&[u8]]) -> f64 {
    let plan = PLANS.with_borrow_mut(|plans| {
        plans.get(code, |code| {
            let positional = serde_json::from_slice::<Positional>(code).ok();
            let plan = positional.and_then(|positional| Plan::new(&positional).ok());
            let weight = plan.as_ref().map_or(0, Plan::weight);
            (plan, weight)
        })
    });
    plan.as_ref()
        .as_ref()
        .map_or(0.0, |plan| plan.evaluate(mean_length, tokens))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exact(text: &str) -> TermPattern {
        TermPattern::Exact {
            text: text.to_owned(),
        }
    }

    fn phrase(terms: &[&str]) -> Vec<PhraseTerm> {
        let term = |(position, text): (usize, &&str)| PhraseTerm {
            position: u32::try_from(position).unwrap(),
            any: vec![exact(text)],
        };
        terms.iter().enumerate().map(term).collect()
    }

    /// Without the length of the document or saturation to look through, the result is the
    /// frequency over itself plus one.
    fn frequency(query: PositionQuery, text: &str) -> f64 {
        let positional = Positional {
            query,
            gap: 100,
            k1: 1.0,
            b: 0.0,
            norms: true,
        };
        let code = serde_json::to_vec(&positional).unwrap();
        // `|` is where the next value of the field starts.
        let tokens: Vec<&[u8]> = text
            .split(' ')
            .map(|word| {
                if word == "|" {
                    &b"\0"[..]
                } else {
                    word.as_bytes()
                }
            })
            .collect();
        let score = positions(&code, 5.0, &tokens);
        (score / (1.0 - score) * 1e6).round() / 1e6
    }

    #[mz_ore::test]
    fn phrases() {
        for (text, slop, expected) in [
            ("a b x a b", 0, 2.0),
            ("a x b", 0, 0.0),
            ("a x b", 1, 0.5),
            ("b a", 1, 0.0),
            ("b a", 2, 0.333333),
            ("a | b", 5, 0.0),
            ("a | b", 100, 0.009901),
        ] {
            let terms = phrase(&["a", "b"]);
            let query = PositionQuery::Phrase { terms, slop };
            assert_eq!(frequency(query, text), expected, "{text} {slop}");
        }
    }

    #[mz_ore::test]
    fn spans() {
        let term = |text: &str| Span::Term(text.to_owned());
        let near = |slop, in_order| Span::Near {
            clauses: vec![term("a"), term("b")],
            slop,
            in_order,
        };
        let not = Span::Not {
            include: Box::new(term("a")),
            exclude: Box::new(term("b")),
            pre: 0,
            post: 1,
        };
        for (span, text, matches) in [
            (near(0, true), "x a b", true),
            (near(0, true), "b a", false),
            (near(0, false), "b a", true),
            (near(1, true), "a x x b", false),
            (not.clone(), "a b", false),
            (not, "a x b", true),
            (
                Span::First {
                    inner: Box::new(term("b")),
                    end: 2,
                },
                "a b",
                true,
            ),
            (
                Span::First {
                    inner: Box::new(term("b")),
                    end: 1,
                },
                "a b",
                false,
            ),
        ] {
            let found = frequency(PositionQuery::Span(span.clone()), text) > 0.0;
            assert_eq!(found, matches, "{span:?} {text}");
        }
    }

    #[mz_ore::test]
    fn intervals() {
        let all = |max_gaps, ordered, rule: Option<Rule>| Intervals::Match {
            terms: phrase(&["a", "b"]),
            max_gaps,
            ordered,
            filter: rule.map(|rule| {
                Box::new(Filter {
                    rule,
                    by: Intervals::Pattern(exact("x")),
                })
            }),
        };
        for (query, text, matches) in [
            (all(0, true, None), "a b", true),
            (all(0, true, None), "a x b", false),
            (all(-1, true, None), "a x x x b", true),
            (all(-1, true, None), "b a", false),
            (all(-1, false, None), "b a", true),
            (all(-1, true, Some(Rule::NotContaining)), "a x b", false),
            (all(-1, true, Some(Rule::Containing)), "a x b", true),
            (all(-1, true, Some(Rule::Before)), "a b x", true),
            (all(-1, true, Some(Rule::After)), "a b x", false),
        ] {
            let found = frequency(PositionQuery::Intervals(query.clone()), text) > 0.0;
            assert_eq!(found, matches, "{query:?} {text}");
        }
    }

    #[mz_ore::test]
    fn deep_and_wide_queries_are_refused() {
        let mut span = Span::Term("a".to_owned());
        for _ in 0..100 {
            span = Span::Or(vec![span]);
        }
        let positional = |query| Positional {
            query,
            gap: 100,
            k1: 1.2,
            b: 0.75,
            norms: true,
        };
        assert!(positional(PositionQuery::Span(span)).check().is_err());
        let wide = Span::Or(vec![Span::Term("a".to_owned()); 5000]);
        assert!(positional(PositionQuery::Span(wide)).check().is_err());
        assert_eq!(positions(b"garbage", 1.0, &[b"a"]), 0.0);
        // Many ways to match, of which not all can be tried.
        let near = Span::Near {
            clauses: vec![Span::Term("a".to_owned()); 30],
            slop: 1000,
            in_order: false,
        };
        let code = serde_json::to_vec(&positional(PositionQuery::Span(near))).unwrap();
        positions(&code, 1.0, &[&b"a"[..]; 2000]);
    }
}
