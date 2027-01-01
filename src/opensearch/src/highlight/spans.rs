// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Spans of tokens, as Lucene's `Spans` enumerate them, with the tokens that each is made of.

use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

use mz_search_functions::pattern::{Matcher, TermPattern};
use mz_search_functions::positions::{PhraseTerm, Span};

use super::text::Token;

const END: i64 = i64::MAX;

#[derive(Debug)]
pub enum Node {
    Term(String),
    Matching(Matcher),
    Gap(i64),
    Ordered(Vec<Node>, i64),
    Unordered(Vec<Node>, i64),
    First(Box<Node>, i64),
    Or(Vec<Node>),
    Not {
        include: Box<Node>,
        exclude: Box<Node>,
        pre: i64,
        post: i64,
    },
    /// The big spans that contain a little one.
    Containing(Box<Node>, Box<Node>),
    /// The little spans that are within a big one.
    Within(Box<Node>, Box<Node>),
}

impl Node {
    pub fn term(pattern: &TermPattern) -> Result<Node, String> {
        Ok(match pattern {
            TermPattern::Exact { text } => Node::Term(text.clone()),
            pattern => Node::Matching(Matcher::new(pattern)?),
        })
    }

    pub fn phrase(terms: &[PhraseTerm], slop: u32) -> Result<Node, String> {
        let mut slots: BTreeMap<u32, Vec<Node>> = BTreeMap::new();
        for term in terms {
            let any = term.any.iter().map(Node::term);
            let any = any.collect::<Result<Vec<_>, _>>()?;
            slots.entry(term.position).or_default().extend(any);
        }
        let mut positions = slots.keys().copied();
        let first = positions.next().unwrap_or(0);
        let last = positions.next_back().unwrap_or(first);
        let holes = i64::from(last - first) + 1 - i64::try_from(slots.len()).unwrap_or(0);
        let mut nodes: Vec<_> = slots.into_values().map(Node::or).collect();
        Ok(match nodes.len() {
            1 => nodes.remove(0),
            _ if slop == 0 => Node::Ordered(nodes, holes),
            _ => Node::Unordered(nodes, i64::from(slop) + holes),
        })
    }

    fn or(mut nodes: Vec<Node>) -> Node {
        match nodes.len() {
            1 => nodes.remove(0),
            _ => Node::Or(nodes),
        }
    }

    pub fn span(span: &Span) -> Result<Node, String> {
        let boxed = |span: &Span| Node::span(span).map(Box::new);
        let all = |spans: &[Span]| spans.iter().map(Node::span).collect::<Result<Vec<_>, _>>();
        Ok(match span {
            Span::Term(text) => Node::Term(text.clone()),
            Span::Multi(pattern) => Node::Matching(Matcher::new(pattern)?),
            Span::Gap(width) => Node::Gap((*width).into()),
            Span::Near {
                clauses,
                slop,
                in_order,
            } => {
                let mut nodes = all(clauses)?;
                match nodes.len() {
                    1 => nodes.remove(0),
                    _ if *in_order => Node::Ordered(nodes, (*slop).into()),
                    _ => Node::Unordered(nodes, (*slop).into()),
                }
            }
            Span::First { inner, end } => Node::First(boxed(inner)?, (*end).into()),
            Span::Or(clauses) => Node::Or(all(clauses)?),
            Span::Not {
                include,
                exclude,
                pre,
                post,
            } => Node::Not {
                include: boxed(include)?,
                exclude: boxed(exclude)?,
                pre: (*pre).into(),
                post: (*post).into(),
            },
            Span::Containing { big, little } => Node::Containing(boxed(big)?, boxed(little)?),
            Span::Within { big, little } => Node::Within(boxed(big)?, boxed(little)?),
        })
    }

    /// Calls `each` on every term and matcher that this looks for.
    fn visit<'a>(&'a self, each: &mut impl FnMut(&'a Node)) {
        match self {
            Node::Term(_) | Node::Matching(_) => each(self),
            Node::Gap(_) => (),
            Node::Ordered(nodes, _) | Node::Unordered(nodes, _) | Node::Or(nodes) => {
                nodes.iter().for_each(|node| node.visit(each));
            }
            Node::First(inner, _) => inner.visit(each),
            Node::Not { include, .. } => include.visit(each),
            Node::Containing(big, little) | Node::Within(big, little) => {
                big.visit(each);
                little.visit(each);
            }
        }
    }

    /// The terms that this names.
    pub fn named<'a>(&'a self, terms: &mut BTreeSet<&'a str>) {
        self.visit(&mut |node| {
            if let Node::Term(text) = node {
                terms.insert(text);
            }
        });
    }

    /// Whether this looks for a token.
    pub fn names(&self, token: &Token) -> bool {
        let mut names = false;
        self.visit(&mut |node| {
            names |= match node {
                Node::Term(text) => token.term == *text,
                Node::Matching(matcher) => token.matches(matcher),
                _ => false,
            }
        });
        names
    }

    /// Whether each pattern has a word that meets it.
    pub fn has_words(&self, tokens: &[Token]) -> bool {
        let mut has = true;
        self.visit(&mut |node| {
            if let Node::Matching(matcher) = node {
                has &= tokens.iter().any(|token| token.matches(matcher));
            }
        });
        has
    }

    /// The terms that this names, and those of the tokens that meet its patterns.
    pub fn terms<'a>(&'a self, tokens: &'a [Token], terms: &mut BTreeSet<&'a str>) {
        self.visit(&mut |node| match node {
            Node::Term(text) => {
                terms.insert(text);
            }
            Node::Matching(matcher) => {
                let found = tokens.iter().filter(|token| token.matches(matcher));
                terms.extend(found.map(|token| token.term.as_str()));
            }
            _ => (),
        });
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Found {
    pub start: i64,
    pub end: i64,
    /// The numbers of the tokens.
    pub tokens: Vec<usize>,
}

/// Walks a list. It is before the first span at first, and at [`END`] after the last.
struct Cursor {
    spans: Vec<Found>,
    next: usize,
    /// A gap is at any position that it is asked for.
    gap: Option<(i64, i64)>,
}

impl Cursor {
    fn new(spans: Vec<Found>) -> Cursor {
        Cursor {
            spans,
            next: 0,
            gap: None,
        }
    }

    fn current(&self) -> Option<&Found> {
        self.spans.get(self.next.checked_sub(1)?)
    }

    fn bounds(&self) -> (i64, i64) {
        match (self.gap, self.current()) {
            (Some((at, width)), _) => (at, at.saturating_add(width)),
            (None, Some(span)) => (span.start, span.end),
            (None, None) if self.next == 0 => (-1, -1),
            (None, None) => (END, END),
        }
    }

    fn start(&self) -> i64 {
        self.bounds().0
    }

    fn end(&self) -> i64 {
        self.bounds().1
    }

    fn tokens(&self) -> impl Iterator<Item = usize> + '_ {
        self.current()
            .into_iter()
            .flat_map(|span| &span.tokens)
            .copied()
    }

    /// The start of the next span.
    fn advance(&mut self) -> i64 {
        match &mut self.gap {
            Some((at, _)) => *at += 1,
            None => self.next = (self.next + 1).min(self.spans.len() + 1),
        }
        self.start()
    }

    fn advance_to(&mut self, position: i64) -> i64 {
        match &mut self.gap {
            Some((at, _)) => *at = position,
            None => {
                while self.start() < position {
                    self.advance();
                }
            }
        }
        self.start()
    }
}

pub fn find(node: &Node, tokens: &[Token]) -> Vec<Found> {
    let leaves = |matches: &dyn Fn(&Token) -> bool| {
        let matching = tokens
            .iter()
            .enumerate()
            .filter(|(_, token)| matches(token));
        let mut found: Vec<_> = matching
            .map(|(i, token)| Found {
                start: token.position,
                end: token.position + 1,
                tokens: vec![i],
            })
            .collect();
        found.sort();
        found
    };
    match node {
        Node::Term(text) => leaves(&|token| token.term == *text),
        Node::Matching(matcher) => leaves(&|token| token.matches(matcher)),
        Node::Gap(_) => Vec::new(),
        Node::Ordered(nodes, slop) => ordered(nodes, *slop, tokens),
        Node::Unordered(nodes, slop) => {
            let mut found = Vec::new();
            for node in nodes {
                let spans = find(node, tokens);
                if spans.is_empty() {
                    return Vec::new();
                }
                found.push(Cursor::new(spans));
            }
            unordered(found, *slop)
        }
        Node::First(inner, end) => {
            let found = find(inner, tokens);
            let near = found.into_iter().take_while(|span| span.start < *end);
            near.filter(|span| span.end <= *end).collect()
        }
        Node::Or(nodes) => {
            let found = nodes.iter().flat_map(|node| find(node, tokens));
            let mut found: Vec<_> = found.collect();
            found.sort();
            found
        }
        Node::Not {
            include,
            exclude,
            pre,
            post,
        } => {
            let mut include = find(include, tokens);
            let exclude = find(exclude, tokens);
            if include.is_empty() || exclude.is_empty() {
                return include;
            }
            let mut exclude = Cursor::new(exclude);
            exclude.advance();
            include.retain(|span| {
                while exclude.end() <= span.start - pre {
                    exclude.advance();
                }
                exclude.start().saturating_sub(*post) >= span.end
            });
            include
        }
        Node::Containing(big, little) => {
            let mut found = find(big, tokens);
            let mut little = Cursor::new(find(little, tokens));
            found.retain_mut(|big| {
                let contains = little.advance_to(big.start) != END && big.end >= little.end();
                big.tokens.extend(little.tokens());
                contains
            });
            found
        }
        Node::Within(big, little) => {
            let mut found = find(little, tokens);
            let mut big = Cursor::new(find(big, tokens));
            found.retain_mut(|little| {
                while big.end() < little.end {
                    big.advance();
                }
                little.tokens.extend(big.tokens());
                big.start() <= little.start
            });
            found
        }
    }
}

fn ordered(nodes: &[Node], slop: i64, tokens: &[Token]) -> Vec<Found> {
    let mut last = 0;
    let mut cursors = Vec::new();
    for node in nodes {
        cursors.push(match node {
            Node::Gap(width) => Cursor {
                gap: Some((-1, *width)),
                ..Cursor::new(Vec::new())
            },
            node => {
                let found = find(node, tokens);
                let Some(end) = found.iter().map(|span| span.end).max() else {
                    return Vec::new();
                };
                last = last.max(end);
                Cursor::new(found)
            }
        });
    }
    let mut result = Vec::new();
    let Some((first, rest)) = cursors.split_first_mut() else {
        return result;
    };
    // A gap at the front never ends by itself.
    while first.advance() <= last {
        let mut width = 0i64;
        let mut before = first.end();
        for cursor in rest.iter_mut() {
            let start = cursor.advance_to(before);
            if start == END {
                return result;
            }
            width = width.saturating_add(start - before);
            before = cursor.end();
        }
        if width <= slop {
            let rest = rest.iter().flat_map(Cursor::tokens);
            result.push(Found {
                start: first.start(),
                end: before,
                tokens: first.tokens().chain(rest).collect(),
            });
        }
    }
    result
}

fn unordered(mut cursors: Vec<Cursor>, slop: i64) -> Vec<Found> {
    let length = |cursor: &Cursor| cursor.end() - cursor.start();
    let mut queue = BinaryHeap::new();
    let mut total = 0;
    let mut end = -1;
    for (i, cursor) in cursors.iter_mut().enumerate() {
        cursor.advance();
        queue.push(std::cmp::Reverse((cursor.bounds(), i)));
        end = end.max(cursor.end());
        total += length(cursor);
    }
    let mut result = Vec::new();
    while let Some(std::cmp::Reverse(((start, _), top))) = queue.pop() {
        if end - start - total <= slop {
            result.push(Found {
                start,
                end,
                tokens: cursors.iter().flat_map(Cursor::tokens).collect(),
            });
        }
        let cursor = &mut cursors[top];
        total -= length(cursor);
        if cursor.advance() == END {
            break;
        }
        total += length(cursor);
        end = end.max(cursor.end());
        queue.push(std::cmp::Reverse((cursor.bounds(), top)));
    }
    result
}
