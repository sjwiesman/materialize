// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Spans, as Lucene's `Spans` enumerate them.
//!
//! What a query gives does not depend on who asks, so each one returns the list of all of its
//! spans. No list is longer than all lists that it is made from.

use crate::heap::Heap;

const END: i64 = i64::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Found {
    pub start: i64,
    pub end: i64,
    /// What makes a match count less.
    pub width: i64,
}

/// A span query whose patterns are numbers of lists of positions.
#[derive(Clone, Debug)]
pub enum Node {
    Term(usize),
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

    fn bounds(&self) -> (i64, i64) {
        if let Some((at, width)) = self.gap {
            return (at, at.saturating_add(width));
        }
        match self.next.checked_sub(1) {
            None => (-1, -1),
            Some(at) => self
                .spans
                .get(at)
                .map_or((END, END), |span| (span.start, span.end)),
        }
    }

    fn start(&self) -> i64 {
        self.bounds().0
    }

    fn end(&self) -> i64 {
        self.bounds().1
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

pub fn find(node: &Node, lists: &[Vec<i64>]) -> Vec<Found> {
    match node {
        Node::Term(list) => {
            let spans = lists[*list].iter().map(|at| Found {
                start: *at,
                end: at + 1,
                width: 0,
            });
            spans.collect()
        }
        Node::Gap(_) => Vec::new(),
        Node::Ordered(nodes, slop) => ordered(nodes, *slop, lists),
        Node::Unordered(nodes, slop) => {
            let mut found = Vec::new();
            for node in nodes {
                found.push(Cursor::new(find(node, lists)));
                if found.last().is_some_and(|c| c.spans.is_empty()) {
                    return Vec::new();
                }
            }
            unordered(found, *slop)
        }
        Node::First(inner, end) => {
            let found = find(inner, lists);
            let near = found.into_iter().take_while(|span| span.start < *end);
            near.filter(|span| span.end <= *end).collect()
        }
        Node::Or(nodes) => {
            let mut found: Vec<_> = nodes.iter().flat_map(|node| find(node, lists)).collect();
            found.sort();
            found
        }
        Node::Not {
            include,
            exclude,
            pre,
            post,
        } => {
            let mut include = find(include, lists);
            if include.is_empty() {
                return include;
            }
            let exclude = find(exclude, lists);
            if exclude.is_empty() {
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
            let mut found = find(big, lists);
            let mut little = Cursor::new(find(little, lists));
            found.retain(|big| little.advance_to(big.start) != END && big.end >= little.end());
            found
        }
        Node::Within(big, little) => {
            let mut found = find(little, lists);
            let mut big = Cursor::new(find(big, lists));
            found.retain(|little| {
                while big.end() < little.end {
                    big.advance();
                }
                big.start() <= little.start
            });
            found
        }
    }
}

fn ordered(nodes: &[Node], slop: i64, lists: &[Vec<i64>]) -> Vec<Found> {
    let mut last = 0;
    let mut cursors = Vec::new();
    for node in nodes {
        cursors.push(match node {
            Node::Gap(width) => Cursor {
                gap: Some((-1, *width)),
                ..Cursor::new(Vec::new())
            },
            node => {
                let found = find(node, lists);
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
            result.push(Found {
                start: first.start(),
                end: before,
                width,
            });
        }
    }
    result
}

fn unordered(mut cursors: Vec<Cursor>, slop: i64) -> Vec<Found> {
    let less = |cursors: &[Cursor], a: usize, b: usize| cursors[a].bounds() < cursors[b].bounds();
    let length = |cursor: &Cursor| cursor.end() - cursor.start();
    let mut queue = Heap::default();
    let mut total = 0;
    let mut end = -1;
    for i in 0..cursors.len() {
        cursors[i].advance();
        queue.push(i, |a, b| less(&cursors, a, b));
        end = end.max(cursors[i].end());
        total += length(&cursors[i]);
    }
    let mut result = Vec::new();
    while let Some(top) = queue.top() {
        let start = cursors[top].start();
        if end - start - total <= slop {
            result.push(Found {
                start,
                end,
                width: end - start,
            });
        }
        total -= length(&cursors[top]);
        if cursors[top].advance() == END {
            break;
        }
        total += length(&cursors[top]);
        end = end.max(cursors[top].end());
        queue.update_top(|a, b| less(&cursors, a, b));
    }
    result
}

pub fn frequency(found: &[Found]) -> f32 {
    let mut frequency = 0.0f32;
    for span in found {
        // Lucene adds in double and keeps the sum in single precision.
        #[allow(clippy::as_conversions)]
        {
            frequency = (f64::from(frequency) + 1.0 / (1.0 + span.width as f64)) as f32;
        }
    }
    frequency
}
