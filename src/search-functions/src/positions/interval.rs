// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Intervals, as Lucene's `IntervalIterator`s enumerate them.
//!
//! What a source gives does not depend on who asks, so each one returns the list of all of its
//! intervals. Lucene first rewrites some queries so that a choice between intervals is at the top,
//! since the shortest interval inside may not be the one that a condition outside accepts. That
//! changes results, so it happens here too.

use std::collections::BTreeSet;

use crate::heap::Heap;

/// Java's largest `int`, which Lucene also uses for the end of an open interval.
const END: i64 = i32::MAX as i64;

/// As many as Lucene allows by default.
const MAX_CHOICES: usize = 1024;
/// How large all sources that one step makes may be together.
const MAX_SIZE: usize = 100_000;

const TOO_MANY: &str = "Too many disjunctions to expand";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Found {
    pub start: i64,
    pub end: i64,
    gaps: i64,
    /// How many positions this takes of an interval around it.
    width: i64,
}

impl Found {
    fn new(start: i64, end: i64, gaps: i64) -> Found {
        Found {
            start,
            end,
            gaps,
            width: end - start + 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Relation {
    ContainedBy,
    Containing,
    Overlapping,
    NotContainedBy,
    NotContaining,
    NotOverlapping,
}

/// Where intervals come from. Patterns are numbers of lists of positions.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Source {
    Term(usize),
    Or(BTreeSet<Source>),
    Ordered(Vec<Source>),
    Unordered(Vec<Source>),
    /// One directly after the other.
    Block(Vec<Source>),
    Repeat(Box<Source>, usize),
    MaxGaps(Box<Source>, i64),
    Extend {
        inner: Box<Source>,
        before: i64,
        after: i64,
    },
    /// The position before each interval.
    Preceding(Box<Source>),
    /// The position after each interval.
    Following(Box<Source>),
    Filter(Relation, Box<Source>, Box<Source>),
}

impl Source {
    pub fn or(sources: impl IntoIterator<Item = Source>) -> Source {
        let mut simple = BTreeSet::new();
        for source in sources {
            match source {
                Source::Or(inner) => simple.extend(inner),
                source => {
                    simple.insert(source);
                }
            }
        }
        match simple.len() {
            1 => simple.pop_first().unwrap_or(Source::Or(BTreeSet::new())),
            _ => Source::Or(simple),
        }
    }

    pub fn ordered(sources: Vec<Source>) -> Source {
        let mut counts: Vec<(Source, usize)> = Vec::new();
        for source in sources {
            match counts.last_mut() {
                Some((last, count)) if *last == source => *count += 1,
                _ => counts.push((source, 1)),
            }
        }
        Source::repeated(counts, Source::Ordered)
    }

    pub fn unordered(sources: Vec<Source>) -> Source {
        let mut counts: Vec<(Source, usize)> = Vec::new();
        for source in sources {
            match counts.iter_mut().find(|(other, _)| *other == source) {
                Some((_, count)) => *count += 1,
                None => counts.push((source, 1)),
            }
        }
        Source::repeated(counts, Source::Unordered)
    }

    fn repeated(counts: Vec<(Source, usize)>, of: impl Fn(Vec<Source>) -> Source) -> Source {
        let mut sources: Vec<_> = counts
            .into_iter()
            .map(|(source, count)| match count {
                1 => source,
                _ => Source::Repeat(Box::new(source), count),
            })
            .collect();
        match sources.len() {
            1 => sources.remove(0),
            _ => of(sources),
        }
    }

    pub fn block(sources: Vec<Source>) -> Result<Source, String> {
        let choices = expand(&sources, |sources| {
            let mut flat = Vec::new();
            for source in sources {
                match source {
                    Source::Block(inner) => flat.extend(inner),
                    source => flat.push(source),
                }
            }
            Source::Block(flat)
        })?;
        Ok(Source::or(choices))
    }

    pub fn max_gaps(self, max: i64) -> Result<Source, String> {
        let choices = self.choices()?;
        let limited = choices
            .into_iter()
            .map(|choice| Source::MaxGaps(Box::new(choice), max));
        Ok(Source::or(limited))
    }

    pub fn extend(self, before: i64, after: i64) -> Source {
        Source::Extend {
            inner: Box::new(self),
            before,
            after,
        }
    }

    pub fn before(self, reference: Source) -> Result<Source, String> {
        let preceding = Source::Preceding(Box::new(reference));
        self.filter(Relation::ContainedBy, preceding.extend(END, 0))
    }

    pub fn after(self, reference: Source) -> Result<Source, String> {
        let following = Source::Following(Box::new(reference));
        self.filter(Relation::ContainedBy, following.extend(0, END))
    }

    pub fn filter(self, relation: Relation, by: Source) -> Result<Source, String> {
        let filter = |own: &Source, by: &Source| {
            Source::Filter(relation, Box::new(own.clone()), Box::new(by.clone()))
        };
        Ok(match relation {
            Relation::ContainedBy | Relation::NotContainedBy => {
                let by = split(&by)?;
                limited(&by, by.len().saturating_mul(self.size()))?;
                Source::or(by.iter().map(|by| filter(&self, by)))
            }
            Relation::Containing | Relation::NotContaining => {
                let own = split(&self)?;
                limited(&own, own.len().saturating_mul(by.size()))?;
                Source::or(own.iter().map(|own| filter(own, &by)))
            }
            Relation::Overlapping | Relation::NotOverlapping => filter(&self, &by),
        })
    }

    fn children(&self) -> Vec<&Source> {
        match self {
            Source::Term(_) => Vec::new(),
            Source::Or(inner) => inner.iter().collect(),
            Source::Ordered(inner) | Source::Unordered(inner) | Source::Block(inner) => {
                inner.iter().collect()
            }
            Source::Repeat(inner, _)
            | Source::MaxGaps(inner, _)
            | Source::Extend { inner, .. }
            | Source::Preceding(inner)
            | Source::Following(inner) => vec![&**inner],
            Source::Filter(_, own, by) => vec![&**own, &**by],
        }
    }

    pub fn size(&self) -> usize {
        1 + self.children().into_iter().map(Source::size).sum::<usize>()
    }

    /// The fewest positions that an interval can have, as far as Lucene knows.
    pub fn min_extent(&self) -> i64 {
        match self {
            Source::Term(_) | Source::Preceding(_) | Source::Following(_) => 1,
            Source::Or(inner) => inner.iter().map(Source::min_extent).min().unwrap_or(END),
            Source::Ordered(inner) | Source::Unordered(inner) | Source::Block(inner) => {
                inner.iter().map(Source::min_extent).sum()
            }
            Source::Repeat(inner, _) | Source::MaxGaps(inner, _) => inner.min_extent(),
            Source::Extend {
                inner,
                before,
                after,
            } => (before + inner.min_extent() + after).min(END),
            Source::Filter(_, own, _) => own.min_extent(),
        }
    }

    /// Sources that together give the intervals of this one, and more that are not the shortest.
    fn choices(&self) -> Result<Vec<Source>, String> {
        let choices = match self {
            Source::Or(inner) => inner.iter().cloned().collect(),
            Source::Ordered(inner) => expand(inner, Source::Ordered)?,
            Source::Unordered(inner) => expand(inner, Source::Unordered)?,
            Source::Extend {
                inner,
                before,
                after,
            } => {
                let choices = inner.choices()?;
                let extended: BTreeSet<_> = choices
                    .into_iter()
                    .map(|choice| choice.extend(*before, *after))
                    .collect();
                extended.into_iter().collect()
            }
            Source::Filter(relation, own, by) => {
                let filter = |own: Source, by: Source| {
                    Source::Filter(*relation, Box::new(own), Box::new(by))
                };
                match relation {
                    Relation::ContainedBy => {
                        let by = split(by)?;
                        limited(&by, by.len().saturating_mul(own.size()))?;
                        by.into_iter()
                            .map(|by| filter((**own).clone(), by))
                            .collect()
                    }
                    Relation::Containing => {
                        let own = split(own)?;
                        limited(&own, own.len().saturating_mul(by.size()))?;
                        own.into_iter()
                            .map(|own| filter(own, (**by).clone()))
                            .collect()
                    }
                    Relation::Overlapping => {
                        expand(&[(**own).clone(), (**by).clone()], |mut pair| {
                            let by = pair.remove(1);
                            filter(pair.remove(0), by)
                        })?
                    }
                    _ => vec![self.clone()],
                }
            }
            _ => vec![self.clone()],
        };
        limited(&choices, 0)?;
        Ok(choices)
    }

    /// All intervals of the document, by their start.
    pub fn find(&self, lists: &[Vec<i64>]) -> Vec<Found> {
        match self {
            Source::Term(list) => lists[*list]
                .iter()
                .map(|at| Found::new(*at, *at, 0))
                .collect(),
            Source::Or(inner) => {
                let found = inner.iter().map(|source| source.find(lists));
                either(found.filter(|found| !found.is_empty()).collect())
            }
            Source::Ordered(inner) => all(inner, lists).map_or(Vec::new(), ordered),
            Source::Unordered(inner) => all(inner, lists).map_or(Vec::new(), unordered),
            Source::Block(inner) => all(inner, lists).map_or(Vec::new(), block),
            Source::Repeat(inner, count) => {
                let found = inner.find(lists);
                let windows = found.windows(*count).map(|window| {
                    let (first, last) = (window[0], window[window.len() - 1]);
                    // This is as Lucene has it, and wrong if an interval has several positions.
                    let width = window.iter().map(|f| f.start - f.end + 1).sum();
                    Found {
                        gaps: last.end - first.start + 1 - width,
                        width,
                        ..Found::new(first.start, last.end, 0)
                    }
                });
                windows.collect()
            }
            Source::MaxGaps(inner, max) => {
                let mut found = inner.find(lists);
                found.retain(|found| found.gaps <= *max);
                plain(found)
            }
            Source::Extend {
                inner,
                before,
                after,
            } => {
                let extended = inner.find(lists).into_iter().map(|found| {
                    let end = (found.end + after).min(END - 1);
                    Found::new((found.start - before).max(0), end, found.gaps)
                });
                extended.collect()
            }
            Source::Preceding(inner) => {
                let at = |found: Found| (found.start - 1).max(0);
                points(inner.find(lists), at)
            }
            Source::Following(inner) => points(inner.find(lists), |found| found.end + 1),
            Source::Filter(relation, own, by) => {
                let own = own.find(lists);
                if own.is_empty() {
                    return own;
                }
                plain(filtered(*relation, own, by.find(lists)))
            }
        }
    }
}

fn points(found: Vec<Found>, at: impl Fn(Found) -> i64) -> Vec<Found> {
    let points = found.into_iter().map(|found| {
        let at = at(found).min(END - 1);
        Found::new(at, at, 0)
    });
    points.collect()
}

/// Only the source of a repetition itself reports a width of its own.
fn plain(mut found: Vec<Found>) -> Vec<Found> {
    for found in &mut found {
        found.width = found.end - found.start + 1;
    }
    found
}

fn limited(sources: &[Source], more: usize) -> Result<(), String> {
    let size = sources.iter().map(Source::size).sum::<usize>();
    if size.saturating_add(more) > MAX_SIZE {
        return Err(TOO_MANY.to_owned());
    }
    Ok(())
}

/// The choices of a source, but with all that have a single position as one.
fn split(source: &Source) -> Result<Vec<Source>, String> {
    let (single, longer): (Vec<_>, Vec<_>) = source
        .choices()?
        .into_iter()
        .partition(|choice| choice.min_extent() == 1);
    let mut split = Vec::new();
    if !single.is_empty() {
        split.push(Source::or(single));
    }
    split.extend(longer);
    Ok(split)
}

/// Makes a source for each way to choose one from each of the sources.
fn expand(sources: &[Source], make: impl Fn(Vec<Source>) -> Source) -> Result<Vec<Source>, String> {
    let mut lists: Vec<Vec<Source>> = vec![Vec::new()];
    for source in sources {
        let choices = split(source)?;
        if choices.len() > 1 && lists.len() * choices.len() > MAX_CHOICES {
            return Err(TOO_MANY.to_owned());
        }
        let size = choices.iter().map(Source::size).sum::<usize>() * lists.len();
        let copied = lists.iter().flatten().map(Source::size).sum::<usize>() * choices.len();
        limited(&[], size.saturating_add(copied))?;
        lists = choices
            .iter()
            .flat_map(|choice| {
                lists.iter().map(move |list| {
                    let mut list = list.clone();
                    list.push(choice.clone());
                    list
                })
            })
            .collect();
    }
    Ok(lists.into_iter().map(make).collect())
}

/// Walks a list. It is before the first interval at first, and at [`END`] after the last.
struct Cursor {
    found: Vec<Found>,
    next: usize,
}

impl Cursor {
    fn new(found: Vec<Found>) -> Cursor {
        Cursor { found, next: 0 }
    }

    fn current(&self) -> Found {
        match self.next.checked_sub(1) {
            None => Found::new(-1, -1, 0),
            Some(at) => self
                .found
                .get(at)
                .copied()
                .unwrap_or(Found::new(END, END, 0)),
        }
    }

    fn start(&self) -> i64 {
        self.current().start
    }

    fn end(&self) -> i64 {
        self.current().end
    }

    /// The start of the next interval.
    fn advance(&mut self) -> i64 {
        self.next = (self.next + 1).min(self.found.len() + 1);
        self.start()
    }
}

/// None if one of the sources has no intervals.
fn all(sources: &[Source], lists: &[Vec<i64>]) -> Option<Vec<Cursor>> {
    let mut cursors = Vec::new();
    for source in sources {
        let found = source.find(lists);
        if found.is_empty() {
            return None;
        }
        cursors.push(Cursor::new(found));
    }
    (!cursors.is_empty()).then_some(cursors)
}

fn width(cursors: &[Cursor]) -> i64 {
    cursors.iter().map(|cursor| cursor.current().width).sum()
}

/// The shortest intervals that have one of each list, in their order and without overlaps.
fn ordered(mut cursors: Vec<Cursor>) -> Vec<Found> {
    let mut result = Vec::new();
    let mut at = 1;
    cursors[0].advance();
    loop {
        let mut best: Option<Found> = None;
        let mut last_start = END;
        'shrink: loop {
            let mut before = cursors[at - 1].end();
            loop {
                if before >= last_start {
                    break 'shrink;
                }
                let Some(cursor) = cursors.get_mut(at) else {
                    break;
                };
                if best.is_some() && cursor.start() > before {
                    break;
                }
                loop {
                    if cursor.end() >= last_start {
                        break 'shrink;
                    }
                    let start = cursor.advance();
                    if start == END {
                        break 'shrink;
                    }
                    if start > before {
                        break;
                    }
                }
                at += 1;
                before = cursors[at - 1].end();
            }
            let start = cursors[0].start();
            if start == END {
                return result;
            }
            let last = &cursors[cursors.len() - 1];
            let (end, next) = (last.end(), last.start());
            let gaps = end - start + 1 - width(&cursors);
            best = Some(Found::new(start, end, gaps));
            at = 1;
            if cursors[0].advance() == END {
                break;
            }
            last_start = next;
        }
        match best {
            Some(best) => result.push(best),
            None => return result,
        }
    }
}

/// The shortest intervals that have one of each list.
fn unordered(mut cursors: Vec<Cursor>) -> Vec<Found> {
    let less = |cursors: &[Cursor], a: usize, b: usize| {
        let (a, b) = (cursors[a].current(), cursors[b].current());
        a.start < b.start || (a.start == b.start && a.end >= b.end)
    };
    let mut queue = Heap::default();
    let mut right = -1;
    for i in 0..cursors.len() {
        cursors[i].advance();
        queue.push(i, |a, b| less(&cursors, a, b));
        right = right.max(cursors[i].end());
    }
    let next = |queue: &mut Heap, cursors: &mut Vec<Cursor>, right: &mut i64| {
        let Some(i) = queue.pop(|a, b| less(cursors, a, b)) else {
            return;
        };
        if cursors[i].advance() != END {
            queue.push(i, |a, b| less(cursors, a, b));
            *right = (*right).max(cursors[i].end());
        }
    };
    let mut result = Vec::new();
    let mut start = -1;
    loop {
        while queue.len() == cursors.len()
            && queue.top().is_some_and(|top| cursors[top].start() == start)
        {
            next(&mut queue, &mut cursors, &mut right);
        }
        if queue.len() < cursors.len() {
            return result;
        }
        let mut found;
        loop {
            let Some(top) = queue.top() else {
                return result;
            };
            start = cursors[top].start();
            found = Found::new(start, right, right - start + 1 - width(&cursors));
            if cursors[top].end() == right {
                break;
            }
            next(&mut queue, &mut cursors, &mut right);
            if queue.len() < cursors.len() || found.end != right {
                break;
            }
        }
        result.push(found);
    }
}

fn block(mut cursors: Vec<Cursor>) -> Vec<Found> {
    let mut result = Vec::new();
    while cursors[0].advance() != END {
        let mut at = 1;
        while at < cursors.len() {
            let before = cursors[at - 1].end();
            while cursors[at].start() <= before {
                if cursors[at].advance() == END {
                    return result;
                }
            }
            if cursors[at].start() == before + 1 {
                at += 1;
            } else {
                if cursors[0].advance() == END {
                    return result;
                }
                at = 1;
            }
        }
        let end = cursors[cursors.len() - 1].end();
        result.push(Found::new(cursors[0].start(), end, 0));
    }
    result
}

/// The intervals of all lists that do not contain one of another.
fn either(lists: Vec<Vec<Found>>) -> Vec<Found> {
    let mut cursors: Vec<_> = lists.into_iter().map(Cursor::new).collect();
    let less = |cursors: &[Cursor], a: usize, b: usize| {
        let (a, b) = (cursors[a].current(), cursors[b].current());
        a.end < b.end || (a.end == b.end && a.start >= b.start)
    };
    let mut queue = Heap::default();
    for i in 0..cursors.len() {
        cursors[i].advance();
        queue.push(i, |a, b| less(&cursors, a, b));
    }
    let mut result = Vec::new();
    while let Some(top) = queue.top() {
        let found = cursors[top].current();
        result.push(Found::new(found.start, found.end, found.gaps));
        let contains = |other: Found| other.start <= found.start && found.end <= other.end;
        while queue
            .top()
            .is_some_and(|top| contains(cursors[top].current()))
        {
            let Some(i) = queue.pop(|a, b| less(&cursors, a, b)) else {
                break;
            };
            if cursors[i].advance() != END {
                queue.push(i, |a, b| less(&cursors, a, b));
            }
        }
    }
    result
}

fn filtered(relation: Relation, mut own: Vec<Found>, by: Vec<Found>) -> Vec<Found> {
    let negated = matches!(
        relation,
        Relation::NotContainedBy | Relation::NotContaining | Relation::NotOverlapping
    );
    if by.is_empty() {
        return if negated { own } else { Vec::new() };
    }
    let mut by = Cursor::new(by);
    if !negated {
        by.advance();
    }
    own.retain(|a| {
        loop {
            let b = by.current();
            let passed = match relation {
                Relation::ContainedBy | Relation::NotContainedBy => b.end < a.end,
                Relation::Containing | Relation::NotContaining => {
                    b.start < a.start && b.end < a.end
                }
                Relation::Overlapping | Relation::NotOverlapping => b.end < a.start,
            };
            if !passed {
                break;
            }
            by.advance();
        }
        let b = by.current();
        if b.start == END {
            return negated;
        }
        match relation {
            Relation::ContainedBy => b.start <= a.start,
            Relation::Containing => a.start <= b.start && a.end >= b.end,
            Relation::Overlapping => b.start <= a.end,
            Relation::NotContainedBy => a.start < b.start,
            Relation::NotContaining | Relation::NotOverlapping => b.start > a.end,
        }
    });
    own
}

pub fn frequency(found: &[Found], min_extent: i64) -> f32 {
    let mut frequency = 0.0f32;
    for found in found {
        let length = (found.end - found.start + 1 - min_extent + 1).max(1);
        // Lucene adds in double and keeps the sum in single precision.
        #[allow(clippy::as_conversions)]
        {
            frequency = (f64::from(frequency) + 1.0 / length as f64) as f32;
        }
    }
    frequency
}
