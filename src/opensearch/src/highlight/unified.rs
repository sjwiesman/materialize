// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The `unified` highlighter: Lucene's `UnifiedHighlighter` with the passages of OpenSearch.

use std::collections::{BTreeMap, BTreeSet};
use std::iter::Peekable;
use std::vec::IntoIter;

use mz_search_functions::pattern::Matcher;

use super::breaks::{Sentences, following, preceding, words};
use super::spans::{Found, Node, find};
use super::text::{SEPARATOR, Token, all_tokens, is_tokenized, slice, units};
use super::wanted::{Depth, Wanted, What};
use super::{Options, Scanner};
use crate::mapping::Field;

/// A place in the text that something wanted is at.
#[derive(Debug)]
struct Mark {
    start: usize,
    end: usize,
    /// Marks with the same key count as the same term.
    key: String,
    /// How often the text has the term where it counts.
    frequency: i32,
}

/// `analyzed` are the fields whose analyzers find marks, with whether the index has their offsets.
pub fn highlight(
    options: &Options,
    field: &Field,
    analyzed: &[(&Field, bool)],
    wanted: &[&Wanted],
    values: &[String],
) -> Vec<String> {
    let content = units(&values.join("\0"));
    if content.is_empty() {
        return vec![];
    }
    let lists = analyzed.iter().map(|(field, vectors)| {
        let limit = options.limit.filter(|_| !vectors);
        let tokens = all_tokens(field, values, limit);
        find_marks(wanted, &tokens, *vectors)
    });
    let marks = merge(lists.collect());
    let mut passages = passages(options, field, &content, values, marks);
    if passages.is_empty() {
        passages.extend(without_match(options, &content, values));
    }
    let mut shown: Vec<_> = passages
        .into_iter()
        .map(|passage| (passage.score, passage.show(options, &content)))
        .filter(|(_, text)| !text.chars().all(is_java_whitespace))
        .collect();
    if options.by_score {
        shown.sort_by(|(a, _), (b, _)| b.total_cmp(a));
    }
    shown.into_iter().map(|(_, text)| text).collect()
}

fn is_java_whitespace(c: char) -> bool {
    let no_break = matches!(c, '\u{85}' | '\u{a0}' | '\u{2007}' | '\u{202f}');
    (c.is_whitespace() && !no_break) || matches!(c, '\u{1c}'..='\u{1f}')
}

/// Merges sorted lists.
///
/// Of equal marks from several fields, the first decides how much its term weighs. So this uses the
/// same binary heap as Java, which takes them in an order of its own.
fn merge(lists: Vec<Vec<Mark>>) -> Vec<Mark> {
    type List = Peekable<IntoIter<Mark>>;
    fn before(a: &mut List, b: &mut List) -> bool {
        let place = |mark: &Mark| (mark.start, mark.end, mark.key.clone());
        a.peek().map(place) < b.peek().map(place)
    }
    let mut heap: Vec<List> = vec![];
    let push = |heap: &mut Vec<List>, list: List| {
        heap.push(list);
        let mut at = heap.len() - 1;
        while at > 0 {
            let (above, below) = heap.split_at_mut(at);
            if !before(&mut below[0], &mut above[(at - 1) / 2]) {
                break;
            }
            heap.swap(at, (at - 1) / 2);
            at = (at - 1) / 2;
        }
    };
    for list in lists.into_iter().filter(|list| !list.is_empty()) {
        push(&mut heap, list.into_iter().peekable());
    }
    let mut merged = vec![];
    while !heap.is_empty() {
        let mut first = heap.swap_remove(0);
        let mut at = 0;
        while 2 * at + 1 < heap.len() {
            let mut child = 2 * at + 1;
            let (left, right) = heap.split_at_mut(child + 1);
            if right
                .first_mut()
                .is_some_and(|right| before(right, &mut left[child]))
            {
                child += 1;
            }
            let (above, below) = heap.split_at_mut(child);
            if !before(&mut below[0], &mut above[at]) {
                break;
            }
            heap.swap(at, child);
            at = child;
        }
        merged.extend(first.next());
        if first.peek().is_some() {
            push(&mut heap, first);
        }
    }
    merged
}

fn find_marks(wanted: &[&Wanted], tokens: &[Token], vectors: bool) -> Vec<Mark> {
    let mut terms = BTreeSet::new();
    let mut matchers: Vec<(String, Box<dyn Fn(&Token) -> bool + '_>)> = vec![];
    let mut spans: Vec<&Node> = vec![];
    let by_matcher = |matcher: &'_ Matcher, token: &Token| token.matches(matcher);
    // Lucene does not find these in the parts of the query that it does not know, and only looks
    // for them if positions matter.
    let mut anywhere = BTreeSet::new();
    for wanted in wanted {
        wanted.named(&mut terms);
        match &wanted.what {
            What::Term(term) if wanted.depth == Depth::Open => {
                anywhere.insert(term.as_str());
            }
            What::Set(set) if set.len() > 1 => {
                let set: BTreeSet<&str> = set.iter().map(String::as_str).collect();
                let label = format!("{set:?}");
                let matches = move |token: &Token| set.contains(token.term.as_str());
                matchers.push((label, Box::new(matches)));
            }
            What::Matching { label, matcher } => {
                let matches = move |token: &Token| by_matcher(matcher, token);
                matchers.push((label.clone(), Box::new(matches)));
            }
            What::Unknown { matching, .. } => {
                for (label, matcher) in matching {
                    let matches = move |token: &Token| by_matcher(matcher, token);
                    matchers.push((label.clone(), Box::new(matches)));
                }
            }
            What::Phrase { node, .. } | What::Span(node) if wanted.depth == Depth::Open => {
                spans.push(node);
            }
            _ => (),
        }
    }
    let mark = |token: &Token, key: String, frequency: usize| Mark {
        start: token.start,
        end: token.end,
        key,
        frequency: i32::try_from(frequency).unwrap_or(i32::MAX),
    };
    // NOTE: Without term vectors, Lucene indexes only the words that the query looks for. So
    // `span_not` does not see what it excludes, unless something else looks for that too.
    let indexed = |token: &&Token| {
        vectors
            || terms.contains(token.term.as_str())
            || matchers.iter().any(|(_, matches)| matches(token))
            || spans.iter().any(|node| node.names(token))
    };
    let indexed: Vec<Token> = match spans.is_empty() {
        true => vec![],
        false => tokens.iter().filter(indexed).cloned().collect(),
    };
    if !spans.is_empty() {
        terms = anywhere;
    }
    let mut marks = vec![];
    for term in &terms {
        let found: Vec<_> = tokens.iter().filter(|token| token.term == *term).collect();
        let count = found.len();
        marks.extend(found.into_iter().map(|t| mark(t, t.term.clone(), count)));
    }
    let mut in_spans: BTreeMap<&str, BTreeMap<(usize, usize), &Token>> = BTreeMap::new();
    for Found { tokens: found, .. } in spans.iter().flat_map(|node| find(node, &indexed)) {
        for token in found.into_iter().map(|i| &indexed[i]) {
            if !terms.contains(token.term.as_str()) {
                let places = in_spans.entry(&token.term).or_default();
                places.insert((token.start, token.end), token);
            }
        }
    }
    for places in in_spans.into_values() {
        let count = places.len();
        marks.extend(places.into_values().map(|t| mark(t, t.term.clone(), count)));
    }
    for (label, matches) in &matchers {
        let found: Vec<_> = tokens.iter().filter(|token| matches(token)).collect();
        let count = found.len();
        marks.extend(found.into_iter().map(|t| mark(t, label.clone(), count)));
    }
    marks.sort_by(|a, b| (a.start, a.end, &a.key).cmp(&(b.start, b.end, &b.key)));
    marks
}

#[derive(Debug)]
struct Passage {
    start: usize,
    end: usize,
    marks: Vec<Mark>,
    score: f32,
}

impl Passage {
    /// Weighs the terms with BM25, as if a passage was a document.
    #[allow(clippy::as_conversions)]
    fn rate(&mut self, length: usize) {
        const K1: f32 = 1.2;
        const B: f32 = 0.75;
        // The length of a usual passage.
        const PIVOT: f32 = 87.0;
        let mut terms: Vec<(&str, i32, i32)> = vec![];
        for mark in &self.marks {
            match terms.iter_mut().find(|(key, ..)| *key == mark.key) {
                Some((_, count, _)) => *count += 1,
                None => terms.push((&mark.key, 1, mark.frequency)),
            }
        }
        let mut score = 0.0;
        for (_, count, frequency) in terms {
            let norm = K1 * ((1.0 - B) + B * ((self.end - self.start) as f32 / PIVOT));
            let tf = count as f32 / (count as f32 + norm);
            let passages = 1.0 + length as f32 / PIVOT;
            let ratio = (f64::from(passages) + 0.5) / (f64::from(frequency) + 0.5);
            let weight = (K1 + 1.0) * (1.0 + ratio).ln() as f32;
            score += f64::from(tf * weight);
        }
        let early = 1.0 + 1.0 / f64::from(PIVOT + self.start as f32).ln() as f32;
        self.score = (score * f64::from(early)) as f32;
    }

    fn show(&self, options: &Options, content: &[u16]) -> String {
        let mut out = String::new();
        let mut at = self.start;
        let mut marks = self.marks.iter().peekable();
        while let Some(mark) = marks.next() {
            out.push_str(&options.encode(content, at, mark.start));
            let mut end = mark.end;
            while let Some(next) = marks.next_if(|next| next.start < end) {
                end = next.end;
            }
            end = end.min(self.end);
            out.push_str(&options.before[0]);
            out.push_str(&options.encode(content, mark.start, end));
            out.push_str(&options.after[0]);
            at = end;
        }
        out.push_str(&options.encode(content, at, self.end.max(at)));
        if out.ends_with(['\u{2029}', '\0']) {
            out.pop();
        }
        out.trim_matches(|c| c <= ' ').into()
    }
}

fn passages(
    options: &Options,
    field: &Field,
    content: &[u16],
    values: &[String],
    marks: Vec<Mark>,
) -> Vec<Passage> {
    let most = match options.fragments {
        0 => usize::MAX,
        fragments => fragments,
    };
    let mut breaks = Breaks::new(options, field, values);
    let mut best: Vec<Passage> = vec![];
    let mut keep = |mut passage: Passage| {
        passage.rate(content.len());
        let worst = |best: &[Passage]| {
            let ranked = best.iter().enumerate();
            let worst = ranked
                .min_by(|(_, a), (_, b)| a.score.total_cmp(&b.score).then(a.start.cmp(&b.start)));
            worst.map(|(i, _)| i)
        };
        if best.len() == most && worst(&best).is_some_and(|i| passage.score < best[i].score) {
            return;
        }
        best.push(passage);
        if best.len() > most
            && let Some(i) = worst(&best)
        {
            best.swap_remove(i);
        }
    };
    let mut last: Option<Passage> = None;
    // An empty value at the end has a token, but nothing to show.
    let marks = marks
        .into_iter()
        .take_while(|mark| mark.start < content.len());
    for mark in marks {
        if let Some(passage) = last.as_mut().filter(|passage| mark.start < passage.end) {
            passage.marks.push(mark);
            continue;
        }
        if let Some(passage) = last.take() {
            keep(passage);
        }
        let (start, end) = breaks.around(mark.start);
        last = Some(Passage {
            start,
            end: end.min(content.len()),
            marks: vec![mark],
            score: 0.0,
        });
    }
    if let Some(passage) = last {
        keep(passage);
    }
    best.sort_by_key(|passage| passage.start);
    best
}

/// The start of the first value that has text, up to the end of a word.
fn without_match(options: &Options, content: &[u16], values: &[String]) -> Option<Passage> {
    if options.without_match == 0 {
        return None;
    }
    let start = content.iter().position(|unit| *unit != SEPARATOR)?;
    let value = values.iter().find(|value| !value.is_empty())?;
    let mut length = value.encode_utf16().count();
    if options.without_match < length {
        length = following(&words(value), options.without_match).unwrap_or(length);
    }
    Some(Passage {
        start,
        end: start + length,
        marks: vec![],
        score: 0.0,
    })
}

enum Unit {
    Value,
    Word,
    Sentence,
    /// Sentences up to a length, and parts of those that are longer.
    Bounded(usize),
}

/// Finds the passage around a position.
struct Breaks<'a> {
    unit: Unit,
    values: &'a [String],
    /// Of the next value.
    next: usize,
    start: usize,
    end: usize,
    /// What to cut the value at, unless it is sentences.
    breaks: Vec<usize>,
    sentences: Sentences,
    /// The sentences that passages are now cut from.
    window: (usize, usize),
    inner_end: usize,
}

impl<'a> Breaks<'a> {
    fn new(options: &Options, field: &Field, values: &'a [String]) -> Self {
        let unit = if options.fragments == 0 || !is_tokenized(field) {
            Unit::Value
        } else if options.scanner == Some(Scanner::Word) {
            Unit::Word
        } else {
            match usize::try_from(options.size) {
                Err(_) | Ok(0) => Unit::Sentence,
                Ok(size) => Unit::Bounded(size),
            }
        };
        Breaks {
            unit,
            values,
            next: 0,
            start: 0,
            end: 0,
            breaks: vec![],
            sentences: Sentences::new(""),
            window: (0, 0),
            inner_end: 0,
        }
    }

    /// Positions must not go back.
    fn around(&mut self, position: usize) -> (usize, usize) {
        while (self.next == 0 || position > self.end) && self.next < self.values.len() {
            if self.next > 0 {
                self.start = self.end + 1;
            }
            let value = &self.values[self.next];
            self.end = self.start + value.encode_utf16().count();
            self.next += 1;
            self.window = (0, 0);
            if position <= self.end {
                self.breaks = match self.unit {
                    Unit::Value => vec![0, self.end - self.start],
                    Unit::Word | Unit::Bounded(_) => words(value),
                    Unit::Sentence => vec![],
                };
                if let Unit::Sentence | Unit::Bounded(_) = self.unit {
                    self.sentences = Sentences::new(value);
                }
            }
        }
        let position = position - self.start;
        let (start, end) = match self.unit {
            Unit::Bounded(size) => self.bounded(position, size),
            Unit::Sentence => (
                self.sentences.preceding(position + 1),
                self.sentences
                    .following(position)
                    .unwrap_or(self.end - self.start),
            ),
            Unit::Value | Unit::Word => (
                preceding(&self.breaks, position + 1).unwrap_or(0),
                following(&self.breaks, position).unwrap_or(self.end - self.start),
            ),
        };
        (self.start + start, self.start + end)
    }

    fn bounded(&mut self, position: usize, size: usize) -> (usize, usize) {
        // OpenSearch asks for the break before the character after the position.
        let offset = position + 1;
        let whole = self.end - self.start;
        let mut start;
        if offset > self.window.0 && offset < self.window.1 {
            start = self.inner_end;
            self.inner_end = self.window.1;
        } else {
            start = self.sentences.preceding(offset);
            let mut end = self.sentences.following(position).unwrap_or(whole);
            while end - start < size
                && let Some(next) = self.sentences.following(end)
                && next - start <= size
            {
                end = next;
            }
            self.window = (start, end);
            self.inner_end = end;
        }
        if self.inner_end - start > size {
            if offset > size && offset - size > start {
                start = start.max(preceding(&self.breaks, offset - size).unwrap_or(0));
            }
            let remaining = size.saturating_sub(offset - start);
            if offset + remaining < self.window.1 {
                let end = following(&self.breaks, offset + remaining).unwrap_or(whole);
                self.inner_end = self.window.1.min(end);
            }
        }
        (start, self.inner_end)
    }
}

impl Options {
    pub fn encode(&self, content: &[u16], start: usize, end: usize) -> String {
        self.escape(slice(content, start, end))
    }
}
