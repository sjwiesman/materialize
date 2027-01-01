// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The `plain` highlighter: Lucene's `Highlighter` with a `QueryScorer`.

use std::collections::{BTreeMap, BTreeSet};

use super::spans::{Node, find};
use super::text::{Token, is_tokenized, slice, tokens, units};
use super::wanted::{Depth, Wanted, What};
use super::{Fragmenter, Options};
use crate::mapping::Field;

/// A term that counts in a text.
#[derive(Debug, Default)]
struct Weighted {
    weight: f32,
    /// Whether it counts only inside of `spans`, whose ends are included.
    sensitive: bool,
    spans: Vec<(i64, i64)>,
}

#[derive(Default)]
struct Weights<'a>(BTreeMap<&'a str, Weighted>);

impl<'a> Weights<'a> {
    fn new(wanted: &[&'a Wanted], tokens: &'a [Token]) -> Self {
        let mut weights = Weights::default();
        for wanted in wanted {
            if wanted.depth == Depth::Closed || matches!(wanted.what, What::Unknown { .. }) {
                // The highlighter only looks into queries that it does not know if it has found
                // nothing to look for before.
                if weights.0.is_empty() {
                    let mut terms = BTreeSet::new();
                    wanted.named(&mut terms);
                    terms.into_iter().for_each(|term| weights.add(term, 1.0));
                }
                continue;
            }
            match &wanted.what {
                What::Term(term) | What::Blended(term) => weights.add(term, wanted.boost),
                What::Set(set) => {
                    for token in tokens.iter().filter(|token| set.contains(&token.term)) {
                        weights.add(&token.term, wanted.boost);
                    }
                }
                What::Matching { matcher, .. } => {
                    for token in tokens {
                        let boost = matcher.matches(token.term.as_bytes());
                        if boost > 0.0 {
                            #[allow(clippy::as_conversions)]
                            weights.add(&token.term, wanted.boost * boost as f32);
                        }
                    }
                }
                // Lucene looks for the rest if no word of the text starts like the last one.
                What::Phrase {
                    node,
                    rest: Some(rest),
                    ..
                } => {
                    let node = if node.has_words(tokens) { node } else { rest };
                    weights.add_spans(node, tokens, wanted.boost);
                }
                What::Phrase { node, .. } | What::Span(node) => {
                    weights.add_spans(node, tokens, wanted.boost);
                }
                What::Unknown { .. } => (),
            }
        }
        weights
    }

    fn add(&mut self, term: &'a str, weight: f32) {
        let weighted = Weighted {
            weight,
            ..Weighted::default()
        };
        self.0.insert(term, weighted);
    }

    fn add_spans(&mut self, node: &'a Node, tokens: &'a [Token], weight: f32) {
        let found = find(node, tokens).into_iter();
        let spans: Vec<_> = found.map(|span| (span.start, span.end - 1)).collect();
        if spans.is_empty() {
            return;
        }
        let mut terms = BTreeSet::new();
        node.terms(tokens, &mut terms);
        for term in terms {
            let weighted = self.0.entry(term).or_insert(Weighted {
                weight,
                sensitive: true,
                spans: vec![],
            });
            weighted.spans.extend(&spans);
        }
    }

    fn weight(&self, token: &Token) -> f32 {
        let Some(weighted) = self.0.get(token.term.as_str()) else {
            return 0.0;
        };
        let inside = |(start, end): &(i64, i64)| (*start..=*end).contains(&token.position);
        if weighted.sensitive && !weighted.spans.iter().any(inside) {
            return 0.0;
        }
        weighted.weight
    }
}

/// Tokens that overlap, which are marked together.
#[derive(Default)]
struct Group {
    count: usize,
    end: usize,
    total: f32,
    /// What to mark if any of the tokens counts.
    marked: (usize, usize),
}

impl Group {
    fn add(&mut self, token: &Token, weight: f32) {
        const MOST_TOKENS: usize = 50;
        if self.count == MOST_TOKENS {
            return;
        }
        if self.count == 0 {
            self.end = token.end;
            self.marked = (token.start, token.end);
            self.total = weight;
        } else {
            self.end = self.end.max(token.end);
            if weight > 0.0 {
                self.marked = if self.total == 0.0 {
                    (token.start, token.end)
                } else {
                    let (start, end) = self.marked;
                    (start.min(token.start), end.max(token.end))
                };
                self.total += weight;
            }
        }
        self.count += 1;
    }
}

/// Decides where fragments end.
struct Cutter<'a> {
    options: &'a Options,
    weights: &'a Weights<'a>,
    length: i64,
    fragments: i32,
    position: i64,
    /// Until this position, there is a match that must stay whole.
    wait: i64,
}

impl Cutter<'_> {
    /// Whether a fragment begins at token `i`.
    fn cuts(&mut self, tokens: &[Token], i: usize) -> bool {
        if self.options.fragments == 0 {
            return false;
        }
        let token = &tokens[i];
        // These are 32 bit integers in Lucene, which overflow.
        #[allow(clippy::as_conversions)]
        let size = self.options.size as i32;
        let end = i64::try_from(token.end).unwrap_or(i64::MAX);
        let mut cuts = end >= i64::from(size.wrapping_mul(self.fragments));
        if self.options.fragmenter == Fragmenter::Span {
            // NOTE: Lucene does not call this for each token, so its position falls behind.
            self.position += token.position - tokens[i - 1].position;
            if self.wait <= self.position {
                self.wait = -1;
            } else if self.wait != -1 {
                return false;
            }
            let weighted = self.weights.0.get(token.term.as_str());
            let mut spans = weighted.into_iter().flat_map(|weighted| &weighted.spans);
            if let Some((_, end)) = spans.find(|(start, _)| *start == self.position) {
                self.wait = end + 1;
            }
            #[allow(clippy::as_conversions)]
            let half = i64::from((size as u32) >> 1);
            cuts &= self.length - end >= half;
        }
        self.fragments += i32::from(cuts);
        cuts
    }
}

pub fn highlight(
    options: &Options,
    field: &Field,
    wanted: &[&Wanted],
    values: &[String],
) -> Vec<String> {
    let most = options.fragments.max(1);
    let mut found: Vec<(f32, String)> = vec![];
    for value in values {
        let cut;
        let value = match options.limit {
            Some(limit) if value.encode_utf16().count() > limit => {
                cut = slice(&units(value), 0, limit);
                &cut
            }
            _ => value,
        };
        let mut fragments = fragments(options, field, wanted, value);
        fragments.sort_by(|(a, _), (b, _)| b.total_cmp(a));
        fragments.truncate(most);
        found.extend(fragments.into_iter().filter(|(score, _)| *score > 0.0));
    }
    if options.by_score {
        // Scores that are close count as equal, so the order is not a total one.
        for i in 1..found.len() {
            let mut at = i;
            while at > 0 && (found[at].0 - found[at - 1].0 + 0.5).floor() > 0.0 {
                found.swap(at, at - 1);
                at -= 1;
            }
        }
    }
    if options.fragments > 0 || values.len() == 1 {
        found.truncate(most);
    }
    if !found.is_empty() {
        return found.into_iter().map(|(_, text)| text).collect();
    }
    let Some(value) = values.first().filter(|_| options.without_match > 0) else {
        return vec![];
    };
    if !is_tokenized(field) {
        let fits = (1..=options.without_match).contains(&value.encode_utf16().count());
        return fits.then(|| value.clone()).into_iter().collect();
    }
    let mut end = 0;
    for token in tokens(field, value) {
        if token.end > options.without_match {
            break;
        }
        end = token.end;
        if end == options.without_match {
            break;
        }
    }
    match end {
        0 => vec![],
        end => vec![slice(&units(value), 0, end)],
    }
}

/// All fragments of a text with their scores.
fn fragments(
    options: &Options,
    field: &Field,
    wanted: &[&Wanted],
    value: &str,
) -> Vec<(f32, String)> {
    let content = units(value);
    let tokens = tokens(field, value);
    let weights = Weights::new(wanted, &tokens);
    let mut cutter = Cutter {
        options,
        weights: &weights,
        length: i64::try_from(content.len()).unwrap_or(i64::MAX),
        fragments: 1,
        position: -1,
        wait: -1,
    };
    let mut done = vec![];
    let mut text = String::new();
    let mut at = 0;
    let mut group = Group::default();
    let mut score = 0.0;
    let mut counted = BTreeSet::new();
    let mut show = |group: &Group, text: &mut String| {
        let (start, end) = group.marked;
        if start > at {
            text.push_str(&options.encode(&content, at, start));
        }
        let marked = options.encode(&content, start, end);
        if group.total > 0.0 {
            text.extend([&options.before[0], &marked, &options.after[0]].map(String::as_str));
        } else {
            text.push_str(&marked);
        }
        at = at.max(end);
        at
    };
    for (i, token) in tokens.iter().enumerate() {
        if group.count > 0 && token.start >= group.end {
            show(&group, &mut text);
            group = Group::default();
            if cutter.cuts(&tokens, i) {
                done.push((score, std::mem::take(&mut text)));
                score = 0.0;
                counted.clear();
            }
        }
        let weight = weights.weight(token);
        if weight > 0.0 && counted.insert(&token.term) {
            score += weight;
        }
        group.add(token, weight);
    }
    let end = match group.count {
        0 => 0,
        _ => show(&group, &mut text),
    };
    text.push_str(&options.encode(&content, end, content.len()));
    done.push((score, text));
    done
}
