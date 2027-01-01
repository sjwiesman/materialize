// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use crate::chain::len;
use crate::html;
use crate::regex::{Pattern, Replacement};

/// Changes a text before it is split into tokens.
#[derive(Clone, Debug)]
pub(crate) enum CharFilter {
    /// Has the tags to keep.
    Html(BTreeSet<String>),
    Mapping(BTreeMap<String, String>),
    Pattern {
        pattern: Pattern,
        replacement: Replacement,
    },
}

/// Turns offsets of a changed text into those of the original, in UTF-16 units.
#[derive(Debug, Default)]
pub(crate) struct Correction {
    /// From these offsets on, how much the original one is larger. In ascending order.
    steps: Vec<(usize, isize)>,
}

impl Correction {
    /// Offsets have to be added in ascending order. The last one for an offset counts.
    pub fn add(&mut self, offset: usize, difference: isize) {
        match self.steps.last_mut() {
            Some((last, old)) if *last == offset => *old = difference,
            _ => self.steps.push((offset, difference)),
        }
    }

    fn difference(&self) -> isize {
        self.steps.last().map_or(0, |(_, difference)| *difference)
    }

    pub fn apply(&self, offset: usize) -> usize {
        let after = self.steps.partition_point(|(start, _)| *start <= offset);
        match after.checked_sub(1) {
            Some(step) => offset.saturating_add_signed(self.steps[step].1),
            None => offset,
        }
    }
}

impl CharFilter {
    pub fn apply(&self, text: &str) -> (String, Correction) {
        match self {
            CharFilter::Html(escaped) => html::strip(text, escaped),
            CharFilter::Mapping(mappings) => map(text, mappings),
            CharFilter::Pattern {
                pattern,
                replacement,
            } => replace(text, pattern, replacement),
        }
    }
}

/// Replaces the longest match at each place.
fn map(text: &str, mappings: &BTreeMap<String, String>) -> (String, Correction) {
    let mut out = String::with_capacity(text.len());
    let mut correction = Correction::default();
    // The length of what came out so far.
    let mut units = 0;
    let mut at = 0;
    while let Some(c) = text[at..].chars().next() {
        let rest = &text[at..];
        let mut longest = None;
        for (start, c) in rest.char_indices() {
            let prefix = &rest[..start + c.len_utf8()];
            let mut from = mappings.range::<str, _>((Bound::Included(prefix), Bound::Unbounded));
            match from.next() {
                Some((source, target)) if source == prefix => longest = Some((prefix, target)),
                Some((source, _)) if source.starts_with(prefix) => {}
                _ => break,
            }
        }
        let Some((source, target)) = longest else {
            out.push(c);
            units += c.len_utf16();
            at += c.len_utf8();
            continue;
        };
        let (from, to) = (len(source), len(target));
        let difference = correction.difference();
        if from > to {
            correction.add(units + to, difference + (from - to).cast_signed());
        }
        for i in from..to {
            correction.add(units + i, difference - (i - from).cast_signed() - 1);
        }
        out.push_str(target);
        units += to;
        at += source.len();
    }
    (out, correction)
}

fn replace(text: &str, pattern: &Pattern, replacement: &Replacement) -> (String, Correction) {
    let mut out = String::with_capacity(text.len());
    let mut correction = Correction::default();
    let mut units = 0;
    let mut difference = 0;
    let mut end = 0;
    for captures in pattern.find_all(text) {
        let found = captures.get_match().expect("only returns matches");
        let before = &text[end..found.start()];
        out.push_str(before);
        units += len(before);
        end = found.end();
        let start = out.len();
        replacement.append(text, &captures, &mut out);
        let (from, to) = (len(&text[found.range()]), len(&out[start..]));
        if from > to {
            difference += (from - to).cast_signed();
            correction.add(units + to, difference);
        }
        for i in from..to {
            difference -= 1;
            correction.add(units + i, difference);
        }
        units += to;
    }
    out.push_str(&text[end..]);
    (out, correction)
}
