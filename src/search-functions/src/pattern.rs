// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Patterns that a whole term either meets or does not.

use std::cell::RefCell;

use serde::{Deserialize, Serialize};

use crate::automaton::Automaton;
use crate::cache::Cache;
use crate::regexp;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TermPattern {
    Exact {
        text: String,
    },
    Prefix {
        text: String,
        fold: bool,
    },
    Wildcard {
        pattern: String,
        fold: bool,
    },
    Regexp {
        pattern: String,
        flags: u32,
        fold: bool,
        max_states: u32,
    },
    Fuzzy {
        text: String,
        distance: u32,
        prefix: u32,
        transpositions: bool,
    },
    /// Each bound is a term and whether the range includes it.
    Between {
        from: Option<(String, bool)>,
        to: Option<(String, bool)>,
    },
}

/// The optional operators of a regular expression, with the bits that Lucene gives them.
pub mod flags {
    pub const NONE: u32 = 0;
    pub const INTERSECTION: u32 = 0x0001;
    pub const EMPTY: u32 = 0x0004;
    pub const ANYSTRING: u32 = 0x0008;
    pub const INTERVAL: u32 = 0x0020;
    pub const COMPLEMENT: u32 = 0x10000;
    /// All but [`COMPLEMENT`], which OpenSearch leaves out of `ALL`.
    pub const ALL: u32 = 0xff;
}

pub const DEFAULT_MAX_STATES: u32 = 10_000;

/// Bounds the memory of one expression, whatever limit a request asks for.
const MOST_STATES: u32 = 50_000;

/// What Lucene's automata support.
const MAX_EDITS: usize = 2;

impl TermPattern {
    pub fn check(&self) -> Result<(), String> {
        Matcher::new(self).map(|_| ())
    }
}

#[derive(Clone, Copy, Debug)]
enum Glob {
    Any,
    One,
    Char(char),
    /// Without regard to case, for letters of ASCII.
    Folded(char),
}

impl Glob {
    fn accepts(self, c: char) -> bool {
        match self {
            Glob::Any | Glob::One => true,
            Glob::Char(own) => own == c,
            Glob::Folded(own) => own.eq_ignore_ascii_case(&c),
        }
    }
}

/// A [`TermPattern`] that is ready to match.
#[derive(Debug)]
pub struct Matcher(Kind);

#[derive(Debug)]
enum Kind {
    Exact(Vec<u8>),
    Prefix(Vec<u8>),
    Glob(Vec<Glob>),
    Automaton(Automaton),
    Fuzzy {
        text: Vec<char>,
        distance: usize,
        prefix: usize,
        transpositions: bool,
    },
    Between {
        from: Option<(Vec<u8>, bool)>,
        to: Option<(Vec<u8>, bool)>,
    },
}

impl Matcher {
    pub fn new(pattern: &TermPattern) -> Result<Matcher, String> {
        let bound = |bound: &Option<(String, bool)>| {
            let (text, included) = bound.as_ref()?;
            Some((text.clone().into_bytes(), *included))
        };
        Ok(Matcher(match pattern {
            TermPattern::Exact { text } => Kind::Exact(text.clone().into_bytes()),
            TermPattern::Prefix { text, fold: false } => Kind::Prefix(text.clone().into_bytes()),
            TermPattern::Prefix { text, fold: true } => {
                Kind::Glob(text.chars().map(Glob::Folded).chain([Glob::Any]).collect())
            }
            TermPattern::Wildcard { pattern, fold } => Kind::Glob(globs(pattern, *fold)),
            TermPattern::Regexp {
                pattern,
                flags,
                fold,
                max_states,
            } => {
                let limit = usize::try_from((*max_states).min(MOST_STATES)).unwrap_or(0);
                Kind::Automaton(regexp::compile(pattern, *flags, *fold, limit)?)
            }
            TermPattern::Fuzzy {
                text,
                distance,
                prefix,
                transpositions,
            } => {
                let distance = usize::try_from(*distance).unwrap_or(usize::MAX);
                if distance > MAX_EDITS {
                    return Err(format!("maxEdits must be between 0 and {MAX_EDITS}"));
                }
                let text: Vec<_> = text.chars().collect();
                Kind::Fuzzy {
                    distance,
                    prefix: usize::try_from(*prefix)
                        .unwrap_or(usize::MAX)
                        .min(text.len()),
                    transpositions: *transpositions,
                    text,
                }
            }
            TermPattern::Between { from, to } => Kind::Between {
                from: bound(from),
                to: bound(to),
            },
        }))
    }

    /// 0 if the term does not match. Else 1, or the boost that Lucene gives to a fuzzy match. A
    /// match whose boost is not positive has the smallest positive number, to tell it from none.
    pub fn matches(&self, term: &[u8]) -> f64 {
        let matched = match &self.0 {
            Kind::Exact(text) => text == term,
            Kind::Prefix(text) => term.starts_with(text),
            Kind::Between { from, to } => {
                let above = from.as_ref().is_none_or(|(from, included)| {
                    term > &from[..] || (*included && term == &from[..])
                });
                let below = to
                    .as_ref()
                    .is_none_or(|(to, included)| term < &to[..] || (*included && term == &to[..]));
                above && below
            }
            Kind::Glob(globs) => str::from_utf8(term).is_ok_and(|term| glob(globs, term)),
            Kind::Automaton(automaton) => {
                str::from_utf8(term).is_ok_and(|term| automaton.matches(term))
            }
            Kind::Fuzzy {
                text,
                distance,
                prefix,
                transpositions,
            } => {
                let Ok(term) = str::from_utf8(term) else {
                    return 0.0;
                };
                // A character takes at most four bytes.
                if term.len() > 4 * (text.len() + distance) {
                    return 0.0;
                }
                let term: Vec<_> = term.chars().collect();
                if !term.starts_with(&text[..*prefix]) {
                    return 0.0;
                }
                let (own, other) = (&text[*prefix..], &term[*prefix..]);
                return match edits(own, other, *distance, *transpositions) {
                    None => 0.0,
                    Some(0) => 1.0,
                    Some(edits) => {
                        let length = text.len().min(term.len());
                        if length == 0 {
                            return 0.0;
                        }
                        // Lucene computes this in single precision.
                        #[allow(clippy::as_conversions)]
                        let boost = 1.0 - edits as f32 / length as f32;
                        f64::from(boost).max(f64::MIN_POSITIVE)
                    }
                };
            }
        };
        if matched { 1.0 } else { 0.0 }
    }

    /// Whether only one term matches.
    pub(crate) fn is_exact(&self) -> bool {
        matches!(self.0, Kind::Exact(_))
    }

    /// About how many bytes this takes.
    pub(crate) fn weight(&self) -> usize {
        match &self.0 {
            Kind::Automaton(automaton) => 64 + 24 * automaton.size(),
            Kind::Glob(globs) => 64 + 8 * globs.len(),
            Kind::Fuzzy { text, .. } => 64 + 4 * text.len(),
            Kind::Exact(text) | Kind::Prefix(text) => 64 + text.len(),
            Kind::Between { .. } => 256,
        }
    }
}

fn globs(pattern: &str, fold: bool) -> Vec<Glob> {
    let mut globs = Vec::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        globs.push(match c {
            '*' if matches!(globs.last(), Some(Glob::Any)) => continue,
            '*' => Glob::Any,
            '?' => Glob::One,
            '\\' => match chars.next() {
                Some(escaped) => Glob::Char(escaped),
                None => Glob::Char(c),
            },
            c if fold => Glob::Folded(c),
            c => Glob::Char(c),
        });
    }
    globs
}

/// Going back to the last star only is enough, since an earlier one could not match more.
fn glob(globs: &[Glob], term: &str) -> bool {
    let mut at = 0;
    let mut rest = term.chars();
    let mut star = None;
    loop {
        if let Some(Glob::Any) = globs.get(at) {
            at += 1;
            if at == globs.len() {
                return true;
            }
            star = Some((at, rest.clone()));
            continue;
        }
        match (rest.next(), globs.get(at)) {
            (None, None) => return true,
            (Some(c), Some(glob)) if glob.accepts(c) => at += 1,
            (None, _) => return false,
            _ => {
                let Some((after, from)) = &mut star else {
                    return false;
                };
                from.next();
                at = *after;
                rest = from.clone();
            }
        }
    }
}

/// How many edits make one text of the other, if they are not more than `max`. A transposition
/// can not have another edit between its characters.
fn edits(a: &[char], b: &[char], max: usize, transpositions: bool) -> Option<usize> {
    if a.len().abs_diff(b.len()) > max {
        return None;
    }
    if max == 0 {
        return (a == b).then_some(0);
    }
    // Only cells this close to the diagonal can hold `max` or less. The index of a cell is its
    // column less its row, plus `max`.
    const WIDTH: usize = 2 * MAX_EDITS + 1;
    let far = max + 1;
    let mut before = [far; WIDTH];
    let mut last = [far; WIDTH];
    for column in 0..=max {
        last[column + max] = column;
    }
    for i in 1..=a.len() {
        let mut row = [far; WIDTH];
        for d in 0..=2 * max {
            let Some(j) = (i + d).checked_sub(max).filter(|j| *j <= b.len()) else {
                continue;
            };
            if j == 0 {
                row[d] = i;
                continue;
            }
            let mut best = last[d] + usize::from(a[i - 1] != b[j - 1]);
            if d > 0 {
                best = best.min(row[d - 1] + 1);
            }
            if d < 2 * max {
                best = best.min(last[d + 1] + 1);
            }
            let swapped = i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1];
            if transpositions && swapped {
                best = best.min(before[d] + 1);
            }
            row[d] = best;
        }
        if row.iter().all(|edits| *edits > max) {
            return None;
        }
        before = std::mem::replace(&mut last, row);
    }
    Some(last[b.len() + max - a.len()]).filter(|edits| *edits <= max)
}

/// A prefix that every match has.
pub fn literal_prefix(pattern: &TermPattern) -> String {
    let Ok(Matcher(kind)) = Matcher::new(pattern) else {
        return String::new();
    };
    match (kind, pattern) {
        (Kind::Glob(globs), _) => {
            let fixed = globs.iter().map_while(|glob| match glob {
                Glob::Char(c) => Some(*c),
                Glob::Folded(c) if !c.is_ascii_alphabetic() => Some(*c),
                _ => None,
            });
            fixed.collect()
        }
        (Kind::Automaton(automaton), _) => automaton.prefix(),
        (
            Kind::Fuzzy {
                text,
                distance,
                prefix,
                ..
            },
            _,
        ) => {
            let fixed = if distance == 0 { text.len() } else { prefix };
            text[..fixed].iter().collect()
        }
        (_, TermPattern::Exact { text } | TermPattern::Prefix { text, .. }) => text.clone(),
        (
            _,
            TermPattern::Between {
                from: Some((from, _)),
                to: Some((to, _)),
            },
        ) => {
            let shared = from.chars().zip(to.chars()).take_while(|(a, b)| a == b);
            shared.map(|(c, _)| c).collect()
        }
        _ => String::new(),
    }
}

thread_local! {
    static MATCHERS: RefCell<Cache<Option<Matcher>>> = const { RefCell::new(Cache::new()) };
}

/// [`Matcher::matches`] for a [`TermPattern`] as JSON. A pattern that is not valid matches nothing.
pub fn term(code: &[u8], term: &[u8]) -> f64 {
    let matcher = MATCHERS.with_borrow_mut(|matchers| {
        matchers.get(code, |code| {
            let pattern = serde_json::from_slice::<TermPattern>(code).ok();
            let matcher = pattern.and_then(|pattern| Matcher::new(&pattern).ok());
            let weight = matcher.as_ref().map_or(0, Matcher::weight);
            (matcher, weight)
        })
    });
    matcher.as_ref().as_ref().map_or(0.0, |m| m.matches(term))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TERMS: &[&str] = &[
        "a", "ab", "abc", "ba", "K", "k", "7", "12", "007", "a*b", "straße", "é", "😀",
    ];

    fn matching(pattern: &TermPattern) -> Vec<&'static str> {
        let code = serde_json::to_vec(pattern).unwrap();
        let prefix = literal_prefix(pattern);
        let found = TERMS
            .iter()
            .filter(|text| term(&code, text.as_bytes()) > 0.0);
        found
            .inspect(|text| assert!(text.starts_with(&prefix)))
            .copied()
            .collect()
    }

    fn regexp(pattern: &str, flags: u32, fold: bool) -> TermPattern {
        TermPattern::Regexp {
            pattern: pattern.to_owned(),
            flags,
            fold,
            max_states: DEFAULT_MAX_STATES,
        }
    }

    #[mz_ore::test]
    fn regexps_match_as_in_opensearch() {
        let every = flags::ALL | flags::COMPLEMENT;
        for (pattern, flags, fold, expected) in [
            ("ab?", every, false, &["a", "ab"][..]),
            ("a.*&.*b", every, false, &["ab", "a*b"]),
            ("a.*&.*b", flags::NONE, false, &[]),
            ("<1-20>", every, false, &["7", "12", "007"]),
            ("<01-20>", every, false, &["12"]),
            ("\\d+", every, false, &["7", "12", "007"]),
            ("k", every, true, &["K", "k"]),
            (
                "~(a.*)&@",
                every,
                false,
                &["ba", "K", "k", "7", "12", "007", "straße", "é", "😀"],
            ),
            ("\"a*b\"", every, false, &["a*b"]),
            (".", every, false, &["a", "K", "k", "7", "é", "😀"]),
            ("#", every, false, &[]),
        ] {
            assert_eq!(
                matching(&regexp(pattern, flags, fold)),
                expected,
                "{pattern}"
            );
        }
        for pattern in ["(", "[", "a{3,2}", "a)"] {
            assert!(regexp(pattern, every, false).check().is_err(), "{pattern}");
        }
    }

    #[mz_ore::test]
    fn patterns_are_bounded() {
        for pattern in [
            "(a|b)*a(a|b){40}",
            "((a{50}){50}){50}",
            "a{99999999999}",
            &"(".repeat(50_000),
            &"~(".repeat(500),
            &"a|".repeat(50_000),
        ] {
            let pattern = regexp(pattern, flags::ALL | flags::COMPLEMENT, false);
            // Whether they are refused does not matter as long as this ends.
            term(&serde_json::to_vec(&pattern).unwrap(), b"ab");
            literal_prefix(&pattern);
        }
        assert_eq!(term(b"garbage", b"a"), 0.0);
    }

    #[mz_ore::test]
    fn wildcards_and_prefixes() {
        for (pattern, fold, expected) in [
            ("a*", false, &["a", "ab", "abc", "a*b"][..]),
            ("a\\*b", false, &["a*b"]),
            ("?", false, &["a", "K", "k", "7", "é", "😀"]),
            ("k", true, &["K", "k"]),
        ] {
            let pattern = pattern.to_owned();
            assert_eq!(matching(&TermPattern::Wildcard { pattern, fold }), expected);
        }
        let text = "ab".to_owned();
        assert_eq!(
            matching(&TermPattern::Prefix { text, fold: false }),
            ["ab", "abc"]
        );
    }

    #[mz_ore::test]
    fn fuzzy_matches_have_the_boosts_of_lucene() {
        let boost = |text: &str, distance, transpositions, term: &str| {
            let pattern = TermPattern::Fuzzy {
                text: text.to_owned(),
                distance,
                prefix: 0,
                transpositions,
            };
            Matcher::new(&pattern).unwrap().matches(term.as_bytes())
        };
        assert_eq!(boost("ab", 1, true, "ab"), 1.0);
        assert_eq!(boost("ab", 1, true, "ba"), 0.5);
        assert_eq!(boost("ab", 1, false, "ba"), 0.0);
        assert!((boost("abcd", 1, true, "abc") - 2.0 / 3.0).abs() < 1e-6);
        assert_eq!(boost("ab", 0, true, "abc"), 0.0);
    }
}
