// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;
use std::ops::Range;

use unicode_properties::{GeneralCategory, GeneralCategoryGroup, UnicodeGeneralCategory};

use crate::chain::{Stream, Term, Utf16, WORD, len};
use crate::filter::retain;
use crate::grammar::{ACRONYM_DEP, Grammar, HOST};
use crate::is_letter;
use crate::regex::{Longest, Pattern};

#[derive(Debug)]
pub(crate) enum Tokenizer {
    Grammar {
        grammar: Grammar,
        max: usize,
    },
    /// Runs of characters of a set.
    Runs {
        set: CharSet,
        max: usize,
        lowercase: bool,
    },
    Keyword,
    /// What is between matches, or a group of each match.
    Pattern {
        pattern: Pattern,
        group: Option<usize>,
    },
    /// The longest matches, or what is between those.
    Simple {
        pattern: Longest,
        split: bool,
    },
    Grams {
        min: usize,
        max: usize,
        edge: bool,
        set: CharSet,
    },
    Path {
        delimiter: char,
        replacement: char,
        skip: usize,
        reverse: bool,
    },
}

/// A set of characters. A character is in it if it has any of the properties, or the opposite.
#[derive(Clone, Debug, Default)]
pub(crate) struct CharSet {
    pub not: bool,
    pub letter: bool,
    pub digit: bool,
    pub whitespace: bool,
    pub punctuation: bool,
    pub symbol: bool,
    pub categories: Vec<GeneralCategory>,
    pub chars: BTreeSet<char>,
}

impl CharSet {
    pub fn all() -> CharSet {
        CharSet {
            not: true,
            ..Default::default()
        }
    }

    pub fn contains(&self, c: char) -> bool {
        let group = |on: bool, group| on && c.general_category_group() == group;
        let any = self.letter && is_letter(c)
            || self.digit && c.general_category() == GeneralCategory::DecimalNumber
            || self.whitespace && is_whitespace(c)
            || group(self.punctuation, GeneralCategoryGroup::Punctuation)
            || group(self.symbol, GeneralCategoryGroup::Symbol)
            || !self.categories.is_empty() && self.categories.contains(&c.general_category())
            || self.chars.contains(&c);
        any != self.not
    }
}

/// White space as Java has it, which does not include spaces that do not break.
pub(crate) fn is_whitespace(c: char) -> bool {
    match c {
        '\t'..='\r' | '\x1c'..='\x20' => true,
        '\u{a0}' | '\u{2007}' | '\u{202f}' => false,
        c => !c.is_ascii() && c.general_category_group() == GeneralCategoryGroup::Separator,
    }
}

impl Tokenizer {
    pub fn stream(&self, text: &str) -> Stream {
        let mut terms = vec![];
        let mut utf16 = Utf16::new(text);
        let mut push = |span: Range<usize>, kind| {
            let term = &text[span.clone()];
            let (start, end) = (utf16.unit(span.start), utf16.unit(span.end));
            terms.push(Term::new(term.into(), start, end, kind));
        };
        match self {
            Tokenizer::Grammar { grammar, max } => {
                grammar.words(text, *max, push);
                for term in terms.iter_mut().filter(|term| term.kind == ACRONYM_DEP) {
                    term.kind = HOST;
                    term.text.pop();
                }
            }
            Tokenizer::Runs {
                set,
                max,
                lowercase,
            } => {
                for span in runs(text, |c| set.contains(c), *max) {
                    push(span, WORD);
                }
                if *lowercase {
                    for term in &mut terms {
                        term.text = crate::lowercase(&term.text);
                    }
                }
            }
            Tokenizer::Keyword => push(0..text.len(), WORD),
            Tokenizer::Pattern { pattern, group } => match group {
                Some(group) => {
                    let groups = pattern.find_all(text).map(|found| found.get_group(*group));
                    for span in groups.flatten().filter(|span| !span.is_empty()) {
                        push(span.range(), WORD);
                    }
                }
                None => {
                    let mut from = 0;
                    for found in pattern.find_all(text) {
                        let found = found.get_match().expect("only returns matches");
                        if found.start() > from {
                            push(from..found.start(), WORD);
                        }
                        from = found.end();
                    }
                    if from < text.len() {
                        push(from..text.len(), WORD);
                    }
                }
            },
            Tokenizer::Simple { pattern, split } => simple(pattern, *split, text, push),
            Tokenizer::Grams {
                min,
                max,
                edge,
                set,
            } => grams(text, *min, *max, *edge, set, push),
            Tokenizer::Path {
                delimiter,
                replacement,
                skip,
                reverse: false,
            } => terms = path(text, *delimiter, *replacement, *skip),
            Tokenizer::Path {
                delimiter,
                replacement,
                skip,
                reverse: true,
            } => {
                let mut starts = vec![0];
                for (at, delimiter) in text.match_indices(*delimiter) {
                    starts.push(at + delimiter.len());
                }
                let len = text.len();
                if starts.last().is_some_and(|last| *last < len) {
                    starts.push(len);
                }
                let last = (starts.len() - 1).checked_sub(*skip);
                for start in &starts[..last.unwrap_or(0)] {
                    push(*start..starts[last.unwrap_or(0)], WORD);
                }
                for term in &mut terms {
                    term.text = term
                        .text
                        .replace(*delimiter, replacement.encode_utf8(&mut [0; 4]));
                }
            }
        }
        let stream = Stream {
            terms,
            end: Utf16::new(text).unit(text.len()),
            gap: 0,
        };
        match self {
            // Of the grammars, this one leaves out what is too long.
            Tokenizer::Grammar {
                grammar: Grammar::Classic,
                max,
            } => retain(stream, |term| term.end - term.start <= *max),
            _ => stream,
        }
    }
}

/// The longest runs of characters. Those that reach `max` UTF-16 units end there.
pub(crate) fn runs(
    text: &str,
    keep: impl Fn(char) -> bool,
    max: usize,
) -> impl Iterator<Item = Range<usize>> {
    let mut chars = text.char_indices();
    std::iter::from_fn(move || {
        let (start, first) = chars.by_ref().find(|(_, c)| keep(*c))?;
        let mut end = start + first.len_utf8();
        let mut units = first.len_utf16();
        while units < max {
            match chars.next() {
                Some((at, c)) if keep(c) => {
                    end = at + c.len_utf8();
                    units += c.len_utf16();
                }
                _ => break,
            }
        }
        Some(start..end)
    })
}

fn simple(
    pattern: &Longest,
    split: bool,
    text: &str,
    mut push: impl FnMut(Range<usize>, &'static str),
) {
    let mut search = pattern.searcher();
    // Where the text begins that is not part of a separator.
    let mut from = 0;
    let mut at = 0;
    while let Some(c) = text[at..].chars().next() {
        let found = search(&text[at..]);
        match found.longest {
            Some((len, _)) => {
                if !split {
                    push(at..at + len, WORD);
                } else if from < at {
                    push(from..at, WORD);
                }
                at += len;
                from = at;
            }
            // Lucene does not look at the rest again if the text ends within a match.
            None if found.partial => break,
            None => at += c.len_utf8(),
        }
    }
    if split && from < text.len() {
        push(from..text.len(), WORD);
    }
}

fn grams(
    text: &str,
    min: usize,
    max: usize,
    edge: bool,
    set: &CharSet,
    mut push: impl FnMut(Range<usize>, &'static str),
) {
    let mut inside = false;
    for (start, c) in text.char_indices() {
        let before = std::mem::replace(&mut inside, set.contains(c));
        if !inside || edge && before {
            continue;
        }
        let chars = text[start..].char_indices().take(max);
        let run = chars.take_while(|(_, c)| set.contains(*c));
        for (i, c) in run.skip(min - 1) {
            push(start..start + i + c.len_utf8(), WORD);
        }
    }
}

/// Each token adds one more part of a path to the token before.
fn path(text: &str, delimiter: char, replacement: char, skip: usize) -> Vec<Term> {
    let mut terms = vec![];
    let mut path = String::new();
    let mut start = 0;
    let mut skipped = 0;
    let mut push = |path: &str, start| {
        terms.push(Term::new(path.into(), start, start + len(path), WORD));
    };
    // Whether something came after the last delimiter that ended a token.
    let mut added = false;
    for c in text.chars() {
        let keep = if !added {
            added = true;
            skipped += 1;
            skipped > skip
        } else if c == delimiter {
            if skipped > skip {
                push(&path, start);
            }
            skipped += 1;
            skipped > skip
        } else {
            skipped > skip
        };
        if keep {
            path.push(if c == delimiter { replacement } else { c });
        } else {
            start += c.len_utf16();
        }
    }
    if added && skipped > skip {
        push(&path, start);
    }
    terms
}
