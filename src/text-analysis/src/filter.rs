// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Range;
use std::sync::{Arc, LazyLock};

use unicode_properties::{GeneralCategory, UnicodeGeneralCategory};

use crate::chain::{Stream, Term, len};
use crate::grammar::{ACRONYM, APOSTROPHE};
use crate::lower;
use crate::regex::{Pattern, Replacement};
use crate::tokenizer::is_whitespace;

/// Changes, removes or adds tokens.
#[derive(Clone)]
pub(crate) struct Filter {
    filter: Arc<dyn Fn(Stream) -> Stream + Send + Sync>,
    /// Whether Lucene's filter asks for the token after one before it returns the one.
    /// Only [`multiplex`] can tell.
    reads_ahead: bool,
    /// Whether tokens at the same position are alternatives of each other even if one of them spans
    /// more positions, which only matters for queries.
    pub flat: bool,
}

impl Filter {
    pub fn new(filter: impl Fn(Stream) -> Stream + Send + Sync + 'static) -> Filter {
        Filter {
            filter: Arc::new(filter),
            reads_ahead: false,
            flat: false,
        }
    }

    /// As `new`, for a filter that reads ahead.
    pub fn ahead(filter: impl Fn(Stream) -> Stream + Send + Sync + 'static) -> Filter {
        Filter {
            reads_ahead: true,
            ..Filter::new(filter)
        }
    }

    pub fn apply(&self, stream: Stream) -> Stream {
        (self.filter)(stream)
    }

    /// Changes the text of each token.
    pub fn each(change: impl Fn(&mut String) + Send + Sync + 'static) -> Filter {
        Filter::new(move |mut stream| {
            for term in &mut stream.terms {
                change(&mut term.text);
            }
            stream
        })
    }

    /// As `each`, with the characters of the text.
    pub fn chars(change: impl Fn(&mut Vec<char>) + Send + Sync + 'static) -> Filter {
        Filter::each(move |text| {
            let mut chars = text.chars().collect();
            change(&mut chars);
            text.clear();
            text.extend(chars);
        })
    }

    /// As `each`, for tokens that are no keywords.
    pub fn unless_keyword(change: impl Fn(&mut String) + Send + Sync + 'static) -> Filter {
        Filter::new(move |mut stream| {
            for term in stream.terms.iter_mut().filter(|term| !term.keyword) {
                change(&mut term.text);
            }
            stream
        })
    }

    /// Finds the stem of each token that is no keyword.
    pub fn stem(stem: impl Fn(&mut Vec<char>) + Send + Sync + 'static) -> Filter {
        Filter::unless_keyword(move |text| {
            let mut chars = text.chars().collect();
            stem(&mut chars);
            text.clear();
            text.extend(chars);
        })
    }

    /// A filter that does [`retain`].
    pub fn retain(keep: impl Fn(&Term) -> bool + Send + Sync + 'static) -> Filter {
        Filter::new(move |stream| retain(stream, &keep))
    }

    /// Makes one filter of several.
    pub fn sequence(filters: Vec<Filter>) -> Filter {
        let reads_ahead = filters.iter().any(|filter| filter.reads_ahead);
        Filter {
            reads_ahead,
            flat: filters.iter().any(|filter| filter.flat),
            ..Filter::new(move |stream| filters.iter().fold(stream, |stream, f| f.apply(stream)))
        }
    }
}

/// Removes tokens and leaves holes at their positions.
pub(crate) fn retain(mut stream: Stream, keep: impl Fn(&Term) -> bool) -> Stream {
    let mut gap = 0;
    stream.terms.retain_mut(|term| {
        let keep = keep(term);
        if keep {
            term.gap += std::mem::take(&mut gap);
        } else {
            gap += term.gap;
        }
        keep
    });
    stream.gap += gap;
    stream
}

/// A set of words.
#[derive(Clone, Debug, Default)]
pub(crate) struct Words {
    words: BTreeSet<String>,
    ignore_case: bool,
}

impl Words {
    pub fn new(words: impl IntoIterator<Item = String>, ignore_case: bool) -> Words {
        let fold = |word: String| {
            if ignore_case {
                crate::lowercase(&word)
            } else {
                word
            }
        };
        Words {
            words: words.into_iter().map(fold).collect(),
            ignore_case,
        }
    }

    pub fn contains(&self, word: &str) -> bool {
        if self.ignore_case {
            self.words.contains(&crate::lowercase(word))
        } else {
            self.words.contains(word)
        }
    }
}

/// Removes words, though not the last one if `last` is false and no text follows it.
pub(crate) fn stop(words: Words, last: bool) -> Filter {
    if last {
        return Filter::retain(move |term| !words.contains(&term.text));
    }
    Filter::new(move |mut stream| {
        let end = stream.end;
        let last = stream.terms.pop();
        for term in &mut stream.terms {
            if words.contains(&term.text) {
                term.kind = REMOVED;
            }
        }
        if let Some(mut term) = last {
            if words.contains(&term.text) {
                if term.end == end {
                    term.keyword = true;
                } else {
                    term.kind = REMOVED;
                }
            }
            stream.terms.push(term);
        }
        retain(stream, |term| term.kind != REMOVED)
    })
}

/// Marks tokens that a filter is about to remove.
const REMOVED: &str = "";

pub(crate) fn keywords(is_keyword: impl Fn(&str) -> bool + Send + Sync + 'static) -> Filter {
    Filter::new(move |mut stream| {
        for term in &mut stream.terms {
            term.keyword |= is_keyword(&term.text);
        }
        stream
    })
}

/// Replaces words by what does not get stemmed further.
pub(crate) fn override_stems(stems: BTreeMap<String, String>) -> Filter {
    Filter::new(move |mut stream| {
        for term in stream.terms.iter_mut().filter(|term| !term.keyword) {
            if let Some(stem) = stems.get(&term.text) {
                term.text.clone_from(stem);
                term.keyword = true;
            }
        }
        stream
    })
}

/// Has each token twice, once as a keyword.
pub(crate) fn keyword_repeat() -> Filter {
    Filter::new(|mut stream| {
        let twice = |mut term: Term| {
            let mut again = term.clone();
            term.keyword = true;
            again.keyword = false;
            again.gap = 0;
            [term, again]
        };
        stream.terms = stream.terms.into_iter().flat_map(twice).collect();
        stream
    })
}

/// Removes what comes before an apostrophe if that is an article.
pub(crate) fn elision(articles: Words) -> Filter {
    Filter::each(move |text| {
        if let Some(at) = text.find(['\'', '’'])
            && articles.contains(&text[..at])
        {
            let apostrophe = text[at..].chars().next().map_or(0, char::len_utf8);
            text.drain(..at + apostrophe);
        }
    })
}

/// Removes the possessive and the dots of acronyms from the tokens of the classic tokenizer.
pub(crate) fn classic() -> Filter {
    Filter::new(|mut stream| {
        for term in &mut stream.terms {
            let text = &mut term.text;
            if term.kind == APOSTROPHE && (text.ends_with("'s") || text.ends_with("'S")) {
                text.truncate(text.len() - 2);
            } else if term.kind == ACRONYM {
                text.retain(|c| c != '.');
            }
        }
        stream
    })
}

/// Turns letters with marks and the like into ASCII. The original may stay as well.
pub(crate) fn fold(preserve_original: bool) -> Filter {
    static FOLDING: LazyLock<BTreeMap<char, String>> = LazyLock::new(|| {
        #[derive(serde::Deserialize)]
        struct File {
            folding: BTreeMap<char, String>,
        }
        let file: File = serde_json::from_str(include_str!("data/folding.json")).expect("valid");
        file.folding
    });
    Filter::new(move |mut stream| {
        let mut terms = Vec::with_capacity(stream.terms.len());
        for mut term in stream.terms {
            if term.text.is_ascii() {
                terms.push(term);
                continue;
            }
            let mut folded = String::with_capacity(term.text.len());
            for c in term.text.chars() {
                match FOLDING.get(&c) {
                    Some(ascii) if !c.is_ascii() => folded.push_str(ascii),
                    _ => folded.push(c),
                }
            }
            let original = std::mem::replace(&mut term.text, folded);
            let original = (preserve_original && original != term.text).then(|| Term {
                text: original,
                gap: 0,
                ..term.clone()
            });
            terms.push(term);
            terms.extend(original);
        }
        stream.terms = terms;
        stream
    })
}

/// Keeps the first UTF-16 units.
pub(crate) fn truncate(max: usize) -> Filter {
    Filter::unless_keyword(move |text| {
        let mut units = 0;
        let end = text.char_indices().find(|(_, c)| {
            units += c.len_utf16();
            units > max
        });
        if let Some((end, _)) = end {
            text.truncate(end);
        }
    })
}

pub(crate) fn trim() -> Filter {
    Filter::each(|text| {
        let trimmed = text.trim_matches(is_whitespace);
        if trimmed.len() < text.len() {
            *text = trimmed.into();
        }
    })
}

pub(crate) fn reverse() -> Filter {
    Filter::each(|text| *text = text.chars().rev().collect())
}

/// Has the first tokens only. With `consume` the others are read all the same, so that filters after
/// this one know where the text ends.
pub(crate) fn limit(max: usize, consume: bool) -> Filter {
    Filter::new(move |mut stream| {
        if !consume && let Some(last) = stream.terms.get(max - 1) {
            stream.end = last.end;
            stream.gap = 0;
        }
        stream.terms.truncate(max);
        stream
    })
}

/// Removes tokens that were there before, with the hole that another filter left before them.
pub(crate) fn unique(same_position: bool) -> Filter {
    Filter::new(move |mut stream| {
        let mut seen = BTreeSet::new();
        stream.terms.retain(|term| {
            if same_position && term.gap > 0 {
                seen.clear();
            }
            seen.insert(term.text.clone())
        });
        stream
    })
}

pub(crate) fn replace(pattern: Pattern, replacement: Replacement, all: bool) -> Filter {
    Filter::each(move |text| {
        let mut out = String::new();
        let mut end = 0;
        for captures in pattern
            .find_all(text)
            .take(if all { usize::MAX } else { 1 })
        {
            let found = captures.get_match().expect("only returns matches");
            out.push_str(&text[end..found.start()]);
            replacement.append(text, &captures, &mut out);
            end = found.end();
        }
        out.push_str(&text[end..]);
        *text = out;
    })
}

/// Adds the groups of matches, in the order in which they start.
pub(crate) fn capture(patterns: Vec<Pattern>, preserve_original: bool) -> Filter {
    Filter::new(move |mut stream| {
        let mut terms = vec![];
        for term in stream.terms {
            let text = &term.text;
            // Of those that could be next, one of each pattern, the first to start is.
            let mut queues = vec![];
            for pattern in &patterns {
                let mut queue = VecDeque::new();
                for captures in pattern.find_all(text) {
                    for group in 1..=pattern.groups() {
                        let span = captures.get_group(group).map(|span| span.range());
                        let is_part = |span: &Range<usize>| {
                            !span.is_empty() && !(preserve_original && *span == (0..text.len()))
                        };
                        queue.extend(span.filter(is_part));
                    }
                }
                queues.push(queue);
            }
            let mut parts = vec![];
            while let Some(queue) = queues
                .iter_mut()
                .filter(|queue| !queue.is_empty())
                .min_by_key(|queue| queue[0].start)
            {
                parts.extend(queue.pop_front().map(|span| text[span].to_string()));
            }
            if preserve_original || parts.is_empty() {
                parts.insert(0, term.text.clone());
            }
            for (i, text) in parts.into_iter().enumerate() {
                let gap = if i == 0 { term.gap } else { 0 };
                terms.push(Term {
                    text,
                    gap,
                    ..term.clone()
                });
            }
        }
        stream.terms = terms;
        stream
    })
}

/// Splits tokens into runs of characters, or only those from the start of each.
pub(crate) fn grams(min: usize, max: usize, edge: bool, preserve_original: bool) -> Filter {
    Filter::new(move |mut stream| {
        let mut terms = vec![];
        let mut gap = 0;
        for term in stream.terms {
            gap += term.gap;
            let text = &term.text;
            let mut ends: Vec<_> = text.char_indices().map(|(at, _)| at).collect();
            ends.push(text.len());
            let count = ends.len() - 1;
            let mut push = |text: &str| {
                terms.push(Term {
                    text: text.into(),
                    gap: std::mem::take(&mut gap),
                    ..term.clone()
                });
            };
            if preserve_original && count < min {
                push(text);
                continue;
            }
            for start in 0..if edge { 1 } else { count } {
                for len in min..=max.min(count - start) {
                    push(&text[ends[start]..ends[start + len]]);
                }
            }
            if preserve_original && count > max {
                push(text);
            }
        }
        stream.terms = terms;
        stream.gap = gap;
        stream
    })
}

/// Puts all different tokens in order into one.
pub(crate) fn fingerprint(separator: char, max: usize) -> Filter {
    Filter::ahead(move |stream| {
        // In the order of Java's strings, in which characters are UTF-16 units.
        let mut words = BTreeMap::new();
        for term in stream.terms {
            words.insert(term.text.encode_utf16().collect::<Vec<_>>(), term.text);
        }
        let size = words.keys().map(Vec::len).sum::<usize>() + words.len().saturating_sub(1);
        let mut terms = vec![];
        if !words.is_empty() && size <= max {
            let mut text = String::new();
            for word in words.values() {
                if !text.is_empty() {
                    text.push(separator);
                }
                text.push_str(word);
            }
            terms.push(Term::new(text, 0, stream.end, "fingerprint"));
        }
        // Lucene's filter ends in the state of its token, which has a position.
        Stream {
            terms,
            gap: 1,
            ..stream
        }
    })
}

/// Adds each token that is next to a common word together with that word.
pub(crate) fn common_grams(common: Words, query_mode: bool) -> Filter {
    const GRAM: &str = "gram";
    Filter::ahead(move |mut stream| {
        let mut terms: Vec<Term> = vec![];
        let mut before: Option<(Term, bool)> = None;
        for term in stream.terms {
            let is_common = common.contains(&term.text);
            if let Some((before, was_common)) = &before
                && (is_common || *was_common)
            {
                let mut gram = Term::new(
                    format!("{}_{}", before.text, term.text),
                    before.start,
                    term.end,
                    GRAM,
                );
                gram.gap = 0;
                gram.length = 2;
                terms.push(gram);
            }
            terms.push(term.clone());
            before = Some((term, is_common));
        }
        if query_mode {
            // Only words that are in none of the pairs stay.
            let mut kept: Vec<Term> = vec![];
            let mut last_gram = false;
            let mut iter = terms.into_iter().peekable();
            while let Some(mut term) = iter.next() {
                let gram = term.kind == GRAM;
                let next_gram = iter.peek().is_some_and(|next| next.kind == GRAM);
                let keep = match iter.peek() {
                    Some(_) => !next_gram,
                    None => !last_gram,
                };
                if keep {
                    last_gram = iter.peek().is_some_and(|_| gram);
                    if gram {
                        term.gap = 1;
                        term.length = 1;
                    }
                    kept.push(term);
                }
            }
            terms = kept;
        }
        stream.terms = terms;
        stream
    })
}

/// Passes each token through several filters and has all that come out.
///
/// As in OpenSearch, a filter sees tokens together if no token for another filter comes between
/// them, and what a filter returns after it has read ahead also goes through the next filter.
pub(crate) fn multiplex(filters: Vec<Filter>) -> Filter {
    let unique = unique(true);
    Filter::new(move |mut stream| {
        // Tokens with the filter that they are for.
        let mut inputs = vec![];
        for term in stream.terms {
            inputs.push((0, term.clone()));
            let more = 1..filters.len();
            inputs.extend(more.map(|i| {
                (
                    i,
                    Term {
                        gap: 0,
                        ..term.clone()
                    },
                )
            }));
        }
        for (i, filter) in filters.iter().enumerate() {
            let mut outputs = Vec::with_capacity(inputs.len());
            let mut rest = inputs.into_iter().peekable();
            // Added to the gap of the next token. Below zero, OpenSearch may fail.
            let mut carry = 0;
            while let Some((for_filter, mut term)) = rest.next() {
                term.gap = term.gap.saturating_add_signed(std::mem::take(&mut carry));
                if for_filter != i {
                    outputs.push((for_filter, term));
                    continue;
                }
                // Filters may expect that the first token has a position of its own.
                let adjust = term.gap == 0;
                term.gap = term.gap.max(1);
                let mut terms = vec![term];
                while let Some((_, term)) = rest.next_if(|(for_filter, _)| *for_filter == i) {
                    terms.push(term);
                }
                let next = rest.peek();
                let mut out = filter.apply(Stream {
                    terms,
                    end: next.map_or(stream.end, |(_, next)| next.end),
                    gap: 0,
                });
                carry = isize::try_from(out.gap).unwrap_or(isize::MAX);
                match out.terms.first_mut() {
                    Some(first) if adjust => first.gap = first.gap.saturating_sub(1),
                    None if adjust => carry -= 1,
                    _ => {}
                }
                let for_filter = match next {
                    Some((next, _)) if filter.reads_ahead => *next,
                    _ => i,
                };
                outputs.extend(out.terms.into_iter().map(|term| (for_filter, term)));
            }
            stream.gap = stream.gap.saturating_add_signed(carry);
            inputs = outputs;
        }
        stream.terms = inputs.into_iter().map(|(_, term)| term).collect();
        unique.apply(stream)
    })
}

#[derive(Clone, Debug)]
pub(crate) struct Shingles {
    pub min: usize,
    pub max: usize,
    pub unigrams: bool,
    pub unigrams_if_none: bool,
    pub separator: String,
    pub filler: String,
}

impl Shingles {
    /// Adds sequences of tokens. `filler` is for positions without one.
    pub fn apply(&self, mut stream: Stream) -> Stream {
        // Each position, and whether it is a hole.
        let mut inputs: Vec<(Term, bool)> = vec![];
        for term in stream.terms {
            for _ in 1..term.gap.clamp(1, self.max) {
                inputs.push((self.fill(&term), true));
            }
            inputs.push((term, false));
        }
        let end = Term::new(String::new(), stream.end, stream.end, crate::chain::WORD);
        for _ in 0..stream.gap.min(self.max - 1) {
            inputs.push((self.fill(&end), true));
        }
        let mut smallest = if self.unigrams { 1 } else { self.min };
        let mut terms = vec![];
        for start in 0..inputs.len() {
            let window = &inputs[start..inputs.len().min(start + self.max)];
            if self.unigrams_if_none && terms.is_empty() && window.len() < self.min {
                smallest = 1;
            }
            let mut first = true;
            let sizes = (smallest..=1).chain(self.min..=self.max);
            for size in sizes.take_while(|size| *size <= window.len()) {
                let gram = &window[..size];
                if gram.iter().all(|(_, hole)| *hole) {
                    continue;
                }
                let mut text = String::new();
                for (i, (term, _)) in gram.iter().enumerate() {
                    if i > 0 {
                        text.push_str(&self.separator);
                    }
                    text.push_str(&term.text);
                }
                let head = &gram[0].0;
                terms.push(Term {
                    text,
                    end: gram[size - 1].0.end,
                    gap: usize::from(std::mem::take(&mut first)),
                    length: if self.unigrams {
                        size
                    } else {
                        (size + 1).saturating_sub(self.min).max(1)
                    },
                    kind: if size > 1 { "shingle" } else { head.kind },
                    ..head.clone()
                });
            }
            // Lucene stops at the first place where it finds nothing.
            if first {
                break;
            }
        }
        stream.terms = terms;
        stream
    }

    fn fill(&self, before: &Term) -> Term {
        Term {
            text: self.filler.clone(),
            end: before.start,
            ..before.clone()
        }
    }
}

/// Turkish has an i with and one without a dot, in lower case and in upper case.
pub(crate) fn lowercase_turkish() -> Filter {
    Filter::chars(|text| {
        let is_mark = |c: &char| c.general_category() == GeneralCategory::NonspacingMark;
        let mut out = Vec::with_capacity(text.len());
        let mut after_i = false;
        for (i, c) in text.iter().enumerate() {
            after_i = *c == 'I' || after_i && is_mark(c);
            match c {
                '\u{307}' if after_i => {}
                'I' => {
                    let mut marks = text[i + 1..].iter().take_while(|c| is_mark(c));
                    after_i = marks.any(|c| *c == '\u{307}');
                    out.push(if after_i { 'i' } else { 'ı' });
                }
                c => out.push(lower(*c)),
            }
        }
        *text = out;
    })
}

pub(crate) fn lowercase_irish() -> Filter {
    Filter::chars(|text| {
        let mutated = matches!(
            text[..],
            [
                'n' | 't',
                'A' | 'E' | 'I' | 'O' | 'U' | 'Á' | 'É' | 'Í' | 'Ó' | 'Ú',
                ..
            ]
        );
        if mutated {
            text.insert(1, '-');
        }
        text.iter_mut().for_each(|c| *c = lower(*c));
    })
}

pub(crate) fn lowercase_greek() -> Filter {
    Filter::chars(|text| {
        for c in text.iter_mut() {
            *c = match *c {
                'ς' => 'σ',
                'Ά' | 'ά' => 'α',
                'Έ' | 'έ' => 'ε',
                'Ή' | 'ή' => 'η',
                'Ί' | 'Ϊ' | 'ί' | 'ϊ' | 'ΐ' => 'ι',
                'Ύ' | 'Ϋ' | 'ύ' | 'ϋ' | 'ΰ' => 'υ',
                'Ό' | 'ό' => 'ο',
                'Ώ' | 'ώ' => 'ω',
                c => lower(c),
            };
        }
    })
}

/// Removes the possessive of English words.
pub(crate) fn possessive() -> Filter {
    Filter::each(|text| {
        let mut chars = text.char_indices().rev();
        if let (Some((_, 's' | 'S')), Some((at, '\'' | '’' | '＇'))) = (chars.next(), chars.next())
        {
            text.truncate(at);
        }
    })
}

/// Removes tokens that are too short or too long, in UTF-16 units.
pub(crate) fn length(min: usize, max: usize) -> Filter {
    Filter::retain(move |term| (min..=max).contains(&len(&term.text)))
}
