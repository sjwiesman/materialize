// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Splits tokens where the kind of character changes, as Lucene's word delimiter filters do.

use std::collections::BTreeMap;
use std::ops::Range;

use unicode_properties::{GeneralCategory, UnicodeGeneralCategory};

use crate::chain::{Stream, Term};
use crate::filter::Words;

pub(crate) const LOWER: u8 = 1;
pub(crate) const UPPER: u8 = 2;
pub(crate) const DIGIT: u8 = 4;
pub(crate) const DELIMITER: u8 = 8;
pub(crate) const ALPHA: u8 = LOWER | UPPER;
pub(crate) const ALPHANUM: u8 = ALPHA | DIGIT;

#[derive(Clone, Debug)]
pub(crate) struct Delimiter {
    pub generate_words: bool,
    pub generate_numbers: bool,
    pub catenate_words: bool,
    pub catenate_numbers: bool,
    pub catenate_all: bool,
    pub preserve_original: bool,
    pub split_on_case: bool,
    pub split_on_numerics: bool,
    pub possessive: bool,
    pub ignore_keywords: bool,
    /// Whether offsets are those of the parts. Only for graphs, others always do so.
    pub adjust_offsets: bool,
    pub protected: Words,
    /// The kinds of characters that are not what Unicode has them be.
    pub kinds: BTreeMap<char, u8>,
}

/// A run of characters of a token.
struct Part {
    span: Range<usize>,
    kind: u8,
}

/// The parts of a token.
struct Parts {
    chars: Vec<char>,
    /// The offset of each character in UTF-16 units, and the length.
    offsets: Vec<usize>,
    parts: Vec<Part>,
    /// Whether all of the token but for delimiters around it is one part.
    single: bool,
}

impl Parts {
    fn text(&self, span: &Range<usize>) -> String {
        self.chars[span.clone()].iter().collect()
    }

    /// The offsets of a run, given that of the token.
    fn place(&self, span: &Range<usize>, start: usize) -> (usize, usize) {
        (
            start + self.offsets[span.start],
            start + self.offsets[span.end],
        )
    }

    fn is_whole(&self) -> bool {
        matches!(&self.parts[..], [part, ..] if part.span == (0..self.chars.len()))
    }

    fn fits(&self, term: &Term) -> bool {
        term.end - term.start.min(term.end) == self.offsets[self.chars.len()]
    }
}

/// Neighboring parts that become one.
#[derive(Default)]
struct Run {
    text: String,
    span: Range<usize>,
    kind: u8,
    count: usize,
    position: usize,
}

impl Run {
    fn add(&mut self, parts: &Parts, part: &Part, position: usize) {
        if self.count == 0 {
            self.span.start = part.span.start;
            self.kind = part.kind;
            self.position = position;
        }
        self.text.push_str(&parts.text(&part.span));
        self.span.end = part.span.end;
        self.count += 1;
    }
}

impl Delimiter {
    fn kind(&self, c: char) -> u8 {
        if let Some(kind) = self.kinds.get(&c) {
            return *kind;
        }
        // Java has another table for the first characters, but only if there are no others.
        if u32::from(c) < 256 && self.kinds.is_empty() {
            return match c {
                c if c.is_lowercase() => LOWER,
                c if c.is_uppercase() => UPPER,
                '0'..='9' => DIGIT,
                _ => DELIMITER,
            };
        }
        if c.len_utf16() > 1 {
            return ALPHANUM;
        }
        match c.general_category() {
            GeneralCategory::UppercaseLetter => UPPER,
            GeneralCategory::LowercaseLetter => LOWER,
            GeneralCategory::TitlecaseLetter
            | GeneralCategory::ModifierLetter
            | GeneralCategory::OtherLetter
            | GeneralCategory::NonspacingMark
            | GeneralCategory::EnclosingMark
            | GeneralCategory::SpacingMark => ALPHA,
            GeneralCategory::DecimalNumber
            | GeneralCategory::LetterNumber
            | GeneralCategory::OtherNumber => DIGIT,
            _ => DELIMITER,
        }
    }

    fn splits(&self, last: u8, next: u8) -> bool {
        let (alpha, digit) = (|kind| kind & ALPHA != 0, |kind| kind & DIGIT != 0);
        let same = last & next != 0
            || !self.split_on_case && alpha(last) && alpha(next)
            || last & UPPER != 0 && alpha(next)
            || !self.split_on_numerics
                && (alpha(last) && digit(next) || digit(last) && alpha(next));
        !same
    }

    fn split(&self, text: &str) -> Parts {
        let chars: Vec<char> = text.chars().collect();
        let kinds: Vec<u8> = chars.iter().map(|c| self.kind(*c)).collect();
        let mut offsets = vec![0];
        for c in &chars {
            offsets.push(offsets[offsets.len() - 1] + c.len_utf16());
        }
        let is_delimiter = |at: usize| kinds[at] & DELIMITER != 0;
        let mut first = 0;
        let mut end = chars.len();
        while first < end && is_delimiter(first) {
            first += 1;
        }
        while end > first && is_delimiter(end - 1) {
            end -= 1;
        }
        let possessive = |at: usize| {
            self.possessive
                && at > 2
                && chars[at - 2] == '\''
                && matches!(chars[at - 1], 's' | 'S')
                && kinds[at - 3] & ALPHA != 0
                && (at == end || is_delimiter(at))
        };
        let mut parts = vec![];
        let mut at = first;
        loop {
            while at < end && is_delimiter(at) {
                at += 1;
            }
            if at >= end {
                break;
            }
            let start = at;
            at += 1;
            while at < end && !self.splits(kinds[at - 1], kinds[at]) {
                at += 1;
            }
            let kind = match kinds[start] {
                LOWER | UPPER => ALPHA,
                kind => kind,
            };
            parts.push(Part {
                span: start..at,
                kind,
            });
            if at + 1 < end && possessive(at + 2) {
                at += 2;
            }
        }
        let last = if possessive(end) { end - 2 } else { end };
        let single = matches!(&parts[..], [part, ..] if part.span == (first..last));
        Parts {
            chars,
            offsets,
            parts,
            single,
        }
    }

    fn generates(&self, kind: u8) -> bool {
        self.generate_words && kind & ALPHA != 0 || self.generate_numbers && kind & DIGIT != 0
    }

    fn catenates(&self, kind: u8) -> bool {
        self.catenate_words && kind & ALPHA != 0 || self.catenate_numbers && kind & DIGIT != 0
    }

    pub fn apply(&self, mut stream: Stream) -> Stream {
        let mut terms = vec![];
        let mut gap = 0;
        let mut first = true;
        for term in stream.terms {
            if self.ignore_keywords && term.keyword {
                terms.push(term);
                continue;
            }
            gap += term.gap;
            let parts = self.split(&term.text);
            if parts.is_whole() || self.protected.contains(&term.text) {
                terms.push(Term {
                    gap: std::mem::take(&mut gap),
                    ..term
                });
                first = false;
                continue;
            }
            if parts.parts.is_empty() && !self.preserve_original {
                if term.gap == 1 && !first {
                    gap -= 1;
                }
                continue;
            }
            let mut split = Split {
                delimiter: self,
                fits: parts.fits(&term),
                parts: &parts,
                term: &term,
                gap,
                follows_original: self.preserve_original,
                generated: false,
                terms: vec![],
            };
            if self.preserve_original {
                terms.push(Term {
                    gap: std::mem::take(&mut split.gap),
                    ..term.clone()
                });
                first = false;
            }
            split.run();
            gap = split.gap;
            let mut out = split.terms;
            if !parts.single {
                out.sort_by_key(|term| (term.start, std::cmp::Reverse(term.gap)));
            }
            for mut term in out {
                if first && !parts.single {
                    term.gap = term.gap.max(1);
                }
                first = false;
                terms.push(term);
            }
        }
        stream.terms = terms;
        stream
    }

    /// As `apply`, but with tokens that span as many positions as the parts they consist of.
    pub fn apply_graph(&self, mut stream: Stream) -> Stream {
        /// Where a token begins and ends, in positions and in characters.
        struct Edge {
            text: String,
            from: usize,
            to: usize,
            span: Range<usize>,
        }
        let mut terms = vec![];
        let mut gap = 0;
        let mut last_start = 0;
        for term in stream.terms {
            if self.ignore_keywords && term.keyword {
                terms.push(term);
                continue;
            }
            gap += term.gap;
            let parts = self.split(&term.text);
            if parts.is_whole() || self.protected.contains(&term.text) {
                terms.push(Term {
                    gap: std::mem::take(&mut gap),
                    ..term
                });
                continue;
            }
            if parts.parts.is_empty() {
                if self.preserve_original {
                    gap = 0;
                    terms.push(term);
                }
                continue;
            }
            let mut edges = vec![];
            let mut position = 0;
            let mut last_count = 0;
            let mut run = Run::default();
            let mut all = Run::default();
            let flush = |run: &mut Run, position: &mut usize, edges: &mut Vec<Edge>| {
                let run = std::mem::take(run);
                if run.count == 0 {
                    return 0;
                }
                *position = (*position).max(run.position + 1);
                if run.count != 1 || !self.generates(run.kind) {
                    edges.push(Edge {
                        text: run.text,
                        from: run.position,
                        to: *position,
                        span: run.span,
                    });
                }
                run.count
            };
            for part in &parts.parts {
                let alone = parts.single;
                if run.count > 0 && run.kind & part.kind == 0 {
                    last_count = flush(&mut run, &mut position, &mut edges);
                }
                if !alone && self.catenates(part.kind) {
                    run.add(&parts, part, position);
                }
                if !alone && self.catenate_all {
                    all.add(&parts, part, position);
                }
                if alone || self.generates(part.kind) {
                    edges.push(Edge {
                        text: parts.text(&part.span),
                        from: position,
                        to: position + 1,
                        span: part.span.clone(),
                    });
                    position += 1;
                }
            }
            if run.count > 0 {
                last_count = flush(&mut run, &mut position, &mut edges);
            }
            if all.count > last_count {
                position = position.max(all.position + 1);
                edges.push(Edge {
                    text: all.text,
                    from: all.position,
                    to: position,
                    span: all.span,
                });
            }
            edges.sort_by_key(|edge| (edge.span.start, std::cmp::Reverse(edge.span.end)));
            if self.preserve_original {
                let original = Edge {
                    text: term.text.clone(),
                    from: 0,
                    to: position.max(1),
                    span: 0..parts.chars.len(),
                };
                edges.insert(0, original);
            }
            let adjust = self.adjust_offsets && parts.fits(&term);
            let mut last = 0;
            for edge in edges {
                let (start, end) = if adjust {
                    parts.place(&edge.span, term.start)
                } else {
                    (term.start, term.end)
                };
                let start = start.max(last_start);
                last_start = start;
                terms.push(Term {
                    text: edge.text,
                    start,
                    end: end.max(start),
                    gap: (std::mem::take(&mut gap) + edge.from).saturating_sub(last),
                    length: edge.to - edge.from,
                    ..term.clone()
                });
                last = edge.from;
            }
        }
        stream.terms = terms;
        stream
    }
}

/// The state while a token becomes several without a graph.
struct Split<'a> {
    delimiter: &'a Delimiter,
    parts: &'a Parts,
    term: &'a Term,
    /// Whether the offsets of the token are those of its text.
    fits: bool,
    /// Positions that no token has taken yet.
    gap: usize,
    follows_original: bool,
    /// Whether there was a token since the last flush of a run.
    generated: bool,
    terms: Vec<Term>,
}

impl Split<'_> {
    fn run(&mut self) {
        let mut run = Run::default();
        let mut all = Run::default();
        let mut last_count = 0;
        for part in &self.parts.parts {
            if self.parts.single {
                let gap = self.position(false);
                let (mut start, mut end) = self.parts.place(&part.span, self.term.start);
                if !self.fits {
                    end = self.term.end;
                    if start > end {
                        start = self.term.start;
                    }
                }
                self.push(self.parts.text(&part.span), start, end, gap);
                return;
            }
            if run.count > 0 && run.kind & part.kind == 0 {
                last_count = self.flush(&mut run);
                self.generated = false;
            }
            if self.delimiter.catenates(part.kind) {
                run.add(self.parts, part, 0);
            }
            if self.delimiter.catenate_all {
                all.add(self.parts, part, 0);
            }
            if self.delimiter.generates(part.kind) {
                let gap = self.position(false);
                self.place(self.parts.text(&part.span), &part.span, gap);
            }
        }
        if run.count > 0 {
            last_count = self.flush(&mut run);
        }
        if all.count > last_count {
            self.write(all);
        }
    }

    fn flush(&mut self, run: &mut Run) -> usize {
        let run = std::mem::take(run);
        let count = run.count;
        if count != 1 || !self.delimiter.generates(run.kind) {
            self.write(run);
        }
        count
    }

    fn write(&mut self, run: Run) {
        let gap = self.position(true);
        self.place(run.text, &run.span, gap);
        self.gap = 0;
    }

    fn place(&mut self, text: String, span: &Range<usize>, gap: usize) {
        let (start, end) = if self.fits {
            self.parts.place(span, self.term.start)
        } else {
            (self.term.start, self.term.end)
        };
        self.push(text, start, end, gap);
    }

    fn push(&mut self, text: String, start: usize, end: usize, gap: usize) {
        self.terms.push(Term {
            gap,
            ..Term::new(text, start, end, self.term.kind)
        });
    }

    /// The gap of the next token. `inject` is for one that has others at its position.
    fn position(&mut self, inject: bool) -> usize {
        let gap = self.gap;
        if self.generated {
            self.gap = 0;
            return if inject { 0 } else { gap.max(1) };
        }
        self.generated = true;
        if std::mem::take(&mut self.follows_original) {
            return 0;
        }
        self.gap = 0;
        gap.max(1)
    }
}
