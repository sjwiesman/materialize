// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What analyzers consist of: character filters, a tokenizer and token filters.
//!
//! Offsets count UTF-16 units up to the very end, since some filters calculate with them and
//! OpenSearch's do so in these units.

use std::sync::Arc;

use crate::Token;
use crate::char_filter::CharFilter;
use crate::filter::Filter;
use crate::tokenizer::Tokenizer;

/// A token between two filters.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Term {
    pub text: String,
    pub start: usize,
    pub end: usize,
    /// How far the position is from that of the token before.
    pub gap: usize,
    /// How many positions the token spans.
    pub length: usize,
    pub kind: &'static str,
    /// Whether stemmers leave the token alone.
    pub keyword: bool,
}

/// The type of tokens whose tokenizer does not tell them apart.
pub(crate) const WORD: &str = "word";

impl Term {
    pub fn new(text: String, start: usize, end: usize, kind: &'static str) -> Term {
        Term {
            text,
            start,
            end,
            gap: 1,
            length: 1,
            kind,
            keyword: false,
        }
    }
}

/// The tokens of a text on their way through the filters.
#[derive(Clone, Debug, Default)]
pub(crate) struct Stream {
    pub terms: Vec<Term>,
    /// Where the text ends.
    pub end: usize,
    /// How many positions without a token follow the last one.
    pub gap: usize,
}

#[derive(Clone)]
pub(crate) struct Chain {
    pub char_filters: Vec<CharFilter>,
    pub tokenizer: Arc<Tokenizer>,
    pub filters: Vec<Filter>,
}

impl Chain {
    pub fn tokens(&self, text: &str) -> Vec<Token> {
        let stream = self.stream(text);
        let mut cursor = Utf16::new(text);
        let mut next = 0;
        let mut tokens = Vec::with_capacity(stream.terms.len());
        for term in stream.terms {
            next += term.gap;
            let start = cursor.byte(term.start);
            let end = cursor.byte(term.end.max(term.start));
            tokens.push(Token {
                term: term.text,
                span: start..end,
                // As in Lucene, a token before the first position is at the first.
                position: next.saturating_sub(1),
                position_length: term.length,
                kind: term.kind,
            });
        }
        tokens
    }

    pub fn stream(&self, text: &str) -> Stream {
        let mut filtered = None;
        let mut corrections = vec![];
        for filter in &self.char_filters {
            let (text, correction) = filter.apply(filtered.as_deref().unwrap_or(text));
            filtered = Some(text);
            corrections.push(correction);
        }
        let mut stream = self.tokenizer.stream(filtered.as_deref().unwrap_or(text));
        for correction in corrections.iter().rev() {
            for term in &mut stream.terms {
                term.start = correction.apply(term.start);
                term.end = correction.apply(term.end);
            }
            stream.end = correction.apply(stream.end);
        }
        self.filters
            .iter()
            .fold(stream, |stream, filter| filter.apply(stream))
    }
}

/// Converts between offsets in bytes and in UTF-16 units. Asking for one near the last is cheap.
pub(crate) struct Utf16<'a> {
    text: &'a str,
    ascii: bool,
    byte: usize,
    unit: usize,
}

impl Utf16<'_> {
    pub fn new(text: &str) -> Utf16<'_> {
        Utf16 {
            text,
            ascii: text.is_ascii(),
            byte: 0,
            unit: 0,
        }
    }

    /// The units before a byte, which has to be at the boundary of a character.
    pub fn unit(&mut self, byte: usize) -> usize {
        if self.ascii {
            return byte;
        }
        if byte >= self.byte {
            self.unit += len(&self.text[self.byte..byte]);
        } else {
            self.unit -= len(&self.text[byte..self.byte]);
        }
        self.byte = byte;
        self.unit
    }

    /// The bytes before a unit. If it is within a character, those before that character, and if
    /// it is behind the text, all.
    pub fn byte(&mut self, unit: usize) -> usize {
        if self.ascii {
            return unit.min(self.text.len());
        }
        for c in self.text[..self.byte].chars().rev() {
            if self.unit <= unit {
                break;
            }
            self.unit -= c.len_utf16();
            self.byte -= c.len_utf8();
        }
        for c in self.text[self.byte..].chars() {
            if self.unit + c.len_utf16() > unit {
                break;
            }
            self.unit += c.len_utf16();
            self.byte += c.len_utf8();
        }
        self.byte
    }
}

/// The length of a text in UTF-16 units.
pub(crate) fn len(text: &str) -> usize {
    text.chars().map(char::len_utf16).sum()
}
