// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The text of a field, and its tokens.
//!
//! OpenSearch counts fragments in UTF-16 code units, so all offsets here do.

use mz_search_functions::pattern::Matcher;
use serde_json::Value as Json;

use crate::mapping::{Field, FieldType, KeywordKind};

/// Stands between two values of a field. A position in front of it is in no value.
pub const SEPARATOR: u16 = 0;

#[derive(Clone, Debug)]
pub struct Token {
    pub term: String,
    pub start: usize,
    pub end: usize,
    pub position: i64,
}

impl Token {
    pub fn matches(&self, matcher: &Matcher) -> bool {
        matcher.matches(self.term.as_bytes()) > 0.0
    }
}

pub fn units(text: &str) -> Vec<u16> {
    text.encode_utf16().collect()
}

/// The text of a range, which can cut a character in two and go beyond the end.
pub fn slice(text: &[u16], start: usize, end: usize) -> String {
    let end = end.min(text.len());
    String::from_utf16_lossy(&text[start.min(end)..end])
}

/// The values of a field that OpenSearch highlights.
pub fn values(field: &Field, source: &Json) -> Vec<String> {
    let mut found = vec![];
    for value in crate::source::values(source, field.path()) {
        let value = match value {
            Json::Null => match &field.null {
                Some(null) => null,
                None => continue,
            },
            value => value,
        };
        let value = match value {
            Json::String(value) => value.clone(),
            value => value.to_string(),
        };
        let FieldType::Keyword(keyword) = &field.typ else {
            found.push(value);
            continue;
        };
        if matches!(keyword.kind, KeywordKind::Constant(_)) {
            continue;
        }
        let limit = keyword.ignore_above;
        if limit.is_some_and(|limit| value.encode_utf16().count() > limit) {
            continue;
        }
        found.push(match &keyword.normalizer {
            None => value,
            Some(normalizer) => {
                let mut tokens = normalizer.tokens(&value).into_iter();
                tokens.next().map_or_else(String::new, |token| token.term)
            }
        });
    }
    found
}

pub fn is_tokenized(field: &Field) -> bool {
    matches!(field.typ, FieldType::Text(_))
}

/// How many positions lie between two values.
pub fn gap(field: &Field) -> i64 {
    match &field.typ {
        FieldType::Text(text) => text.gap.into(),
        _ => 0,
    }
}

/// The tokens that the index has for one of the [`values`].
pub fn tokens(field: &Field, value: &str) -> Vec<Token> {
    let text = match &field.typ {
        FieldType::Text(text) => text,
        FieldType::Keyword(keyword) => {
            return match keyword.kind {
                // Terms of these are not the values.
                KeywordKind::Wildcard | KeywordKind::Ip | KeywordKind::Constant(_) => vec![],
                _ => vec![Token {
                    term: value.into(),
                    start: 0,
                    end: value.encode_utf16().count(),
                    position: 0,
                }],
            };
        }
        _ => return vec![],
    };
    let mut at = (0, 0);
    let mut unit = |byte: usize| {
        // The tokens of some analyzers go back.
        if byte < at.0 {
            at = (0, 0);
        }
        at.1 += value[at.0..byte].encode_utf16().count();
        at.0 = byte;
        at.1
    };
    let tokens = text.analyzer.tokens(value).into_iter();
    let tokens = tokens.map(|token| Token {
        start: unit(token.span.start),
        end: unit(token.span.end),
        position: i64::try_from(token.position).unwrap_or(i64::MAX),
        term: token.term,
    });
    tokens.collect()
}

/// The tokens of several values one after the other, as if these had a separator between them.
///
/// `limit` leaves out the rest of a value from the first token that starts after it.
pub fn all_tokens(field: &Field, values: &[String], limit: Option<usize>) -> Vec<Token> {
    let mut found: Vec<Token> = vec![];
    let mut offset = 0;
    let mut next = 0;
    for value in values {
        let mut last = next - 1;
        for mut token in tokens(field, value) {
            if limit.is_some_and(|limit| token.start > limit) {
                break;
            }
            token.start += offset;
            token.end += offset;
            token.position += next;
            last = last.max(token.position);
            found.push(token);
        }
        offset += value.encode_utf16().count() + 1;
        next = last + 1 + gap(field);
    }
    found
}
