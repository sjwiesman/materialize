// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Removes HTML from a text, as Lucene's `HTMLStripCharFilter` does.
//!
//! That is a grammar for a scanner with states and not a parser of HTML. What does not look like
//! a complete tag stays in the text.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use crate::chain::len;
use crate::char_filter::Correction;
use crate::regex::Longest;

/// Removes the tags of a text except for those with these names in lower case.
pub(crate) fn strip(text: &str, escaped: &BTreeSet<String>) -> (String, Correction) {
    let mut scanner = Scanner {
        text,
        escaped,
        out: String::with_capacity(text.len()),
        units: 0,
        difference: 0,
        correction: Correction::default(),
    };
    let mut at = 0;
    while let Some(next) = text[at..].find(['&', '<']) {
        scanner.keep(&text[at..at + next]);
        at += next;
        at = match text.as_bytes()[at] {
            b'&' => scanner.reference(at),
            _ => scanner.tag(at),
        };
    }
    scanner.keep(&text[at..]);
    (scanner.out, scanner.correction)
}

struct Scanner<'a> {
    text: &'a str,
    escaped: &'a BTreeSet<String>,
    out: String,
    /// The length of `out` in UTF-16 units.
    units: usize,
    /// How many units less than the text so far that is.
    difference: isize,
    correction: Correction,
}

/// What an element leaves behind.
#[derive(Clone, Copy)]
enum Left {
    All,
    Line,
    Nothing,
}

struct Patterns {
    /// After an opening angle bracket.
    open: Longest,
    /// After an opening angle bracket and white space.
    name: Longest,
    /// After an opening angle bracket and a slash.
    close: Longest,
    /// After the name of an opening tag.
    attributes: Longest,
}

const INLINE: &str = "(?i-u:[abiqsu]|abbr|acronym|basefont|bdo|big|cite|code|dfn|em|font|img|input|kbd|label|samp|select|small|span|strike|strong|sub|sup|textarea|tt|var)";

static PATTERNS: LazyLock<Patterns> = LazyLock::new(|| {
    let quoted = r#"(?:'(?:\\'|[^'])*'|"(?:\\"|[^"])*")"#;
    let include = format!(r#"<!--\#(?:[^'"]|{quoted})*-->"#);
    let name = r"[[:_\p{ID_Start}]&&\p{age=12.1}][[-.:_\p{ID_Continue}]&&\p{age=12.1}]*";
    let content = format!(r"(?:[^<>]|{include}|\s+{name}\s*=\s*{quoted})*");
    let names = [INLINE.to_string(), name.to_string()];
    Patterns {
        open: Longest::trusted(&[
            names[0].clone(),
            names[1].clone(),
            r"\?[^>]*[/?]>".into(),
            format!(r"\s*(?i-u:br)(?:(?:=\s*)?{content})?\s*/?>"),
            format!(r"\s*(?i-u:script)(?:{content})?\s*>"),
            format!(r"\s*(?i-u:style)(?:{content})?\s*>"),
        ]),
        name: Longest::trusted(&names),
        close: Longest::trusted(&[names[0].clone(), names[1].clone(), r"(?i-u:br)\s*>".into()]),
        attributes: Longest::trusted(&[format!(r"(?:(?:=\s*)?{content})?\s*/?>")]),
    }
});

impl Scanner<'_> {
    fn keep(&mut self, text: &str) {
        self.out.push_str(text);
        self.units += len(text);
    }

    /// Puts a text in the place of that between two offsets.
    fn replace(&mut self, start: usize, end: usize, with: &str) -> usize {
        self.keep(with);
        self.difference += len(&self.text[start..end]).cast_signed() - len(with).cast_signed();
        self.correction.add(self.units, self.difference);
        end
    }

    fn leave(&mut self, start: usize, end: usize, left: Left) -> usize {
        match left {
            Left::All => {
                self.keep(&self.text[start..end]);
                end
            }
            Left::Line => self.replace(start, end, "\n"),
            Left::Nothing => self.replace(start, end, ""),
        }
    }

    /// Handles what starts with an ampersand, and returns where that ends.
    fn reference(&mut self, start: usize) -> usize {
        let rest = &self.text[start + 1..];
        if let Some((c, len)) = surrogates(rest) {
            return self.replace(start, start + 1 + len, c.encode_utf8(&mut [0; 4]));
        }
        let (found, len) = match rest.strip_prefix('#') {
            Some(rest) => {
                let (found, len) = number(rest);
                (found, len + 1)
            }
            None => entity(rest),
        };
        let end = start + 1 + len;
        match (found, self.text[end..].chars().next()) {
            (Some(c), Some(';')) => self.replace(start, end + 1, c.encode_utf8(&mut [0; 4])),
            (Some(c), None) => self.replace(start, end, c.encode_utf8(&mut [0; 4])),
            _ => self.leave(start, end, Left::All),
        }
    }

    /// Handles what starts with an opening angle bracket, and returns where that ends.
    fn tag(&mut self, start: usize) -> usize {
        let text = self.text;
        let at = start + 1;
        let rest = &text[at..];
        if rest.starts_with('!') {
            return self.declaration(start);
        }
        if let Some(name) = rest.strip_prefix('/') {
            let name = name.trim_start_matches(is_space);
            let at = text.len() - name.len();
            return match PATTERNS.close.searcher()(name).longest {
                Some((len, 2)) => self.leave(start, at + len, self.left("br", Left::Line)),
                Some((len, rule)) => {
                    let left = self.left(&name[..len], [Left::Nothing, Left::Line][rule]);
                    let end = at + len;
                    let tail = text[end..].trim_start_matches(is_space);
                    let tail = tail.strip_prefix('>').map(str::len);
                    self.end(start, end, tail.map(|rest| text.len() - rest), left)
                }
                None => self.leave(start, at, Left::All),
            };
        }
        let mut name = rest.trim_start_matches(is_space);
        let mut found = PATTERNS.open.searcher()(rest).longest;
        match found {
            Some((len, 2)) => return self.leave(start, at + len, Left::Nothing),
            Some((len, 3)) => return self.leave(start, at + len, self.left("br", Left::Line)),
            Some((len, 4)) => return self.raw(start, at + len, "script"),
            Some((len, 5)) => return self.raw(start, at + len, "style"),
            Some(_) => name = rest,
            None => found = PATTERNS.name.searcher()(name).longest,
        }
        let at = text.len() - name.len();
        let Some((len, rule)) = found else {
            return self.leave(start, at, Left::All);
        };
        let left = self.left(&name[..len], [Left::Nothing, Left::Line][rule]);
        let end = at + len;
        let tail = PATTERNS.attributes.searcher()(&text[end..]).longest;
        self.end(start, end, tail.map(|(len, _)| end + len), left)
    }

    fn left(&self, name: &str, left: Left) -> Left {
        if !self.escaped.is_empty() && self.escaped.contains(&crate::lowercase(name)) {
            Left::All
        } else {
            left
        }
    }

    /// Handles a tag whose name ends at `name`, and the tag itself at `end` if it is complete.
    fn end(&mut self, start: usize, name: usize, end: Option<usize>, left: Left) -> usize {
        match (end, left) {
            (Some(end), left) => self.leave(start, end, left),
            // The text ends after the name.
            (None, Left::Line | Left::Nothing) if name == self.text.len() => {
                self.leave(start, name, Left::Nothing)
            }
            (None, _) => self.leave(start, name, Left::All),
        }
    }

    /// Handles what starts with an exclamation mark: comments, character data and others.
    fn declaration(&mut self, start: usize) -> usize {
        let at = start + "<!".len();
        let rest = &self.text[at..];
        if rest.starts_with("--") {
            let end = self.skip(at + 2, State::Comment);
            return self.leave(start, end.unwrap_or(self.text.len()), Left::Nothing);
        }
        if let Some(data) = rest.strip_prefix("[CDATA[") {
            let start = self.replace(start, self.text.len() - data.len(), "");
            return match data.find("]]>") {
                Some(len) => {
                    self.keep(&data[..len]);
                    self.replace(start + len, start + len + 3, "")
                }
                None => {
                    self.keep(data);
                    self.text.len()
                }
            };
        }
        match rest.find('>') {
            Some(len) => self.leave(start, at + len + 1, Left::Nothing),
            None => self.leave(start, self.text.len(), Left::All),
        }
    }

    /// Handles an element whose content is no HTML and whose opening tag ends at `content`.
    fn raw(&mut self, start: usize, content: usize, name: &'static str) -> usize {
        let escaped = matches!(self.left(name, Left::Line), Left::All);
        let start = if escaped {
            self.leave(start, content, Left::All)
        } else {
            start
        };
        let Some(end) = self.skip(content, State::Raw(name)) else {
            return self.leave(start, self.text.len(), Left::Nothing);
        };
        if escaped {
            let close = self.text[..end].rfind("</").expect("ends with a tag");
            self.replace(start, close, "");
            self.leave(close, end, Left::All)
        } else {
            self.leave(start, end, Left::Line)
        }
    }

    /// Returns where a comment or the content of an element ends, with what marks the end.
    fn skip(&self, mut at: usize, outer: State) -> Option<usize> {
        let mut state = outer;
        // The states to go back to after an include and after a string.
        let mut restore = outer;
        let mut previous = outer;
        while let Some(c) = self.text[at..].chars().next() {
            let rest = &self.text[at..];
            let mut len = c.len_utf8();
            match state {
                State::Raw(name) => {
                    if rest.starts_with("<!--") {
                        state = State::RawComment(name);
                        len = 4;
                    } else if let Some(tag) = rest.strip_prefix("</") {
                        let tag = tag.trim_start_matches(is_space);
                        if let Some((start, tag)) = tag.split_at_checked(name.len())
                            && start.eq_ignore_ascii_case(name)
                            && let Some(tag) = tag.trim_start_matches(is_space).strip_prefix('>')
                        {
                            return Some(self.text.len() - tag.len());
                        }
                    }
                }
                State::Comment | State::RawComment(_) if rest.starts_with("<!--#") => {
                    restore = state;
                    state = State::Include;
                    len = 5;
                }
                State::Comment if rest.starts_with("-->") => return Some(at + 3),
                State::RawComment(name) if rest.starts_with("-->") => {
                    state = State::Raw(name);
                    len = 3;
                }
                State::Include if rest.starts_with("-->") => {
                    state = restore;
                    len = 3;
                }
                State::RawComment(_) | State::Include if matches!(c, '\'' | '"') => {
                    if matches!(state, State::Include) {
                        previous = restore;
                    }
                    restore = state;
                    state = State::Quoted(c);
                }
                State::Quoted(_) if c == '\\' => {
                    len += rest[1..].chars().next().map_or(0, char::len_utf8);
                }
                State::Quoted(quote) if c == quote => {
                    state = restore;
                    restore = previous;
                }
                _ => {}
            }
            at += len;
        }
        None
    }
}

#[derive(Clone, Copy)]
enum State {
    Comment,
    /// The content of an element with this name.
    Raw(&'static str),
    RawComment(&'static str),
    /// A command for the server within a comment.
    Include,
    Quoted(char),
}

fn is_space(c: char) -> bool {
    c.is_whitespace()
}

/// Two references that are one character together, and how long they are after the ampersand.
fn surrogates(text: &str) -> Option<(char, usize)> {
    fn half(text: &str) -> Option<(u16, &str)> {
        let text = text.strip_prefix('#')?;
        let (digits, radix) = match text.strip_prefix(['x', 'X']) {
            Some(text) => (text.split_at_checked(4)?, 16),
            None => (text.split_at_checked(5)?, 10),
        };
        if !digits.0.chars().all(|c| c.is_digit(radix)) {
            return None;
        }
        let half = u16::from_str_radix(digits.0, radix).ok()?;
        Some((half, digits.1.strip_prefix(';')?))
    }
    let (high, rest) = half(text)?;
    let (low, rest) = half(rest.strip_prefix('&')?)?;
    // Two of the same kind are no pair, and neither is a pair in the wrong order.
    let c = char::decode_utf16([high, low]).next()?.ok()?;
    (c.len_utf16() == 2).then_some((c, text.len() - rest.len()))
}

/// The character with a number that `text` starts with, if there is one, and its length.
fn number(text: &str) -> (Option<char>, usize) {
    let (prefix, radix, max) = match text.strip_prefix(['x', 'X']) {
        // One digit less than the largest character has, as in Lucene.
        Some(_) => (1, 16, 5),
        None => (0, 10, 7),
    };
    let digits = &text[prefix..];
    let digits = digits.split(|c: char| !c.is_digit(radix)).next();
    let digits = digits.unwrap_or_default();
    if digits.is_empty() {
        return (None, 0);
    }
    let found = (digits.len() <= max).then(|| u32::from_str_radix(digits, radix).ok());
    let found = found.flatten().filter(|c| *c <= u32::from(char::MAX));
    let found = found.map(|c| char::from_u32(c).unwrap_or(char::REPLACEMENT_CHARACTER));
    (found, prefix + digits.len())
}

/// The character with the longest name that `text` starts with, and the length of that name.
fn entity(text: &str) -> (Option<char>, usize) {
    #[derive(serde::Deserialize)]
    struct Entities {
        entities: BTreeMap<String, char>,
    }
    static ENTITIES: LazyLock<BTreeMap<String, char>> = LazyLock::new(|| {
        let file = include_str!("data/entities.json");
        let file: Entities = serde_json::from_str(file).expect("valid");
        file.entities
    });
    let name = text.find(|c: char| !c.is_ascii_alphanumeric());
    let name = &text[..name.unwrap_or(text.len()).min(8)];
    let mut lengths = (1..=name.len()).rev();
    lengths
        .find_map(|len| Some((Some(*ENTITIES.get(&name[..len])?), len)))
        .unwrap_or((None, 0))
}
