// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Patterns in the two syntaxes that OpenSearch's analysis takes: that of `java.util.regex`, and
//! that of Lucene's `RegExp`.
//!
//! Both become patterns that match in linear time. What cannot is refused, such as lookaround and
//! back references.

use std::fmt;

use regex_automata::hybrid::dfa::{Cache, DFA};
use regex_automata::util::captures::Captures;
use regex_automata::util::pool::Pool;
use regex_automata::{Anchored, Input, MatchKind, PatternID, meta, nfa};
use regex_syntax::hir::{
    Capture, Class, ClassUnicode, ClassUnicodeRange, Hir, HirKind, Look, Repetition,
};

/// The most bytes that a compiled pattern takes.
const SIZE_LIMIT: usize = 1 << 20;

/// The most that a pattern can repeat something by count.
const MAX_REPEAT: u32 = 1000;

/// How deep groups and classes nest.
const MAX_DEPTH: usize = 50;

/// A pattern in the syntax of Java.
#[derive(Clone)]
pub(crate) struct Pattern {
    regex: meta::Regex,
}

impl fmt::Debug for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Pattern")
    }
}

impl Pattern {
    /// Takes names of flags with `|` between them, as OpenSearch does.
    pub fn java(source: &str, flags: &str) -> Result<Pattern, String> {
        let mut parser = Parser::new(source);
        let mut literal = false;
        for name in flags.split('|').filter(|name| !name.is_empty()) {
            let name = name.to_uppercase();
            let flags = &mut parser.flags;
            match &*name {
                "CASE_INSENSITIVE" => flags.fold = true,
                "MULTILINE" => flags.lines = true,
                "DOTALL" => flags.dot_all = true,
                "UNICODE_CASE" => flags.unicode_fold = true,
                "UNIX_LINES" => flags.unix_lines = true,
                "LITERAL" => literal = true,
                "COMMENTS" => flags.comments = true,
                "UNICODE_CHAR_CLASS" | "UNICODE_CHARACTER_CLASS" => flags.unicode = true,
                "CANON_EQ" => return Err(format!("regex flag [{name}] is not supported")),
                _ => return Err(format!("Unknown regex flag [{name}]")),
            }
        }
        let hir = if literal {
            Hir::concat(source.chars().map(|c| parser.char(c)).collect())
        } else {
            parser.java()?
        };
        Pattern::build(source, &hir)
    }

    /// A pattern that only matches all of a text, as `Matcher.matches` does.
    pub fn whole(source: &str) -> Result<Pattern, String> {
        let hir = Parser::new(source).java()?;
        let [start, end] = [Look::Start, Look::End].map(Hir::look);
        Pattern::build(source, &Hir::concat(vec![start, hir, end]))
    }

    fn build(source: &str, hir: &Hir) -> Result<Pattern, String> {
        let config = meta::Config::new().nfa_size_limit(Some(SIZE_LIMIT));
        let regex = meta::Builder::new()
            .configure(config)
            .build_from_hir(hir)
            .map_err(|_| format!("the pattern [{source}] is too large"))?;
        Ok(Pattern { regex })
    }

    pub fn is_match(&self, text: &str) -> bool {
        self.regex.is_match(text)
    }

    /// How many groups the pattern has, not counting the match itself.
    pub fn groups(&self) -> usize {
        self.regex.captures_len() - 1
    }

    fn group_named(&self, name: &str) -> Option<usize> {
        let info = self.regex.group_info();
        info.to_index(PatternID::ZERO, name)
    }

    /// The matches from the start, as `Matcher.find` would return them.
    ///
    /// NOTE: Unlike the iterators of the regex crates, this can return an empty match right after
    /// another match.
    pub fn find_all<'a>(&'a self, text: &'a str) -> impl Iterator<Item = Captures> + 'a {
        let mut from = Some(0);
        std::iter::from_fn(move || {
            let mut captures = self.regex.create_captures();
            let input = Input::new(text).range(from?..);
            self.regex.search_captures(&input, &mut captures);
            let found = captures.get_match()?;
            from = if found.is_empty() {
                let rest = &text[found.end()..];
                rest.chars().next().map(|c| found.end() + c.len_utf8())
            } else {
                Some(found.end())
            };
            Some(captures)
        })
    }
}

/// What replaces a match, in the syntax of `Matcher.appendReplacement`.
#[derive(Clone, Debug)]
pub(crate) struct Replacement(Vec<Part>);

#[derive(Clone, Debug)]
enum Part {
    Text(String),
    Group(usize),
}

impl Replacement {
    pub fn parse(source: &str, pattern: &Pattern) -> Result<Replacement, String> {
        let mut parts = vec![];
        let mut text = String::new();
        let mut chars = source.chars().peekable();
        while let Some(c) = chars.next() {
            let group = match c {
                '\\' => {
                    let c = chars.next().ok_or("character to be escaped is missing")?;
                    text.push(c);
                    continue;
                }
                '$' => match chars.next() {
                    Some('{') => {
                        let mut name = String::new();
                        loop {
                            match chars.next() {
                                Some('}') => break,
                                Some(c) => name.push(c),
                                None => {
                                    return Err(
                                        "named capturing group is missing trailing '}'".into()
                                    );
                                }
                            }
                        }
                        let group = pattern.group_named(&name);
                        group.ok_or_else(|| format!("No group with name {{{name}}}"))?
                    }
                    Some(c) if c.is_ascii_digit() => {
                        let digit = |c: char| usize::try_from(c.to_digit(10).unwrap_or(0)).unwrap();
                        let mut group = digit(c);
                        if group > pattern.groups() {
                            return Err(format!("No group {group}"));
                        }
                        while let Some(c) = chars.peek().filter(|c| c.is_ascii_digit()) {
                            let longer = group * 10 + digit(*c);
                            if longer > pattern.groups() {
                                break;
                            }
                            group = longer;
                            chars.next();
                        }
                        group
                    }
                    Some(_) => return Err("Illegal group reference".into()),
                    None => return Err("Illegal group reference: group index is missing".into()),
                },
                c => {
                    text.push(c);
                    continue;
                }
            };
            if !text.is_empty() {
                parts.push(Part::Text(std::mem::take(&mut text)));
            }
            parts.push(Part::Group(group));
        }
        if !text.is_empty() {
            parts.push(Part::Text(text));
        }
        Ok(Replacement(parts))
    }

    pub fn append(&self, text: &str, captures: &Captures, to: &mut String) {
        for part in &self.0 {
            match part {
                Part::Text(text) => to.push_str(text),
                Part::Group(group) => {
                    if let Some(span) = captures.get_group(*group) {
                        to.push_str(&text[span.range()]);
                    }
                }
            }
        }
    }
}

/// Finds which of several patterns has the longest match at a place.
pub(crate) struct Longest {
    dfa: DFA,
    caches: Pool<Cache, Box<dyn Fn() -> Cache + Send + Sync>>,
}

impl fmt::Debug for Longest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Longest")
    }
}

/// What [`Longest`] found at a place.
pub(crate) struct Found {
    /// The end of the longest match that is not empty, and the first pattern that has it.
    pub longest: Option<(usize, usize)>,
    /// Whether the text ended before it was clear that there is no longer match.
    pub partial: bool,
}

impl Longest {
    /// Compiles patterns that this crate wrote, in the syntax of the regex crate.
    pub fn trusted(patterns: &[String]) -> Longest {
        let hirs = patterns.iter().map(|pattern| {
            regex_syntax::parse(pattern).unwrap_or_else(|e| panic!("a bad pattern: {e}"))
        });
        Longest::build(&hirs.collect::<Vec<_>>(), None).expect("without a limit")
    }

    /// Compiles a pattern in the syntax of Lucene's `RegExp`.
    pub fn lucene(source: &str) -> Result<Longest, String> {
        let mut parser = Parser::new(source);
        let hir = match source {
            "" => Hir::empty(),
            _ => parser.lucene_union(0)?,
        };
        if parser.pos < parser.chars.len() {
            return Err(format!("end-of-string expected at position {}", parser.pos));
        }
        Longest::build(&[hir], Some(SIZE_LIMIT))
            .map_err(|_| format!("the pattern [{source}] is too large"))
    }

    fn build(hirs: &[Hir], limit: Option<usize>) -> Result<Longest, String> {
        let config = nfa::thompson::Config::new()
            .nfa_size_limit(limit)
            .shrink(false)
            .which_captures(nfa::thompson::WhichCaptures::None);
        let nfa = nfa::thompson::Compiler::new()
            .configure(config)
            .build_many_from_hir(hirs)
            .map_err(|e| e.to_string())?;
        let config = DFA::config()
            .match_kind(MatchKind::All)
            .cache_capacity(8 << 20)
            .skip_cache_capacity_check(true);
        let builder = DFA::builder().configure(config).build_from_nfa(nfa);
        let dfa = builder.map_err(|e| e.to_string())?;
        let create = dfa.clone();
        Ok(Longest {
            dfa,
            caches: Pool::new(Box::new(move || create.create_cache())),
        })
    }

    /// A function that looks for matches at the start of what it gets.
    pub fn searcher(&self) -> impl FnMut(&str) -> Found + '_ {
        let mut cache = self.caches.get();
        let mut initial = None;
        move |text| {
            const NEVER: &str = "neither quits nor gives up";
            let dfa = &self.dfa;
            // A cached state is only good as long as nothing clears the cache.
            let clears = cache.clear_count();
            let mut state = match initial {
                Some((at, state)) if at == clears => state,
                _ => {
                    let input = Input::new("").anchored(Anchored::Yes);
                    let state = dfa.start_state_forward(&mut cache, &input).expect(NEVER);
                    initial = Some((cache.clear_count(), state));
                    state
                }
            };
            let mut longest = None;
            for (i, byte) in text.bytes().enumerate() {
                state = dfa.next_state(&mut cache, state, byte).expect(NEVER);
                if state.is_tagged() {
                    if state.is_dead() {
                        return Found {
                            longest,
                            partial: false,
                        };
                    }
                    // A state tells of a match one byte late.
                    if state.is_match() && i > 0 {
                        longest = Some((i, dfa.match_pattern(&cache, state, 0).as_usize()));
                    }
                }
            }
            state = dfa.next_eoi_state(&mut cache, state).expect(NEVER);
            if state.is_match() && !text.is_empty() {
                let pattern = dfa.match_pattern(&cache, state, 0).as_usize();
                longest = Some((text.len(), pattern));
            }
            Found {
                longest,
                partial: true,
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Flags {
    fold: bool,
    unicode_fold: bool,
    lines: bool,
    dot_all: bool,
    unix_lines: bool,
    comments: bool,
    unicode: bool,
}

struct Parser {
    chars: Vec<char>,
    pos: usize,
    flags: Flags,
    groups: u32,
    names: Vec<String>,
}

fn class(ranges: &[(char, char)]) -> ClassUnicode {
    ClassUnicode::new(ranges.iter().map(|(a, b)| ClassUnicodeRange::new(*a, *b)))
}

fn negated(mut class: ClassUnicode) -> ClassUnicode {
    class.negate();
    class
}

fn parse_class(source: &str) -> Option<ClassUnicode> {
    let hir = regex_syntax::parse(source).ok()?;
    match hir.into_kind() {
        HirKind::Class(Class::Unicode(class)) => Some(class),
        // A class of one character.
        HirKind::Literal(literal) => {
            let c = std::str::from_utf8(&literal.0).ok()?.chars().next()?;
            Some(self::class(&[(c, c)]))
        }
        _ => None,
    }
}

fn unicode_class(source: &str) -> ClassUnicode {
    parse_class(source).unwrap_or_else(|| panic!("not a class: {source}"))
}

const LINE_ENDS: &[(char, char)] = &[
    ('\n', '\n'),
    ('\r', '\r'),
    ('\u{85}', '\u{85}'),
    ('\u{2028}', '\u{2029}'),
];
const DIGITS: &[(char, char)] = &[('0', '9')];
const WORD: &[(char, char)] = &[('0', '9'), ('A', 'Z'), ('_', '_'), ('a', 'z')];
const LETTERS: &[(char, char)] = &[('A', 'Z'), ('a', 'z')];

impl Parser {
    fn new(source: &str) -> Parser {
        Parser {
            chars: source.chars().collect(),
            pos: 0,
            flags: Flags::default(),
            groups: 0,
            names: vec![],
        }
    }

    /// A whole pattern in the syntax of Java.
    fn java(&mut self) -> Result<Hir, String> {
        let hir = self.alternation(0)?;
        if self.pos < self.chars.len() {
            return Err(self.error("Unmatched closing ')'"));
        }
        Ok(hir)
    }

    fn error(&self, message: &str) -> String {
        let pattern: String = self.chars.iter().collect();
        format!("{message} near index {} [{pattern}]", self.pos)
    }

    fn unsupported(&self, what: &str) -> String {
        self.error(&format!("{what} in a pattern is not supported"))
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn next(&mut self) -> Option<char> {
        let c = self.peek();
        self.pos += usize::from(c.is_some());
        c
    }

    fn eat(&mut self, text: &str) -> bool {
        let len = text.chars().count();
        let rest = &self.chars[self.pos..];
        let found = rest.len() >= len && text.chars().zip(rest).all(|(a, b)| a == *b);
        if found {
            self.pos += len;
        }
        found
    }

    fn skip_comments(&mut self) {
        while self.flags.comments {
            match self.peek() {
                Some(' ' | '\t'..='\r') => self.pos += 1,
                Some('#') => {
                    let ends = |c: char| LINE_ENDS.iter().any(|(a, b)| (*a..=*b).contains(&c));
                    while self.peek().is_some_and(|c| !ends(c)) {
                        self.pos += 1;
                    }
                }
                _ => break,
            }
        }
    }

    /// Adds the other case of what is in a class, if the flags say so.
    fn folded(&self, mut class: ClassUnicode) -> ClassUnicode {
        if !self.flags.fold {
            return class;
        }
        if self.flags.unicode_fold || self.flags.unicode {
            class.case_fold_simple();
            return class;
        }
        let mut letters = self::class(LETTERS);
        letters.intersect(&class);
        letters.case_fold_simple();
        letters.intersect(&self::class(LETTERS));
        class.union(&letters);
        class
    }

    fn char(&self, c: char) -> Hir {
        let class = self.folded(class(&[(c, c)]));
        Hir::class(Class::Unicode(class))
    }

    fn alternation(&mut self, depth: usize) -> Result<Hir, String> {
        if depth > MAX_DEPTH {
            return Err(self.error("the pattern nests too deeply"));
        }
        let mut options = vec![];
        loop {
            let mut sequence = vec![];
            loop {
                self.skip_comments();
                match self.peek() {
                    None | Some('|' | ')') => break,
                    Some(_) => sequence.extend(self.repeated(depth)?),
                }
            }
            options.push(Hir::concat(sequence));
            if !self.eat("|") {
                return Ok(Hir::alternation(options));
            }
        }
    }

    fn number(&mut self) -> Option<u32> {
        let mut number = None;
        while let Some(digit) = self.peek().and_then(|c| c.to_digit(10)) {
            number = Some(
                number
                    .unwrap_or(0_u32)
                    .saturating_mul(10)
                    .saturating_add(digit),
            );
            self.pos += 1;
        }
        number
    }

    fn repeated(&mut self, depth: usize) -> Result<Option<Hir>, String> {
        let Some(atom) = self.atom(depth)? else {
            return Ok(None);
        };
        self.skip_comments();
        let (min, max) = match self.peek() {
            Some('*') => (0, None),
            Some('+') => (1, None),
            Some('?') => (0, Some(1)),
            Some('{') => {
                self.pos += 1;
                let min = self
                    .number()
                    .ok_or_else(|| self.error("Illegal repetition"))?;
                let max = if self.eat(",") {
                    self.number()
                } else {
                    Some(min)
                };
                if self.peek() != Some('}') {
                    return Err(self.error("Unclosed counted closure"));
                }
                (min, max)
            }
            _ => return Ok(Some(atom)),
        };
        self.pos += 1;
        self.check_repetition(min, max)?;
        if self.eat("+") {
            return Err(self.unsupported("a possessive quantifier"));
        }
        let greedy = !self.eat("?");
        Ok(Some(Hir::repetition(Repetition {
            min,
            max,
            greedy,
            sub: Box::new(atom),
        })))
    }

    fn check_repetition(&self, min: u32, max: Option<u32>) -> Result<(), String> {
        if max.is_some_and(|max| max < min) {
            return Err(self.error("Illegal repetition range"));
        }
        if max.unwrap_or(min) > MAX_REPEAT {
            return Err(self.error(&format!("a repetition is limited to {MAX_REPEAT}")));
        }
        Ok(())
    }

    fn atom(&mut self, depth: usize) -> Result<Option<Hir>, String> {
        let hir = match self.next().expect("the caller peeked") {
            '(' => return self.group(depth),
            '[' => Hir::class(Class::Unicode(self.class(depth)?)),
            '.' => {
                let not = match self.flags {
                    Flags { dot_all: true, .. } => &[],
                    Flags {
                        unix_lines: true, ..
                    } => &LINE_ENDS[..1],
                    _ => LINE_ENDS,
                };
                Hir::class(Class::Unicode(negated(class(not))))
            }
            '^' => Hir::look(match self.flags {
                Flags { lines: false, .. } => Look::Start,
                Flags {
                    unix_lines: true, ..
                } => Look::StartLF,
                _ => Look::StartCRLF,
            }),
            '$' => Hir::look(match self.flags {
                Flags { lines: false, .. } => Look::End,
                Flags {
                    unix_lines: true, ..
                } => Look::EndLF,
                _ => Look::EndCRLF,
            }),
            c @ ('*' | '+' | '?') => {
                return Err(self.error(&format!("Dangling meta character '{c}'")));
            }
            '{' => return Err(self.error("Illegal repetition")),
            '\\' => return self.escape(),
            c => self.char(c),
        };
        Ok(Some(hir))
    }

    fn escape(&mut self) -> Result<Option<Hir>, String> {
        let word = |ascii, unicode| if self.flags.unicode { unicode } else { ascii };
        let look = match self.peek() {
            Some('b') if self.chars.get(self.pos + 1) == Some(&'{') => {
                return Err(self.unsupported("\\b{g}"));
            }
            Some('b') => word(Look::WordAscii, Look::WordUnicode),
            Some('B') => word(Look::WordAsciiNegate, Look::WordUnicodeNegate),
            Some('A') => Look::Start,
            Some('z' | 'Z') => Look::End,
            Some('R') => {
                self.pos += 1;
                let mut ends = class(LINE_ENDS);
                ends.push(ClassUnicodeRange::new('\u{b}', '\u{c}'));
                return Ok(Some(Hir::alternation(vec![
                    Hir::literal(*b"\r\n"),
                    Hir::class(Class::Unicode(ends)),
                ])));
            }
            Some('Q') => {
                self.pos += 1;
                let mut quoted = vec![];
                while !self.eat("\\E") {
                    let Some(c) = self.next() else { break };
                    quoted.push(self.char(c));
                }
                return Ok(Some(Hir::concat(quoted)));
            }
            Some('E') => {
                self.pos += 1;
                return Ok(None);
            }
            Some('k' | '1'..='9') => return Err(self.unsupported("a back reference")),
            Some(c @ ('G' | 'X')) => return Err(self.unsupported(&format!("\\{c}"))),
            _ => {
                let class = self.escaped_class()?;
                return Ok(Some(Hir::class(Class::Unicode(class))));
            }
        };
        self.pos += 1;
        Ok(Some(Hir::look(look)))
    }

    /// What an escape stands for that is allowed inside of brackets as well.
    fn escaped_class(&mut self) -> Result<ClassUnicode, String> {
        let unicode = self.flags.unicode;
        let class = match self.peek() {
            Some('d') if unicode => unicode_class(r"\p{Nd}"),
            Some('d') => class(DIGITS),
            Some('w') if unicode => unicode_class(r"[\p{Alphabetic}\p{M}\p{Nd}\p{Pc}\u200c\u200d]"),
            Some('w') => class(WORD),
            Some('s') if unicode => unicode_class(r"\p{White_Space}"),
            Some('s') => class(&[('\t', '\r'), (' ', ' ')]),
            Some('h') => unicode_class(r"[ \t\xA0\u1680\u180e\u2000-\u200a\u202f\u205f\u3000]"),
            Some('v') => unicode_class(r"[\n\x0B\f\r\x85\u2028\u2029]"),
            Some(upper @ ('D' | 'W' | 'S' | 'H' | 'V')) => {
                self.chars[self.pos] = upper.to_ascii_lowercase();
                let class = self.escaped_class();
                self.chars[self.pos - 1] = upper;
                return class.map(negated);
            }
            Some(p @ ('p' | 'P')) => {
                self.pos += 1;
                let class = self.property()?;
                return Ok(if p == 'P' { negated(class) } else { class });
            }
            _ => {
                let c = self.escaped_char()?;
                return Ok(self.folded(class(&[(c, c)])));
            }
        };
        self.pos += 1;
        Ok(class)
    }

    fn escaped_char(&mut self) -> Result<char, String> {
        let c = self
            .next()
            .ok_or_else(|| self.error("Unexpected internal error"))?;
        let code = match c {
            't' => return Ok('\t'),
            'n' => return Ok('\n'),
            'r' => return Ok('\r'),
            'f' => return Ok('\u{c}'),
            'a' => return Ok('\u{7}'),
            'e' => return Ok('\u{1b}'),
            'c' => {
                let c = self.next().filter(char::is_ascii);
                let c = c.ok_or_else(|| self.error("Illegal control escape sequence"))?;
                u32::from(c) ^ 64
            }
            '0' => {
                let mut code = None;
                for _ in 0..3 {
                    let digit = self.peek().and_then(|c| c.to_digit(8));
                    let Some(next) = digit.map(|d| code.unwrap_or(0) * 8 + d) else {
                        break;
                    };
                    if next > 0o377 {
                        break;
                    }
                    code = Some(next);
                    self.pos += 1;
                }
                code.ok_or_else(|| self.error("Illegal octal escape sequence"))?
            }
            'x' if self.eat("{") => {
                let mut code = 0_u32;
                while let Some(digit) = self.peek().and_then(|c| c.to_digit(16)) {
                    code = code.saturating_mul(16).saturating_add(digit);
                    self.pos += 1;
                }
                if !self.eat("}") {
                    return Err(self.error("Unclosed hexadecimal escape sequence"));
                }
                code
            }
            'x' => self.hex(2)?,
            'u' => match self.hex(4)? {
                high @ 0xd800..=0xdbff if self.eat("\\u") => match self.hex(4)? {
                    low @ 0xdc00..=0xdfff => 0x10000 + ((high - 0xd800) << 10) + (low - 0xdc00),
                    _ => return Err(self.error("Illegal Unicode escape sequence")),
                },
                code => code,
            },
            c if c.is_ascii_alphabetic() => {
                return Err(self.error("Illegal/unsupported escape sequence"));
            }
            c => return Ok(c),
        };
        char::from_u32(code).ok_or_else(|| self.error("Illegal character in an escape sequence"))
    }

    fn hex(&mut self, digits: usize) -> Result<u32, String> {
        let mut code = 0;
        for _ in 0..digits {
            let digit = self.next().and_then(|c| c.to_digit(16));
            code = code * 16 + digit.ok_or_else(|| self.error("Illegal hexadecimal escape"))?;
        }
        Ok(code)
    }

    /// What follows `\p`.
    fn property(&mut self) -> Result<ClassUnicode, String> {
        let mut name = String::new();
        if self.eat("{") {
            loop {
                match self.next() {
                    Some('}') => break,
                    Some(c) => name.push(c),
                    None => return Err(self.error("Unclosed character family")),
                }
            }
        } else {
            name.extend(self.next());
        }
        let unknown = || format!("Unknown character property name {{{name}}}");
        // With a flag for case, these three categories stand for all of them.
        let cased = [
            "Lower",
            "Upper",
            "Ll",
            "Lu",
            "Lt",
            "javaLowerCase",
            "javaUpperCase",
            "javaTitleCase",
            "IsLowercase",
            "IsUppercase",
            "IsLl",
            "IsLu",
            "IsLt",
        ];
        if self.flags.fold && cased.contains(&&*name) {
            return Ok(match &*name {
                "Lower" | "Upper" if !self.flags.unicode => class(LETTERS),
                _ => unicode_class(r"[\p{Lu}\p{Ll}\p{Lt}]"),
            });
        }
        let posix = match (&*name, self.flags.unicode) {
            ("Lower", false) => Some("[a-z]"),
            ("Upper", false) => Some("[A-Z]"),
            ("Alpha", false) => Some("[a-zA-Z]"),
            ("Digit", false) => Some("[0-9]"),
            ("Alnum", false) => Some("[a-zA-Z0-9]"),
            ("Punct", false) => Some("[[:punct:]]"),
            ("Graph", false) => Some("[[:graph:]]"),
            ("Print", false) => Some("[[:print:]]"),
            ("Blank", false) => Some(r"[ \t]"),
            ("Cntrl", false) => Some("[[:cntrl:]]"),
            ("XDigit", false) => Some("[[:xdigit:]]"),
            ("Space", false) => Some(r"[ \t\n\x0B\f\r]"),
            ("Lower", true) => Some(r"\p{Lowercase}"),
            ("Upper", true) => Some(r"\p{Uppercase}"),
            ("Alpha", true) => Some(r"\p{Alphabetic}"),
            ("Digit", true) => Some(r"\p{Nd}"),
            ("Alnum", true) => Some(r"[\p{Alphabetic}\p{Nd}]"),
            ("Punct", true) => Some(r"\p{P}"),
            ("Blank", true) => Some(r"[\p{Zs}\t]"),
            ("Cntrl", true) => Some(r"\p{Cc}"),
            ("Space", true) => Some(r"\p{White_Space}"),
            ("ASCII", _) => Some(r"[\x00-\x7F]"),
            ("L1", _) => Some(r"[\x00-\xFF]"),
            ("all", _) => Some(r"(?s:.)"),
            ("LC", _) => Some(r"[\p{Lu}\p{Ll}\p{Lt}]"),
            ("LD", _) => Some(r"[\p{L}\p{Nd}]"),
            ("javaLowerCase", _) => Some(r"\p{Lowercase}"),
            ("javaUpperCase", _) => Some(r"\p{Uppercase}"),
            ("javaTitleCase", _) => Some(r"\p{Lt}"),
            ("javaAlphabetic", _) => Some(r"\p{Alphabetic}"),
            ("javaIdeographic", _) => Some(r"\p{Ideographic}"),
            ("javaLetter", _) => Some(r"\p{L}"),
            ("javaDigit", _) => Some(r"\p{Nd}"),
            ("javaLetterOrDigit", _) => Some(r"[\p{L}\p{Nd}]"),
            ("javaSpaceChar", _) => Some(r"\p{Z}"),
            ("javaWhitespace", _) => Some(r"[\t-\r\x1C-\x1F\p{Z}&&[^\u00A0\u2007\u202F]]"),
            _ => None,
        };
        if let Some(source) = posix {
            return Ok(unicode_class(source));
        }
        let safe = |name: &str| {
            let plain = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == ' ' || c == '-';
            !name.is_empty() && name.chars().all(plain)
        };
        let binary = [
            "alphabetic",
            "ideographic",
            "letter",
            "lowercase",
            "uppercase",
            "titlecase",
            "white_space",
            "punctuation",
            "control",
            "digit",
            "hex_digit",
            "join_control",
            "assigned",
            "emoji",
            "emoji_presentation",
            "emoji_modifier",
            "emoji_modifier_base",
            "extended_pictographic",
        ];
        let categories = [
            "C", "Cc", "Cf", "Cn", "Co", "L", "Ll", "Lm", "Lo", "Lt", "Lu", "M", "Mc", "Me", "Mn",
            "N", "Nd", "Nl", "No", "P", "Pc", "Pd", "Pe", "Pf", "Pi", "Po", "Ps", "S", "Sc", "Sk",
            "Sm", "So", "Z", "Zl", "Zp", "Zs",
        ];
        let source = if let Some((key, value)) = name.split_once('=') {
            match &*key.to_lowercase() {
                "sc" | "script" if safe(value) => format!(r"\p{{sc={value}}}"),
                "gc" | "general_category" if categories.contains(&value) => {
                    format!(r"\p{{gc={value}}}")
                }
                "blk" | "block" => return Err(self.unsupported("a Unicode block")),
                _ => return Err(unknown()),
            }
        } else if let Some(rest) = name.strip_prefix("Is") {
            let lower = rest.to_lowercase();
            match &*lower {
                "letter" => r"\p{L}".into(),
                "titlecase" => r"\p{Lt}".into(),
                "punctuation" => r"\p{P}".into(),
                "control" => r"\p{Cc}".into(),
                "digit" => r"\p{Nd}".into(),
                "assigned" => r"\P{Cn}".into(),
                _ if binary.contains(&&*lower) => format!(r"\p{{{lower}}}"),
                _ if categories.contains(&rest) => format!(r"\p{{gc={rest}}}"),
                _ if safe(rest) => format!(r"\p{{sc={rest}}}"),
                _ => return Err(unknown()),
            }
        } else if name.starts_with("In") {
            return Err(self.unsupported("a Unicode block"));
        } else if categories.contains(&&*name) {
            format!(r"\p{{gc={name}}}")
        } else {
            return Err(unknown());
        };
        parse_class(&source).ok_or_else(unknown)
    }

    /// What follows an opening bracket, up to and with the closing one.
    fn class(&mut self, depth: usize) -> Result<ClassUnicode, String> {
        if depth > MAX_DEPTH {
            return Err(self.error("the pattern nests too deeply"));
        }
        let not = self.eat("^");
        let mut all: Option<ClassUnicode> = None;
        let mut part = class(&[]);
        let mut empty = true;
        loop {
            self.skip_comments();
            if !empty || all.is_some() {
                let end = self.peek() == Some(']');
                if end || self.eat("&&") {
                    if empty {
                        return Err(self.error("Bad intersection syntax"));
                    }
                    let mut whole = all.take().unwrap_or_else(|| part.clone());
                    whole.intersect(&part);
                    if end {
                        self.pos += 1;
                        return Ok(if not { negated(whole) } else { whole });
                    }
                    all = Some(whole);
                    part = class(&[]);
                    empty = true;
                    continue;
                }
            }
            empty = false;
            let from = match self.next() {
                None => return Err(self.error("Unclosed character class")),
                Some('[') => {
                    part.union(&self.class(depth + 1)?);
                    continue;
                }
                Some('\\') => {
                    if self.eat("Q") {
                        while !self.eat("\\E") {
                            let Some(c) = self.next() else { break };
                            part.union(&self.folded(class(&[(c, c)])));
                        }
                        continue;
                    }
                    if let Some('d' | 'D' | 'w' | 'W' | 's' | 'S' | 'h' | 'H' | 'v' | 'V') =
                        self.peek()
                    {
                        part.union(&self.escaped_class()?);
                        continue;
                    }
                    if let Some('p' | 'P') = self.peek() {
                        part.union(&self.escaped_class()?);
                        continue;
                    }
                    self.escaped_char()?
                }
                Some(c) => c,
            };
            let mut to = from;
            let after = self.chars.get(self.pos + 1);
            if self.peek() == Some('-') && !matches!(after, None | Some(']' | '[')) {
                self.pos += 1;
                to = match self.next() {
                    Some('\\') => self.escaped_char()?,
                    Some(c) => c,
                    None => return Err(self.error("Unclosed character class")),
                };
                if to < from {
                    return Err(self.error("Illegal character range"));
                }
            }
            part.union(&self.folded(class(&[(from, to)])));
        }
    }

    /// What follows an opening parenthesis, up to and with the closing one.
    fn group(&mut self, depth: usize) -> Result<Option<Hir>, String> {
        let outside = self.flags;
        let mut capture = None;
        if self.eat("?") {
            let lookaround = ["=", "!", "<=", "<!"];
            if lookaround.iter().any(|start| self.eat(start)) {
                return Err(self.unsupported("lookaround"));
            }
            if self.eat(">") {
                return Err(self.unsupported("an atomic group"));
            }
            if self.eat("<") {
                let mut name = String::new();
                while let Some(c) = self.next().filter(|c| *c != '>') {
                    if !(c.is_ascii_alphabetic() || c.is_ascii_digit() && !name.is_empty()) {
                        return Err(self.error("Illegal name of a capturing group"));
                    }
                    name.push(c);
                }
                if name.is_empty() {
                    return Err(self.error("named capturing group has 0 length name"));
                }
                if self.names.contains(&name) {
                    let message = format!("Named capturing group <{name}> is already defined");
                    return Err(self.error(&message));
                }
                self.names.push(name.clone());
                self.groups += 1;
                capture = Some((self.groups, Some(name.into_boxed_str())));
            } else if self.set_flags()? {
                return Ok(None);
            }
        } else {
            self.groups += 1;
            capture = Some((self.groups, None));
        }
        let sub = self.alternation(depth + 1)?;
        if !self.eat(")") {
            return Err(self.error("Unclosed group"));
        }
        self.flags = outside;
        Ok(Some(match capture {
            Some((index, name)) => Hir::capture(Capture {
                index,
                name,
                sub: Box::new(sub),
            }),
            None => sub,
        }))
    }

    /// Reads flags up to a colon, or up to the end of the group, for which this returns true.
    fn set_flags(&mut self) -> Result<bool, String> {
        let mut on = true;
        loop {
            let flags = &mut self.flags;
            match self.chars.get(self.pos) {
                Some('i') => flags.fold = on,
                Some('u') => flags.unicode_fold = on,
                Some('m') => flags.lines = on,
                Some('s') => flags.dot_all = on,
                Some('d') => flags.unix_lines = on,
                Some('x') => flags.comments = on,
                Some('U') => flags.unicode = on,
                Some('-') if on => on = false,
                Some(':') => {
                    self.pos += 1;
                    return Ok(false);
                }
                Some(')') => {
                    self.pos += 1;
                    return Ok(true);
                }
                _ => return Err(self.error("Unknown inline modifier")),
            }
            self.pos += 1;
        }
    }

    fn lucene_union(&mut self, depth: usize) -> Result<Hir, String> {
        if depth > MAX_DEPTH {
            return Err(self.error("the pattern nests too deeply"));
        }
        let mut options = vec![];
        loop {
            let mut sequence = vec![self.lucene_repeated(depth)?];
            loop {
                match self.peek() {
                    None | Some('|' | ')') => break,
                    Some('&') => return Err(self.unsupported("an intersection")),
                    Some(_) => sequence.push(self.lucene_repeated(depth)?),
                }
            }
            options.push(Hir::concat(sequence));
            if !self.eat("|") {
                return Ok(Hir::alternation(options));
            }
        }
    }

    fn lucene_repeated(&mut self, depth: usize) -> Result<Hir, String> {
        let mut hir = self.lucene_atom(depth)?;
        let mut repeats = 0;
        loop {
            let (min, max) = match self.peek() {
                Some('?') => (0, Some(1)),
                Some('*') => (0, None),
                Some('+') => (1, None),
                Some('{') => {
                    self.pos += 1;
                    let expected = format!("integer expected at position {}", self.pos);
                    let min = self.number().ok_or(expected)?;
                    let max = if self.eat(",") {
                        self.number()
                    } else {
                        Some(min)
                    };
                    if self.peek() != Some('}') {
                        return Err(format!("expected '}}' at position {}", self.pos));
                    }
                    (min, max)
                }
                _ => return Ok(hir),
            };
            self.pos += 1;
            repeats += 1;
            if repeats > MAX_DEPTH {
                return Err(self.error("the pattern nests too deeply"));
            }
            self.check_repetition(min, max)?;
            hir = Hir::repetition(Repetition {
                min,
                max,
                greedy: true,
                sub: Box::new(hir),
            });
        }
    }

    fn lucene_atom(&mut self, depth: usize) -> Result<Hir, String> {
        let any = || Hir::class(Class::Unicode(negated(class(&[]))));
        let Some(c) = self.next() else {
            return Err("unexpected end-of-string".into());
        };
        Ok(match c {
            '.' => any(),
            '#' => Hir::fail(),
            '@' => Hir::repetition(Repetition {
                min: 0,
                max: None,
                greedy: true,
                sub: Box::new(any()),
            }),
            '"' => {
                let mut quoted = vec![];
                loop {
                    match self.next() {
                        Some('"') => break Hir::concat(quoted),
                        Some(c) => quoted.push(self.char(c)),
                        None => return Err(format!("expected '\"' at position {}", self.pos)),
                    }
                }
            }
            '(' if self.eat(")") => Hir::empty(),
            '(' => {
                let hir = self.lucene_union(depth + 1)?;
                if !self.eat(")") {
                    return Err(format!("expected ')' at position {}", self.pos));
                }
                hir
            }
            '<' => self.lucene_interval()?,
            '[' => {
                let not = self.eat("^");
                let mut class = class(&[]);
                loop {
                    class.union(&self.lucene_class()?);
                    match self.peek() {
                        Some(']') => break,
                        Some(_) => (),
                        None => return Err(format!("expected ']' at position {}", self.pos)),
                    }
                }
                self.pos += 1;
                Hir::class(Class::Unicode(if not { negated(class) } else { class }))
            }
            '\\' => Hir::class(Class::Unicode(self.lucene_escape()?)),
            c => self.char(c),
        })
    }

    fn lucene_escape(&mut self) -> Result<ClassUnicode, String> {
        Ok(match self.next() {
            Some('d') => class(DIGITS),
            Some('D') => negated(class(DIGITS)),
            Some('w') => class(WORD),
            Some('W') => negated(class(WORD)),
            Some(c @ ('s' | 'S')) => {
                let space = class(&[('\t', '\n'), ('\r', '\r'), (' ', ' ')]);
                if c == 'S' { negated(space) } else { space }
            }
            Some(c) if c.is_ascii_alphabetic() => {
                return Err(format!("invalid character class \\{c}"));
            }
            Some(c) => class(&[(c, c)]),
            None => return Err("unexpected end-of-string".into()),
        })
    }

    fn lucene_class(&mut self) -> Result<ClassUnicode, String> {
        if self.eat("\\") {
            return self.lucene_escape();
        }
        let char = |parser: &mut Parser| {
            parser.eat("\\");
            parser.next().ok_or("unexpected end-of-string")
        };
        let from = char(self)?;
        let to = if self.eat("-") { char(self)? } else { from };
        if to < from {
            return Err(format!(
                "invalid range: from ({}) cannot be > to ({})",
                u32::from(from),
                u32::from(to)
            ));
        }
        Ok(class(&[(from, to)]))
    }

    /// The numbers from one to another, like `<1-31>`.
    fn lucene_interval(&mut self) -> Result<Hir, String> {
        let mut text = String::new();
        loop {
            match self.next() {
                Some('>') => break,
                Some(c) => text.push(c),
                None => return Err(format!("expected '>' at position {}", self.pos)),
            }
        }
        let Some((from, to)) = text.split_once('-') else {
            return Err(format!("'{text}' not found"));
        };
        let wrong = |_| format!("interval syntax error at position {}", self.pos - 1);
        let a: u32 = from.parse().map_err(wrong)?;
        let b: u32 = to.parse().map_err(wrong)?;
        let (min, max) = (a.min(b), a.max(b));
        if max - min >= MAX_REPEAT {
            return Err(self.error(&format!("an interval is limited to {MAX_REPEAT} numbers")));
        }
        let fixed = from.len() == to.len();
        let width = if fixed { from.len() } else { 0 };
        let numbers = (min..=max).map(|n| Hir::literal(format!("{n:0width$}").into_bytes()));
        let numbers = Hir::alternation(numbers.collect());
        if fixed {
            return Ok(numbers);
        }
        let zeros = Hir::repetition(Repetition {
            min: 0,
            max: None,
            greedy: true,
            sub: Box::new(self.char('0')),
        });
        Ok(Hir::concat(vec![zeros, numbers]))
    }
}
