// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Where words and sentences end.
//!
//! OpenSearch cuts fragments with the `BreakIterator` of the JDK, whose rules are not those of
//! Unicode's text segmentation. The ones here are from how a server cut texts of all kinds of
//! characters. They agree with it on random texts, but for combining marks next to characters
//! without a width in Chinese and Japanese.
//!
//! All positions are in UTF-16 code units, from 0 to the length of the text, both included.

use super::classes::{
    is_closer, is_currency, is_dash, is_format, is_letter, is_mark, is_opener, is_space,
};

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Letter,
    Digit,
    /// Between two letters, it is part of a word.
    Dash,
    /// Between two letters or two digits, it is part of a word.
    Quote,
    Stop,
    /// Between two digits, it is part of a number.
    Comma,
    /// In front of a number, it is a part of it.
    Currency,
    /// After a number, it is a part of it.
    Percent,
    Danda,
    Space,
    Return,
    Newline,
    Hiragana,
    Katakana,
    Kanji,
    /// Goes with both kinds of kana.
    Kana,
    /// A combining voice mark of kana.
    Voice,
    Mark,
    /// Belongs to whatever is around it.
    Nothing,
    Other,
}

fn kind(c: char) -> Kind {
    match c {
        '\u{3099}' | '\u{309a}' => Kind::Voice,
        '\u{309b}' | '\u{309c}' | '\u{30fb}' | '\u{30fc}' => Kind::Kana,
        '\n' | '\u{c}' | '\u{2028}' => Kind::Newline,
        '\r' => Kind::Return,
        '\t' => Kind::Space,
        '\u{964}' | '\u{965}' => Kind::Danda,
        '"' | '\'' => Kind::Quote,
        '.' => Kind::Stop,
        ',' | '\u{66b}' => Kind::Comma,
        '%' | '&' | '\u{a2}' | '\u{66a}' | '\u{2030}' | '\u{2031}' => Kind::Percent,
        '#' => Kind::Currency,
        '\u{2027}' => Kind::Dash,
        '\u{3041}'..='\u{3094}' | '\u{309d}' | '\u{309e}' => Kind::Hiragana,
        '\u{30a1}'..='\u{30fe}' => Kind::Katakana,
        '\u{4e00}'..='\u{9fa5}' | '\u{f900}'..='\u{fa2d}' | '\u{3005}' => Kind::Kanji,
        c if is_mark(c) => Kind::Mark,
        c if is_dash(c) => Kind::Dash,
        c if is_format(c) => Kind::Nothing,
        c if is_space(c) => Kind::Space,
        c if is_currency(c) => Kind::Currency,
        c if c.is_numeric() => Kind::Digit,
        c if is_letter(c) => Kind::Letter,
        _ => Kind::Other,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Word {
    Letter,
    /// After a letter, in the middle of a word if there is one.
    InWord,
    Digit,
    InNumber,
    Danda,
    /// What can begin a number.
    Before,
    Space,
    Return,
    Hiragana,
    Katakana,
    Kana,
    Kanji,
    Voice,
    /// Nothing but marks can follow.
    Single,
    End,
}

/// How many characters the first word has.
fn word(chars: &[(usize, char)]) -> usize {
    let nothing = |chars: &[(usize, char)]| {
        let nothings = chars.iter().take_while(|(_, c)| kind(*c) == Kind::Nothing);
        nothings.count()
    };
    let mut at = nothing(chars);
    let Some((_, first)) = chars.get(at) else {
        return at;
    };
    at += 1;
    let mut state = match kind(*first) {
        Kind::Mark => return at + nothing(&chars[at..]),
        Kind::Letter => Word::Letter,
        Kind::Digit => Word::Digit,
        Kind::Currency | Kind::Stop => Word::Before,
        Kind::Space => Word::Space,
        Kind::Return => Word::Return,
        Kind::Newline => Word::End,
        Kind::Hiragana => Word::Hiragana,
        Kind::Katakana => Word::Katakana,
        Kind::Kana => Word::Kana,
        Kind::Kanji => Word::Kanji,
        Kind::Voice => Word::Voice,
        _ => Word::Single,
    };
    let mut alone = true;
    let mut end = at;
    for (_, c) in &chars[at..] {
        let kind = kind(*c);
        at += 1;
        state = match (state, kind) {
            (state, Kind::Nothing) => state,
            (Word::Letter | Word::Digit | Word::Single | Word::Space, Kind::Mark | Kind::Voice) => {
                state
            }
            (Word::Before, Kind::Mark | Kind::Voice) => Word::Single,
            (Word::Hiragana | Word::Katakana | Word::Kana | Word::Kanji, Kind::Mark) if alone => {
                Word::Single
            }
            (Word::Kanji, Kind::Voice) if alone => Word::Single,
            (Word::Letter | Word::InWord, Kind::Letter) => Word::Letter,
            (Word::Digit, Kind::Letter) => Word::Letter,
            (Word::Letter | Word::Digit | Word::Danda, Kind::Digit) => Word::Digit,
            (Word::InNumber | Word::Before, Kind::Digit) => Word::Digit,
            (Word::Letter, Kind::Dash | Kind::Quote | Kind::Stop) => Word::InWord,
            (Word::Letter, Kind::Danda) => Word::Danda,
            (Word::Digit, Kind::Quote | Kind::Stop | Kind::Comma) => Word::InNumber,
            (Word::Digit, Kind::Percent) => Word::End,
            (Word::Space, Kind::Space) => Word::Space,
            (Word::Space, Kind::Return) => Word::Return,
            (Word::Space | Word::Return, Kind::Newline) => Word::End,
            (Word::Hiragana | Word::Kana | Word::Voice, Kind::Hiragana) => Word::Hiragana,
            (Word::Katakana | Word::Kana | Word::Voice, Kind::Katakana) => Word::Katakana,
            (Word::Hiragana | Word::Katakana, Kind::Kana | Kind::Voice) => state,
            (Word::Kana | Word::Voice, Kind::Kana | Kind::Voice) => Word::Kana,
            (Word::Kanji, Kind::Kanji) => Word::Kanji,
            _ => break,
        };
        alone &= kind == Kind::Nothing;
        if !matches!(state, Word::InWord | Word::InNumber) {
            end = at;
        }
    }
    end
}

#[derive(Clone, Copy, PartialEq)]
enum Part {
    /// Ends a sentence whatever follows.
    Terminator,
    /// Ends a sentence if a new one seems to begin after it.
    Stop,
    Danda,
    /// Ends a paragraph, and so always a sentence.
    Paragraph,
    Opener,
    Closer,
    Quote,
    Space,
    /// A letter that is not lowercase.
    Start,
    Lowercase,
    /// Digits and commas, which go on with a sentence.
    Digit,
    Nothing,
    Other,
}

fn part(c: char) -> Part {
    match c {
        '!' | '?' | '\u{3002}' | '\u{ff01}' | '\u{ff1f}' => Part::Terminator,
        '.' | '\u{ff0e}' => Part::Stop,
        '\u{2029}' => Part::Paragraph,
        '\u{964}' | '\u{965}' => Part::Danda,
        '"' | '\'' => Part::Quote,
        '\t' | '\n' | '\u{c}' | '\r' | '\u{2028}' => Part::Space,
        ',' => Part::Digit,
        '\u{ad}' => Part::Nothing,
        c if is_mark(c) || is_format(c) => Part::Nothing,
        c if is_closer(c) => Part::Closer,
        c if is_opener(c) => Part::Opener,
        c if is_space(c) => Part::Space,
        c if c.is_numeric() => Part::Digit,
        c if c.is_lowercase() => Part::Lowercase,
        c if is_letter(c) => Part::Start,
        _ => Part::Other,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Sentence {
    Inside,
    Terminated,
    /// The spaces after a terminator.
    Done,
    Danda,
    Stopped,
    /// A quote after a stop closes the sentence or opens the next one.
    Quoted,
    Spaced,
    /// More than one space, after which a lowercase letter begins a sentence too.
    Apart,
    /// Something that opens a sentence, if a letter follows at some point.
    Opened,
    /// The same, right after a quote or more than one space.
    OpenedApart,
}

/// How many characters the first sentence has.
fn sentence(chars: &[(usize, char)]) -> usize {
    let mut state = Sentence::Inside;
    let mut end = 1.min(chars.len());
    // Where the sentence ends if what follows turns out to begin another.
    let mut maybe = 0;
    for (i, (_, c)) in chars.iter().enumerate() {
        let part = part(*c);
        if part == Part::Paragraph {
            let after = chars[i + 1..].iter().map(|(_, c)| self::part(*c));
            return i + 1 + after.take_while(|part| *part == Part::Nothing).count();
        }
        let begins = matches!(part, Part::Start | Part::Lowercase);
        let other = matches!(part, Part::Opener | Part::Danda | Part::Other);
        let opens = other || part == Part::Quote;
        let otherwise = match part {
            Part::Terminator => Sentence::Terminated,
            Part::Stop => Sentence::Stopped,
            _ => Sentence::Inside,
        };
        let after_stop = match part {
            Part::Closer => Sentence::Stopped,
            Part::Quote => Sentence::Quoted,
            Part::Space => Sentence::Spaced,
            _ => otherwise,
        };
        state = match state {
            _ if part == Part::Nothing => state,
            Sentence::Inside if part == Part::Danda => Sentence::Danda,
            Sentence::Inside => otherwise,
            Sentence::Stopped if other => Sentence::Opened,
            Sentence::Stopped => after_stop,
            Sentence::Quoted if begins => return maybe,
            Sentence::Quoted if other => Sentence::OpenedApart,
            Sentence::Quoted => after_stop,
            Sentence::Spaced | Sentence::Apart if part == Part::Start => return maybe,
            Sentence::Apart if part == Part::Lowercase => return maybe,
            Sentence::Spaced | Sentence::Apart if part == Part::Space => Sentence::Apart,
            Sentence::Spaced if opens => Sentence::Opened,
            Sentence::Apart if opens => Sentence::OpenedApart,
            Sentence::Spaced | Sentence::Apart => otherwise,
            Sentence::Opened | Sentence::OpenedApart if begins => return maybe,
            Sentence::Opened | Sentence::OpenedApart if opens => Sentence::Opened,
            Sentence::OpenedApart => return end,
            Sentence::Opened => otherwise,
            Sentence::Terminated => match part {
                Part::Terminator | Part::Stop | Part::Closer | Part::Quote => state,
                Part::Space => Sentence::Done,
                _ => return end,
            },
            Sentence::Done | Sentence::Danda if part == Part::Space => state,
            Sentence::Done | Sentence::Danda => return end,
        };
        match state {
            Sentence::Inside | Sentence::Terminated | Sentence::Done | Sentence::Danda => {
                end = i + 1;
            }
            Sentence::Stopped | Sentence::Quoted | Sentence::Spaced | Sentence::Apart => {
                maybe = i + 1;
            }
            Sentence::Opened | Sentence::OpenedApart => (),
        }
    }
    if maybe == chars.len() { maybe } else { end }
}

/// Each character with how many UTF-16 units are before it.
fn positions(text: &str) -> Vec<(usize, char)> {
    let mut units = 0;
    let chars = text.chars().map(|c| {
        let at = units;
        units += c.len_utf16();
        (at, c)
    });
    chars.collect()
}

/// All breaks of the characters from the one with number `at`.
fn all(chars: &[(usize, char)], mut at: usize, next: fn(&[(usize, char)]) -> usize) -> Vec<usize> {
    let end = chars.last().map_or(0, |(at, c)| at + c.len_utf16());
    let place = |i: usize| chars.get(i).map_or(end, |(at, _)| *at);
    let mut found = vec![place(at)];
    while at < chars.len() {
        at += next(&chars[at..]);
        found.push(place(at));
    }
    found
}

/// The ends of the words of a text, and of whatever is between them.
pub fn words(text: &str) -> Vec<usize> {
    all(&positions(text), 0, word)
}

/// Finds the breaks between sentences around positions that only grow.
///
/// Java remembers the last break that it found, and goes on from there if that is before the
/// position. Otherwise it first goes back to a place that seems safe to start from, and takes that
/// for a break. A stop that turns out not to end a sentence, because of a symbol after it, counts
/// as such a place. So what this finds depends on what it was asked before.
pub struct Sentences {
    chars: Vec<(usize, char)>,
    /// The number of the character after the last break that was found.
    last: Option<usize>,
    /// A break that is not after any position to come.
    known: usize,
}

impl Sentences {
    pub fn new(text: &str) -> Sentences {
        Sentences {
            chars: positions(text),
            last: None,
            known: 0,
        }
    }

    fn number(&self, position: usize) -> usize {
        self.chars.partition_point(|(at, _)| *at < position)
    }

    fn position(&self, number: usize) -> usize {
        let end = || self.chars.last().map_or(0, |(at, c)| at + c.len_utf16());
        self.chars.get(number).map_or_else(end, |(at, _)| *at)
    }

    fn next(&self, from: usize) -> Option<usize> {
        let rest = &self.chars[from..];
        (!rest.is_empty()).then(|| from + sentence(rest))
    }

    fn start(&self, before: usize) -> usize {
        if let Some(last) = self.last.filter(|last| *last <= before) {
            return last;
        }
        // Java does not see a safe place at the first two characters.
        let mut places = (self.known.max(2)..before).rev();
        let safe = places.find(|i| is_safe(&self.chars[*i..before]));
        safe.unwrap_or(self.known)
    }

    /// The last break before a position, which must not be the first one.
    pub fn preceding(&mut self, position: usize) -> usize {
        let number = self.number(position);
        let mut found = self.start(number.saturating_sub(1));
        while let Some(next) = self.next(found).filter(|next| *next < number) {
            found = next;
        }
        self.last = Some(found);
        self.known = found;
        self.position(found)
    }

    /// The first break after a position.
    pub fn following(&mut self, position: usize) -> Option<usize> {
        let number = self.number(position);
        let mut found = Some(self.start(number));
        while let Some(at) = found.filter(|at| *at <= number) {
            found = self.next(at);
        }
        self.last = found;
        found.map(|found| self.position(found))
    }
}

fn is_safe(chars: &[(usize, char)]) -> bool {
    #[derive(PartialEq)]
    enum State {
        Stopped,
        Spaced,
        Opened,
        /// There was a symbol, so that only a letter can now begin a sentence.
        Symbol,
    }
    let mut parts = chars.iter().map(|(_, c)| part(*c));
    if parts.next() != Some(Part::Stop) {
        return false;
    }
    let mut state = State::Stopped;
    for part in parts {
        state = match (state, part) {
            (state, Part::Nothing) => state,
            (_, Part::Paragraph | Part::Start | Part::Lowercase) => return false,
            (_, Part::Other | Part::Danda) => State::Symbol,
            (State::Symbol, Part::Quote | Part::Opener) => State::Symbol,
            (State::Symbol, _) => return true,
            (State::Stopped, Part::Quote | Part::Closer) => State::Stopped,
            (State::Stopped | State::Spaced, Part::Space) => State::Spaced,
            (_, Part::Quote | Part::Opener) => State::Opened,
            _ => return false,
        };
    }
    false
}

/// The last break before a position.
pub fn preceding(breaks: &[usize], position: usize) -> Option<usize> {
    let i = breaks.partition_point(|at| *at < position);
    Some(breaks[i.checked_sub(1)?])
}

/// The first break after a position.
pub fn following(breaks: &[usize], position: usize) -> Option<usize> {
    let i = breaks.partition_point(|at| *at <= position);
    breaks.get(i).copied()
}
