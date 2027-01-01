// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Folds different spellings of the same letters, one language at a time.

use unicode_properties::{GeneralCategory, UnicodeGeneralCategory};

/// Replaces each character by what `map` has for it, or removes it.
fn map(text: &mut Vec<char>, map: impl Fn(char) -> Option<char>) {
    text.retain_mut(|c| match map(*c) {
        Some(mapped) => {
            *c = mapped;
            true
        }
        None => false,
    });
}

pub(crate) fn digits(text: &mut Vec<char>) {
    for c in text {
        if !c.is_ascii() && c.general_category() == GeneralCategory::DecimalNumber {
            // The digits of a script follow each other, starting at zero, and those of another may
            // come right after.
            let is_digit = |c: char| c.general_category() == GeneralCategory::DecimalNumber;
            let before = (0..u32::from(*c)).rev().map_while(char::from_u32);
            let value = before
                .take_while(|c| is_digit(*c))
                .fold(0, |n, _| (n + 1) % 10);
            *c = char::from_digit(value, 10).unwrap_or(*c);
        }
    }
}

pub(crate) fn arabic(text: &mut Vec<char>) {
    map(text, |c| match c {
        '\u{622}' | '\u{623}' | '\u{625}' => Some('\u{627}'),
        '\u{649}' => Some('\u{64A}'),
        '\u{629}' => Some('\u{647}'),
        '\u{640}' | '\u{64B}'..='\u{652}' => None,
        c => Some(c),
    });
}

pub(crate) fn persian(text: &mut Vec<char>) {
    map(text, |c| match c {
        '\u{6CC}' | '\u{6D2}' => Some('\u{64A}'),
        '\u{6A9}' => Some('\u{643}'),
        '\u{6C0}' | '\u{6C1}' => Some('\u{647}'),
        '\u{654}' => None,
        c => Some(c),
    });
}

pub(crate) fn romanian(text: &mut Vec<char>) {
    map(text, |c| match c {
        'Ş' => Some('Ș'),
        'ş' => Some('ș'),
        'Ţ' => Some('Ț'),
        'ţ' => Some('ț'),
        c => Some(c),
    });
}

pub(crate) fn sorani(text: &mut Vec<char>) {
    let count = text.len();
    let mut out: Vec<char> = Vec::with_capacity(count);
    for (i, c) in text.iter().enumerate() {
        match c {
            '\u{64A}' | '\u{649}' => out.push('\u{6CC}'),
            '\u{643}' => out.push('\u{6A9}'),
            '\u{200C}' => {
                if let Some(last @ '\u{647}') = out.last_mut() {
                    *last = '\u{6D5}';
                }
            }
            '\u{647}' if i + 1 == count => out.push('\u{6D5}'),
            '\u{629}' => out.push('\u{6D5}'),
            '\u{6BE}' => out.push('\u{647}'),
            '\u{631}' if out.is_empty() => out.push('\u{695}'),
            '\u{692}' => out.push('\u{695}'),
            '\u{640}' | '\u{64B}'..='\u{652}' => {}
            c if c.len_utf16() == 1 && c.general_category() == GeneralCategory::Format => {}
            c => out.push(*c),
        }
    }
    *text = out;
}

/// Replaces umlauts, also those that are spelled with an e, and the sharp s.
pub(crate) fn german(text: &mut Vec<char>) {
    enum State {
        Other,
        /// After a vowel, or a q, whose e or u is no umlaut.
        Vowel,
        /// After what an e makes an umlaut of.
        Umlaut,
    }
    let mut state = State::Other;
    let mut out = Vec::with_capacity(text.len());
    for c in text.iter() {
        let (c, next) = match c {
            'a' | 'o' => (*c, State::Umlaut),
            'u' if matches!(state, State::Other) => ('u', State::Umlaut),
            'e' if matches!(state, State::Umlaut) => {
                state = State::Vowel;
                continue;
            }
            'u' | 'e' | 'i' | 'q' | 'y' => (*c, State::Vowel),
            'ä' => ('a', State::Vowel),
            'ö' => ('o', State::Vowel),
            'ü' => ('u', State::Vowel),
            'ß' => {
                out.push('s');
                ('s', State::Other)
            }
            c => (*c, State::Other),
        };
        out.push(c);
        state = next;
    }
    *text = out;
}

pub(crate) fn hindi(text: &mut Vec<char>) {
    let mut out = Vec::with_capacity(text.len());
    let mut chars = text.iter().copied().peekable();
    while let Some(c) = chars.next() {
        out.push(match c {
            '\u{928}' if chars.next_if_eq(&'\u{94D}').is_some() => '\u{902}',
            '\u{901}' => '\u{902}',
            '\u{93C}' | '\u{94D}' | '\u{200C}' | '\u{200D}' => continue,
            '\u{929}' => '\u{928}',
            '\u{931}' => '\u{930}',
            '\u{934}' => '\u{933}',
            '\u{958}' => '\u{915}',
            '\u{959}' => '\u{916}',
            '\u{95A}' => '\u{917}',
            '\u{95B}' => '\u{91C}',
            '\u{95C}' => '\u{921}',
            '\u{95D}' => '\u{922}',
            '\u{95E}' => '\u{92B}',
            '\u{95F}' => '\u{92F}',
            '\u{945}' | '\u{946}' | '\u{948}' => '\u{947}',
            '\u{949}' | '\u{94A}' | '\u{94C}' => '\u{94B}',
            '\u{90D}' | '\u{90E}' | '\u{910}' => '\u{90F}',
            '\u{911}' | '\u{912}' | '\u{914}' => '\u{913}',
            '\u{972}' | '\u{906}' => '\u{905}',
            '\u{908}' => '\u{907}',
            '\u{90A}' => '\u{909}',
            '\u{960}' => '\u{90B}',
            '\u{961}' => '\u{90C}',
            '\u{940}' => '\u{93F}',
            '\u{942}' => '\u{941}',
            '\u{944}' => '\u{943}',
            '\u{963}' => '\u{962}',
            c => c,
        });
    }
    *text = out;
}

pub(crate) fn bengali(text: &mut Vec<char>) {
    const VIRAMA: char = '\u{9CD}';
    let mut at = 0;
    while at < text.len() {
        match text[at] {
            '\u{981}' => {
                text.remove(at);
                continue;
            }
            '\u{9C0}' => text[at] = '\u{9BF}',
            '\u{9C2}' => text[at] = '\u{9C1}',
            '\u{995}' if text[at + 1..].starts_with(&[VIRAMA, '\u{9BF}']) => {
                if at == 0 {
                    text[0] = '\u{996}';
                    text.drain(1..3);
                } else {
                    text[at + 1] = '\u{996}';
                    text.remove(at + 2);
                }
            }
            '\u{999}' => text[at] = '\u{982}',
            '\u{9AF}' if at == 2 && text[1] == VIRAMA => {
                text[1] = '\u{9C7}';
                if text.get(3) == Some(&'\u{9BE}') {
                    text.remove(3);
                }
                text.remove(2);
                continue;
            }
            '\u{9AF}' if at > 0 && text[at - 1] == VIRAMA => {
                text.drain(at - 1..=at);
                at -= 1;
                continue;
            }
            '\u{9AC}' if at > 0 && text[at - 1] == VIRAMA => {
                if at == 2 || at >= 5 && text[at - 3] == VIRAMA {
                    text.drain(at - 1..=at);
                    at -= 1;
                    continue;
                } else if at > 2 {
                    text[at - 1] = text[at - 2];
                    text.remove(at);
                    continue;
                }
            }
            '\u{983}' => match text.get(at + 1) {
                Some(next) => text[at] = *next,
                None if text.len() <= 3 => text[at] = '\u{9B9}',
                None => {
                    text.pop();
                }
            },
            '\u{9B6}' | '\u{9B7}' => text[at] = '\u{9B8}',
            '\u{9A3}' => text[at] = '\u{9A8}',
            '\u{9DC}' | '\u{9DD}' => text[at] = '\u{9B0}',
            '\u{9CE}' => text[at] = '\u{9A4}',
            _ => {}
        }
        at += 1;
    }
}

const NONE: u32 = 0x100;
const ZWJ: u32 = 0xff;

/// Two or three characters, none of them being the third if there are two, and the one that looks
/// the same. All count from the start of a script. The bits are the scripts that have it, from
/// Devanagari to Malayalam.
#[rustfmt::skip]
const INDIC: &[(u32, u32, u32, u32, u32)] = &[
    (0x05, 0x3e, 0x45, 0x11, 0b1001),
    (0x05, 0x3e, 0x46, 0x12, 0b1),
    (0x05, 0x3e, 0x47, 0x13, 0b1001),
    (0x05, 0x3e, 0x48, 0x14, 0b1001),
    (0x05, 0x3e, NONE, 0x06, 0b11111),
    (0x05, 0x45, NONE, 0x72, 0b1),
    (0x05, 0x45, NONE, 0x0d, 0b1000),
    (0x05, 0x46, NONE, 0x04, 0b1),
    (0x05, 0x47, NONE, 0x0f, 0b1000),
    (0x05, 0x48, NONE, 0x10, 0b1100),
    (0x05, 0x49, NONE, 0x11, 0b1001),
    (0x05, 0x4a, NONE, 0x12, 0b1),
    (0x05, 0x4b, NONE, 0x13, 0b1001),
    (0x05, 0x4c, NONE, 0x14, 0b1101),
    (0x06, 0x45, NONE, 0x11, 0b1001),
    (0x06, 0x46, NONE, 0x12, 0b1),
    (0x06, 0x47, NONE, 0x13, 0b1001),
    (0x06, 0x48, NONE, 0x14, 0b1001),
    (0x07, 0x57, NONE, 0x08, 0b100000000),
    (0x09, 0x41, NONE, 0x0a, 0b1),
    (0x09, 0x57, NONE, 0x0a, 0b100100000),
    (0x0e, 0x46, NONE, 0x10, 0b100000000),
    (0x0f, 0x45, NONE, 0x0d, 0b1),
    (0x0f, 0x46, NONE, 0x0e, 0b1),
    (0x0f, 0x47, NONE, 0x10, 0b1),
    (0x0f, 0x57, NONE, 0x10, 0b10000),
    (0x12, 0x3e, NONE, 0x13, 0b100000000),
    (0x12, 0x4c, NONE, 0x14, 0b11000000),
    (0x12, 0x55, NONE, 0x13, 0b1000000),
    (0x12, 0x57, NONE, 0x14, 0b100100000),
    (0x13, 0x57, NONE, 0x14, 0b10000),
    (0x15, 0x3c, NONE, 0x58, 0b1),
    (0x16, 0x3c, NONE, 0x59, 0b101),
    (0x17, 0x3c, NONE, 0x5a, 0b101),
    (0x1c, 0x3c, NONE, 0x5b, 0b101),
    (0x21, 0x3c, NONE, 0x5c, 0b10011),
    (0x22, 0x3c, NONE, 0x5d, 0b10011),
    (0x23, 0x4d, ZWJ, 0x7a, 0b100000000),
    (0x24, 0x4d, ZWJ, 0x4e, 0b10),
    (0x28, 0x3c, NONE, 0x29, 0b1),
    (0x28, 0x4d, ZWJ, 0x7b, 0b100000000),
    (0x2b, 0x3c, NONE, 0x5e, 0b101),
    (0x2f, 0x3c, NONE, 0x5f, 0b11),
    (0x2c, 0x41, 0x41, 0x0b, 0b1000000),
    (0x30, 0x3c, NONE, 0x31, 0b1),
    (0x30, 0x4d, ZWJ, 0x7c, 0b100000000),
    (0x32, 0x4d, ZWJ, 0x7d, 0b100000000),
    (0x33, 0x3c, NONE, 0x34, 0b1),
    (0x33, 0x4d, ZWJ, 0x7e, 0b100000000),
    (0x35, 0x41, NONE, 0x2e, 0b1000000),
    (0x3e, 0x45, NONE, 0x49, 0b1001),
    (0x3e, 0x46, NONE, 0x4a, 0b1),
    (0x3e, 0x47, NONE, 0x4b, 0b1001),
    (0x3e, 0x48, NONE, 0x4c, 0b1001),
    (0x3f, 0x55, NONE, 0x40, 0b10000000),
    (0x41, 0x41, NONE, 0x42, 0b100),
    (0x46, 0x3e, NONE, 0x4a, 0b100100000),
    (0x46, 0x42, 0x55, 0x4b, 0b10000000),
    (0x46, 0x42, NONE, 0x4a, 0b10000000),
    (0x46, 0x46, NONE, 0x48, 0b100000000),
    (0x46, 0x55, NONE, 0x47, 0b11000000),
    (0x46, 0x56, NONE, 0x48, 0b11000000),
    (0x46, 0x57, NONE, 0x4c, 0b100100000),
    (0x47, 0x3e, NONE, 0x4b, 0b100110010),
    (0x47, 0x57, NONE, 0x4c, 0b10010),
    (0x4a, 0x55, NONE, 0x4b, 0b10000000),
    (0x72, 0x3f, NONE, 0x07, 0b100),
    (0x72, 0x40, NONE, 0x08, 0b100),
    (0x72, 0x47, NONE, 0x0f, 0b100),
    (0x73, 0x41, NONE, 0x09, 0b100),
    (0x73, 0x42, NONE, 0x0a, 0b100),
    (0x73, 0x4b, NONE, 0x13, 0b100),
];

/// Composes characters of the scripts of India.
pub(crate) fn indic(text: &mut Vec<char>) {
    const SCRIPT: u32 = 0x80;
    let mut at = 0;
    while at + 1 < text.len() {
        let code = u32::from(text[at]);
        if (0x900..0xD80).contains(&code) {
            let base = code / SCRIPT * SCRIPT;
            let script = 1 << (base - 0x900) / SCRIPT;
            let offset = |c: Option<&char>| match c {
                Some('\u{200D}') => ZWJ,
                Some(c) if u32::from(*c) / SCRIPT == base / SCRIPT => u32::from(*c) - base,
                _ => NONE,
            };
            let (second, third) = (offset(text.get(at + 1)), offset(text.get(at + 2)));
            let found = INDIC.iter().find(|(a, b, c, _, scripts)| {
                *a == code - base
                    && scripts & script != 0
                    && *b == second
                    && (*c == NONE || *c == third)
            });
            if let Some((_, _, third, composed, _)) = found {
                text[at] = char::from_u32(base + composed).unwrap_or(text[at]);
                text.drain(at + 1..at + if *third == NONE { 2 } else { 3 });
            }
        }
        at += 1;
    }
}

/// Folds what the Scandinavian languages spell differently, but keeps their letters.
pub(crate) fn scandinavian(text: &mut Vec<char>) {
    let mut out = Vec::with_capacity(text.len());
    let mut chars = text.iter().copied().peekable();
    while let Some(c) = chars.next() {
        let next = chars.peek().map(char::to_ascii_lowercase);
        let (folded, pair) = match (c, next) {
            ('ä', _) => ('æ', false),
            ('Ä', _) => ('Æ', false),
            ('ö', _) => ('ø', false),
            ('Ö', _) => ('Ø', false),
            ('a', Some('a' | 'o')) => ('å', true),
            ('A', Some('a' | 'o')) => ('Å', true),
            ('a', Some('e')) => ('æ', true),
            ('A', Some('e')) => ('Æ', true),
            ('o', Some('e' | 'o')) => ('ø', true),
            ('O', Some('e' | 'o')) => ('Ø', true),
            (c, _) => (c, false),
        };
        out.push(folded);
        if pair {
            chars.next();
        }
    }
    *text = out;
}

/// Folds the letters of the Scandinavian languages to `a` and `o`.
pub(crate) fn scandinavian_folding(text: &mut Vec<char>) {
    let mut out = Vec::with_capacity(text.len());
    let mut chars = text.iter().copied().peekable();
    while let Some(c) = chars.next() {
        let next = chars.peek().map(char::to_ascii_lowercase);
        let pair = matches!(
            (c, next),
            ('a' | 'A', Some('a' | 'e' | 'o')) | ('o' | 'O', Some('e' | 'o'))
        );
        if pair {
            chars.next();
        }
        out.push(match c {
            'å' | 'ä' | 'æ' => 'a',
            'Å' | 'Ä' | 'Æ' => 'A',
            'ø' | 'ö' => 'o',
            'Ø' | 'Ö' => 'O',
            c => c,
        });
    }
    *text = out;
}

/// Turns Serbian letters into Latin ones without marks.
pub(crate) fn serbian(text: &mut Vec<char>) {
    let latin = |c: &char| match c {
        'а' => "a",
        'б' => "b",
        'в' => "v",
        'г' => "g",
        'д' => "d",
        'ђ' | 'đ' => "dj",
        'е' => "e",
        'ж' | 'з' | 'ž' => "z",
        'и' => "i",
        'ј' => "j",
        'к' => "k",
        'л' => "l",
        'љ' => "lj",
        'м' => "m",
        'н' => "n",
        'њ' => "nj",
        'о' => "o",
        'п' => "p",
        'р' => "r",
        'с' | 'ш' | 'š' => "s",
        'т' => "t",
        'ћ' | 'ц' | 'ч' | 'č' | 'ć' => "c",
        'у' => "u",
        'ф' => "f",
        'х' => "h",
        'џ' => "dz",
        _ => "",
    };
    let mut out = Vec::with_capacity(text.len());
    for c in text.iter() {
        match latin(c) {
            "" => out.push(*c),
            latin => out.extend(latin.chars()),
        }
    }
    *text = out;
}
