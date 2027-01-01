// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Lucene's tokenizers that are grammars: standard, uax_url_email and classic.
//!
//! The patterns follow the JFlex sources of Lucene, where the longest match wins, and the first
//! pattern of those with the longest. JFlex also uses older versions of Unicode, so characters
//! that are newer are no part of words.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::LazyLock;

use crate::regex::Longest;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Grammar {
    Standard,
    UrlEmail,
    Classic,
}

/// The type of a rule, and what of a match is not part of the token.
struct Rule {
    kind: &'static str,
    tail: Tail,
}

enum Tail {
    None,
    /// The last character.
    Last,
    /// As `Last`, but the match shows that this is no address. The other rules decide.
    Avoid,
    /// All after this many bytes.
    After(usize),
}

struct Rules {
    longest: Longest,
    rules: Vec<Rule>,
}

impl Rules {
    fn new(rules: Vec<(&'static str, Tail, String)>) -> Rules {
        let patterns: Vec<_> = rules
            .iter()
            .map(|(_, _, pattern)| pattern.clone())
            .collect();
        let rules = rules.into_iter();
        Rules {
            longest: Longest::trusted(&patterns),
            rules: rules.map(|(kind, tail, _)| Rule { kind, tail }).collect(),
        }
    }
}

pub(crate) const ALPHANUM: &str = "<ALPHANUM>";
pub(crate) const NUM: &str = "<NUM>";
pub(crate) const HAN: &str = "<IDEOGRAPHIC>";
pub(crate) const HIRAGANA: &str = "<HIRAGANA>";
pub(crate) const KATAKANA: &str = "<KATAKANA>";
pub(crate) const HANGUL: &str = "<HANGUL>";
pub(crate) const APOSTROPHE: &str = "<APOSTROPHE>";
pub(crate) const ACRONYM: &str = "<ACRONYM>";
pub(crate) const HOST: &str = "<HOST>";

/// A host with a dot at its end, which the token loses though its place has it.
pub(crate) const ACRONYM_DEP: &str = "<ACRONYM_DEP>";

impl Grammar {
    /// Calls `push` with the place and type of each token. None has more than `max` UTF-16 units.
    pub fn words(self, text: &str, max: usize, mut push: impl FnMut(Range<usize>, &'static str)) {
        static STANDARD: LazyLock<Rules> = LazyLock::new(|| Rules::new(standard()));
        static CLASSIC: LazyLock<Rules> = LazyLock::new(|| Rules::new(classic()));
        static ADDRESSES: LazyLock<Rules> = LazyLock::new(|| Rules::new(addresses(false)));
        static AVOIDING: LazyLock<Rules> = LazyLock::new(|| Rules::new(addresses(true)));
        let rules = match self {
            Grammar::Standard => &STANDARD,
            Grammar::Classic => &CLASSIC,
            Grammar::UrlEmail => &ADDRESSES,
        };
        let mut search = rules.longest.searcher();
        let mut avoiding = None;
        let mut avoid = false;
        let mut at = 0;
        while let Some(c) = text[at..].chars().next() {
            if c == ' ' {
                at += 1;
                continue;
            }
            // With room for a single unit, Lucene stops at a character that has two.
            if c.len_utf16() > max && self != Grammar::Classic {
                break;
            }
            let rest = &text[at..];
            // Lucene's tokenizers only see this much from the start of a token, but for the classic
            // one. That one gets a limit so that it does not look for an @ through all of a long
            // text at each of its tokens.
            let size = match self {
                Grammar::Classic => 4096,
                _ => max.saturating_mul(4),
            };
            let mut window = &rest[..rest.floor_char_boundary(size)];
            let mut find = |window: &str| {
                if avoid {
                    let search = avoiding.get_or_insert_with(|| AVOIDING.longest.searcher());
                    search(window).longest
                } else {
                    search(window).longest
                }
            };
            let mut found = find(window);
            if self == Grammar::Classic {
                if found.is_some_and(|(len, _)| len == window.len()) {
                    window = rest;
                    found = find(window);
                }
            } else if let Some((len, _)) = found
                && len > max
            {
                let mut units = 0;
                let end = window.char_indices().find(|(_, c)| {
                    units += c.len_utf16();
                    units > max
                });
                let end = end.map_or(window.len(), |(end, _)| end);
                if len > end {
                    window = &window[..end];
                    found = find(window);
                }
            }
            let Some((len, rule)) = found else {
                at += c.len_utf8();
                continue;
            };
            let rule = &(if avoid { &AVOIDING } else { rules }).rules[rule];
            let last = || {
                let last = window[..len].chars().next_back();
                len - last.map_or(0, char::len_utf8)
            };
            let len = match rule.tail {
                Tail::None => len,
                Tail::Last => last(),
                Tail::After(len) => len,
                Tail::Avoid => {
                    avoid = true;
                    continue;
                }
            };
            avoid = false;
            push(at..at + len, rule.kind);
            at += len;
        }
    }
}

/// Puts named parts in braces into a pattern, over and over until there are none.
fn expand(pattern: &str, parts: &BTreeMap<&str, String>) -> String {
    let mut expanded = String::new();
    let mut rest = pattern;
    while let Some(start) = rest.find("{:") {
        let end = start + rest[start..].find('}').expect("closed");
        expanded.push_str(&rest[..start]);
        let part = &parts[&rest[start + 2..end]];
        expanded.push_str("(?:");
        expanded.push_str(&expand(part, parts));
        expanded.push(')');
        rest = &rest[end + 1..];
    }
    expanded + rest
}

/// A pattern for characters that existed in Unicode 12.1.
fn known(class: &str) -> String {
    format!(r"[{class}&&\p{{age=12.1}}]")
}

fn standard() -> Vec<(&'static str, Tail, String)> {
    let word_break = |values: &[&str]| {
        let values = values.iter().map(|value| format!(r"\p{{wb={value}}}"));
        known(&format!(
            "[{}]--[{RECLASSIFIED}]",
            values.collect::<String>()
        ))
    };
    let extend = format!(
        "[{}{NOW_NUMERIC}]",
        word_break(&["Format", "Extend", "ZWJ"])
    );
    let extended = |class: String| format!("{class}{extend}*");
    let letters = r"[\p{wb=ALetter}\p{wb=Hebrew_Letter}]";
    let parts = BTreeMap::from([
        (
            "Hangul",
            extended(known(&format!(r"\p{{sc=Hangul}}&&{letters}"))),
        ),
        (
            "Letter",
            extended(word_break(&["ALetter", "Hebrew_Letter"])),
        ),
        ("Numeric", extended(word_break(&["Numeric"]))),
        ("Katakana", extended(word_break(&["Katakana"]))),
        (
            "MidLetter",
            extended(word_break(&["MidLetter", "MidNumLet", "Single_Quote"])),
        ),
        (
            "MidNumeric",
            extended(word_break(&["MidNum", "MidNumLet", "Single_Quote"])),
        ),
        ("ExtendNumLet", extended(word_break(&["ExtendNumLet"]))),
        ("Han", extended(known(r"\p{sc=Han}--\x{16FE2}"))),
        ("Hiragana", extended(known(r"\p{sc=Hiragana}"))),
        ("SingleQuote", extended("'".into())),
        ("DoubleQuote", extended("\"".into())),
        ("Hebrew", extended(word_break(&["Hebrew_Letter"]))),
        ("Region", extended(r"\p{wb=Regional_Indicator}".into())),
        ("Complex", extended(format!("[{COMPLEX_CONTEXT}]"))),
        // Without the two characters that choose between text and emoji.
        (
            "Ext",
            format!(r"[{extend}--[\uFE0E\uFE0F]]*"),
        ),
        ("Pictograph", EMOJI.into()),
        (
            "Emoji",
            r"\u200D*{:Pictograph}{:Ext}\uFE0F?|(?:\u200D*\p{Emoji_Modifier_Base}{:Ext})?\p{Emoji_Modifier}{:Ext}"
                .into(),
        ),
        (
            "Run",
            "{:Katakana}(?:{:ExtendNumLet}*{:Katakana})*\
             |(?:{:Hebrew}(?:{:SingleQuote}|{:DoubleQuote}{:Hebrew})\
             |{:Numeric}(?:(?:{:ExtendNumLet}*|{:MidNumeric}){:Numeric})*\
             |{:Letter}(?:(?:{:ExtendNumLet}*|{:MidLetter}){:Letter})*)+"
                .into(),
        ),
    ]);
    let rule = |kind, pattern| (kind, Tail::None, expand(pattern, &parts));
    vec![
        rule(
            "<EMOJI>",
            r"{:Emoji}(?:(?:\u200D{:Emoji})*|[\x{E0020}-\x{E007E}]+\x{E007F})|[0-9#*]{:Ext}\uFE0F?\u20E3{:Ext}|{:Region}{2}",
        ),
        rule(
            NUM,
            "{:ExtendNumLet}*{:Numeric}(?:(?:{:ExtendNumLet}*|{:MidNumeric}){:Numeric})*{:ExtendNumLet}*",
        ),
        rule(HANGUL, "{:Hangul}+"),
        rule(KATAKANA, "{:Katakana}+"),
        rule(
            ALPHANUM,
            "{:ExtendNumLet}*{:Run}(?:{:ExtendNumLet}+{:Run})*{:ExtendNumLet}*",
        ),
        rule("<SOUTHEAST_ASIAN>", "{:Complex}+"),
        rule(HAN, "{:Han}"),
        rule(HIRAGANA, "{:Hiragana}"),
    ]
}

/// Characters that were in no class for words in Unicode 12.1, or in that of
/// [`COMPLEX_CONTEXT`] or [`NOW_NUMERIC`].
const RECLASSIFIED: &str = r"\u02E5-\u02EB\u055A\u055F\u058A\uA708-\uA716\u0600-\u0605\u06DD\u070F\u08E2\u19DA\x{110BD}\x{110CD}";

/// Signs before numbers or abbreviations, which only extended words in Unicode 12.1.
const NOW_NUMERIC: &str = r"\u0600-\u0605\u06DD\u070F\u08E2\x{110BD}\x{110CD}";

/// What has the line breaking class SA, as Thai does. Nothing marks where its words end.
const COMPLEX_CONTEXT: &str = r"\u0E01-\u0E3A\u0E40-\u0E4E\u0E81-\u0E82\u0E84\u0E86-\u0E8A\u0E8C-\u0EA3\u0EA5\u0EA7-\u0EBD\u0EC0-\u0EC4\u0EC6\u0EC8-\u0ECD\u0EDC-\u0EDF\u1000-\u103F\u1050-\u108F\u109A-\u109F\u1780-\u17D3\u17D7\u17DC\u17DD\u1950-\u196D\u1970-\u1974\u1980-\u19AB\u19B0-\u19C9\u19DA\u19DE\u19DF\u1A20-\u1A5E\u1A60-\u1A7C\u1AA0-\u1AAD\uA9E0-\uA9EF\uA9FA-\uA9FE\uAA60-\uAAC2\uAADB-\uAADF\x{11700}-\x{1171A}\x{1171D}-\x{1172B}\x{1173A}\x{1173B}\x{1173F}";

/// Emoji, but for characters that are only sometimes one.
const EMOJI: &str = r"[\p{Extended_Pictographic}\x{1FB00}-\x{1FBFF}[\p{Emoji}--[\p{wb=Regional_Indicator}0-9\#*©®™\u3030\u303D\p{Emoji_Modifier}]]]";

fn classic() -> Vec<(&'static str, Tail, String)> {
    let cj = r"\u3100-\u312f\u3040-\u309F\u30A0-\u30FF\u31F0-\u31FF\u3300-\u337f\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\uff65-\uff9f";
    // As these characters were classified in Unicode 3.0.
    let new = r"\u02B9\u02BA\u02C6-\u02CF\u02EC\u0374\u0B83\u17D7\u17DC\u2132\u2183";
    let letter = format!(r"[[\p{{L}}--[{cj}{new}]&&\p{{age=3.0}}]\u1885\u1886]");
    let digit = r"[[\p{Nd}&&\p{age=3.0}]\u1369-\u1371]";
    let letter_or_digit = format!("[{letter}{digit}]");
    let parts = BTreeMap::from([
        ("Letter", letter),
        ("P", "[-_/.,]".into()),
        ("AlNum", format!(r"[{letter_or_digit}\u0E00-\u0E59]+")),
        (
            "Digits",
            format!("{letter_or_digit}*{digit}{letter_or_digit}*"),
        ),
        ("Alpha", "{:Letter}+".into()),
    ]);
    let rule = |kind, pattern| (kind, Tail::None, expand(pattern, &parts));
    vec![
        rule(ALPHANUM, "{:AlNum}"),
        rule(APOSTROPHE, "{:Alpha}(?:'{:Alpha})+"),
        rule(ACRONYM, r"{:Letter}\.(?:{:Letter}\.)+"),
        rule("<COMPANY>", "{:Alpha}[&@]{:Alpha}"),
        rule(
            "<EMAIL>",
            "{:AlNum}(?:[._-]{:AlNum})*@{:AlNum}(?:[.-]{:AlNum})+",
        ),
        rule(HOST, r"{:AlNum}(?:\.{:AlNum})+"),
        rule(
            NUM,
            "{:AlNum}{:P}{:Digits}|{:Digits}{:P}{:AlNum}\
             |{:AlNum}(?:{:P}{:Digits}{:P}{:AlNum})+\
             |{:Digits}(?:{:P}{:AlNum}{:P}{:Digits})+\
             |{:AlNum}{:P}{:Digits}(?:{:P}{:AlNum}{:P}{:Digits})+\
             |{:Digits}{:P}{:AlNum}(?:{:P}{:Digits}{:P}{:AlNum})+",
        ),
        ("<CJ>", Tail::None, format!("[{cj}]")),
        rule(ACRONYM_DEP, r"{:AlNum}\.(?:{:AlNum}\.)+"),
    ]
}

/// The rules of uax_url_email. Those for avoiding are for after a [`Tail::Avoid`].
fn addresses(avoiding: bool) -> Vec<(&'static str, Tail, String)> {
    #[derive(serde::Deserialize)]
    struct Domains {
        /// Names that are the start of longer ones, by how many characters those have more.
        prefix_by_one: Vec<String>,
        prefix_by_two: Vec<String>,
        others: Vec<String>,
    }
    let domains: Domains = serde_json::from_str(include_str!("data/domains.json")).expect("valid");
    let [plain, one, two] = [domains.others, domains.prefix_by_one, domains.prefix_by_two]
        .map(|names| format!(r"(?i-u:\.(?:{})\.?)", names.join("|")));
    let word = known(r"\p{Alphabetic}\p{Nd}\p{M}\p{Pc}\-");
    let host = |domain: &str| format!(r"\[{{:IPv6}}\]|{{:IPv4}}|{{:Labels}}(?:{domain})");
    let parts = BTreeMap::from([
        ("Label", "[A-Za-z0-9](?:[-A-Za-z0-9]*[A-Za-z0-9])?".into()),
        ("Labels", r"{:Label}(?:\.{:Label})*".into()),
        ("Domain", format!("{{:Labels}}(?:{plain}|{one}|{two})")),
        (
            "Octet",
            "0{0,2}[0-9]|0?[1-9][0-9]|1[0-9][0-9]|2(?:[0-4][0-9]|5[0-5])".into(),
        ),
        ("IPv4", r"{:Octet}(?:\.{:Octet}){3}".into()),
        ("Hex", "[0-9A-Fa-f]{1,4}".into()),
        ("Low", "{:IPv4}|{:Hex}:{:Hex}".into()),
        (
            "IPv6",
            "(?:{:Hex}:){6}{:Low}\
             |::(?:{:Hex}:){5}{:Low}\
             |{:Hex}?::(?:{:Hex}:){4}{:Low}\
             |(?:(?:{:Hex}:){0,1}{:Hex})?::(?:{:Hex}:){3}{:Low}\
             |(?:(?:{:Hex}:){0,2}{:Hex})?::(?:{:Hex}:){2}{:Low}\
             |(?:(?:{:Hex}:){0,3}{:Hex})?::{:Hex}:{:Low}\
             |(?:(?:{:Hex}:){0,4}{:Hex})?::{:Low}\
             |(?:(?:{:Hex}:){0,5}{:Hex})?::{:Hex}\
             |(?:(?:{:Hex}:){0,6}{:Hex})?::"
                .into(),
        ),
        ("Escaped", "%[0-9A-Fa-f]{2}".into()),
        ("Login", r"{:LoginPart}(?::{:LoginPart})?@".into()),
        (
            "LoginPart",
            r"(?:[-._~A-Za-z0-9!$&'()*+,;=]|{:Escaped})*".into(),
        ),
        (
            "Any",
            r"(?:[-._~A-Za-z0-9!$&'()*+,;=:@/?]|{:Escaped})*".into(),
        ),
        ("Query", r"\?{:Any}".into()),
        ("Fragment", r"\#{:Any}".into()),
        ("Port", ":[0-9]{1,5}".into()),
        ("HostStrict", host(&format!("{plain}|{one}|{two}"))),
        ("HostPlain", host(&plain)),
        ("HostOne", host(&one)),
        ("HostTwo", host(&two)),
        ("HostLoose", r"\[{:IPv6}\]|{:IPv4}|{:Labels}".into()),
        (
            "Path",
            r"(?:/(?:[-._~A-Za-z0-9;:@&=]|{:Escaped})*)+".into(),
        ),
        (
            "Url",
            r"[hH][tT][tT][pP][sS]?://{:Login}?{:HostLoose}{:Port}?{:Path}?{:Query}?{:Fragment}?|{:HostStrict}(?:{:Port}{:Path}?{:Query}?{:Fragment}?|{:Port}?{:Path}{:Query}?{:Fragment}?|{:Port}?{:Path}?{:Query}{:Fragment}?|{:Port}?{:Path}?{:Query}?{:Fragment})|[fF][tT][pP]://{:Login}?{:HostLoose}{:Port}?{:FilePath}(?:;[tT][yY][pP][eE]=[aAiIdD])?{:Fragment}?|[fF][iI][lL][eE]://{:HostLoose}?{:FilePath}{:Fragment}?".into(),
        ),
        (
            "FilePath",
            r"(?:/(?:[-._~A-Za-z0-9?:@&=]|{:Escaped})*)+".into(),
        ),
        (
            "LocalPart",
            r#"[A-Za-z0-9!\#$%&'*+,\-./=?^_`{|}~]+|"(?:[\x01-\x08\x0B\x0C\x0E-\x21\x23-\x5B\x5D-\x7E]|\\[\x00-\x7F])*""#.into(),
        ),
        (
            "Email",
            r"{:LocalPart}(?:\.{:LocalPart})*@(?:{:Domain}|\[(?:[\x01-\x08\x0B\x0C\x0E-\x5A\x5E-\x7F]|\\[\x00-\x7F])*\])".into(),
        ),
        ("NoWord", format!("[^{word}]")),
        ("Word", word),
    ]);
    let rule = |kind, tail, pattern| (kind, tail, expand(pattern, &parts));
    let mut rules = vec![
        rule("<URL>", Tail::None, "{:Url}"),
        rule("<URL>", Tail::Last, "{:HostStrict}{:NoWord}"),
    ];
    if !avoiding {
        rules.extend([
            rule("", Tail::Avoid, "{:HostPlain}{:Word}"),
            rule("<URL>", Tail::None, "{:HostPlain}"),
            rule("", Tail::Avoid, "{:HostOne}{:Word}"),
            rule("<URL>", Tail::None, "{:HostOne}"),
            rule("", Tail::Avoid, "{:HostTwo}{:Word}"),
            rule("<URL>", Tail::None, "{:HostTwo}"),
        ]);
    }
    rules.extend([
        rule(
            ALPHANUM,
            Tail::After("mailto".len()),
            "[mM][aA][iI][lL][tT][oO]:{:Email}",
        ),
        rule("<EMAIL>", Tail::None, "{:Email}"),
    ]);
    rules.extend(standard());
    rules
}
