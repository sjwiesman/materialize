// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::stem::{Rule, Word, ends, strip, swap};

/// Removes a prefix and then endings, one after the other.
pub(crate) fn arabic(word: &mut Word) {
    let prefixes = "ال وال بال كال فال لل و";
    for prefix in prefixes.split_ascii_whitespace() {
        let len = prefix.chars().count();
        if word.len() >= len + if len == 1 { 3 } else { 2 }
            && prefix.chars().eq(word[..len].iter().copied())
        {
            word.drain(..len);
            break;
        }
    }
    remove_each(word, "ها ان ات ون ين يه ية ه ة ي");
}

/// The endings have the Arabic letter yeh, which `normalize::persian` turns the Persian one into.
pub(crate) fn persian(word: &mut Word) {
    remove_each(word, "ات ان ترين تر يي ي ها \u{200C}");
}

fn remove_each(word: &mut Word, endings: &str) {
    for ending in endings.split_ascii_whitespace() {
        let len = ending.chars().count();
        if word.len() >= len + 2 && ends(word, ending) {
            word.truncate(word.len() - len);
        }
    }
}

pub(crate) fn hindi(word: &mut Word) {
    strip(word, HINDI);
}

pub(crate) fn bengali(word: &mut Word) {
    strip(word, BENGALI);
}

#[rustfmt::skip]
const HINDI: &[Rule] = &[
    (6, "ाएंगी ाएंगे ाऊंगी ाऊंगा ाइयाँ ाइयों ाइयां", 5, ""),
    (5, "ाएगी ाएगा ाओगी ाओगे एंगी ेंगी एंगे ेंगे ूंगी ूंगा ातीं नाओं नाएं ताओं ताएं ियाँ \
     ियों ियां", 4, ""),
    (4, "ाकर ाइए ाईं ाया ेगी ेगा ोगी ोगे ाने ाना ाते ाती ाता तीं ाओं ाएं ुओं ुएं ुआं", 3, ""),
    (3, "कर ाओ िए ाई ाए ने नी ना ते ीं ती ता ाँ ां ों ें", 2, ""),
    (2, "ो े ू ु ी ि ा", 1, ""),
];

#[rustfmt::skip]
const BENGALI: &[Rule] = &[
    (9, "িয়াছিলাম িতেছিলাম িতেছিলেন ইতেছিলেন িয়াছিলেন ইয়াছিলেন", 8, ""),
    (8, "িতেছিলি িতেছিলে িয়াছিলা িয়াছিলে িতেছিলা িয়াছিলি য়েদেরকে", 7, ""),
    (7, "িতেছিস িতেছেন িয়াছিস িয়াছেন েছিলাম েছিলেন েদেরকে", 6, ""),
    (6, "িতেছি িতেছা িতেছে ছিলাম ছিলেন িয়াছি িয়াছা িয়াছে েছিলে েছিলা য়েদের দেরকে", 5, ""),
    (5, "িলাম িলেন িতাম িতেন িবেন ছিলি ছিলে ছিলা তেছে িতেছ খানা খানি গুলো গুলি য়েরা েদের", 4, ""),
    (4, "লাম িলি ইলি িলে ইলে লেন িলা ইলা তাম িতি ইতি িতে ইতে তেন িতা িবা ইবা িবি ইবি বেন \
     িবে ইবে ছেন য়োন য়ের েরা দের", 3, ""),
    (3, "িস েন লি লে লা তি তে তা বি বে বা ছি ছা ছে ুন ুক টা টি নি ের তে রা কে", 2, ""),
    (2, "ি ী া ো ে ব ত", 1, ""),
];

pub(crate) fn sorani(word: &mut Word) {
    strip(
        word,
        &[(5, "دا", 2, ""), (4, "نا", 1, ""), (6, "ەوە", 3, "")],
    );
    strip(word, &[(6, "مان یان تان", 3, "")]);
    strip(
        word,
        &[
            (6, "ێکی", 3, ""),
            (7, "یەکی", 4, ""),
            (5, "ێک", 2, ""),
            (6, "یەک", 3, ""),
            (6, "ەکە", 3, ""),
            (5, "کە", 2, ""),
            (7, "ەکان", 4, ""),
            (6, "کان", 3, ""),
            (7, "یانی", 4, ""),
            (6, "انی", 3, ""),
            (6, "یان", 3, ""),
            (5, "ان", 2, ""),
            (7, "یانە", 4, ""),
            (6, "انە", 3, ""),
            (5, "ایە ەیە", 2, ""),
            (4, "ە ی", 1, ""),
        ],
    );
}

fn is_vowel(c: Option<&char>) -> bool {
    matches!(c, Some('a' | 'e' | 'i' | 'o' | 'u'))
}

/// The prefix that a word had, which tells what endings are possible.
enum Prefix {
    None,
    Ke,
    Peng,
    Di,
    Meng,
    Ter,
}

pub(crate) fn indonesian(word: &mut Word) {
    let mut syllables = word.iter().filter(|c| is_vowel(Some(c))).count();
    let particles: [&[Rule]; 2] = [
        &[(0, "kah lah pun", 3, "")],
        &[(0, "ku mu", 2, ""), (0, "nya", 3, "")],
    ];
    for rules in particles {
        if syllables > 2 && strip(word, rules) {
            syllables -= 1;
        }
    }
    if syllables <= 2 {
        return;
    }
    let len = word.len();
    let first = first_prefix(word);
    if word.len() != len {
        if syllables > 3 && indonesian_suffix(word, &first, false, false) && syllables > 4 {
            second_prefix(word);
        }
    } else {
        let second = second_prefix(word);
        if second.is_none() || syllables > 3 {
            let (ber, pe) = second.unwrap_or_default();
            indonesian_suffix(word, &first, ber, pe);
        }
    }
}

fn first_prefix(word: &mut Word) -> Prefix {
    let starts = |prefix: &str| {
        let len = prefix.len();
        word.len() >= len && prefix.chars().eq(word[..len].iter().copied())
    };
    let vowel = |at| is_vowel(word.get(at));
    let (count, with, prefix) = if starts("meng") {
        (4, None, Prefix::Meng)
    } else if starts("meny") && vowel(4) {
        (4, Some('s'), Prefix::Meng)
    } else if starts("men") || starts("mem") {
        (3, None, Prefix::Meng)
    } else if starts("me") {
        (2, None, Prefix::Meng)
    } else if starts("peng") {
        (4, None, Prefix::Peng)
    } else if starts("peny") {
        (4, vowel(4).then_some('s'), Prefix::Peng)
    } else if starts("pen") {
        (3, vowel(3).then_some('t'), Prefix::Peng)
    } else if starts("pem") {
        (3, None, Prefix::Peng)
    } else if starts("di") {
        (2, None, Prefix::Di)
    } else if starts("ter") {
        (3, None, Prefix::Ter)
    } else if starts("ke") {
        (2, None, Prefix::Ke)
    } else {
        return Prefix::None;
    };
    word.splice(..count, with);
    prefix
}

/// Returns whether the prefix was "ber" and whether it was "pe", if there was one.
fn second_prefix(word: &mut Word) -> Option<(bool, bool)> {
    let text: String = word.iter().collect();
    let (count, kind) = if text.starts_with("ber") || text == "belajar" {
        (3, (true, false))
    } else if text.starts_with("be")
        && word.len() > 4
        && !is_vowel(word.get(2))
        && word[3..5] == ['e', 'r']
    {
        (2, (true, false))
    } else if text.starts_with("per") || text == "pelajar" {
        (3, (false, false))
    } else if text.starts_with("pe") {
        (2, (false, true))
    } else {
        return None;
    };
    word.drain(..count);
    Some(kind)
}

fn indonesian_suffix(word: &mut Word, first: &Prefix, ber: bool, pe: bool) -> bool {
    let count = if ends(word, "kan") && !matches!(first, Prefix::Ke | Prefix::Peng) && !pe {
        3
    } else if ends(word, "an") && !matches!(first, Prefix::Di | Prefix::Meng | Prefix::Ter) {
        2
    } else if ends(word, "i")
        && !ends(word, "si")
        && !ber
        && !matches!(first, Prefix::Ke | Prefix::Peng)
    {
        1
    } else {
        return false;
    };
    swap(word, count, "");
    true
}
