// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Stemmers, which are ports of those of Lucene. Except for that for modern Greek and those of
//! Snowball, most are by Jacques Savoy or after him.

use crate::snowball::{self, SnowballEnv};

mod asian;
mod english;
mod european;
mod greek;
mod rslp;

pub(crate) use asian::{arabic, bengali, hindi, indonesian, persian, sorani};
pub(crate) use english::{kstem, light as english_minimal, plural as english_plural, porter};
pub(crate) use european::*;
pub(crate) use greek::greek;
pub(crate) use rslp::{galician, galician_minimal, portuguese_minimal, portuguese_rslp};

pub(crate) type Word = Vec<char>;

/// A stemmer that Snowball has generated.
pub(crate) fn snowball(stem: fn(&mut SnowballEnv) -> bool) -> impl Fn(&mut String) {
    move |text| {
        let mut env = SnowballEnv::create(text);
        stem(&mut env);
        let stem = env.get_current().into_owned();
        *text = stem;
    }
}

/// The Snowball stemmer with a name as in OpenSearch.
pub(crate) fn by_name(name: &str) -> Option<fn(&mut SnowballEnv) -> bool> {
    Some(match name {
        "Arabic" => snowball::arabic::stem,
        "Armenian" => snowball::armenian::stem,
        "Basque" => snowball::basque::stem,
        "Catalan" => snowball::catalan::stem,
        "Danish" => snowball::danish::stem,
        "Dutch" => snowball::dutch::stem,
        "English" => snowball::english::stem,
        "Estonian" => snowball::estonian::stem,
        "Finnish" => snowball::finnish::stem,
        "French" => snowball::french::stem,
        "German" | "German2" => snowball::german::stem,
        "Hungarian" => snowball::hungarian::stem,
        "Irish" => snowball::irish::stem,
        "Italian" => snowball::italian::stem,
        "Lithuanian" => snowball::lithuanian::stem,
        "Norwegian" => snowball::norwegian::stem,
        "Porter" => snowball::porter::stem,
        "Portuguese" => snowball::portuguese::stem,
        "Romanian" => snowball::romanian::stem,
        "Russian" => snowball::russian::stem,
        "Spanish" => snowball::spanish::stem,
        "Swedish" => snowball::swedish::stem,
        "Turkish" => snowball::turkish::stem,
        _ => return None,
    })
}

/// For a word with more characters than the first number and one of the endings, which spaces
/// separate, removes as many as the second number and adds what follows.
type Rule = (usize, &'static str, usize, &'static str);

fn ends(word: &[char], ending: &str) -> bool {
    let mut chars = word.iter().rev();
    ending.chars().rev().all(|c| chars.next() == Some(&c))
}

fn ends_any(word: &[char], endings: &str) -> bool {
    endings
        .split_ascii_whitespace()
        .any(|ending| ends(word, ending))
}

fn is_any(word: &[char], words: &str) -> bool {
    words
        .split_ascii_whitespace()
        .any(|other| other.chars().eq(word.iter().copied()))
}

fn swap(word: &mut Word, count: usize, with: &str) {
    word.truncate(word.len().saturating_sub(count));
    word.extend(with.chars());
}

/// Applies the first rule that fits, if there is one.
fn strip(word: &mut Word, rules: &[Rule]) -> bool {
    let rule = rules
        .iter()
        .find(|(longer, endings, _, _)| word.len() > *longer && ends_any(word, endings));
    if let Some((_, _, count, with)) = rule {
        swap(word, *count, with);
    }
    rule.is_some()
}

/// Applies the first rule that fits, and adds `back` if what remains is one of some words or has
/// one of some endings.
fn replace(word: &mut Word, rules: &[Rule], words: &str, endings: &str, back: &str) {
    if strip(word, rules) && (is_any(word, words) || ends_any(word, endings)) {
        word.extend(back.chars());
    }
}

fn fold(word: &mut Word, fold: impl Fn(char) -> char) {
    for c in word {
        *c = fold(*c);
    }
}

/// Removes the marks that the vowels of Romance languages have.
fn fold_vowel(c: char) -> char {
    match c {
        'à' | 'á' | 'â' | 'ä' => 'a',
        'è' | 'é' | 'ê' | 'ë' => 'e',
        'ì' | 'í' | 'î' | 'ï' => 'i',
        'ò' | 'ó' | 'ô' | 'ö' => 'o',
        'ù' | 'ú' | 'û' | 'ü' => 'u',
        c => c,
    }
}

/// The character that is this far from the end, counted from one.
fn back(word: &[char], from_end: usize) -> char {
    match word.len().checked_sub(from_end) {
        Some(at) if from_end > 0 => word[at],
        _ => '\0',
    }
}
