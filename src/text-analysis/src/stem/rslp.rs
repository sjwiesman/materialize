// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use crate::stem::{Word, ends, fold, swap};

/// A step of a stemmer for Portuguese or Galician.
#[derive(serde::Deserialize)]
struct Step {
    /// The least length of a word.
    min: usize,
    /// Whether exceptions are whole words and not endings.
    whole: bool,
    /// If there are any, the word has to have one of these endings.
    suffixes: Vec<String>,
    rules: Vec<(String, usize, String, Vec<String>)>,
}

type Steps = BTreeMap<String, Step>;

fn parse(file: &str) -> Steps {
    let mut file: BTreeMap<String, serde_json::Value> = serde_json::from_str(file).expect("valid");
    file.remove("license");
    let steps = file.into_iter();
    steps
        .map(|(name, step)| (name, serde_json::from_value(step).expect("valid")))
        .collect()
}

static PORTUGUESE: LazyLock<Steps> =
    LazyLock::new(|| parse(include_str!("../data/portuguese.json")));
static GALICIAN: LazyLock<Steps> = LazyLock::new(|| parse(include_str!("../data/galician.json")));

impl Step {
    /// Returns whether the length of the word changed.
    fn apply(&self, word: &mut Word) -> bool {
        let len = word.len();
        if len < self.min
            || !self.suffixes.is_empty() && !self.suffixes.iter().any(|suffix| ends(word, suffix))
        {
            return false;
        }
        for (suffix, min, replacement, exceptions) in &self.rules {
            let count = suffix.chars().count();
            let excepted =
                |other: &String| ends(word, other) && (!self.whole || other.chars().count() == len);
            if len >= count + min && ends(word, suffix) && !exceptions.iter().any(excepted) {
                swap(word, count, replacement);
                break;
            }
        }
        word.len() != len
    }
}

pub(crate) fn portuguese_minimal(word: &mut Word) {
    PORTUGUESE["Plural"].apply(word);
}

pub(crate) fn galician_minimal(word: &mut Word) {
    GALICIAN["Plural"].apply(word);
}

pub(crate) fn portuguese_rslp(word: &mut Word) {
    for step in ["Plural", "Adverb", "Feminine", "Augmentative"] {
        PORTUGUESE[step].apply(word);
    }
    let _changed = ["Noun", "Verb", "Vowel"]
        .iter()
        .any(|step| PORTUGUESE[*step].apply(word));
    fold(word, |c| match c {
        'à'..='å' => 'a',
        'ç' => 'c',
        'è'..='ë' => 'e',
        'ì'..='ï' => 'i',
        'ñ' => 'n',
        'ò'..='ö' => 'o',
        'ù'..='ü' => 'u',
        'ý' | 'ÿ' => 'y',
        c => c,
    });
}

pub(crate) fn galician(word: &mut Word) {
    for step in ["Plural", "Unification", "Adverb"] {
        GALICIAN[step].apply(word);
    }
    while GALICIAN["Augmentative"].apply(word) {}
    if !GALICIAN["Noun"].apply(word) {
        GALICIAN["Verb"].apply(word);
    }
    GALICIAN["Vowel"].apply(word);
    fold(word, |c| match c {
        'á' => 'a',
        'é' | 'ê' => 'e',
        'í' => 'i',
        'ó' => 'o',
        'ú' => 'u',
        c => c,
    });
}
