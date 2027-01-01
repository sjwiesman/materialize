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

use crate::stem::{Word, back, ends, ends_any, swap};

fn is_consonant(word: &[char], at: usize) -> bool {
    match word[at] {
        'a' | 'e' | 'i' | 'o' | 'u' => false,
        'y' => at == 0 || !is_consonant(word, at - 1),
        _ => true,
    }
}

fn has_vowel(word: &[char]) -> bool {
    (0..word.len()).any(|at| !is_consonant(word, at))
}

fn ends_in_double_consonant(word: &[char]) -> bool {
    word.len() > 1 && back(word, 1) == back(word, 2) && is_consonant(word, word.len() - 1)
}

/// How many sequences of vowels are followed by consonants.
fn measure(word: &[char]) -> usize {
    let mut count = 0;
    let mut vowel = false;
    for at in 0..word.len() {
        let consonant = is_consonant(word, at);
        count += usize::from(vowel && consonant);
        vowel = !consonant;
    }
    count
}

/// Whether a word ends in a consonant, a vowel and a consonant, as those do that lost an e.
fn is_short(word: &[char]) -> bool {
    let len = word.len();
    len >= 3
        && is_consonant(word, len - 1)
        && !is_consonant(word, len - 2)
        && is_consonant(word, len - 3)
        && !matches!(word[len - 1], 'w' | 'x' | 'y')
}

/// Porter's first stemmer, in the version that he published as a program.
pub(crate) fn porter(word: &mut Word) {
    if word.len() < 3 {
        return;
    }
    if ends(word, "sses") || ends(word, "ies") {
        swap(word, 2, "");
    } else if ends(word, "s") && !ends(word, "ss") {
        word.pop();
    }
    if ends(word, "eed") {
        if measure(&word[..word.len() - 3]) > 0 {
            word.pop();
        }
    } else {
        let count = if ends(word, "ed") {
            2
        } else if ends(word, "ing") {
            3
        } else {
            0
        };
        if count > 0 && has_vowel(&word[..word.len() - count]) {
            swap(word, count, "");
            if ends_any(word, "at bl iz") {
                word.push('e');
            } else if ends_in_double_consonant(word) {
                if !matches!(back(word, 1), 'l' | 's' | 'z') {
                    word.pop();
                }
            } else if measure(word) == 1 && is_short(word) {
                word.push('e');
            }
        }
    }
    if ends(word, "y") && has_vowel(&word[..word.len() - 1]) {
        swap(word, 1, "i");
    }
    porter_suffix(
        word,
        &[
            ("ational", "ate"),
            ("tional", "tion"),
            ("enci", "ence"),
            ("anci", "ance"),
            ("izer", "ize"),
            ("bli", "ble"),
            ("alli", "al"),
            ("entli", "ent"),
            ("eli", "e"),
            ("ousli", "ous"),
            ("ization", "ize"),
            ("ation", "ate"),
            ("ator", "ate"),
            ("alism", "al"),
            ("iveness", "ive"),
            ("fulness", "ful"),
            ("ousness", "ous"),
            ("aliti", "al"),
            ("iviti", "ive"),
            ("biliti", "ble"),
            ("logi", "log"),
        ],
    );
    porter_suffix(
        word,
        &[
            ("icate", "ic"),
            ("ative", ""),
            ("alize", "al"),
            ("iciti", "ic"),
            ("ical", "ic"),
            ("ful", ""),
            ("ness", ""),
        ],
    );
    let endings = "al ance ence er ic able ible ant ement ment ent ion ou ism ate iti ous ive ize";
    let mut endings = endings.split_ascii_whitespace();
    let found = endings.find(|ending| {
        ends(word, ending) && (*ending != "ion" || matches!(back(word, 4), 's' | 't'))
    });
    if let Some(ending) = found
        && measure(&word[..word.len() - ending.len()]) > 1
    {
        swap(word, ending.len(), "");
    }
    if ends(word, "e") {
        let stem = &word[..word.len() - 1];
        // The e itself does not change the measure.
        let count = measure(stem);
        if count > 1 || count == 1 && !is_short(stem) {
            word.pop();
        }
    }
    if ends(word, "ll") && measure(word) > 1 {
        word.pop();
    }
}

/// Replaces the first ending that the word has if there is enough before it.
fn porter_suffix(word: &mut Word, endings: &[(&str, &str)]) {
    if let Some((ending, with)) = endings.iter().find(|(ending, _)| ends(word, ending))
        && measure(&word[..word.len() - ending.len()]) > 0
    {
        swap(word, ending.len(), with);
    }
}

/// Only removes the plural.
pub(crate) fn light(word: &mut Word) {
    if word.len() < 3 || back(word, 1) != 's' {
        return;
    }
    match (back(word, 3), back(word, 2)) {
        (_, 'u' | 's') => {}
        ('i', 'e') if word.len() > 3 && !matches!(back(word, 4), 'a' | 'e') => swap(word, 3, "y"),
        ('i' | 'a' | 'o' | 'e', 'e') => {}
        _ => swap(word, 1, ""),
    }
}

/// As `light`, but it also knows after which letters the plural has an e.
pub(crate) fn plural(word: &mut Word) {
    // Only an s is the plural in words with one of these endings.
    const KEEP_E: &str = "shoes canoes oboes cliches avalanches mustaches moustaches quiches \
                          headaches heartaches porsches tranches caches";
    let len = word.len();
    if len < 3 || back(word, 1) != 's' {
        return;
    }
    match (back(word, 4), back(word, 3), back(word, 2)) {
        (_, _, 'u' | 's') => {}
        (_, 'i', 'e') if len > 4 => swap(word, 3, "y"),
        (_, 'x', 'e') if len > 4 => swap(word, 2, ""),
        ('s', 'h' | 's', 'e') if len > 4 => swap(word, 2, ""),
        (_, 'o', 'e') | ('c', 'h', 'e') if len > 4 || len > 3 && back(word, 3) == 'o' => {
            let text: String = word.iter().collect();
            let mut exceptions = KEEP_E.split_ascii_whitespace();
            // As in OpenSearch, an ending of an exception is one as well.
            let keep = exceptions.any(|other| text.ends_with(other) || other.ends_with(&text));
            swap(word, if keep { 1 } else { 2 }, "");
        }
        _ => swap(word, 1, ""),
    }
}

#[derive(Clone, Default)]
struct Entry {
    /// The stem, if that is not the word.
    root: Option<String>,
    /// Whether the word is not the stem of a verb that has more letters.
    exception: bool,
}

/// The words that the stemmer of Krovetz knows.
static DICTIONARY: LazyLock<BTreeMap<String, Entry>> = LazyLock::new(|| {
    #[derive(serde::Deserialize)]
    struct File {
        exceptions: Vec<String>,
        conflations: BTreeMap<String, String>,
        nationalities: BTreeMap<String, String>,
        words: Vec<String>,
    }
    let file: File = serde_json::from_str(include_str!("../data/kstem.json")).expect("valid");
    let mut words = BTreeMap::new();
    for word in file.words {
        words.insert(word, Entry::default());
    }
    for (word, root) in file.conflations.into_iter().chain(file.nationalities) {
        let root = Some(root);
        words.insert(
            word,
            Entry {
                root,
                exception: false,
            },
        );
    }
    for word in file.exceptions {
        words.insert(
            word,
            Entry {
                root: None,
                exception: true,
            },
        );
    }
    words
});

/// The stemmer of Krovetz, which only removes endings if a known word remains, or if they are
/// common.
pub(crate) fn kstem(word: &mut Word) {
    if !(3..50).contains(&word.len()) {
        return;
    }
    let text: String = word.iter().collect();
    let mut state = Krovetz {
        word: text,
        found: None,
    };
    if let Some(entry) = DICTIONARY.get(&state.word) {
        if let Some(root) = &entry.root {
            *word = root.chars().collect();
        }
        return;
    }
    if !state.word.bytes().all(|c| c.is_ascii_lowercase()) {
        return;
    }
    let steps = [
        Krovetz::plural,
        Krovetz::past,
        Krovetz::aspect,
        Krovetz::ity,
        Krovetz::ness,
        Krovetz::ion,
        Krovetz::er,
        Krovetz::ly,
        Krovetz::al,
        Krovetz::ive,
        Krovetz::ize,
        Krovetz::ment,
        Krovetz::ble,
        Krovetz::ism,
        Krovetz::ic,
        Krovetz::ncy,
        Krovetz::nce,
    ];
    for step in steps {
        step(&mut state);
        if state.found.is_some() {
            break;
        }
    }
    let root = state.found.and_then(|entry| entry.root);
    *word = root.unwrap_or(state.word).chars().collect();
}

struct Krovetz {
    word: String,
    /// What the dictionary has for the word, once that is known to be the result.
    found: Option<Entry>,
}

/// Whether a word without its last letter is a stem too, since that is there twice.
fn is_doubled(word: &str) -> bool {
    ends_in_double_consonant(&word.chars().collect::<Vec<_>>())
}

fn last_vowels(word: &str, vowels: &str) -> bool {
    word.ends_with(|c| vowels.contains(c))
}

/// All but the last letters, which are ASCII.
fn but(word: &str, count: usize) -> &str {
    &word[..word.len().saturating_sub(count)]
}

impl Krovetz {
    /// What is before an ending, if that is not all of the word.
    fn before(&self, ending: &str) -> Option<String> {
        let stem = self.word.strip_suffix(ending)?;
        (!stem.is_empty()).then(|| stem.to_string())
    }

    /// Changes the word and returns whether that is one the dictionary has.
    fn set(&mut self, stem: &str, ending: &str) -> bool {
        self.word = format!("{stem}{ending}");
        self.found = DICTIONARY.get(&self.word).cloned();
        self.found.is_some()
    }

    /// Changes the word to the first of some that the dictionary has, or else to a default.
    fn first(&mut self, words: &[(&str, &str)], default: (&str, &str)) {
        if !words.iter().any(|(stem, ending)| self.set(stem, ending)) {
            self.word = format!("{}{}", default.0, default.1);
        }
    }

    fn plural(&mut self) {
        if let Some(stem) = self.before("ies") {
            if !self.set(&stem, "ie") {
                self.set(&stem, "y");
            }
        } else if let Some(stem) = self.before("es") {
            if stem.len() > 1 && !stem.ends_with("ss") {
                self.first(&[(&stem, "e"), (&stem, "")], (&stem, "e"));
            } else if !self.set(&stem, "") {
                self.set(&stem, "e");
            }
        } else if self.word.len() > 3
            && self.word.ends_with('s')
            && !self.word.ends_with("ss")
            && !self.word.ends_with("ous")
        {
            let stem = but(&self.word, 1).to_string();
            self.set(&stem, "");
        }
    }

    fn past(&mut self) {
        if self.word.len() <= 4 {
            return;
        }
        if let Some(stem) = self.before("ied") {
            if !self.set(&stem, "ie") {
                self.set(&stem, "y");
            }
        } else if let Some(stem) = self.before("ed") {
            let default = if stem.starts_with("un") { "ed" } else { "e" };
            self.verb(&stem, default);
        }
    }

    fn aspect(&mut self) {
        if self.word.len() <= 5 {
            return;
        }
        if let Some(stem) = self.before("ing") {
            let chars: Vec<char> = stem.chars().collect();
            let len = chars.len();
            let consonants =
                len > 1 && is_consonant(&chars, len - 1) && is_consonant(&chars, len - 2);
            self.verb(&stem, if consonants { "" } else { "e" });
        }
    }

    /// Finds what form of a verb is the stem. Without a vowel it is an acronym.
    fn verb(&mut self, stem: &str, default: &str) {
        if !has_vowel(&stem.chars().collect::<Vec<_>>()) {
            return;
        }
        if self.set(stem, "e") && self.found.as_ref().is_some_and(|entry| !entry.exception) {
            return;
        }
        if self.set(stem, "") {
            return;
        }
        if is_doubled(stem) {
            if !self.set(but(stem, 1), "") {
                self.set(stem, "");
            }
            return;
        }
        self.word = format!("{stem}{default}");
    }

    fn ity(&mut self) {
        let Some(stem) = self.before("ity") else {
            return;
        };
        if self.set(&stem, "") || self.set(&stem, "e") {
            return;
        }
        if stem.ends_with("il") {
            self.set(but(&stem, 2), "le");
        } else if stem.ends_with("iv") {
            self.set(&stem, "e");
        } else if stem.ends_with("al") {
            self.set(&stem, "");
        } else {
            self.first(&[(&stem, "ity")], (&stem, ""));
        }
    }

    fn ness(&mut self) {
        if let Some(stem) = self.before("ness") {
            match stem.strip_suffix('i') {
                Some(stem) => self.set(stem, "y"),
                None => self.set(&stem, ""),
            };
        }
    }

    fn ion(&mut self) {
        let Some(ion) = self.before("ion") else {
            return;
        };
        let word = self.word.clone();
        if let Some(stem) = self.before("ization") {
            self.set(&stem, "ize");
            return;
        }
        if let Some(stem) = self.before("ition") {
            if self.set(&stem, "e") {
                return;
            }
        } else if let Some(stem) = self.before("ation")
            && (self.set(&stem, "ate") || self.set(&stem, "e") || self.set(&stem, ""))
        {
            return;
        }
        if let Some(stem) = word.strip_suffix("ication")
            && !stem.is_empty()
            && self.set(stem, "y")
        {
            return;
        }
        self.first(&[(&ion, "e"), (&ion, "")], (&ion, "ion"));
    }

    fn er(&mut self) {
        if let Some(stem) = self.before("izer") {
            self.set(&stem, "ize");
            return;
        }
        let Some(stem) = self.before("er").or_else(|| self.before("or")) else {
            return;
        };
        let word = self.word.clone();
        let mut vowel = &word[stem.len()..=stem.len()];
        if is_doubled(&stem) && self.set(but(&stem, 1), "") {
            return;
        }
        if stem.ends_with('i') {
            if self.set(but(&stem, 1), "y") {
                return;
            }
            vowel = "e";
        }
        if stem.ends_with('e') && self.set(but(&stem, 1), "") {
            return;
        }
        self.first(&[(&stem, vowel), (&stem, ""), (&stem, "e")], (&word, ""));
    }

    fn ly(&mut self) {
        let Some(stem) = self.before("ly") else {
            return;
        };
        if self.set(&stem, "le") || self.set(&stem, "") {
            return;
        }
        if stem.ends_with("ab") {
            self.word = stem + "le";
        } else if let Some(shorter) = stem.strip_suffix('i') {
            self.first(&[(shorter, "y")], (&stem, ""));
        }
    }

    fn al(&mut self) {
        let word = self.word.clone();
        if word.len() >= 4
            && let Some(stem) = self.before("al")
        {
            if self.set(&stem, "") || is_doubled(&stem) && self.set(but(&stem, 1), "") {
                return;
            }
            self.first(&[(&stem, "e"), (&stem, "um")], (&word, ""));
            if self.found.is_some() {
                return;
            }
            if let Some(stem) = stem.strip_suffix("ic") {
                self.first(&[(stem, ""), (stem, "y"), (stem, "ic")], (stem, "ic"));
            } else if stem.ends_with('i') {
                self.first(&[(but(&stem, 1), "")], (&word, ""));
            }
        }
        if self.found.is_none() {
            let entry = DICTIONARY.get(&self.word);
            self.found = entry.filter(|entry| !entry.exception).cloned();
        }
    }

    fn ive(&mut self) {
        let Some(stem) = self.before("ive") else {
            return;
        };
        let word = self.word.clone();
        if self.set(&stem, "") || self.set(&stem, "e") {
            return;
        }
        if let Some(stem) = stem.strip_suffix("at")
            && (self.set(stem, "e") || self.set(stem, ""))
        {
            return;
        }
        self.first(&[(&stem, "ion")], (&word, ""));
    }

    fn ize(&mut self) {
        if let Some(stem) = self.before("ize") {
            if self.set(&stem, "") || is_doubled(&stem) && self.set(but(&stem, 1), "") {
                return;
            }
            self.first(&[(&stem, "e")], (&stem, "ize"));
        }
    }

    fn ment(&mut self) {
        if let Some(stem) = self.before("ment") {
            self.first(&[(&stem, "")], (&stem, "ment"));
        }
    }

    fn ble(&mut self) {
        let Some(stem) = self.before("ble").filter(|stem| last_vowels(stem, "ai")) else {
            return;
        };
        let base = but(&stem, 1);
        if self.set(base, "") || is_doubled(base) && self.set(but(base, 1), "") {
            return;
        }
        self.first(&[(base, "e"), (base, "ate")], (&stem, "ble"));
    }

    fn ism(&mut self) {
        if let Some(stem) = self.before("ism") {
            self.set(&stem, "");
        }
    }

    fn ic(&mut self) {
        if let Some(stem) = self.before("ic") {
            let words = [(&*stem, "ical"), (&stem, "y"), (&stem, "e"), (&stem, "")];
            self.first(&words, (&stem, "ic"));
        }
    }

    fn ncy(&mut self) {
        if let Some(stem) = self.before("ncy").filter(|stem| last_vowels(stem, "ea"))
            && !self.set(&stem, "nt")
        {
            self.set(&stem, "nce");
        }
    }

    fn nce(&mut self) {
        if let Some(stem) = self.before("nce").filter(|stem| last_vowels(stem, "ea")) {
            let base = but(&stem, 1);
            self.first(&[(base, "e"), (base, "")], (&stem, "nce"));
        }
    }
}
