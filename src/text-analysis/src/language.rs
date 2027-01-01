// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What is particular to a language: stop words, stemmers and analyzers.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use crate::filter::{self, Filter, Words};
use crate::{normalize, stem};

/// The stop words of a language, if there is a list for it.
pub(crate) fn stop_words(language: &str) -> Option<&'static [String]> {
    static WORDS: LazyLock<BTreeMap<String, Vec<String>>> = LazyLock::new(|| {
        let mut file: BTreeMap<String, serde_json::Value> =
            serde_json::from_str(include_str!("data/stopwords.json")).expect("valid");
        file.remove("license");
        let lists = file.into_iter();
        lists
            .map(|(name, words)| (name, serde_json::from_value(words).expect("valid")))
            .collect()
    });
    WORDS.get(language).map(|words| &words[..])
}

/// The filters of the analyzer for a language, by name. Stemmers start with a colon, and `stop`
/// and `exclusion` are for the words that the options of the analyzer have.
const ANALYZERS: &[(&str, &str)] = &[
    (
        "arabic",
        "lowercase decimal_digit stop arabic_normalization exclusion :arabic",
    ),
    ("armenian", "lowercase stop exclusion :armenian"),
    ("basque", "lowercase stop exclusion :basque"),
    (
        "bengali",
        "lowercase decimal_digit exclusion indic_normalization bengali_normalization stop :bengali",
    ),
    ("brazilian", "lowercase stop exclusion :brazilian"),
    ("bulgarian", "lowercase stop exclusion :bulgarian"),
    ("catalan", "elision lowercase stop exclusion :catalan"),
    ("chinese", "lowercase stop"),
    ("cjk", "cjk_width lowercase cjk_bigram stop"),
    ("czech", "lowercase stop exclusion :czech"),
    ("danish", "lowercase stop exclusion :danish"),
    ("dutch", "lowercase stop exclusion dutch_override :dutch"),
    (
        "english",
        ":possessive_english lowercase stop exclusion :porter",
    ),
    ("estonian", "lowercase stop exclusion :estonian"),
    ("finnish", "lowercase stop exclusion :finnish"),
    ("french", "elision lowercase stop exclusion :light_french"),
    ("galician", "lowercase stop exclusion :galician"),
    (
        "german",
        "lowercase stop exclusion german_normalization :light_german",
    ),
    ("greek", "lowercase_greek stop :greek"),
    (
        "hindi",
        "lowercase decimal_digit exclusion indic_normalization hindi_normalization stop :hindi",
    ),
    ("hungarian", "lowercase stop exclusion :hungarian"),
    ("indonesian", "lowercase stop exclusion :indonesian"),
    (
        "irish",
        "irish_hyphenations elision lowercase_irish stop exclusion :irish",
    ),
    ("italian", "elision lowercase stop exclusion :light_italian"),
    ("latvian", "lowercase stop exclusion :latvian"),
    ("lithuanian", "lowercase stop exclusion :lithuanian"),
    ("norwegian", "lowercase stop exclusion :norwegian"),
    (
        "persian",
        "lowercase decimal_digit arabic_normalization persian_normalization stop :persian",
    ),
    ("portuguese", "lowercase stop exclusion :light_portuguese"),
    (
        "romanian",
        "lowercase stop romanian_normalization exclusion :romanian",
    ),
    ("russian", "lowercase stop exclusion :russian"),
    (
        "sorani",
        "sorani_normalization lowercase decimal_digit stop exclusion :sorani",
    ),
    ("spanish", "lowercase stop exclusion :light_spanish"),
    ("swedish", "lowercase stop exclusion :swedish"),
    (
        "turkish",
        "apostrophe lowercase_turkish stop exclusion :turkish",
    ),
];

/// Whether there is an analyzer for a language, and whether that takes words not to stem.
pub(crate) fn analyzer(language: &str) -> Option<bool> {
    let mut analyzers = ANALYZERS.iter();
    let (_, filters) = analyzers.find(|(name, _)| *name == language)?;
    Some(filters.contains("exclusion"))
}

/// The filters of the analyzer for a language that exists.
pub(crate) fn filters(language: &str, stop: Option<Words>, exclusion: Vec<String>) -> Vec<Filter> {
    let mut analyzers = ANALYZERS.iter();
    let steps = analyzers.find(|(name, _)| *name == language);
    let steps = steps.map_or("", |(_, steps)| steps);
    let default = || {
        let list = if language == "chinese" {
            "english"
        } else {
            language
        };
        Words::new(stop_words(list).unwrap_or_default().to_vec(), false)
    };
    let mut stop = Some(stop.unwrap_or_else(default));
    let mut exclusion = Some(Words::new(exclusion, false));
    let mut filters = vec![];
    for step in steps.split(' ') {
        filters.push(match step {
            "stop" => filter::stop(stop.take().unwrap_or_default(), true),
            "exclusion" => {
                let words = exclusion.take().unwrap_or_default();
                filter::keywords(move |word| words.contains(word))
            }
            "elision" => filter::elision(articles(language)),
            "irish_hyphenations" => {
                filter::stop(Words::new(["h", "n", "t"].map(String::from), true), true)
            }
            "lowercase_greek" => filter::lowercase_greek(),
            "lowercase_irish" => filter::lowercase_irish(),
            "lowercase_turkish" => filter::lowercase_turkish(),
            "romanian_normalization" => Filter::chars(normalize::romanian),
            "dutch_override" => {
                let stems = [
                    ("fiets", "fiets"),
                    ("bromfiets", "bromfiets"),
                    ("ei", "eier"),
                    ("kind", "kinder"),
                ];
                let stems = stems.map(|(word, stem)| (word.into(), stem.into()));
                filter::override_stems(BTreeMap::from(stems))
            }
            step => match step.strip_prefix(':') {
                Some(name) => stemmer(name).expect("exists"),
                None => simple_filter(step).expect("exists"),
            },
        });
    }
    filters
}

/// The words that lose their vowel and get an apostrophe before another vowel.
pub(crate) fn articles(language: &str) -> Words {
    let articles = match language {
        "catalan" => "d l m n s t",
        "irish" => "d m b",
        "italian" => {
            "c l all dall dell nell sull coll pell gl agl dagl degl negl sugl un m t s v d"
        }
        _ => "l m t qu n s j d c jusqu quoiqu lorsqu puisqu",
    };
    Words::new(articles.split(' ').map(String::from), true)
}

/// The filters without any options.
pub(crate) fn simple_filter(name: &str) -> Option<Filter> {
    Some(match name {
        "apostrophe" => Filter::each(|text| {
            if let Some(at) = text.find(['\'', '’']) {
                text.truncate(at);
            }
        }),
        "arabic_normalization" => Filter::chars(normalize::arabic),
        "arabic_stem" => Filter::stem(stem::arabic),
        "bengali_normalization" => Filter::chars(normalize::bengali),
        "cjk_bigram" => crate::cjk::bigrams(
            |kind| {
                use crate::grammar::{HAN, HANGUL, HIRAGANA, KATAKANA};
                [HAN, HANGUL, HIRAGANA, KATAKANA].contains(&kind)
            },
            false,
        ),
        "cjk_width" => Filter::chars(crate::cjk::normalize_width),
        "classic" => filter::classic(),
        "czech_stem" => Filter::stem(stem::czech),
        "decimal_digit" => Filter::chars(normalize::digits),
        "flatten_graph" => Filter::ahead(crate::graph::flatten),
        "german_normalization" => Filter::chars(normalize::german),
        "hindi_normalization" => Filter::chars(normalize::hindi),
        "indic_normalization" => Filter::chars(normalize::indic),
        "kstem" => Filter::stem(stem::kstem),
        "lowercase" => Filter::each(|text| *text = crate::lowercase(text)),
        "persian_normalization" => Filter::chars(normalize::persian),
        "persian_stem" => Filter::stem(stem::persian),
        "porter_stem" => Filter::stem(stem::porter),
        "remove_duplicates" => filter::unique(true),
        "reverse" => filter::reverse(),
        "russian_stem" => Filter::unless_keyword(stem::snowball(crate::snowball::russian::stem)),
        "scandinavian_folding" => Filter::chars(normalize::scandinavian_folding),
        "scandinavian_normalization" => Filter::chars(normalize::scandinavian),
        "serbian_normalization" => Filter::chars(normalize::serbian),
        "sorani_normalization" => Filter::chars(normalize::sorani),
        "trim" => filter::trim(),
        "uppercase" => Filter::each(|text| *text = text.chars().map(crate::upper).collect()),
        _ => return None,
    })
}

/// The filter that OpenSearch's `stemmer` is for a language.
pub(crate) fn stemmer(language: &str) -> Result<Filter, String> {
    // Names in camel case are the same.
    let mut name = String::new();
    for prefix in ["light", "minimal", "plural", "possessive"] {
        if let Some((head, tail)) = language.split_at_checked(prefix.len())
            && head.eq_ignore_ascii_case(prefix)
            && !tail.is_empty()
            && !tail.starts_with('_')
        {
            name = format!("{prefix}_{}", tail.to_lowercase());
        }
    }
    // OpenSearch does not have this one.
    if name.is_empty() || name == "minimal_galician" {
        name = language.to_lowercase();
    }
    Ok(match &*name {
        "arabic" => Filter::stem(stem::arabic),
        "bengali" => Filter::stem(stem::bengali),
        "brazilian" => Filter::stem(stem::brazilian),
        "bulgarian" => Filter::stem(stem::bulgarian),
        "czech" => Filter::stem(stem::czech),
        "english" | "porter" => Filter::stem(stem::porter),
        "light_english" | "kstem" => Filter::stem(stem::kstem),
        "minimal_english" => Filter::stem(stem::english_minimal),
        "plural_english" => Filter::stem(stem::english_plural),
        "possessive_english" => filter::possessive(),
        "light_finish" | "light_finnish" => Filter::stem(stem::finnish),
        "light_french" => Filter::stem(stem::french),
        "minimal_french" => Filter::stem(stem::french_minimal),
        "galician" => Filter::stem(stem::galician),
        "minimal_galician" => Filter::stem(stem::galician_minimal),
        "light_german" => Filter::stem(stem::german),
        "minimal_german" => Filter::stem(stem::german_minimal),
        "greek" => Filter::stem(stem::greek),
        "hindi" => Filter::stem(stem::hindi),
        "light_hungarian" => Filter::stem(stem::hungarian),
        "indonesian" => Filter::stem(stem::indonesian),
        "light_italian" => Filter::stem(stem::italian),
        "latvian" => Filter::stem(stem::latvian),
        "light_norwegian" => Filter::stem(|word| stem::norwegian(word, false)),
        "minimal_norwegian" => Filter::stem(|word| stem::norwegian_minimal(word, false)),
        "light_nynorsk" => Filter::stem(|word| stem::norwegian(word, true)),
        "minimal_nynorsk" => Filter::stem(|word| stem::norwegian_minimal(word, true)),
        "persian" => Filter::stem(stem::persian),
        "light_portuguese" => Filter::stem(stem::portuguese),
        "minimal_portuguese" => Filter::stem(stem::portuguese_minimal),
        "portuguese_rslp" => Filter::stem(stem::portuguese_rslp),
        "light_russian" => Filter::stem(stem::russian),
        "light_spanish" => Filter::stem(stem::spanish),
        "sorani" => Filter::stem(stem::sorani),
        "light_swedish" => Filter::stem(stem::swedish),
        "porter2" => return snowball("English"),
        name => {
            let known = capitalize(name);
            return match stem::by_name(&known) {
                Some(_) => snowball(&known),
                None => snowball(&capitalize(language)),
            };
        }
    })
}

/// The stemmer of Snowball for a language.
pub(crate) fn snowball(language: &str) -> Result<Filter, String> {
    match stem::by_name(language) {
        Some(stem) => Ok(Filter::unless_keyword(stem::snowball(stem))),
        None => Err(format!("Invalid stemmer class specified: {language}")),
    }
}

fn capitalize(text: &str) -> String {
    let mut chars = text.chars();
    let first = chars.next().map(crate::upper);
    first.into_iter().chain(chars).collect()
}
