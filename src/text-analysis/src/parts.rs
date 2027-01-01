// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The parts that analyzers can have, by the names of OpenSearch.

use std::collections::{BTreeMap, BTreeSet};

use unicode_properties::GeneralCategory;

use crate::char_filter::CharFilter;
use crate::delimiter::{self, Delimiter};
use crate::filter::{self, Filter, Shingles, Words};
use crate::grammar::{self, Grammar};
use crate::language::{self, stop_words};
use crate::options::{Options, arrow, unescape};
use crate::regex::{Longest, Pattern, Replacement};
use crate::tokenizer::{CharSet, Tokenizer};

/// How many UTF-16 units a token has at most if nothing else is configured.
pub(crate) const MAX_TOKEN_LENGTH: usize = 255;

/// The most characters of an n-gram, and the most tokens of a shingle.
const MAX_GRAM: usize = 512;

/// What an index allows, by its settings `max_ngram_diff` and `max_shingle_diff`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub ngram: usize,
    pub shingle: usize,
}

/// A filter, and where it may be used.
pub(crate) struct Part {
    pub filter: Filter,
    /// What does its job in the analysis of the rules of a later filter for synonyms. If there is
    /// nothing, such a filter can not come later.
    pub for_rules: Option<Filter>,
    /// Whether a normalizer may have it.
    pub normalizes: bool,
}

impl Part {
    fn new(filter: Filter, normalizes: bool) -> Part {
        Part {
            for_rules: Some(filter.clone()),
            filter,
            normalizes,
        }
    }

    fn not_for_rules(filter: Filter) -> Part {
        Part {
            filter,
            for_rules: None,
            normalizes: false,
        }
    }
}

fn required(option: Option<Words>, message: &str) -> Result<Words, String> {
    option.ok_or_else(|| message.into())
}

/// The tokenizer of a type, or nothing if that does not exist.
pub(crate) fn tokenizer(
    kind: &str,
    options: &mut Options,
    limits: Limits,
) -> Result<Option<Tokenizer>, String> {
    let grammar = |grammar, options: &mut Options| {
        let max = max_token_length(options)?;
        Ok::<_, String>(Tokenizer::Grammar { grammar, max })
    };
    let letters = |lowercase| Tokenizer::Runs {
        set: CharSet {
            letter: true,
            ..Default::default()
        },
        max: MAX_TOKEN_LENGTH,
        lowercase,
    };
    Ok(Some(match kind {
        "standard" => grammar(Grammar::Standard, options)?,
        "classic" => grammar(Grammar::Classic, options)?,
        "uax_url_email" => grammar(Grammar::UrlEmail, options)?,
        "letter" => letters(false),
        "lowercase" => letters(true),
        "whitespace" => Tokenizer::Runs {
            set: CharSet {
                not: true,
                whitespace: true,
                ..Default::default()
            },
            max: max_run_length(options)?,
            lowercase: false,
        },
        "keyword" => {
            options.at_least("buffer_size", 256, 1, |_| "bufferSize must be > 0".into())?;
            Tokenizer::Keyword
        }
        "pattern" => pattern_tokenizer(options)?,
        "simple_pattern" | "simple_pattern_split" => {
            let pattern = options.text("pattern")?.unwrap_or_default();
            Tokenizer::Simple {
                pattern: Longest::lucene(&pattern)?,
                split: kind == "simple_pattern_split",
            }
        }
        "char_group" => {
            let set = options.list("tokenize_on_chars")?.unwrap_or_default();
            Tokenizer::Runs {
                set: separators(set)?,
                max: max_run_length(options)?,
                lowercase: false,
            }
        }
        "ngram" | "edge_ngram" => {
            let edge = kind == "edge_ngram";
            let (min, max) = gram_sizes(options, (!edge).then_some(limits.ngram))?;
            let set = token_chars(options)?;
            Tokenizer::Grams {
                min,
                max,
                edge,
                set,
            }
        }
        "nGram" | "edgeNGram" => {
            let name = kind.replace("NG", "_ng").replace("nG", "ng");
            return Err(format!(
                "The [{kind}] tokenizer name was deprecated pre 1.0. Please change the tokenizer \
                 name to [{name}] for indices created in versions 3.0 or higher instead."
            ));
        }
        "path_hierarchy" | "PathHierarchy" => path_tokenizer(options)?,
        "thai" => return Err("tokenizer [thai] is not supported".into()),
        _ => return Ok(None),
    }))
}

fn max_token_length(options: &mut Options) -> Result<usize, String> {
    let max = options.at_least("max_token_length", 255, 1, |_| {
        "maxTokenLength must be greater than zero".into()
    })?;
    match max {
        ..=1_048_576 => Ok(max),
        _ => Err("maxTokenLength may not exceed 1048576".into()),
    }
}

fn max_run_length(options: &mut Options) -> Result<usize, String> {
    let message = |max: &dyn std::fmt::Display| {
        format!("maxTokenLen must be greater than 0 and less than 1048576 passed: {max}")
    };
    let max = options.at_least("max_token_length", 255, 1, |max| message(&max))?;
    match max {
        ..=1_048_576 => Ok(max),
        _ => Err(message(&max)),
    }
}

/// A pattern with its flags.
pub(crate) fn pattern(options: &mut Options, default: &str) -> Result<Pattern, String> {
    let pattern = options.text("pattern")?;
    let flags = options.text("flags")?.unwrap_or_default();
    Pattern::java(pattern.as_deref().unwrap_or(default), &flags)
}

fn pattern_tokenizer(options: &mut Options) -> Result<Tokenizer, String> {
    let pattern = pattern(options, r"\W+")?;
    let group = usize::try_from(options.number("group", -1)?).ok();
    if group.is_some_and(|group| group > pattern.groups()) {
        return Err(format!(
            "invalid group specified: pattern only has: {} capturing groups",
            pattern.groups()
        ));
    }
    Ok(Tokenizer::Pattern { pattern, group })
}

fn path_tokenizer(options: &mut Options) -> Result<Tokenizer, String> {
    options.at_least("buffer_size", 1024, 1, |_| {
        "bufferSize cannot be negative".into()
    })?;
    let mut char = |key: &str| {
        let Some(text) = options.text(key)? else {
            return Ok(None);
        };
        let c = single_char(&text).ok_or_else(|| format!("{key} must be a one char value"))?;
        Ok::<_, String>(Some(c))
    };
    let delimiter = char("delimiter")?.unwrap_or('/');
    let replacement = char("replacement")?.unwrap_or(delimiter);
    Ok(Tokenizer::Path {
        delimiter,
        replacement,
        skip: options.at_least("skip", 0, 0, |_| "skip cannot be negative".into())?,
        reverse: options.flag("reverse", false)?,
    })
}

/// The character of a text that has just one, which is a single UTF-16 unit as well.
fn single_char(text: &str) -> Option<char> {
    let mut chars = text.chars();
    let c = chars.next()?;
    (chars.next().is_none() && c.len_utf16() == 1).then_some(c)
}

/// All but these characters.
fn separators(chars: Vec<String>) -> Result<CharSet, String> {
    let mut set = CharSet::all();
    for text in chars {
        match &*text {
            "" => return Err("[tokenize_on_chars] cannot contain empty characters".into()),
            "letter" => set.letter = true,
            "digit" => set.digit = true,
            "whitespace" => set.whitespace = true,
            "punctuation" => set.punctuation = true,
            "symbol" => set.symbol = true,
            _ => {
                let c = if text.len() > 1 && text.starts_with('\\') {
                    let known = text[1..].starts_with(['\\', 'n', 't', 'r', 'b', 'f', 'u']);
                    unescape(&text).ok().filter(|_| known)
                } else {
                    Some(text.clone())
                };
                let c = c.as_deref().and_then(single_char);
                set.chars
                    .insert(c.ok_or_else(|| format!("Invalid escaped char in [{text}]"))?);
            }
        }
    }
    Ok(set)
}

/// The least and the largest size of n-grams.
fn gram_sizes(options: &mut Options, max_diff: Option<usize>) -> Result<(usize, usize), String> {
    let positive = |_| "minGram must be greater than zero".into();
    let min = options.at_least("min_gram", 1, 1, positive)?;
    let max = options.at_least("max_gram", 2, 1, positive)?;
    if min > max {
        return Err("minGram must not be greater than maxGram".into());
    }
    if let Some(limit) = max_diff
        && max - min > limit
    {
        return Err(format!(
            "The difference between max_gram and min_gram in NGram Tokenizer must be less than or \
             equal to: [{limit}] but was [{}]. This limit can be set by changing the \
             [index.max_ngram_diff] index level setting.",
            max - min
        ));
    }
    if max > MAX_GRAM {
        return Err(format!("max_gram must not be greater than {MAX_GRAM}"));
    }
    Ok((min, max))
}

fn token_chars(options: &mut Options) -> Result<CharSet, String> {
    /// The categories of characters by the names that Java has for them.
    const CATEGORIES: &[(&str, GeneralCategory)] = &[
        ("unassigned", GeneralCategory::Unassigned),
        ("uppercase_letter", GeneralCategory::UppercaseLetter),
        ("lowercase_letter", GeneralCategory::LowercaseLetter),
        ("titlecase_letter", GeneralCategory::TitlecaseLetter),
        ("modifier_letter", GeneralCategory::ModifierLetter),
        ("other_letter", GeneralCategory::OtherLetter),
        ("non_spacing_mark", GeneralCategory::NonspacingMark),
        ("enclosing_mark", GeneralCategory::EnclosingMark),
        ("combining_spacing_mark", GeneralCategory::SpacingMark),
        ("decimal_digit_number", GeneralCategory::DecimalNumber),
        ("letter_number", GeneralCategory::LetterNumber),
        ("other_number", GeneralCategory::OtherNumber),
        ("space_separator", GeneralCategory::SpaceSeparator),
        ("line_separator", GeneralCategory::LineSeparator),
        ("paragraph_separator", GeneralCategory::ParagraphSeparator),
        ("control", GeneralCategory::Control),
        ("format", GeneralCategory::Format),
        ("private_use", GeneralCategory::PrivateUse),
        ("surrogate", GeneralCategory::Surrogate),
        ("dash_punctuation", GeneralCategory::DashPunctuation),
        ("start_punctuation", GeneralCategory::OpenPunctuation),
        ("end_punctuation", GeneralCategory::ClosePunctuation),
        (
            "connector_punctuation",
            GeneralCategory::ConnectorPunctuation,
        ),
        ("other_punctuation", GeneralCategory::OtherPunctuation),
        ("math_symbol", GeneralCategory::MathSymbol),
        ("currency_symbol", GeneralCategory::CurrencySymbol),
        ("modifier_symbol", GeneralCategory::ModifierSymbol),
        ("other_symbol", GeneralCategory::OtherSymbol),
        (
            "initial_quote_punctuation",
            GeneralCategory::InitialPunctuation,
        ),
        ("final_quote_punctuation", GeneralCategory::FinalPunctuation),
    ];
    const GROUPS: [&str; 6] = [
        "letter",
        "digit",
        "whitespace",
        "punctuation",
        "symbol",
        "custom",
    ];
    let kinds = options.list("token_chars")?.unwrap_or_default();
    if kinds.is_empty() {
        return Ok(CharSet::all());
    }
    let mut set = CharSet::default();
    for kind in kinds {
        let kind = kind.to_lowercase();
        match kind.trim() {
            "letter" => set.letter = true,
            "digit" => set.digit = true,
            "whitespace" => set.whitespace = true,
            "punctuation" => set.punctuation = true,
            "symbol" => set.symbol = true,
            "custom" => {
                let chars = options
                    .text("custom_token_chars")?
                    .ok_or("Token type: 'custom' requires setting `custom_token_chars`")?;
                if chars.chars().any(|c| c.len_utf16() > 1) {
                    return Err(format!("custom_token_chars [{chars}] are not supported"));
                }
                set.chars.extend(chars.chars());
            }
            kind => match CATEGORIES.iter().find(|(name, _)| *name == kind) {
                Some((_, category)) => set.categories.push(*category),
                None => {
                    let names = CATEGORIES.iter().map(|(name, _)| *name);
                    let names: Vec<_> = GROUPS.into_iter().chain(names).collect();
                    return Err(format!(
                        "Unknown token type: '{kind}', must be one of [{}]",
                        names.join(", ")
                    ));
                }
            },
        }
    }
    Ok(set)
}

/// The character filter of a type and whether a normalizer may have it, or nothing if that does
/// not exist.
pub(crate) fn char_filter(
    kind: &str,
    options: &mut Options,
) -> Result<Option<(CharFilter, bool)>, String> {
    Ok(Some(match kind {
        "html_strip" => {
            let tags = options.list("escaped_tags")?.unwrap_or_default();
            let tags = tags.iter().map(|tag| crate::lowercase(tag));
            (CharFilter::Html(tags.collect()), false)
        }
        "mapping" => (CharFilter::Mapping(mappings(options)?), true),
        "pattern_replace" => {
            let (pattern, replacement) = replacement(options, "char filter")?;
            (
                CharFilter::Pattern {
                    pattern,
                    replacement,
                },
                true,
            )
        }
        _ => return Ok(None),
    }))
}

fn mappings(options: &mut Options) -> Result<BTreeMap<String, String>, String> {
    let rules = options.parse_rules("mappings", |rule| {
        let (from, to) = arrow(rule).ok_or_else(|| format!("Invalid mapping rule : [{rule}]"))?;
        Ok((unescape(from)?, unescape(to)?))
    })?;
    let rules =
        rules.ok_or("mapping requires either `mappings` or `mappings_path` to be configured")?;
    let mut mappings = BTreeMap::new();
    for (from, to) in rules {
        if from.is_empty() {
            return Err("cannot match the empty string".into());
        }
        if mappings.contains_key(&from) {
            return Err(format!("match \"{from}\" was already added"));
        }
        mappings.insert(from, to);
    }
    Ok(mappings)
}

fn replacement(options: &mut Options, part: &str) -> Result<(Pattern, Replacement), String> {
    let name = options.name().to_string();
    let missing =
        move || format!("pattern is missing for [{name}] {part} of type 'pattern_replace'");
    if !options.has("pattern") {
        return Err(missing());
    }
    let pattern = pattern(options, "")?;
    let replacement = options.text("replacement")?.unwrap_or_default();
    let replacement = Replacement::parse(&replacement, &pattern)?;
    Ok((pattern, replacement))
}

/// The filter of a type, or nothing if that does not exist. Filters that consist of others are
/// not among these.
pub(crate) fn filter(
    kind: &str,
    options: &mut Options,
    limits: Limits,
) -> Result<Option<Part>, String> {
    if let Some(filter) = simple_filter(kind, options)? {
        let normalizes = kind.ends_with("_normalization")
            || matches!(
                kind,
                "cjk_width"
                    | "decimal_digit"
                    | "elision"
                    | "lowercase"
                    | "scandinavian_folding"
                    | "trim"
                    | "truncate"
                    | "uppercase"
            );
        return Ok(Some(Part::new(filter, normalizes)));
    }
    Ok(Some(match kind {
        "asciifolding" => {
            let filter = filter::fold(options.flag("preserve_original", false)?);
            Part {
                filter,
                for_rules: Some(filter::fold(false)),
                normalizes: true,
            }
        }
        "cjk_bigram" => {
            let unigrams = options.flag("output_unigrams", false)?;
            let ignored = options.list("ignored_scripts")?.unwrap_or_default();
            let mut kinds = BTreeMap::from([
                ("han", grammar::HAN),
                ("hiragana", grammar::HIRAGANA),
                ("katakana", grammar::KATAKANA),
                ("hangul", grammar::HANGUL),
            ]);
            for script in ignored {
                if kinds.remove(&*script).is_none() {
                    return Err(format!("unknown script [{script}] in [ignored_scripts]"));
                }
            }
            let kinds: Vec<_> = kinds.into_values().collect();
            let mut filter = crate::cjk::bigrams(move |kind| kinds.contains(&kind), unigrams);
            filter.flat = unigrams;
            if unigrams {
                Part::not_for_rules(filter)
            } else {
                Part::new(filter, false)
            }
        }
        "common_grams" => {
            let ignore_case = options.flag("ignore_case", false)?;
            let words = options.named_words("common_words", ignore_case)?;
            let words = required(
                words,
                "missing or empty [common_words] or [common_words_path] configuration for \
                 common_grams token filter",
            )?;
            Part::not_for_rules(filter::common_grams(
                words,
                options.flag("query_mode", false)?,
            ))
        }
        "ngram" | "nGram" | "edge_ngram" | "edgeNGram" => {
            let edge = kind.starts_with('e');
            let (min, max) = gram_sizes(options, (!edge).then_some(limits.ngram))?;
            let preserve_original = options.flag("preserve_original", false)?;
            let mut filter = filter::grams(min, max, edge, preserve_original);
            if edge {
                match options.text("side")?.as_deref() {
                    None | Some("front") => {}
                    Some("back") => {
                        filter =
                            Filter::sequence(vec![filter::reverse(), filter, filter::reverse()]);
                    }
                    Some(side) => return Err(format!("invalid side: {side}")),
                }
            }
            Part::not_for_rules(filter)
        }
        "fingerprint" => Part::not_for_rules(fingerprint(options)?),
        "shingle" => Part::not_for_rules(shingles(options, limits.shingle)?),
        "word_delimiter" => {
            let delimiter = word_delimiter(options)?;
            Part::not_for_rules(Filter::new(move |stream| delimiter.apply(stream)))
        }
        "word_delimiter_graph" => {
            let mut delimiter = word_delimiter(options)?;
            delimiter.adjust_offsets = options.flag("adjust_offsets", true)?;
            delimiter.ignore_keywords = options.flag("ignore_keywords", false)?;
            Part::not_for_rules(Filter::new(move |stream| delimiter.apply_graph(stream)))
        }
        "concatenate_graph"
        | "condition"
        | "delimited_payload"
        | "delimited_term_freq"
        | "dictionary_decompounder"
        | "hunspell"
        | "hyphenation_decompounder"
        | "min_hash"
        | "predicate_token_filter"
        | "type_as_payload" => return Err(format!("token filter [{kind}] is not supported")),
        "standard" => return Err("The [standard] token filter has been removed.".into()),
        _ => return Ok(None),
    }))
}

/// Those filters that synonyms may come after, as they are.
fn simple_filter(kind: &str, options: &mut Options) -> Result<Option<Filter>, String> {
    Ok(Some(match kind {
        "brazilian_stem" | "dutch_stem" | "french_stem" | "german_stem" => {
            let words = options.plain_words("stem_exclusion")?.unwrap_or_default();
            let words = Words::new(words, false);
            let stem = match kind {
                "brazilian_stem" => language::stemmer("brazilian")?,
                "dutch_stem" => language::snowball("Dutch")?,
                "french_stem" => language::snowball("French")?,
                _ => Filter::stem(crate::stem::german_first),
            };
            Filter::sequence(vec![
                filter::keywords(move |word| words.contains(word)),
                stem,
            ])
        }
        "elision" => {
            let ignore_case = options.flag("articles_case", false)?;
            let words = options.plain_words("articles")?;
            let words = words.map(|words| Words::new(words, ignore_case));
            filter::elision(required(
                words,
                "elision filter requires [articles] or [articles_path] setting",
            )?)
        }
        "keep" => {
            let words = options.words("keep_words")?;
            let words = required(
                words,
                "keep requires either `keep_words` or `keep_words_path` to be configured",
            )?;
            no_position_increments(options)?;
            Filter::retain(move |term| words.contains(&term.text))
        }
        "keep_types" => {
            let types = options
                .list("types")?
                .ok_or("keep_types requires `types` to be configured")?;
            let types = BTreeSet::from_iter(types);
            let mode = options.text("mode")?.unwrap_or("include".into());
            let include = match &*mode.to_lowercase() {
                "include" => true,
                "exclude" => false,
                _ => {
                    return Err(format!(
                        "`keep_types` tokenfilter mode can only be [include] or [exclude] but was \
                         [{mode}]."
                    ));
                }
            };
            Filter::retain(move |term| types.contains(term.kind) == include)
        }
        "keyword_marker" => {
            let ignore_case = options.flag("ignore_case", false)?;
            if let Some(pattern) = options.text("keywords_pattern")? {
                if options.has("keywords") || options.has("keywords_path") {
                    return Err("cannot specify both `keywords_pattern` and `keywords` or \
                                `keywords_path`"
                        .into());
                }
                let pattern = Pattern::whole(&pattern)?;
                return Ok(Some(filter::keywords(move |word| pattern.is_match(word))));
            }
            let words = options.rules("keywords")?.ok_or(
                "keyword filter requires either `keywords`, `keywords_path`, or \
                 `keywords_pattern` to be configured",
            )?;
            let words = Words::new(words.into_iter().map(|(_, word)| word), ignore_case);
            filter::keywords(move |word| words.contains(word))
        }
        "length" => {
            let min = options.at_least("min", 0, 0, |_| {
                "minimum length must be greater than or equal to zero".into()
            })?;
            let max = options.at_least("max", i32::MAX, min, |_| {
                "maximum length must not be greater than minimum length".into()
            })?;
            filter::length(min, max)
        }
        "limit" => {
            let consume = options.flag("consume_all_tokens", false)?;
            let max = options.at_least("max_token_count", 1, 1, |_| {
                "maxTokenCount must be greater than zero".into()
            })?;
            filter::limit(max, consume)
        }
        "lowercase" => match options.text("language")? {
            None => return Ok(language::simple_filter(kind)),
            Some(language) => match &*language.to_lowercase() {
                "greek" => filter::lowercase_greek(),
                "irish" => filter::lowercase_irish(),
                "turkish" => filter::lowercase_turkish(),
                _ => {
                    return Err(format!("language [{language}] not support for lower case"));
                }
            },
        },
        "pattern_capture" => {
            let patterns = options.list("patterns")?.ok_or_else(|| {
                format!(
                    "required setting 'patterns' is missing for token filter [{}]",
                    options.name()
                )
            })?;
            let patterns = patterns.iter().map(|pattern| Pattern::java(pattern, ""));
            filter::capture(
                patterns.collect::<Result<_, _>>()?,
                options.flag("preserve_original", true)?,
            )
        }
        "pattern_replace" => {
            let all = options.flag("all", true)?;
            let (pattern, replacement) = replacement(options, "token filter")?;
            filter::replace(pattern, replacement, all)
        }
        "snowball" => {
            let language = options.text("language")?;
            let name = options.text("name")?;
            language::snowball(language.or(name).as_deref().unwrap_or("English"))?
        }
        "stemmer" => {
            let language = options.text("language")?;
            let name = options.text("name")?;
            language::stemmer(language.or(name).as_deref().unwrap_or("porter"))?
        }
        "stemmer_override" => override_stems(options)?,
        "stop" => {
            let ignore_case = options.flag("ignore_case", false)?;
            let last = options.flag("remove_trailing", true)?;
            let words = options.named_words("stopwords", ignore_case)?;
            no_position_increments(options)?;
            let words = words.unwrap_or_else(english);
            filter::stop(words, last)
        }
        "truncate" => filter::truncate(options.at_least("length", -1, 1, |_| {
            "length parameter must be provided".into()
        })?),
        "trim" => {
            if options.has("update_offsets") {
                return Err(
                    "update_offsets is not supported anymore. Please fix your analysis chain"
                        .into(),
                );
            }
            filter::trim()
        }
        "unique" => filter::unique(options.flag("only_on_same_position", false)?),
        "cjk_bigram" => return Ok(None),
        _ => return Ok(language::simple_filter(kind)),
    }))
}

fn no_position_increments(options: &Options) -> Result<(), String> {
    if options.has("enable_position_increments") {
        return Err(
            "enable_position_increments is not supported anymore. Please fix your analysis chain"
                .into(),
        );
    }
    Ok(())
}

pub(crate) fn english() -> Words {
    let words = stop_words("english").unwrap_or_default();
    Words::new(words.to_vec(), false)
}

/// The filters that have other options if only their name is given.
pub(crate) fn bare_filter(name: &str) -> Option<Part> {
    Some(match name {
        "common_grams" => Part::not_for_rules(filter::common_grams(Words::default(), false)),
        "edge_ngram" => Part::not_for_rules(filter::grams(1, 1, true, false)),
        "elision" => Part::new(filter::elision(language::articles("french")), true),
        "keyword_repeat" => Part::not_for_rules(filter::keyword_repeat()),
        "persian_stem" => Part::new(language::simple_filter(name)?, true),
        "truncate" => Part::new(filter::truncate(10), false),
        _ => return None,
    })
}

pub(crate) fn fingerprint(options: &mut Options) -> Result<Filter, String> {
    let separator = match options.text("separator")? {
        None => ' ',
        Some(text) => single_char(&text).ok_or_else(|| {
            format!(
                "Setting [separator] must be a single, non-null character. [{text}] was provided."
            )
        })?,
    };
    let max = options.at_least("max_output_size", 255, 0, |_| {
        "max_output_size must not be negative".into()
    })?;
    Ok(filter::fingerprint(separator, max))
}

fn shingles(options: &mut Options, max_diff: usize) -> Result<Filter, String> {
    let max = options.at_least("max_shingle_size", 2, 2, |_| {
        "Max shingle size must be >= 2".into()
    })?;
    let min = options.at_least("min_shingle_size", 2, 2, |_| {
        "Min shingle size must be >= 2".into()
    })?;
    let unigrams = options.flag("output_unigrams", true)?;
    if min > max {
        return Err("Min shingle size must be <= max shingle size".into());
    }
    let diff = max - min + usize::from(unigrams);
    if diff > max_diff {
        return Err(format!(
            "In Shingle TokenFilter the difference between max_shingle_size and min_shingle_size \
             (and +1 if outputting unigrams) must be less than or equal to: [{max_diff}] but was \
             [{diff}]. This limit can be set by changing the [index.max_shingle_diff] index level \
             setting."
        ));
    }
    if max > MAX_GRAM {
        return Err(format!(
            "max_shingle_size must not be greater than {MAX_GRAM}"
        ));
    }
    let shingles = Shingles {
        min,
        max,
        unigrams,
        unigrams_if_none: options.flag("output_unigrams_if_no_shingles", false)?,
        separator: options.text("token_separator")?.unwrap_or(" ".into()),
        filler: options.text("filler_token")?.unwrap_or("_".into()),
    };
    let flat = unigrams || min != max;
    let mut filter = Filter::ahead(move |stream| shingles.apply(stream));
    filter.flat = flat;
    Ok(filter)
}

fn override_stems(options: &mut Options) -> Result<Filter, String> {
    let rules = options.parse_rules("rules", |rule| {
        let error = || format!("Invalid keyword override rule: {rule}");
        let (from, to) = rule.split_once("=>").ok_or_else(error)?;
        let to = to.trim();
        let from: Vec<String> = from.split(',').map(|word| word.trim().into()).collect();
        if to.is_empty() || to.contains(',') || to.contains("=>") || from.contains(&String::new()) {
            return Err(error());
        }
        Ok((from, to.to_string()))
    })?;
    let rules = rules.ok_or(
        "stemmer override filter requires either `rules` or `rules_path` to be configured",
    )?;
    let mut stems = BTreeMap::new();
    for (words, stem) in rules {
        for word in words {
            // As in Lucene, the first rule for a word counts.
            stems.entry(word).or_insert_with(|| stem.clone());
        }
    }
    Ok(filter::override_stems(stems))
}

fn word_delimiter(options: &mut Options) -> Result<Delimiter, String> {
    let kinds = options.parse_rules("type_table", |rule| {
        let error = |reason| format!("Invalid mapping rule: [{rule}]{reason}");
        let (c, kind) = arrow(rule).ok_or_else(|| error(""))?;
        let c = single_char(&unescape(c)?)
            .ok_or_else(|| error(". Only a single character is allowed."))?;
        let kind = match kind {
            "LOWER" => delimiter::LOWER,
            "UPPER" => delimiter::UPPER,
            "ALPHA" => delimiter::ALPHA,
            "DIGIT" => delimiter::DIGIT,
            "ALPHANUM" => delimiter::ALPHANUM,
            "SUBWORD_DELIM" => delimiter::DELIMITER,
            _ => return Err(error(". Illegal type.")),
        };
        Ok((c, kind))
    })?;
    Ok(Delimiter {
        generate_words: options.flag("generate_word_parts", true)?,
        generate_numbers: options.flag("generate_number_parts", true)?,
        catenate_words: options.flag("catenate_words", false)?,
        catenate_numbers: options.flag("catenate_numbers", false)?,
        catenate_all: options.flag("catenate_all", false)?,
        preserve_original: options.flag("preserve_original", false)?,
        split_on_case: options.flag("split_on_case_change", true)?,
        split_on_numerics: options.flag("split_on_numerics", true)?,
        possessive: options.flag("stem_english_possessive", true)?,
        ignore_keywords: false,
        adjust_offsets: false,
        protected: options.words("protected_words")?.unwrap_or_default(),
        kinds: BTreeMap::from_iter(kinds.unwrap_or_default()),
    })
}
