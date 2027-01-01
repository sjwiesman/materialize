// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Splits text into the tokens that a search index holds.
//!
//! Documents and queries only meet if both are analyzed alike, so the host of an index and whoever
//! queries it share this crate. The analyzers have the names and the behavior of OpenSearch's.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::str::FromStr;
use std::sync::{Arc, LazyLock};

use unicode_properties::{GeneralCategoryGroup, UnicodeGeneralCategory};
use unicode_segmentation::UnicodeSegmentation;

use crate::chain::Chain;
use crate::options::Options;

mod chain;
mod char_filter;
mod cjk;
mod delimiter;
mod filter;
mod grammar;
mod graph;
mod html;
mod language;
mod normalize;
mod options;
mod parts;
mod regex;
mod settings;
mod snowball;
mod stem;
mod tokenizer;

pub use crate::settings::Definitions;

/// Turns text into tokens. Two are equal if their definitions are.
#[derive(Clone, Default)]
pub enum Analyzer {
    /// Unicode words and emoji in lowercase.
    #[default]
    Standard,
    /// Runs of letters in lowercase.
    Simple,
    /// Whatever is between white space.
    Whitespace,
    /// The whole text as one token.
    Keyword,
    /// Any other, which comes from [`Definitions`] or from its name.
    Other(Arc<Custom>),
}

/// An analyzer that is not one of the most common.
pub struct Custom {
    name: String,
    definition: String,
    chain: Chain,
    position_increment_gap: usize,
}

/// A token, and the bytes of the text that it came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Token {
    pub term: String,
    pub span: Range<usize>,
    /// Counts from 0. Synonyms are at the same position, and a token that a filter removed
    /// leaves its position empty.
    pub position: usize,
    /// How many positions the token spans.
    pub position_length: usize,
    /// What the tokenizer or a filter says that the token is, such as `<NUM>`.
    pub kind: &'static str,
}

impl Analyzer {
    pub fn tokens(&self, text: &str) -> Vec<Token> {
        match self {
            Analyzer::Keyword if text.is_empty() => vec![],
            _ => self.chain().tokens(text),
        }
    }

    fn chain(&self) -> &Chain {
        static CHAINS: LazyLock<[Chain; 4]> = LazyLock::new(|| {
            ["standard", "simple", "whitespace", "keyword"].map(|name| {
                let chain = settings::typed_analyzer(name, &mut Options::none(name));
                chain.ok().flatten().expect("exists")
            })
        });
        match self {
            Analyzer::Standard => &CHAINS[0],
            Analyzer::Simple => &CHAINS[1],
            Analyzer::Whitespace => &CHAINS[2],
            Analyzer::Keyword => &CHAINS[3],
            Analyzer::Other(custom) => &custom.chain,
        }
    }

    /// Whether the tokens of a query are a graph, in which one that spans several positions is an
    /// alternative to all the tokens there. Otherwise it is one to those at its own position.
    pub fn makes_graphs(&self) -> bool {
        !self.chain().filters.iter().any(|filter| filter.flat)
    }

    /// The analyzer that makes a token of each `n` tokens in a row, as the fields below one of type
    /// `search_as_you_type` have them. With `prefixes`, it makes one of each beginning of those,
    /// also where fewer tokens follow.
    pub fn shingles(&self, n: usize, prefixes: bool) -> Analyzer {
        settings::shingles(self, n, prefixes)
    }

    pub fn name(&self) -> &str {
        match self {
            Analyzer::Standard => "standard",
            Analyzer::Simple => "simple",
            Analyzer::Whitespace => "whitespace",
            Analyzer::Keyword => "keyword",
            Analyzer::Other(custom) => &custom.name,
        }
    }

    /// A text that has all there is to know about the analyzer. For one that is built in, that is
    /// its name, and otherwise a JSON object.
    pub fn definition(&self) -> String {
        self.key().into()
    }

    /// The analyzer that [`Analyzer::definition`] returned a text for.
    pub fn from_definition(definition: &str) -> Result<Analyzer, String> {
        settings::from_definition(definition)
    }

    /// How many positions are between two values of a field.
    pub fn position_increment_gap(&self) -> usize {
        match self {
            Analyzer::Other(custom) => custom.position_increment_gap,
            _ => settings::POSITION_INCREMENT_GAP,
        }
    }

    fn key(&self) -> &str {
        match self {
            Analyzer::Other(custom) => &custom.definition,
            _ => self.name(),
        }
    }
}

impl fmt::Debug for Analyzer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Analyzer({})", self.key())
    }
}

impl fmt::Display for Analyzer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl PartialEq for Analyzer {
    fn eq(&self, other: &Analyzer) -> bool {
        self.key() == other.key()
    }
}

impl Eq for Analyzer {}

impl PartialOrd for Analyzer {
    fn partial_cmp(&self, other: &Analyzer) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Analyzer {
    fn cmp(&self, other: &Analyzer) -> Ordering {
        self.key().cmp(other.key())
    }
}

impl Hash for Analyzer {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

impl FromStr for Analyzer {
    type Err = String;

    /// Takes the name of an analyzer that is built in.
    fn from_str(name: &str) -> Result<Self, String> {
        settings::built_in(name)
    }
}

/// How long the prefixes are that [`Analyzer::shingles`] makes at most.
pub const LONGEST_PREFIX: usize = 20;

/// Text in lowercase, where each character stays one character.
pub fn lowercase(text: &str) -> String {
    text.chars().map(lower).collect()
}

fn lower(c: char) -> char {
    c.to_lowercase().next().unwrap_or(c)
}

/// A character in upper case, if that is a single one.
fn upper(c: char) -> char {
    // For Greek letters with a small iota below, that is the one for titles.
    let title = match c {
        '\u{1f80}'..='\u{1f87}' | '\u{1f90}'..='\u{1f97}' | '\u{1fa0}'..='\u{1fa7}' => 8,
        '\u{1fb3}' | '\u{1fc3}' | '\u{1ff3}' => 9,
        _ => 0,
    };
    if title > 0 {
        return char::from_u32(u32::from(c) + title).unwrap_or(c);
    }
    let mut upper = c.to_uppercase();
    match (upper.next(), upper.next()) {
        (Some(upper), None) => upper,
        _ => c,
    }
}

fn is_letter(c: char) -> bool {
    c.general_category_group() == GeneralCategoryGroup::Letter
}

/// The sentences of a text, which together are all of it.
pub fn sentences(text: &str) -> impl Iterator<Item = Range<usize>> + '_ {
    let bounds = text.split_sentence_bound_indices();
    bounds.map(|(start, sentence)| start..start + sentence.len())
}

/// Where one could break a text between words, from its start to its end.
pub fn word_bounds(text: &str) -> impl Iterator<Item = usize> + '_ {
    let starts = text.split_word_bound_indices().map(|(start, _)| start);
    starts.chain([text.len()])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terms(analyzer: Analyzer, text: &str) -> Vec<String> {
        let tokens = analyzer.tokens(text);
        for token in &tokens {
            let source = &text[token.span.clone()];
            assert_eq!(lowercase(source), lowercase(&token.term));
        }
        tokens.into_iter().map(|token| token.term).collect()
    }

    #[mz_ore::test]
    fn analyzers_split_as_opensearch_does() {
        let text = "The QUICK-brown_fox's 3.14 café, 東京!";
        assert_eq!(
            terms(Analyzer::Standard, text),
            ["the", "quick", "brown_fox's", "3.14", "café", "東", "京"]
        );
        assert_eq!(
            terms(Analyzer::Simple, text),
            ["the", "quick", "brown", "fox", "s", "café", "東京"]
        );
        assert_eq!(
            terms(Analyzer::Whitespace, text),
            ["The", "QUICK-brown_fox's", "3.14", "café,", "東京!"]
        );
        assert_eq!(terms(Analyzer::Keyword, text), [text]);
        let text = "ภาษาไทย 👍 ok 🇩🇪 #️⃣ ½ x² ⅷ İΣ";
        assert_eq!(
            terms(Analyzer::Standard, text),
            ["ภาษาไทย", "👍", "ok", "🇩🇪", "#️⃣", "x", "ⅷ", "iσ"]
        );
        assert_eq!(terms(Analyzer::Simple, "½ x² ⅷ İΣ"), ["x", "iσ"]);
        for analyzer in ["standard", "simple", "whitespace", "keyword"] {
            assert!(terms(analyzer.parse().unwrap(), "").is_empty());
        }
    }

    #[mz_ore::test]
    fn long_words_are_split() {
        let lengths = |n| {
            let terms = terms(Analyzer::Standard, &"é".repeat(n));
            terms.iter().map(|t| t.chars().count()).collect::<Vec<_>>()
        };
        assert_eq!(lengths(255), [255]);
        assert_eq!(lengths(600), [255, 255, 90]);
    }
}
