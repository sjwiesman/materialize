// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Suggestions: other spellings of words and of phrases, and ways to complete a text.
//!
//! Spellings come from the terms of a field. The rules for which of them to try and how to rank them
//! are those of Lucene's `DirectSpellChecker` and of OpenSearch's `NoisyChannelSpellChecker`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use futures::future::try_join_all;
use mz_text_analysis::{Analyzer, Token};
use serde_json::{Map, Value as Json, json};

use crate::error::{Error, Result};
use crate::mapping::{FieldType, KeywordKind};
use crate::page::rows;
use crate::program::{DOCS, FREQUENCY};
use crate::query::{Context, Fuzziness, Object, Pattern, count, flag, known, number, object, text};
use crate::reader::{Frequency, Reader, Size, Term};
use crate::search::{Search, single_precision};
use crate::source::Filter;
use crate::value::Value;

/// How many more spellings to look at than to return, as in OpenSearch.
const MAX_INSPECTIONS: usize = 5;

/// The most words of a text to look up spellings for.
const MAX_WORDS: usize = 64;

/// Answers the `suggest` part of a request on one index.
///
/// `source` is what suggested documents show of theirs.
pub async fn suggest(
    reader: Reader<'_>,
    json: &Json,
    source: &Filter,
    now: i64,
) -> Result<Map<String, Json>> {
    let suggesters = object(json, "suggest")?;
    let shared = suggesters
        .get("text")
        .map(|x| text(x, "text"))
        .transpose()?;
    let context = Context {
        index: reader.index,
        now,
        scope: 0,
    };
    let named = suggesters.iter().filter(|(name, _)| *name != "text");
    let all = named.map(async |(name, json)| {
        let options = object(json, name)?;
        let kinds = ["term", "phrase", "completion"];
        known(
            options,
            name,
            &[&["text", "prefix", "regex"], &kinds[..]].concat(),
        )?;
        let mut given = kinds.iter().filter(|kind| options.contains_key(**kind));
        let (Some(kind), None) = (given.next(), given.next()) else {
            return Err(Error::illegal(format!(
                "missing suggestion object for [{name}]"
            )));
        };
        let string = |key: &str| options.get(key).map(|x| text(x, key)).transpose();
        let (prefix, regex) = (string("prefix")?, string("regex")?);
        let own = string("text")?.or(prefix).or(shared.clone());
        let body = object(&options[*kind], kind)?;
        let missing = || Error::illegal("The required text option is missing");
        let entries = match *kind {
            "completion" => {
                let (text, is_regex) = match regex {
                    Some(regex) => (regex, true),
                    None => (own.ok_or_else(missing)?, false),
                };
                complete(reader, &context, body, source, &text, is_regex).await?
            }
            "term" => words(reader, &context, body, &own.ok_or_else(missing)?).await?,
            _ => phrase(reader, &context, body, &own.ok_or_else(missing)?).await?,
        };
        Ok::<_, Error>((name.clone(), json!(entries)))
    });
    Ok(try_join_all(all).await?.into_iter().collect())
}

/// Puts the suggestions of several indexes together. `suggest` is the request.
pub fn merge(suggest: &Json, all: Vec<Map<String, Json>>) -> Map<String, Json> {
    let mut all = all.into_iter();
    let mut merged = all.next().unwrap_or_default();
    for other in all {
        for (name, entries) in other {
            let (Json::Array(entries), Some(Json::Array(into))) = (entries, merged.get_mut(&name))
            else {
                continue;
            };
            for mut entry in entries {
                let same = |own: &&mut Json| {
                    own["offset"] == entry["offset"] && own["text"] == entry["text"]
                };
                match into.iter_mut().find(same) {
                    Some(own) => {
                        let more = entry["options"].as_array_mut().map(std::mem::take);
                        let own = own["options"].as_array_mut().expect("it is a list");
                        for option in more.unwrap_or_default() {
                            let has_id = option.get("_id").is_some();
                            let known = own
                                .iter_mut()
                                .find(|x| !has_id && x["text"] == option["text"]);
                            match known {
                                Some(known) if known.get("freq").is_some() => {
                                    let sum = known["freq"].as_i64().unwrap_or(0)
                                        + option["freq"].as_i64().unwrap_or(0);
                                    known["freq"] = json!(sum);
                                }
                                Some(_) => (),
                                None => own.push(option),
                            }
                        }
                    }
                    None => into.push(entry),
                }
            }
        }
    }
    for (name, entries) in &mut merged {
        let kinds = &suggest[name];
        let options = kinds
            .as_object()
            .into_iter()
            .flat_map(|kinds| kinds.values());
        let mut options = options.filter(|options| options.is_object());
        let empty = json!({});
        let options = options.next().unwrap_or(&empty);
        let by_frequency = options["sort"] == json!("frequency");
        let size = options["size"].as_u64().unwrap_or(5);
        for entry in entries.as_array_mut().into_iter().flatten() {
            let Some(list) = entry["options"].as_array_mut() else {
                continue;
            };
            list.sort_by(|a, b| {
                let real = |x: &Json, key: &str| x[key].as_f64().unwrap_or(0.0);
                let score = |x: &Json| real(x, "score").max(real(x, "_score"));
                let by_score = score(b).total_cmp(&score(a));
                let frequency = real(b, "freq").total_cmp(&real(a, "freq"));
                let first = match by_frequency {
                    true => frequency.then(by_score),
                    false => by_score.then(frequency),
                };
                first.then_with(|| a["text"].as_str().cmp(&b["text"].as_str()))
            });
            list.truncate(usize::try_from(size).unwrap_or(usize::MAX));
        }
    }
    merged
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum When {
    /// Only for words that are not there.
    Missing,
    /// Only words that are more common.
    Popular,
    Always,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Distance {
    Internal,
    Swaps,
    Levenshtein,
    JaroWinkler,
    Pairs,
}

/// How to find other spellings.
#[derive(Clone, Debug)]
struct Speller {
    field: usize,
    when: When,
    distance: Distance,
    /// The least score.
    accuracy: f64,
    edits: u32,
    inspections: usize,
    /// Words that more documents than this have are right, as a number or as a part of all.
    most: f64,
    /// How many documents a spelling must have, likewise.
    least: f64,
    prefix: usize,
    shortest: usize,
}

const SPELLER: [&str; 10] = [
    "field",
    "suggest_mode",
    "string_distance",
    "accuracy",
    "max_edits",
    "max_inspections",
    "max_term_freq",
    "min_doc_freq",
    "prefix_length",
    "min_word_length",
];

/// A word that is spelled differently.
#[derive(Clone, Debug, PartialEq)]
struct Spelling {
    term: String,
    score: f64,
    documents: i64,
}

fn text_field(context: &Context, options: &Object) -> Result<usize> {
    let name = options.get("field").map(|name| text(name, "field"));
    let name = name.unwrap_or_else(|| Err(Error::illegal("the required field option is missing")));
    let name = name?;
    match context.index.field(&name) {
        Some((i, field)) if matches!(field.typ, FieldType::Text(_) | FieldType::Keyword(_)) => {
            Ok(i)
        }
        Some((_, field)) => Err(Error::illegal(format!(
            "no suggestions for the field [{name}] of the type [{}]",
            field.type_name()
        ))),
        None => Err(Error::illegal(format!(
            "no mapping found for field [{name}]"
        ))),
    }
}

/// The analyzer for the text of a request.
fn analyzer(context: &Context, options: &Object, field: usize) -> Result<Option<Analyzer>> {
    if let Some(name) = options.get("analyzer") {
        return Ok(Some(context.analyzer(&text(name, "analyzer")?)?));
    }
    Ok(match &context.index.fields[field].typ {
        FieldType::Text(options) => Some(options.search.clone()),
        FieldType::Keyword(keyword) => keyword.normalizer.clone(),
        _ => None,
    })
}

fn tokens(analyzer: Option<&Analyzer>, text: &str) -> Vec<Token> {
    match analyzer {
        Some(analyzer) => analyzer.tokens(text),
        None => vec![Token {
            term: text.into(),
            span: 0..text.len(),
            position: 0,
            position_length: 1,
            kind: "word",
        }],
    }
}

impl Speller {
    fn parse(context: &Context, options: &Object) -> Result<Self> {
        let real = |key: &str, default| options.get(key).map_or(Ok(default), |x| number(x, key));
        let whole = |key: &str, default| options.get(key).map_or(Ok(default), |x| count(x, key));
        let string = |key: &str| options.get(key).map(|x| text(x, key)).transpose();
        let edits = whole("max_edits", 2)?;
        if !(1..=2).contains(&edits) {
            return Err(Error::illegal("maxEdits must be between 1 and 2"));
        }
        Ok(Speller {
            field: text_field(context, options)?,
            when: match string("suggest_mode")?.as_deref() {
                None | Some("missing") => When::Missing,
                Some("popular") => When::Popular,
                Some("always") => When::Always,
                Some(other) => {
                    return Err(Error::illegal(format!("Illegal suggest mode {other}")));
                }
            },
            distance: match string("string_distance")?.as_deref() {
                None | Some("internal") => Distance::Internal,
                Some("damerau_levenshtein") => Distance::Swaps,
                Some("levenshtein") => Distance::Levenshtein,
                Some("jaro_winkler") => Distance::JaroWinkler,
                Some("ngram") => Distance::Pairs,
                Some(other) => {
                    return Err(Error::illegal(format!("Illegal distance option {other}")));
                }
            },
            accuracy: real("accuracy", 0.5)?,
            edits: u32::try_from(edits).expect("it is small"),
            inspections: whole("max_inspections", MAX_INSPECTIONS)?,
            most: real("max_term_freq", 0.01)?,
            least: real("min_doc_freq", 0.0)?,
            prefix: whole("prefix_length", 1)?,
            shortest: whole("min_word_length", 4)?,
        })
    }

    /// Other spellings for each word, best first.
    async fn spell(
        &self,
        reader: Reader<'_>,
        words: &[String],
        size: usize,
        by_frequency: bool,
    ) -> Result<Vec<Vec<Spelling>>> {
        let terms: Vec<Term> = words
            .iter()
            .map(|word| (self.field, word.clone()))
            .collect();
        let (all, known) = reader.frequencies(&terms).await?;
        #[allow(clippy::as_conversions)]
        let part = |x: f64| if x >= 1.0 { x } else { x * all as f64 };
        // For each word, how many documents its spellings must have more than.
        let mut wanted: BTreeMap<&str, i64> = BTreeMap::new();
        for term in &terms {
            let documents = known.get(term).map_or(0, |frequency| frequency.documents);
            #[allow(clippy::as_conversions)]
            let skip = term.1.chars().count() < self.shortest
                || self.when == When::Missing && documents > 0
                || documents as f64 > part(self.most).ceil();
            if skip {
                continue;
            }
            let than_word = if self.when == When::Popular {
                documents
            } else {
                0
            };
            #[allow(clippy::as_conversions)]
            let least = match self.least {
                x if x >= 1.0 => x as i64,
                x if x > 0.0 => part(x) as i64 - 1,
                _ => 0,
            };
            wanted.insert(&term.1, than_word.max(least));
        }
        if wanted.is_empty() {
            return Ok(vec![vec![]; words.len()]);
        }
        let mut builder = reader.builder();
        let frequency = builder.read("frequency", FREQUENCY);
        for (i, (word, documents)) in wanted.iter().enumerate() {
            let prefix = self.prefix.min(word.chars().count());
            let pattern = Pattern::Fuzzy {
                text: word.to_string(),
                distance: self.edits,
                prefix: u32::try_from(prefix).unwrap_or(u32::MAX),
                transpositions: true,
            };
            let pattern = (self.field, &pattern, Value::Int(*documents));
            let found = builder.terms([pattern], "int");
            builder.output(
                &format!("near{i}"),
                "(List(int), int)",
                format!(
                    "{found} | map((f, (t, _, least)) -> ((f, t), least)) \
                     | join({frequency}, ((_, t), (least, n)) -> (t, (least, n))) \
                     | filter((_, (least, n)) -> (n, least) gt) | map((t, (_, n)) -> (t, n))"
                ),
            );
        }
        let answer = reader.ask(builder).await?;
        let mut found: BTreeMap<&str, Vec<Spelling>> = BTreeMap::new();
        for (i, word) in wanted.keys().enumerate() {
            let mut near = vec![];
            for (term, documents, _) in rows(&answer, &format!("near{i}")) {
                let term = term.text()?.to_string();
                if term != *word {
                    near.push((edits(word, &term), term, documents.int()?));
                }
            }
            found.insert(word, self.choose(word, near, size, by_frequency));
        }
        let of = |word: &String| found.get(word.as_str()).cloned().unwrap_or_default();
        Ok(words.iter().map(of).collect())
    }

    /// Picks the best of some terms, which have their number of edits and of documents.
    fn choose(
        &self,
        word: &str,
        near: Vec<(u32, String, i64)>,
        size: usize,
        by_frequency: bool,
    ) -> Vec<Spelling> {
        let inspections = size * self.inspections;
        let length = word.chars().count();
        // The best with one edit crowd out all others if there are enough of them.
        let round = |most: u32| {
            let mut round = vec![];
            for (edits, term, documents) in near.iter().filter(|(edits, _, _)| *edits <= most) {
                let shorter = length.min(term.chars().count());
                #[allow(clippy::as_conversions)]
                let closeness = 1.0 - *edits as f32 / shorter as f32;
                let score = match self.distance {
                    Distance::Internal => f64::from(closeness),
                    Distance::Swaps => relative(shorter, edits_unlimited(word, term, true)),
                    Distance::Levenshtein => {
                        let longer = length.max(term.chars().count());
                        relative(longer, edits_unlimited(word, term, false))
                    }
                    Distance::JaroWinkler => jaro_winkler(word, term),
                    Distance::Pairs => pairs(word, term),
                };
                if score >= self.accuracy {
                    let spelling = Spelling {
                        term: term.clone(),
                        score,
                        documents: *documents,
                    };
                    round.push((closeness, spelling));
                }
            }
            round.sort_by(|(a, x), (b, y)| b.total_cmp(a).then_with(|| x.term.cmp(&y.term)));
            round.truncate(inspections);
            round.into_iter().map(|(_, spelling)| spelling)
        };
        let mut chosen: Vec<_> = round(1).collect();
        if self.edits > 1 && chosen.len() < inspections {
            for spelling in round(self.edits) {
                if !chosen.contains(&spelling) {
                    chosen.push(spelling);
                }
            }
        }
        chosen.sort_by(|a, b| {
            let score = b.score.total_cmp(&a.score);
            let documents = b.documents.cmp(&a.documents);
            let first = match by_frequency {
                true => documents.then(score),
                false => score.then(documents),
            };
            first.then_with(|| a.term.cmp(&b.term))
        });
        chosen.truncate(size);
        chosen
    }
}

/// How many characters to change, add, leave out or swap to get from one word to the other.
fn edits(a: &str, b: &str) -> u32 {
    u32::try_from(edits_unlimited(a, b, true)).unwrap_or(u32::MAX)
}

fn edits_unlimited(a: &str, b: &str, swaps: bool) -> usize {
    let (a, b): (Vec<_>, Vec<_>) = (a.chars().collect(), b.chars().collect());
    let mut before = vec![];
    let mut last: Vec<_> = (0..=b.len()).collect();
    for i in 1..=a.len() {
        let mut row = vec![i];
        for j in 1..=b.len() {
            let change = usize::from(a[i - 1] != b[j - 1]);
            let mut least = (last[j - 1] + change).min(last[j] + 1).min(row[j - 1] + 1);
            if swaps && i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                let two: &Vec<usize> = &before;
                least = least.min(two[j - 2] + 1);
            }
            row.push(least);
        }
        before = std::mem::replace(&mut last, row);
    }
    last[b.len()]
}

#[allow(clippy::as_conversions)]
fn relative(length: usize, edits: usize) -> f64 {
    f64::from(1.0 - edits as f32 / length.max(1) as f32)
}

/// The similarity of the same name, with Lucene's threshold of 0.7 for the bonus.
#[allow(clippy::as_conversions)]
fn jaro_winkler(a: &str, b: &str) -> f64 {
    let (a, b): (Vec<_>, Vec<_>) = (a.chars().collect(), b.chars().collect());
    let (long, short) = if a.len() > b.len() {
        (&a, &b)
    } else {
        (&b, &a)
    };
    let range = (long.len() / 2).saturating_sub(1);
    let mut used = vec![false; long.len()];
    let mut from_short = vec![];
    for (i, c) in short.iter().enumerate() {
        let reach = i.saturating_sub(range)..(i + range + 1).min(long.len());
        for j in reach {
            if !used[j] && long[j] == *c {
                used[j] = true;
                from_short.push(*c);
                break;
            }
        }
    }
    let same = from_short.len() as f32;
    if from_short.is_empty() {
        return 0.0;
    }
    let from_long = long.iter().zip(&used).filter(|(_, used)| **used);
    let moved = from_long.zip(&from_short).filter(|((a, _), b)| *a != *b);
    let moved = (moved.count() / 2) as f32;
    let start = a.iter().zip(&b).take_while(|(a, b)| a == b).count() as f32;
    let jaro = (same / a.len() as f32 + same / b.len() as f32 + (same - moved) / same) / 3.0;
    f64::from(match jaro < 0.7 {
        true => jaro,
        false => jaro + (1.0 / long.len() as f32).min(0.1) * start * (1.0 - jaro),
    })
}

/// Lucene's `NGramDistance` with pairs of characters.
#[allow(clippy::as_conversions)]
fn pairs(a: &str, b: &str) -> f64 {
    let (a, b): (Vec<_>, Vec<_>) = (a.chars().collect(), b.chars().collect());
    if a.is_empty() || b.is_empty() {
        return if a.len() == b.len() { 1.0 } else { 0.0 };
    }
    if a.len() < 2 || b.len() < 2 {
        let same = a.iter().zip(&b).filter(|(a, b)| a == b).count();
        return f64::from(same as f32 / a.len().max(b.len()) as f32);
    }
    // A pair at the start has nothing for its first character, and that counts for less.
    let padded = |x: &[char]| [&['\0'], x].concat();
    let (pa, pb) = (padded(&a), padded(&b));
    let mut last: Vec<f32> = (0..=a.len()).map(|i| i as f32).collect();
    for j in 1..=b.len() {
        let mut row = vec![j as f32];
        for i in 1..=a.len() {
            let mut size = 2;
            let mut cost = 0;
            for k in 0..2 {
                let (x, y) = (pa[i - 1 + k], pb[j - 1 + k]);
                if x != y {
                    cost += 1;
                } else if x == '\0' {
                    size -= 1;
                }
            }
            let change = cost as f32 / size as f32;
            let least = (row[i - 1] + 1.0).min(last[i] + 1.0);
            row.push(least.min(last[i - 1] + change));
        }
        last = row;
    }
    f64::from(1.0 - last[a.len()] / a.len().max(b.len()) as f32)
}

/// The number of characters before a byte, as Java counts them.
fn units(text: &str, end: usize) -> usize {
    text[..end].encode_utf16().count()
}

async fn words(
    reader: Reader<'_>,
    context: &Context<'_>,
    options: &Object,
    text_: &str,
) -> Result<Vec<Json>> {
    known(
        options,
        "term",
        &[&SPELLER[..], &["analyzer", "size", "shard_size", "sort"]].concat(),
    )?;
    let speller = Speller::parse(context, options)?;
    let size = options.get("size").map_or(Ok(5), |x| count(x, "size"))?;
    let considered = options.get("shard_size");
    let considered = considered.map_or(Ok(size.max(5)), |x| count(x, "shard_size"))?;
    let by_frequency = match options.get("sort").map(|x| text(x, "sort")).transpose()? {
        None => false,
        Some(sort) if sort == "score" => false,
        Some(sort) if sort == "frequency" => true,
        Some(sort) => return Err(Error::illegal(format!("Illegal suggest sort {sort}"))),
    };
    let analyzer = analyzer(context, options, speller.field)?;
    let tokens = tokens(analyzer.as_ref(), text_);
    if tokens.len() > MAX_WORDS {
        return Err(Error::illegal(format!(
            "the text has {} words, and the limit is {MAX_WORDS}",
            tokens.len()
        )));
    }
    let terms: Vec<_> = tokens.iter().map(|token| token.term.clone()).collect();
    let spellings = speller
        .spell(reader, &terms, considered, by_frequency)
        .await?;
    let entries = tokens.iter().zip(spellings).map(|(token, spellings)| {
        let options = spellings.iter().take(size).map(|spelling| {
            json!({
                "text": spelling.term,
                "score": single_precision(spelling.score),
                "freq": spelling.documents,
            })
        });
        let start = units(text_, token.span.start);
        json!({
            "text": token.term,
            "offset": start,
            "length": units(text_, token.span.end) - start,
            "options": options.collect::<Vec<_>>(),
        })
    });
    Ok(entries.collect())
}

/// A word that could be at a place of a phrase.
#[derive(Clone, Debug, PartialEq)]
struct Candidate {
    term: String,
    /// How often it is in the field that spellings come from.
    occurrences: i64,
    /// How close it is to what the user wrote.
    closeness: f64,
    score: f64,
    own: bool,
}

#[derive(Clone, Copy, Debug)]
enum Smoothing {
    Backoff { discount: f64 },
    Laplace { alpha: f64 },
    Linear { three: f64, two: f64, one: f64 },
}

impl Smoothing {
    fn parse(json: Option<&Json>) -> Result<Self> {
        let Some(json) = json else {
            return Ok(Smoothing::Backoff { discount: 0.4 });
        };
        let (kind, body) = crate::query::single(json, "smoothing")?;
        let options = object(body, kind)?;
        let get = |key: &str| options.get(key).map(|x| number(x, key)).transpose();
        Ok(match kind {
            "stupid_backoff" => {
                known(options, kind, &["discount"])?;
                Smoothing::Backoff {
                    discount: get("discount")?.unwrap_or(0.4),
                }
            }
            "laplace" => {
                known(options, kind, &["alpha"])?;
                Smoothing::Laplace {
                    alpha: get("alpha")?.unwrap_or(0.5),
                }
            }
            "linear" => {
                let keys = ["trigram_lambda", "bigram_lambda", "unigram_lambda"];
                known(options, kind, &keys)?;
                let (three, two, one) = (get(keys[0])?, get(keys[1])?, get(keys[2])?);
                let missing = || Error::illegal("a lambda of the linear smoothing is missing");
                let three = three.ok_or_else(missing)?;
                let two = two.ok_or_else(missing)?;
                let one = one.ok_or_else(missing)?;
                if (three + two + one - 1.0).abs() > 0.001 {
                    return Err(Error::illegal("linear smoothing lambdas must sum to 1"));
                }
                Smoothing::Linear { three, two, one }
            }
            _ => {
                return Err(Error::illegal(format!("unknown smoothing model [{kind}]")));
            }
        })
    }
}

/// Scores sequences of words by how often they are in a field.
struct Scorer<'a> {
    field: usize,
    size: Size,
    known: BTreeMap<Term, Frequency>,
    separator: &'a str,
    smoothing: Smoothing,
    /// How likely a word that is there is right.
    likelihood: f64,
    gram: usize,
}

impl Scorer<'_> {
    #[allow(clippy::as_conversions)]
    fn frequency(&self, words: &[&Candidate]) -> f64 {
        let term = joined(words, self.separator);
        let found = self.known.get(&(self.field, term));
        found.map_or(0.0, |frequency| frequency.occurrences as f64)
    }

    #[allow(clippy::as_conversions)]
    fn one(&self, word: &Candidate) -> f64 {
        let all = self.size.occurrences as f64 + self.size.terms as f64;
        (1.0 + self.frequency(&[word])) / all
    }

    #[allow(clippy::as_conversions)]
    fn two(&self, word: &Candidate, before: &Candidate) -> f64 {
        let times = self.frequency(&[before, word]);
        let first = before.occurrences as f64;
        match self.smoothing {
            Smoothing::Backoff { discount } if times < 1.0 => discount * self.one(word),
            Smoothing::Backoff { .. } => times / (first + 1e-11),
            Smoothing::Laplace { alpha } => {
                (alpha + times) / (first + alpha * self.size.terms as f64)
            }
            Smoothing::Linear { one, .. } if times < 1.0 => one * self.one(word),
            Smoothing::Linear { two, one, .. } => {
                two * (times / (0.5 + first)) + one * self.one(word)
            }
        }
    }

    #[allow(clippy::as_conversions)]
    fn three(&self, word: &Candidate, before: &Candidate, first: &Candidate) -> f64 {
        let pair = self.frequency(&[before, word]);
        let all = self.frequency(&[first, before, word]);
        match self.smoothing {
            Smoothing::Backoff { discount } if pair < 1.0 => discount * self.one(word),
            Smoothing::Backoff { discount } if all < 1.0 => {
                discount * (pair / (before.occurrences as f64 + 1e-11))
            }
            Smoothing::Backoff { .. } => all / (pair + 1e-11),
            Smoothing::Laplace { alpha } => (alpha + all) / (pair + alpha * self.size.terms as f64),
            Smoothing::Linear { .. } if all < 1.0 => self.two(word, before),
            Smoothing::Linear { three, .. } => {
                three * (all / (1.0 + pair)) + self.two(word, before)
            }
        }
    }

    /// What the last word of a path adds to its score.
    fn step(&self, path: &[&Candidate]) -> f64 {
        let (word, before) = path.split_last().expect("it has a word");
        let channel = match word.closeness {
            1.0 => self.likelihood,
            closeness => closeness,
        };
        let score = match before {
            [] => self.one(word),
            _ if self.gram == 1 => self.one(word),
            [.., last] if before.len() == 1 || self.gram == 2 => self.two(word, last),
            [.., first, last] => self.three(word, last, first),
            [_] => unreachable!("covered above"),
        };
        (channel * score).log10()
    }
}

fn joined(words: &[&Candidate], separator: &str) -> String {
    let words: Vec<_> = words.iter().map(|word| word.term.as_str()).collect();
    words.join(separator)
}

/// Collects the best ways to pick a word for each place.
struct Paths<'a> {
    scorer: &'a Scorer<'a>,
    places: &'a [Vec<Candidate>],
    cutoff: f64,
    most: usize,
    best: Vec<(f64, Vec<&'a Candidate>)>,
}

impl<'a> Paths<'a> {
    fn walk(&mut self, path: &mut Vec<&'a Candidate>, score: f64, errors: usize) {
        let Some(place) = self.places.get(path.len()) else {
            let score = score.exp();
            if score > self.cutoff {
                self.best.push((score, path.clone()));
                if self.best.len() > 4 * self.most {
                    self.cut();
                }
            }
            return;
        };
        // The first candidate is what the user wrote.
        let choices = if errors > 0 { place.len() } else { 1 };
        for (i, candidate) in place[..choices].iter().enumerate() {
            path.push(candidate);
            let score = score + self.scorer.step(path);
            self.walk(path, score, errors - usize::from(i > 0));
            path.pop();
        }
    }

    fn cut(&mut self) {
        self.best.sort_by(|(a, x), (b, y)| {
            let terms = |path: &[&'a Candidate]| -> Vec<&'a str> {
                path.iter().map(|word| word.term.as_str()).collect()
            };
            b.total_cmp(a).then_with(|| terms(y).cmp(&terms(x)))
        });
        self.best.truncate(self.most);
    }
}

async fn phrase(
    reader: Reader<'_>,
    context: &Context<'_>,
    options: &Object,
    text_: &str,
) -> Result<Vec<Json>> {
    let keys = [
        "field",
        "analyzer",
        "size",
        "shard_size",
        "gram_size",
        "real_word_error_likelihood",
        "confidence",
        "max_errors",
        "separator",
        "force_unigrams",
        "token_limit",
        "highlight",
        "direct_generator",
        "smoothing",
        "collate",
    ];
    known(options, "phrase", &keys)?;
    let field = text_field(context, options)?;
    let real = |key: &str, default| options.get(key).map_or(Ok(default), |x| number(x, key));
    let whole = |key: &str, default| options.get(key).map_or(Ok(default), |x| count(x, key));
    let size = whole("size", 5)?;
    let considered = whole("shard_size", size.max(5))?;
    let likelihood = real("real_word_error_likelihood", 0.95)?;
    let confidence = real("confidence", 1.0)?;
    let errors = real("max_errors", 1.0)?;
    let limit = whole("token_limit", 10)?;
    if likelihood <= 0.0 || confidence < 0.0 || errors <= 0.0 {
        return Err(Error::illegal(
            "[real_word_error_likelihood] and [max_errors] must be positive, and [confidence] \
             must not be negative",
        ));
    }
    let separator = options.get("separator").map(|x| text(x, "separator"));
    let separator = separator.transpose()?.unwrap_or_else(|| " ".into());
    let analyzer = analyzer(context, options, field)?;
    // Longer tokens are of the shingles that the scores need.
    let longest = tokens(analyzer.as_ref(), "one two three four five")
        .iter()
        .map(|token| token.position_length)
        .max();
    let gram = whole("gram_size", longest.unwrap_or(1).max(1))?;
    let unigrams = options.get("force_unigrams");
    let unigrams = unigrams.map_or(Ok(true), |x| flag(x, "force_unigrams"))?;
    let whole_text = |options: Vec<Json>| {
        vec![json!({
            "text": text_,
            "offset": 0,
            "length": units(text_, text_.len()),
            "options": options,
        })]
    };
    let mut written: Vec<String> = tokens(analyzer.as_ref(), text_)
        .into_iter()
        .filter(|token| !unigrams || token.position_length == 1)
        .map(|token| token.term)
        .collect();
    if written.is_empty() || written.len() >= limit.min(MAX_WORDS) {
        return Ok(whole_text(vec![]));
    }

    let mut generators = vec![];
    let given = options.get("direct_generator");
    for json in given.map_or(&[][..], crate::query::many) {
        let options = object(json, "direct_generator")?;
        let own = ["size", "pre_filter", "post_filter"];
        known(options, "direct_generator", &[&SPELLER[..], &own].concat())?;
        let size = options.get("size").map_or(Ok(5), |x| count(x, "size"))?;
        let filter = |key: &str| {
            let name = options.get(key).map(|name| text(name, key)).transpose()?;
            name.map(|name| context.analyzer(&name)).transpose()
        };
        let filters = (filter("pre_filter")?, filter("post_filter")?);
        generators.push((Speller::parse(context, options)?, size, filters));
    }
    if generators.is_empty() {
        let mut own = Object::new();
        own.insert("field".into(), options["field"].clone());
        generators.push((Speller::parse(context, &own)?, 5, (None, None)));
    }

    // Finds what else could be at each place.
    let mut near: Vec<Vec<(usize, String, f64)>> = vec![vec![]; written.len()];
    for (speller, size, (before, after)) in &generators {
        let words: Vec<_> = written
            .iter()
            .map(|word| match before {
                Some(filter) => {
                    let token = filter.tokens(word).into_iter().next();
                    token.map_or_else(|| word.clone(), |token| token.term)
                }
                None => word.clone(),
            })
            .collect();
        let found = speller.spell(reader, &words, *size, false).await?;
        for (near, spellings) in near.iter_mut().zip(found) {
            for spelling in spellings {
                let terms = match after {
                    Some(filter) => {
                        let tokens = filter.tokens(&spelling.term).into_iter();
                        tokens.map(|token| token.term).collect()
                    }
                    None => vec![spelling.term],
                };
                for term in terms {
                    near.push((speller.field, term, spelling.score));
                }
            }
        }
    }
    let first = generators[0].0.field;
    let mut sizes = BTreeMap::new();
    let sources: BTreeSet<_> = near.iter().flatten().map(|(field, _, _)| *field).collect();
    for i in sources.into_iter().chain([first, field]) {
        if let std::collections::btree_map::Entry::Vacant(entry) = sizes.entry(i) {
            entry.insert(reader.size(i).await?);
        }
    }
    let mut terms: BTreeSet<Term> = written.iter().map(|word| (first, word.clone())).collect();
    terms.extend(near.iter().flatten().map(|(i, term, _)| (*i, term.clone())));
    let (_, known_terms) = reader.frequencies(&terms).await?;
    let candidate = |i: usize, term: String, closeness: f64, own: bool| {
        let occurrences = known_terms.get(&(i, term.clone()));
        let occurrences = occurrences.map_or(0, |frequency| frequency.occurrences);
        #[allow(clippy::as_conversions)]
        let (times, all) = (occurrences as f64, sizes[&i].occurrences as f64);
        Candidate {
            term,
            occurrences,
            closeness,
            score: closeness * ((times + 1.0) / (all + 1.0)),
            own,
        }
    };
    let mut places = vec![];
    for (word, near) in written.drain(..).zip(near) {
        let mut others: Vec<Candidate> = vec![];
        for (i, term, closeness) in near {
            let candidate = candidate(i, term, closeness, false);
            if candidate.occurrences == 0 || candidate.term == word {
                continue;
            }
            match others.iter_mut().find(|other| other.term == candidate.term) {
                Some(other) if other.score < candidate.score => *other = candidate,
                Some(_) => (),
                None => others.push(candidate),
            }
        }
        others.sort_by(|a, b| {
            let score = b.score.total_cmp(&a.score);
            score.then_with(|| a.term.cmp(&b.term))
        });
        others.truncate(considered);
        let mut place = vec![candidate(first, word, 1.0, true)];
        place.extend(others);
        places.push(place);
    }

    // Looks up all sequences that a path can have.
    let mut terms: BTreeSet<Term> = BTreeSet::new();
    for (i, place) in places.iter().enumerate() {
        for word in place {
            terms.insert((field, joined(&[word], &separator)));
            for before in places[..i]
                .last()
                .filter(|_| gram > 1)
                .into_iter()
                .flatten()
            {
                terms.insert((field, joined(&[before, word], &separator)));
                let first = i.checked_sub(2).filter(|_| gram > 2);
                for first in first.map(|i| &places[i]).into_iter().flatten() {
                    terms.insert((field, joined(&[first, before, word], &separator)));
                }
            }
        }
    }
    let (_, known_terms) = reader.frequencies(&terms).await?;
    let scorer = Scorer {
        field,
        size: sizes[&field],
        known: known_terms,
        separator: &separator,
        smoothing: Smoothing::parse(options.get("smoothing"))?,
        likelihood,
        gram,
    };
    let mut path = vec![];
    let mut own = 0.0;
    for place in &places {
        path.push(&place[0]);
        own += scorer.step(&path);
    }
    let cutoff = match confidence > 0.0 {
        true => own.exp() * confidence,
        false => f64::MIN_POSITIVE,
    };
    #[allow(clippy::as_conversions)]
    let errors = match errors >= 1.0 {
        true => errors as usize,
        false => ((errors * places.len() as f64).round() as usize).max(1),
    };
    let mut paths = Paths {
        scorer: &scorer,
        places: &places,
        cutoff,
        most: considered,
        best: vec![],
    };
    paths.walk(&mut vec![], 0.0, errors.min(places.len()));
    paths.cut();

    let tags = match options.get("highlight") {
        None => None,
        Some(json) => {
            let options = object(json, "highlight")?;
            known(options, "highlight", &["pre_tag", "post_tag"])?;
            let tag = |key: &str| text(options.get(key).unwrap_or(&Json::Null), key);
            Some((tag("pre_tag")?, tag("post_tag")?))
        }
    };
    let mut found = vec![];
    for (score, path) in paths.best.iter().take(size) {
        let words: Vec<_> = path.iter().map(|word| word.term.as_str()).collect();
        let mut option = json!({"text": words.join(" "), "score": single_precision(*score)});
        if let Some((before, after)) = &tags {
            let marked = path.iter().enumerate().map(|(i, word)| {
                let starts = !word.own && (i == 0 || path[i - 1].own);
                let ends = !word.own && path.get(i + 1).is_none_or(|next| next.own);
                let mark = |there: bool, tag: &str| if there { tag.to_string() } else { "".into() };
                format!("{}{}{}", mark(starts, before), word.term, mark(ends, after))
            });
            option["highlighted"] = json!(marked.collect::<Vec<_>>().join(" "));
        }
        found.push(option);
    }
    if let Some(json) = options.get("collate") {
        found = collate(reader, context, json, found).await?;
    }
    Ok(whole_text(found))
}

/// Leaves out phrases for which a query finds nothing, or says which those are.
async fn collate(
    reader: Reader<'_>,
    context: &Context<'_>,
    json: &Json,
    found: Vec<Json>,
) -> Result<Vec<Json>> {
    let options = object(json, "collate")?;
    known(options, "collate", &["query", "params", "prune"])?;
    let prune = options.get("prune");
    let prune = prune.map_or(Ok(false), |x| flag(x, "prune"))?;
    let query = object(options.get("query").unwrap_or(&Json::Null), "query")?;
    let empty = json!({});
    let params = object(options.get("params").unwrap_or(&empty), "params")?;
    let checks = found.into_iter().map(async |mut option| {
        let mut request = query.clone();
        let mut params = params.clone();
        params.insert("suggestion".into(), option["text"].clone());
        request.insert("params".into(), Json::Object(params));
        let query = crate::template::render(&request)?;
        let body = json!({"query": query, "size": 0});
        let body = object(&body, "query")?;
        let search = Search::parse(reader.number, reader.index, body, context.now)?;
        let matches = search.run(reader.host, reader.at).await?.total > 0;
        if prune {
            option["collate_match"] = json!(matches);
        }
        Ok::<_, Error>((option, matches))
    });
    let checked = try_join_all(checks).await?.into_iter();
    let kept = checked.filter(|(_, matches)| prune || *matches);
    Ok(kept.map(|(option, _)| option).collect())
}

/// What a `completion` field makes of a text.
fn normal(analyzer: &Analyzer, text: &str) -> String {
    let token = analyzer.tokens(text).into_iter().next();
    token.map_or(String::new(), |token| token.term)
}

async fn complete(
    reader: Reader<'_>,
    context: &Context<'_>,
    options: &Object,
    source: &Filter,
    given: &str,
    is_regex: bool,
) -> Result<Vec<Json>> {
    let keys = [
        "field",
        "size",
        "shard_size",
        "skip_duplicates",
        "fuzzy",
        "regex",
        "contexts",
        "analyzer",
        "_source",
    ];
    known(options, "completion", &keys)?;
    for key in ["contexts", "analyzer"] {
        if options.contains_key(key) {
            return Err(Error::unsupported(format!("[{key}] of a [completion]")));
        }
    }
    let i = text_field(context, options)?;
    let field = &context.index.fields[i];
    let normalizer = match &field.typ {
        FieldType::Keyword(keyword) if keyword.kind == KeywordKind::Completion => {
            keyword.normalizer.as_ref().expect("these have one")
        }
        _ => {
            return Err(Error::illegal(format!(
                "Field [{}] is not a completion suggest field",
                field.name
            )));
        }
    };
    let (weight, _) = context
        .index
        .field(&format!("{}#weight", field.name))
        .expect("every such field has one");
    let size = options.get("size").map_or(Ok(5), |x| count(x, "size"))?;
    let unique = options.get("skip_duplicates");
    let unique = unique.map_or(Ok(false), |x| flag(x, "skip_duplicates"))?;

    let start = normal(normalizer, given);
    let fuzzy = options.get("fuzzy").filter(|x| **x != json!(false));
    // Each pattern comes with what its matches score, as a multiple of their weights.
    let mut patterns = vec![];
    if is_regex {
        let empty = json!({});
        let options = object(options.get("regex").unwrap_or(&empty), "regex")?;
        known(options, "regex", &["flags", "max_determinized_states"])?;
        if options.contains_key("flags") {
            return Err(Error::unsupported("[flags] of a [completion]"));
        }
        let states = options.get("max_determinized_states");
        let states = states.map_or(Ok(10_000), |x| count(x, "max_determinized_states"))?;
        patterns.push(Pattern::Regexp {
            pattern: format!("({given}).*"),
            flags: crate::query::operators("ALL")?,
            fold: false,
            max_states: u32::try_from(states).unwrap_or(u32::MAX),
        });
    } else if start.is_empty() {
        return Ok(vec![entry(given, vec![])]);
    } else {
        patterns.push(Pattern::Prefix {
            text: start.clone(),
            fold: false,
        });
    }
    let typed = start.chars().count();
    let mut distance = 0;
    let mut exact = 1;
    if let Some(json) = fuzzy.filter(|_| !is_regex) {
        let empty = Object::new();
        let options = json.as_object().unwrap_or(&empty);
        let keys = [
            "fuzziness",
            "transpositions",
            "min_length",
            "prefix_length",
            "unicode_aware",
            "max_determinized_states",
        ];
        known(options, "fuzzy", &keys)?;
        let whole = |key: &str, default| options.get(key).map_or(Ok(default), |x| count(x, key));
        if options.get("transpositions") == Some(&json!(false)) {
            return Err(Error::unsupported("[transpositions] of a [completion]"));
        }
        exact = whole("prefix_length", 1)?;
        if typed >= whole("min_length", 3)? {
            let fuzziness = options.get("fuzziness").unwrap_or(&Json::Null);
            let fuzziness = match fuzziness {
                Json::Null => Fuzziness::default(),
                json => Fuzziness::parse(json)?,
            };
            if let Pattern::Fuzzy { distance: n, .. } = fuzziness.pattern(&start, 0, true) {
                distance = n;
            }
        }
    }
    let rounds = if distance > 0 { typed } else { 0 };

    let test = |pattern: &Pattern| crate::compile::matches(pattern);
    let mut tests = vec![];
    if rounds == 0 {
        tests.extend(patterns.iter().map(&test));
    } else {
        // The score is the weight times the number of characters that agree from the start, so the
        // best ones are among the best of those that agree for so many characters or more.
        for same in exact.max(1)..=rounds {
            let agrees: String = start.chars().take(same).collect();
            let agrees = test(&Pattern::Prefix {
                text: agrees,
                fold: false,
            });
            let lengths = typed.saturating_sub(usize::try_from(distance).unwrap_or(0));
            let lengths = lengths.max(1)..=typed + usize::try_from(distance).unwrap_or(0);
            let near = lengths.map(|length| {
                // What the user typed is near the start of the value.
                let near = test(&Pattern::Fuzzy {
                    text: start.clone(),
                    distance,
                    prefix: u32::try_from(exact).unwrap_or(u32::MAX),
                    transpositions: true,
                });
                format!("let t = ((0, (t len, {length}) min) range, t) gather in {near}")
            });
            let near = near
                .reduce(|a, b| format!("({a}, {b}) or"))
                .expect("not empty");
            tests.push(format!("({agrees}, {near}) and"));
        }
    }
    let matcher = patterns.pop().expect("there is one");
    let matcher = mz_search_functions::pattern::Matcher::new(&matcher).map_err(Error::illegal)?;
    let score = |value: &str, weight: f64| {
        let value = normal(normalizer, value);
        if rounds == 0 {
            return (matcher.matches(value.as_bytes()) > 0.0).then_some(weight);
        }
        let same = value.chars().zip(start.chars());
        let same = same.take_while(|(a, b)| a == b).count();
        let letters: Vec<_> = value.chars().collect();
        let near = (0..=letters.len()).any(|end| {
            let part: String = letters[..end].iter().collect();
            edits(&start, &part) <= distance
        });
        let count = u32::try_from(same).unwrap_or(u32::MAX);
        let least = exact.min(typed);
        (near && same >= least).then(|| weight.max(1.0) * f64::from(count.max(1)))
    };
    let mut most = (size * 2).max(10);
    let options = loop {
        let mut builder = reader.builder();
        let column = builder.column(i);
        let weights = builder.column(weight);
        let docs = builder.read("docs", DOCS);
        // The values of a document can have weights of their own, which only its source connects. Those
        // documents are all looked at.
        let mut found = vec![];
        for test in &tests {
            let rows = builder.define(format!(
                "{column} | map((d, vs) -> (d, vs map (t -> ({test}, t)) filter sort)) \
                 | filter((_, vs) -> vs len) \
                 | join({weights}, (d, (vs, ws)) -> (d, (vs head, ws)))"
            ));
            found.push(builder.define(format!(
                "({rows} | filter((_, (_, ws)) -> (ws len, 2) lt) \
                 | map((d, (t, ws)) -> ((), ((ws len, ws fold_max, 1) select neg, t, d))) \
                 | reduce(limit {most}, (_, vals) -> vals map ((v, _) -> (v, 1))) \
                 | map((_, (_, _, d)) -> (d, ()))) \
                 + ({rows} | filter((_, (_, ws)) -> (ws len, 2) ge) | map((d, _) -> (d, ())))"
            )));
        }
        let all = found.join(" + ");
        builder.output(
            "docs",
            "(int, (List(int), List(int)))",
            format!("({all}) | distinct | join({docs}, (d, (_, doc)) -> (d, doc))"),
        );
        builder.conflicts();
        let answer = reader.ask(builder).await?;

        let mut options = vec![];
        let found = rows(&answer, "docs");
        let all = found.len() < most;
        for (doc, row, _) in found {
            let doc = doc.int()?;
            let [id, json] = row.fields()?;
            let json = crate::source::parse(context.index, json.text()?)?;
            let mut best: Option<(f64, String)> = None;
            for (value, weight) in inputs(&json, field.path()) {
                let Some(score) = score(&value, weight) else {
                    continue;
                };
                let better = best.as_ref().is_none_or(|(other, text)| {
                    score.total_cmp(other).then_with(|| text.cmp(&value)) == Ordering::Greater
                });
                if better {
                    best = Some((score, value));
                }
            }
            options.extend(best.map(|(score, text)| (score, text, doc, id.clone(), json)));
        }
        options.sort_by(|a, b| {
            let score = b.0.total_cmp(&a.0);
            score
                .then_with(|| normal(normalizer, &a.1).cmp(&normal(normalizer, &b.1)))
                .then_with(|| (&a.1, a.2).cmp(&(&b.1, b.2)))
        });
        if unique {
            let mut seen = BTreeSet::new();
            options.retain(|(_, text, ..)| seen.insert(text.clone()));
        }
        if all || options.len() >= size {
            break options;
        }
        // Too many had the same text.
        most *= 8;
    };
    let mut shown = vec![];
    for (score, text, _, id, json) in options.into_iter().take(size) {
        let mut option = json!({
            "text": text,
            "_index": context.index.name,
            "_id": id.text()?,
            "_score": single_precision(score),
        });
        if !source.none {
            option["_source"] = source.apply(&json);
        }
        shown.push(option);
    }
    Ok(vec![entry(given, shown)])
}

fn entry(text: &str, options: Vec<Json>) -> Json {
    json!({"text": text, "offset": 0, "length": units(text, text.len()), "options": options})
}

/// The texts of a `completion` field with their weights.
fn inputs(source: &Json, path: &str) -> Vec<(String, f64)> {
    let mut found = vec![];
    for value in crate::source::values(source, path) {
        match value {
            Json::String(text) => found.push((text.clone(), 1.0)),
            Json::Object(entry) => {
                let weight = entry.get("weight");
                let weight = weight.and_then(|w| w.as_f64().or_else(|| w.as_str()?.parse().ok()));
                let texts = entry.get("input").map_or(&[][..], crate::query::many);
                let texts = texts.iter().filter_map(|text| text.as_str());
                found.extend(texts.map(|text| (text.to_string(), weight.unwrap_or(1.0))));
            }
            _ => (),
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn distances_count_swaps_once() {
        assert_eq!(edits("quikc", "quick"), 1);
        assert_eq!(edits_unlimited("quikc", "quick", false), 2);
        assert_eq!(edits("lazi", "dogs"), 4);
        assert_eq!(edits("", "ab"), 2);
        let close = |a: f64, b: f64| assert!((a - b).abs() < 1e-3, "{a} is not {b}");
        close(jaro_winkler("martha", "marhta"), 0.961);
        close(pairs("same", "same"), 1.0);
    }
}
