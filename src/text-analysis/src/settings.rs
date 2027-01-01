// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Analyzers that the settings of an index define.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::chain::{Chain, Stream};
use crate::char_filter::CharFilter;
use crate::filter::{self, Filter, Shingles, Words};
use crate::grammar::Grammar;
use crate::graph::Synonyms;
use crate::options::Options;
use crate::parts::{self, Limits, MAX_TOKEN_LENGTH, Part};
use crate::tokenizer::{CharSet, Tokenizer};
use crate::{Analyzer, Custom, language};

/// How deep analyzers and filters can refer to others, so that none refers to itself.
const MAX_DEPTH: usize = 10;

/// The most synonyms that one filter has.
const MAX_SYNONYMS: usize = 1_000_000;

/// The name that OpenSearch gives to analyzers that have none.
const CUSTOM: &str = "__custom__";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Analyzer,
    Normalizer,
    Tokenizer,
    Filter,
    CharFilter,
}

impl Kind {
    const ALL: [Kind; 5] = [
        Kind::Analyzer,
        Kind::Normalizer,
        Kind::Tokenizer,
        Kind::Filter,
        Kind::CharFilter,
    ];

    fn name(self) -> &'static str {
        match self {
            Kind::Analyzer => "analyzer",
            Kind::Normalizer => "normalizer",
            Kind::Tokenizer => "tokenizer",
            Kind::Filter => "filter",
            Kind::CharFilter => "char_filter",
        }
    }
}

type Parts = BTreeMap<(Kind, String), Map<String, Value>>;

/// The analyzers of an index and the parts that these consist of, as its settings define them.
#[derive(Clone, Debug)]
pub struct Definitions {
    parts: Parts,
    limits: Limits,
}

impl Default for Definitions {
    /// Has only what is built in.
    fn default() -> Definitions {
        Definitions {
            parts: Parts::new(),
            limits: Limits {
                ngram: 1,
                shingle: 3,
            },
        }
    }
}

impl Definitions {
    /// Takes the object `settings.analysis` of an index. Fails if anything in there is not
    /// supported, whether an analyzer uses it or not.
    pub fn parse(analysis: &Value) -> Result<Definitions, String> {
        let limits = Definitions::default().limits;
        Definitions::parse_with_limits(analysis, limits.ngram, limits.shingle)
    }

    /// As `parse`, for an index that has the settings `max_ngram_diff` and `max_shingle_diff`.
    pub fn parse_with_limits(
        analysis: &Value,
        max_ngram_diff: usize,
        max_shingle_diff: usize,
    ) -> Result<Definitions, String> {
        let limits = Limits {
            ngram: max_ngram_diff,
            shingle: max_shingle_diff,
        };
        let definitions = Definitions::read(analysis, limits)?;
        for (kind, name) in definitions.parts.keys() {
            let mut builder = Builder::new(&definitions);
            match kind {
                Kind::Analyzer => {
                    if name.starts_with('_') {
                        return Err(format!(
                            "analyzer name must not start with '_'. got \"{name}\""
                        ));
                    }
                    if name == "default_index" {
                        return Err("setting [index.analysis.analyzer.default_index] is not \
                                    supported anymore, use [index.analysis.analyzer.default] \
                                    instead"
                            .into());
                    }
                    builder.analyzer(name)?;
                }
                Kind::Normalizer => {
                    builder.normalizer(name)?;
                }
                Kind::Tokenizer => {
                    builder.tokenizer(name)?;
                }
                Kind::Filter => {
                    builder.filter(name, None)?;
                }
                Kind::CharFilter => {
                    builder.char_filter(name)?;
                }
            }
        }
        Ok(definitions)
    }

    fn read(analysis: &Value, limits: Limits) -> Result<Definitions, String> {
        let mut parts = Parts::new();
        let analysis = match nested(analysis) {
            Value::Null => Map::new(),
            Value::Object(analysis) => analysis,
            other => return Err(format!("[analysis] has to be an object, but is [{other}]")),
        };
        for (key, values) in analysis {
            let kind = Kind::ALL.into_iter().find(|kind| kind.name() == key);
            let (Some(kind), Value::Object(values)) = (kind, values) else {
                return Err(format!("unknown setting [index.analysis.{key}]"));
            };
            for (name, value) in values {
                let Value::Object(value) = value else {
                    return Err(format!("unknown setting [index.analysis.{key}.{name}]"));
                };
                parts.insert((kind, name), value);
            }
        }
        Ok(Definitions { parts, limits })
    }

    /// The analyzer with a name, which may be one that is built in.
    pub fn analyzer(&self, name: &str) -> Result<Analyzer, String> {
        if !self.parts.contains_key(&(Kind::Analyzer, name.into())) {
            return built_in(name);
        }
        let mut builder = Builder::new(self);
        let built = builder.analyzer(name)?;
        let definition = json!({"analyzer": name, "settings": builder.settings()});
        Ok(custom(name, definition, built))
    }

    /// The normalizer with a name, which may be `lowercase`. It makes one token of any text.
    pub fn normalizer(&self, name: &str) -> Result<Analyzer, String> {
        if !self.parts.contains_key(&(Kind::Normalizer, name.into())) {
            return match name {
                "lowercase" => Ok(lowercase_normalizer()),
                _ => Err(format!("failed to find normalizer under [{name}]")),
            };
        }
        let mut builder = Builder::new(self);
        let built = builder.normalizer(name)?;
        let definition = json!({"normalizer": name, "settings": builder.settings()});
        Ok(custom(name, definition, built))
    }

    /// The analyzer that a request to `_analyze` describes with `tokenizer`, `filter` and
    /// `char_filter`. These are names or definitions. Without a tokenizer it is a normalizer.
    pub fn custom(&self, request: &Value) -> Result<Analyzer, String> {
        let Value::Object(values) = request else {
            return Err(format!("[{request}] does not define an analyzer"));
        };
        let mut builder = Builder::new(self);
        let built = builder.custom(values)?;
        let definition = json!({"custom": request, "settings": builder.settings()});
        Ok(custom(CUSTOM, definition, built))
    }
}

/// The analyzer that a text from [`Analyzer::definition`] stands for.
pub(crate) fn from_definition(definition: &str) -> Result<Analyzer, String> {
    if definition == "lowercase" {
        return Ok(lowercase_normalizer());
    }
    if !definition.starts_with('{') {
        return built_in(definition);
    }
    let error = |e: &dyn std::fmt::Display| format!("invalid definition of an analyzer: {e}");
    let mut definition: Map<String, Value> =
        serde_json::from_str(definition).map_err(|e| error(&e))?;
    let limits = Limits {
        ngram: usize::MAX,
        shingle: usize::MAX,
    };
    let settings = definition.remove("settings").unwrap_or_default();
    let definitions = Definitions::read(&settings, limits)?;
    let mut keys = definition.iter();
    match (keys.next(), keys.next()) {
        (Some((key, Value::String(name))), None) if key == "analyzer" => definitions.analyzer(name),
        (Some((key, Value::String(name))), None) if key == "normalizer" => {
            definitions.normalizer(name)
        }
        (Some((key, request)), None) if key == "custom" => definitions.custom(request),
        (Some((key, request)), None) if key == "shingles" => {
            let (base, n, prefixes): (String, usize, bool) =
                serde_json::from_value(request.clone()).map_err(|e| error(&e))?;
            Ok(shingles(&from_definition(&base)?, n, prefixes))
        }
        _ => Err(error(&"unknown kind")),
    }
}

pub(crate) fn shingles(base: &Analyzer, n: usize, prefixes: bool) -> Analyzer {
    let mut chain = base.chain().clone();
    let shingles = Shingles {
        min: n,
        max: n,
        unigrams: false,
        unigrams_if_none: false,
        separator: " ".into(),
        filler: String::new(),
    };
    chain.filters.push(Filter::ahead(move |mut stream| {
        if prefixes {
            stream.gap = stream.gap.max(n - 1);
        }
        shingles.apply(stream)
    }));
    if prefixes {
        chain
            .filters
            .push(filter::grams(1, crate::LONGEST_PREFIX, true, false));
    }
    let definition = json!({"shingles": [base.definition(), n, prefixes]});
    custom(CUSTOM, definition, (chain, base.position_increment_gap()))
}

/// Settings may have dots in their keys where others nest objects.
fn nested(value: &Value) -> Value {
    let Value::Object(values) = value else {
        return value.clone();
    };
    let mut out = Map::new();
    for (key, value) in values {
        let mut at = &mut out;
        let mut key = &**key;
        while let Some((head, tail)) = key.split_once('.')
            && !head.is_empty()
            && !tail.is_empty()
        {
            let next = at.entry(head).or_insert_with(|| Map::new().into());
            if !next.is_object() {
                *next = Map::new().into();
            }
            at = next.as_object_mut().expect("just checked");
            key = tail;
        }
        match (at.get_mut(key), nested(value)) {
            (Some(Value::Object(old)), Value::Object(new)) => merge(old, new),
            (_, value) => {
                at.insert(key.into(), value);
            }
        }
    }
    Value::Object(out)
}

fn merge(into: &mut Map<String, Value>, from: Map<String, Value>) {
    for (key, value) in from {
        match (into.get_mut(&key), value) {
            (Some(Value::Object(old)), Value::Object(new)) => merge(old, new),
            (_, value) => {
                into.insert(key, value);
            }
        }
    }
}

/// The same value with all keys in order, so that equal definitions are equal texts.
fn sorted(value: Value) -> Value {
    match value {
        Value::Object(values) => {
            let values: BTreeMap<_, _> = values.into_iter().map(|(k, v)| (k, sorted(v))).collect();
            Value::Object(values.into_iter().collect())
        }
        Value::Array(values) => Value::Array(values.into_iter().map(sorted).collect()),
        value => value,
    }
}

fn custom(name: &str, definition: Value, (chain, gap): (Chain, usize)) -> Analyzer {
    Analyzer::Other(Arc::new(Custom {
        name: name.into(),
        definition: sorted(definition).to_string(),
        chain,
        position_increment_gap: gap,
    }))
}

fn lowercase_normalizer() -> Analyzer {
    let lowercase = language::simple_filter("lowercase");
    prebuilt(
        "lowercase",
        Chain {
            char_filters: vec![],
            tokenizer: Tokenizer::Keyword.into(),
            filters: lowercase.into_iter().collect(),
        },
    )
}

fn prebuilt(name: &str, chain: Chain) -> Analyzer {
    Analyzer::Other(Arc::new(Custom {
        name: name.into(),
        definition: name.into(),
        chain,
        position_increment_gap: POSITION_INCREMENT_GAP,
    }))
}

/// How many positions are between two values of a field by default.
pub(crate) const POSITION_INCREMENT_GAP: usize = 100;

pub(crate) fn built_in(name: &str) -> Result<Analyzer, String> {
    Ok(match name {
        "standard" => Analyzer::Standard,
        "simple" => Analyzer::Simple,
        "whitespace" => Analyzer::Whitespace,
        "keyword" => Analyzer::Keyword,
        _ => {
            let mut options = Options::none(name);
            let chain = typed_analyzer(name, &mut options)?
                .ok_or_else(|| format!("failed to find global analyzer [{name}]"))?;
            prebuilt(name, chain)
        }
    })
}

fn lowercase() -> Filter {
    language::simple_filter("lowercase").expect("exists")
}

/// The analyzer of a type that is not `custom`, or nothing if that does not exist.
pub(crate) fn typed_analyzer(kind: &str, options: &mut Options) -> Result<Option<Chain>, String> {
    let standard = Tokenizer::Grammar {
        grammar: Grammar::Standard,
        max: MAX_TOKEN_LENGTH,
    };
    let letters = Tokenizer::Runs {
        set: CharSet {
            letter: true,
            ..Default::default()
        },
        max: MAX_TOKEN_LENGTH,
        lowercase: true,
    };
    let limits = Limits {
        ngram: 0,
        shingle: 0,
    };
    let (tokenizer, filters) = match kind {
        "standard" => {
            let words = options.stop_words()?.unwrap_or_default();
            let tokenizer = parts::tokenizer(kind, options, limits)?.expect("exists");
            (tokenizer, vec![lowercase(), filter::stop(words, true)])
        }
        "simple" => (letters, vec![]),
        "whitespace" => {
            let tokenizer = parts::tokenizer(kind, &mut Options::none(kind), limits)?;
            (tokenizer.expect("exists"), vec![])
        }
        "keyword" => (Tokenizer::Keyword, vec![]),
        "stop" => {
            let words = options.stop_words()?;
            let words = words.unwrap_or_else(parts::english);
            (letters, vec![filter::stop(words, true)])
        }
        "pattern" => {
            let pattern = parts::pattern(options, r"\W+")?;
            let mut filters = vec![];
            if options.flag("lowercase", true)? {
                filters.push(lowercase());
            }
            let words = options.stop_words()?.unwrap_or_default();
            filters.push(filter::stop(words, true));
            let tokenizer = Tokenizer::Pattern {
                pattern,
                group: None,
            };
            (tokenizer, filters)
        }
        "fingerprint" => {
            let words = options.stop_words()?.unwrap_or_default();
            let filters = vec![
                lowercase(),
                filter::fold(false),
                filter::stop(words, true),
                parts::fingerprint(options)?,
            ];
            (standard, filters)
        }
        "snowball" => (standard, snowball(options)?),
        "thai" | "standard_html_strip" => {
            return Err(format!("analyzer [{kind}] is not supported"));
        }
        _ => {
            let Some(exclusion) = language::analyzer(kind) else {
                return Ok(None);
            };
            let words = match kind {
                "chinese" => None,
                _ => options.stop_words()?,
            };
            let exclusion = match exclusion {
                true => options.plain_words("stem_exclusion")?,
                false => None,
            };
            let filters = language::filters(kind, words, exclusion.unwrap_or_default());
            (standard, filters)
        }
    };
    let char_filters = match kind {
        // Persian has non-joiners between a word and what belongs to it.
        "persian" => vec![CharFilter::Mapping(
            [("\u{200c}".into(), " ".into())].into(),
        )],
        _ => vec![],
    };
    Ok(Some(Chain {
        char_filters,
        tokenizer: tokenizer.into(),
        filters,
    }))
}

fn snowball(options: &mut Options) -> Result<Vec<Filter>, String> {
    let language = options.text("language")?;
    let name = options.text("name")?;
    let language = language.or(name).unwrap_or("English".into());
    let default = match &*language {
        "English" | "Dutch" | "French" => language.to_lowercase(),
        "German" | "German2" => "german".into(),
        _ => String::new(),
    };
    let default = language::stop_words(&default).unwrap_or_default().to_vec();
    let words = options.stop_words()?;
    let words = words.unwrap_or_else(|| Words::new(default, false));
    let mut filters = vec![];
    if matches!(&*language, "English" | "Porter") {
        filters.push(filter::possessive());
    }
    filters.push(match &*language {
        "Turkish" => filter::lowercase_turkish(),
        _ => lowercase(),
    });
    filters.push(filter::stop(words, true));
    filters.push(language::snowball(&language)?);
    Ok(filters)
}

/// Whether what a name stands for exists.
type Found<T> = Result<Option<T>, String>;

struct Builder<'a> {
    definitions: &'a Definitions,
    /// All parts of the definitions that were needed.
    used: BTreeSet<(Kind, String)>,
    depth: usize,
}

impl Builder<'_> {
    fn new(definitions: &Definitions) -> Builder<'_> {
        Builder {
            definitions,
            used: BTreeSet::new(),
            depth: 0,
        }
    }

    /// The definitions that were needed, as settings.
    fn settings(&self) -> Value {
        let mut settings = Map::new();
        for (kind, name) in &self.used {
            let part = &self.definitions.parts[&(*kind, name.clone())];
            let parts = settings.entry(kind.name()).or_insert_with(|| json!({}));
            parts[name] = Value::Object(part.clone());
        }
        Value::Object(settings)
    }

    /// The options of what an index defines by this name, and its type.
    fn configured(&mut self, kind: Kind, name: &str) -> Found<(Options, String)> {
        let key = (kind, name.to_string());
        let Some(values) = self.definitions.parts.get(&key) else {
            return Ok(None);
        };
        self.used.insert(key);
        let component = kind.name();
        let mut options = Options::new(format!("{component}.{name}"), values);
        let is_chain = kind == Kind::Normalizer || options.has("tokenizer");
        let default = is_chain && matches!(kind, Kind::Analyzer | Kind::Normalizer);
        match options.text("type")? {
            Some(kind) => Ok(Some((options, kind))),
            None if default => Ok(Some((options, "custom".into()))),
            None => Err(format!(
                "{component} [{name}] must specify either an analyzer type, or a tokenizer"
            )),
        }
    }

    fn nested<T>(
        &mut self,
        name: &str,
        build: impl FnOnce(&mut Self) -> Result<T, String>,
    ) -> Result<T, String> {
        if self.depth == MAX_DEPTH {
            return Err(format!("[{name}] refers to itself or to too many others"));
        }
        self.depth += 1;
        let built = build(self);
        self.depth -= 1;
        built
    }

    /// The analyzer that the index defines, and its gap between values.
    fn analyzer(&mut self, name: &str) -> Result<(Chain, usize), String> {
        let (mut options, kind) = self
            .configured(Kind::Analyzer, name)?
            .ok_or_else(|| format!("failed to find analyzer [{name}]"))?;
        if kind != "custom" {
            let chain = typed_analyzer(&kind, &mut options)?
                .ok_or_else(|| format!("Unknown analyzer type [{kind}] for [{name}]"))?;
            options.finish()?;
            return Ok((chain, POSITION_INCREMENT_GAP));
        }
        let missing = |part: &str, other: &str| {
            format!("Custom Analyzer [{name}] failed to find {part} under name [{other}]")
        };
        let tokenizer = options.text("tokenizer")?.ok_or_else(|| {
            format!("Custom Analyzer [{name}] must be configured with a tokenizer")
        })?;
        let mut chain = Chain {
            char_filters: vec![],
            tokenizer: self
                .tokenizer(&tokenizer)?
                .ok_or_else(|| missing("tokenizer", &tokenizer))?
                .into(),
            filters: vec![],
        };
        for other in options.list("char_filter")?.unwrap_or_default() {
            let found = self.char_filter(&other)?;
            let (filter, _) = found.ok_or_else(|| missing("char_filter", &other))?;
            chain.char_filters.push(filter);
        }
        let mut rules = Rules::new(chain);
        for other in options.list("filter")?.unwrap_or_default() {
            let found = self.filter(&other, Some(&rules))?;
            rules.push(&other, found.ok_or_else(|| missing("filter", &other))?);
        }
        let default = i32::try_from(POSITION_INCREMENT_GAP).unwrap_or_default();
        let gap = options.at_least("position_increment_gap", default, 0, |gap| {
            format!("position_increment_gap must not be negative, but is [{gap}]")
        })?;
        if options.number("offset_gap", 1)? != 1 {
            return Err("offset_gap is not supported".into());
        }
        options.finish()?;
        Ok((rules.finish(), gap))
    }

    fn normalizer(&mut self, name: &str) -> Result<(Chain, usize), String> {
        let (mut options, kind) = self
            .configured(Kind::Normalizer, name)?
            .ok_or_else(|| format!("failed to find normalizer under [{name}]"))?;
        if options.has("tokenizer") {
            return Err(format!(
                "Custom normalizer [{name}] cannot configure a tokenizer"
            ));
        }
        if kind != "custom" {
            if kind == "lowercase" {
                options.finish()?;
                let filters = vec![lowercase()];
                return Ok((normalizing(vec![], filters), POSITION_INCREMENT_GAP));
            }
            return Err(format!("Unknown normalizer type [{kind}] for [{name}]"));
        }
        let mut char_filters = vec![];
        for other in options.list("char_filter")?.unwrap_or_default() {
            let (filter, normalizes) = self.char_filter(&other)?.ok_or_else(|| {
                format!(
                    "Custom normalizer [{name}] failed to find char_filter under name [{other}]"
                )
            })?;
            if !normalizes {
                return Err(format!(
                    "Custom normalizer [{name}] may not use char filter [{other}]"
                ));
            }
            char_filters.push(filter);
        }
        let mut filters = vec![];
        for other in options.list("filter")?.unwrap_or_default() {
            // Only filters for synonyms need to know what comes before.
            let part = self.filter(&other, None)?.ok_or_else(|| {
                format!("Custom Analyzer [{name}] failed to find filter under name [{other}]")
            })?;
            if !part.normalizes {
                return Err(format!(
                    "Custom normalizer [{name}] may not use filter [{other}]"
                ));
            }
            filters.push(part.filter);
        }
        options.finish()?;
        Ok((normalizing(char_filters, filters), POSITION_INCREMENT_GAP))
    }

    fn custom(&mut self, request: &Map<String, Value>) -> Result<(Chain, usize), String> {
        let mut options = Options::new(CUSTOM.into(), request);
        let missing = |part: &str, other: &Inline| {
            let name = match other {
                Inline::Name(name) => name,
                Inline::Definition(_, kind) => kind,
            };
            format!("failed to find global {part} under [{name}]")
        };
        let mut inline = |key: &str, part: &str| -> Result<Vec<Inline>, String> {
            let values = match options.take(key) {
                None => vec![],
                Some(Value::Array(values)) => values,
                Some(value) => vec![value],
            };
            let values = values.into_iter().map(|value| Inline::parse(value, part));
            values.collect()
        };
        let tokenizer = inline("tokenizer", "tokenizer")?;
        let char_filters = inline("char_filter", "char_filter")?;
        let filters = inline("filter", "filter")?;
        options.finish()?;
        let is_normalizer = tokenizer.is_empty();
        if is_normalizer && char_filters.is_empty() && filters.is_empty() {
            return Err("a custom analyzer needs a tokenizer or filters".into());
        }
        let mut chain = normalizing(vec![], vec![]);
        for mut other in tokenizer {
            let limits = self.definitions.limits;
            let found = match &mut other {
                Inline::Name(name) => self.tokenizer(name)?,
                Inline::Definition(options, kind) => {
                    let found = parts::tokenizer(kind, options, limits)?;
                    finished(found, options)?
                }
            };
            chain.tokenizer = found.ok_or_else(|| missing("tokenizer", &other))?.into();
        }
        for mut other in char_filters {
            let found = match &mut other {
                Inline::Name(name) => self.char_filter(name)?,
                Inline::Definition(options, kind) => {
                    let found = parts::char_filter(kind, options)?;
                    finished(found, options)?
                }
            };
            let (filter, normalizes) = found.ok_or_else(|| missing("char_filter", &other))?;
            if is_normalizer && !normalizes {
                let name = other.name();
                return Err(format!(
                    "Custom normalizer may not use char filter [{name}]"
                ));
            }
            chain.char_filters.push(filter);
        }
        let mut rules = Rules::new(chain);
        for mut other in filters {
            let found = match &mut other {
                Inline::Name(name) => self.filter(name, Some(&rules))?,
                Inline::Definition(options, kind) => {
                    self.typed_filter(kind, options, Some(&rules))?
                }
            };
            let part = found.ok_or_else(|| missing("filter", &other))?;
            if is_normalizer && !part.normalizes {
                let name = other.name();
                return Err(format!("Custom normalizer may not use filter [{name}]"));
            }
            rules.push(other.name(), part);
        }
        Ok((rules.finish(), POSITION_INCREMENT_GAP))
    }

    fn tokenizer(&mut self, name: &str) -> Found<Tokenizer> {
        let limits = self.definitions.limits;
        let Some((mut options, kind)) = self.configured(Kind::Tokenizer, name)? else {
            return parts::tokenizer(name, &mut Options::none(name), limits);
        };
        let tokenizer = parts::tokenizer(&kind, &mut options, limits)?
            .ok_or_else(|| format!("Unknown tokenizer type [{kind}] for [{name}]"))?;
        options.finish()?;
        Ok(Some(tokenizer))
    }

    fn char_filter(&mut self, name: &str) -> Found<(crate::char_filter::CharFilter, bool)> {
        let Some((mut options, kind)) = self.configured(Kind::CharFilter, name)? else {
            return parts::char_filter(name, &mut Options::none(name));
        };
        let filter = parts::char_filter(&kind, &mut options)?
            .ok_or_else(|| format!("Unknown char_filter type [{kind}] for [{name}]"))?;
        options.finish()?;
        Ok(Some(filter))
    }

    /// `before` is the analyzer without this filter and those after it. If there is none, the
    /// filter only gets checked.
    fn filter(&mut self, name: &str, before: Option<&Rules>) -> Found<Part> {
        let Some((mut options, kind)) = self.configured(Kind::Filter, name)? else {
            if let "nGram" | "edgeNGram" = name {
                let new = if name == "nGram" {
                    "ngram"
                } else {
                    "edge_ngram"
                };
                return Err(format!(
                    "The [{name}] token filter name was deprecated in 6.4 and cannot be used in \
                     new indices. Please change the filter name to [{new}] instead."
                ));
            }
            if let Some(part) = parts::bare_filter(name) {
                return Ok(Some(part));
            }
            return self.typed_filter(name, &mut Options::none(name), before);
        };
        let part = self
            .typed_filter(&kind, &mut options, before)?
            .ok_or_else(|| format!("Unknown filter type [{kind}] for [{name}]"))?;
        Ok(Some(part))
    }

    fn typed_filter(
        &mut self,
        kind: &str,
        options: &mut Options,
        before: Option<&Rules>,
    ) -> Found<Part> {
        let name = options.name().to_string();
        let found = match kind {
            "multiplexer" => Some(self.nested(&name, |this| this.multiplexer(options, before))?),
            "synonym" | "synonym_graph" => {
                let graph = kind == "synonym_graph";
                Some(self.nested(&name, |this| this.synonyms(options, graph, before))?)
            }
            _ => parts::filter(kind, options, self.definitions.limits)?,
        };
        finished(found, options)
    }

    fn multiplexer(
        &mut self,
        options: &mut Options,
        before: Option<&Rules>,
    ) -> Result<Part, String> {
        let mut filters = vec![];
        if options.flag("preserve_original", true)? {
            filters.push(Filter::sequence(vec![]));
        }
        // Commas separate the filters of a sequence here, so this is no list as others are.
        let sequences = match options.take("filters") {
            None => vec![],
            Some(Value::Array(sequences)) => sequences,
            Some(Value::String(text)) => text.split(',').map(Value::from).collect(),
            Some(other) => vec![other],
        };
        for sequence in sequences {
            let Value::String(sequence) = sequence else {
                return Err(format!("[{sequence}] is no name of a filter"));
            };
            let mut before = before.cloned();
            let mut parts = vec![];
            for name in sequence.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let part = self.filter(name, before.as_ref())?.ok_or_else(|| {
                    format!(
                        "Multiplexing filter [{}] refers to undefined tokenfilter [{name}]",
                        options.name()
                    )
                })?;
                parts.push(part.filter.clone());
                if let Some(before) = &mut before {
                    before.push(name, part);
                }
            }
            filters.push(Filter::sequence(parts));
        }
        Ok(Part {
            filter: filter::multiplex(filters),
            for_rules: None,
            normalizes: false,
        })
    }

    fn synonyms(
        &mut self,
        options: &mut Options,
        graph: bool,
        before: Option<&Rules>,
    ) -> Result<Part, String> {
        let expand = options.flag("expand", true)?;
        let lenient = options.flag("lenient", false)?;
        // Whether an index can load the rules again, which never have to be here.
        options.flag("updateable", false)?;
        if options.flag("ignore_case", false)? {
            return Err(
                "The ignore_case option on the synonym_graph filter is deprecated. \
                        Instead, insert a lowercase filter in the filter chain before the \
                        synonym_graph filter."
                    .into(),
            );
        }
        if let Some(format) = options.text("format")?
            && !matches!(&*format, "" | "solr")
        {
            return Err(format!(
                "synonyms in the format [{format}] are not supported"
            ));
        }
        let rules = options
            .rules("synonyms")?
            .ok_or("synonym requires either `synonyms` or `synonyms_path` to be configured")?;
        let analyzer = match options.text("synonym_analyzer")? {
            None => None,
            Some(name)
                if self
                    .definitions
                    .parts
                    .contains_key(&(Kind::Analyzer, name.clone())) =>
            {
                Some(self.nested(&name, |this| this.analyzer(&name))?.0)
            }
            Some(name) => {
                let chain = typed_analyzer(&name, &mut Options::none(&name))?;
                Some(chain.ok_or_else(|| format!("failed to find global analyzer [{name}]"))?)
            }
        };
        let analyze = |term: &str| match (&analyzer, before) {
            (Some(chain), _) => Ok(chain.stream(term)),
            (None, Some(before)) => before.stream(term),
            (None, None) => unreachable!("only for rules that an analyzer has"),
        };
        let mut synonyms = Synonyms::default();
        if analyzer.is_some() || before.is_some() {
            let mut parser = Solr {
                analyze: &analyze,
                expand,
                lenient,
                count: 0,
                synonyms: &mut synonyms,
            };
            for (_, rule) in &rules {
                for line in rule.lines() {
                    parser.line(line).map_err(|e| {
                        format!("Failed to build synonyms: Invalid synonym rule [{line}]: {e}")
                    })?;
                }
            }
        }
        let filter = if synonyms.is_empty() {
            Filter::sequence(vec![])
        } else if graph {
            Filter::new(move |stream| synonyms.apply_graph(stream))
        } else {
            Filter::new(move |stream| synonyms.apply(stream))
        };
        Ok(Part {
            for_rules: Some(if graph {
                filter.clone()
            } else {
                Filter::sequence(vec![])
            }),
            filter,
            normalizes: false,
        })
    }
}

/// An analyzer that makes one token of a text.
fn normalizing(char_filters: Vec<crate::char_filter::CharFilter>, filters: Vec<Filter>) -> Chain {
    Chain {
        char_filters,
        tokenizer: Tokenizer::Keyword.into(),
        filters,
    }
}

/// Checks the options of something that was found.
fn finished<T>(found: Option<T>, options: &Options) -> Found<T> {
    if found.is_some() {
        options.finish()?;
    }
    Ok(found)
}

/// A part of an analyzer within a request.
enum Inline {
    Name(String),
    /// Options and a type.
    Definition(Options, String),
}

impl Inline {
    fn parse(value: Value, component: &str) -> Result<Inline, String> {
        match value {
            Value::String(name) => Ok(Inline::Name(name)),
            Value::Object(values) => {
                let Some(Value::String(kind)) = values.get("type") else {
                    let value = Value::Object(values);
                    return Err(format!(
                        "Missing [type] setting for anonymous {component}: {value}"
                    ));
                };
                let kind = kind.clone();
                let path = format!("{component}.__anonymous__{kind}");
                let mut options = Options::new(path, &values);
                options.take("type");
                Ok(Inline::Definition(options, kind))
            }
            value => Err(format!(
                "[{component}] should be a name or an object, not [{value}]"
            )),
        }
    }

    fn name(&self) -> &str {
        match self {
            Inline::Name(name) => name,
            Inline::Definition(options, _) => options.name(),
        }
    }
}

/// An analyzer in the making, which analyzes the rules of a filter for synonyms that comes next.
#[derive(Clone)]
struct Rules {
    chain: Arc<Chain>,
    filters: Vec<Filter>,
    /// The filters that are in place of these for rules, or the name of one that does not allow
    /// for rules after it.
    for_rules: Result<Vec<Filter>, String>,
}

impl Rules {
    fn new(chain: Chain) -> Rules {
        Rules {
            chain: Arc::new(chain),
            filters: vec![],
            for_rules: Ok(vec![]),
        }
    }

    fn push(&mut self, name: &str, part: Part) {
        self.filters.push(part.filter);
        if let Ok(filters) = &mut self.for_rules {
            match part.for_rules {
                Some(filter) => filters.push(filter),
                None => self.for_rules = Err(name.into()),
            }
        }
    }

    fn stream(&self, text: &str) -> Result<Stream, String> {
        let filters = self
            .for_rules
            .as_ref()
            .map_err(|name| format!("Token filter [{name}] cannot be used to parse synonyms"))?;
        let stream = self.chain.stream(text);
        Ok(filters.iter().fold(stream, |stream, f| f.apply(stream)))
    }

    fn finish(self) -> Chain {
        let mut chain = Arc::into_inner(self.chain).expect("no other filter keeps it");
        chain.filters = self.filters;
        chain
    }
}

/// Reads synonyms in the format of Solr.
struct Solr<'a> {
    analyze: &'a dyn Fn(&str) -> Result<Stream, String>,
    expand: bool,
    /// Whether to skip terms that have no words.
    lenient: bool,
    count: usize,
    synonyms: &'a mut Synonyms,
}

impl Solr<'_> {
    fn line(&mut self, line: &str) -> Result<(), String> {
        if line.is_empty() || line.starts_with('#') {
            return Ok(());
        }
        let sides = split(line, "=>");
        match &sides[..] {
            [] => Ok(()),
            [side] => {
                let terms = self.terms(side)?;
                self.reserve(terms.len(), if self.expand { terms.len() } else { 1 })?;
                for (i, from) in terms.iter().enumerate() {
                    if !self.expand {
                        self.add(from, &terms[0], false);
                        continue;
                    }
                    for (j, to) in terms.iter().enumerate() {
                        if i != j {
                            self.add(from, to, true);
                        }
                    }
                }
                Ok(())
            }
            [from, to] => {
                let (from, to) = (self.terms(from)?, self.terms(to)?);
                self.reserve(from.len(), to.len())?;
                for from in &from {
                    for to in &to {
                        self.add(from, to, false);
                    }
                }
                Ok(())
            }
            _ => Err("more than one explicit mapping specified on the same line".into()),
        }
    }

    fn reserve(&mut self, from: usize, to: usize) -> Result<(), String> {
        self.count = self.count.saturating_add(from.saturating_mul(to));
        if self.count > MAX_SYNONYMS {
            return Err(format!("there are more than {MAX_SYNONYMS} synonyms"));
        }
        Ok(())
    }

    fn add(&mut self, from: &[String], to: &[String], keep_original: bool) {
        if !from.is_empty() && !to.is_empty() {
            self.synonyms.add(from.to_vec(), to.to_vec(), keep_original);
        }
    }

    /// The words of each term. A term that gets ignored has none.
    fn terms(&self, side: &str) -> Result<Vec<Vec<String>>, String> {
        let terms = split(side, ",").into_iter().map(|term| {
            let words = self.words(unescape(&term).trim());
            if self.lenient {
                return Ok(words.unwrap_or_default());
            }
            words
        });
        terms.collect()
    }

    fn words(&self, term: &str) -> Result<Vec<String>, String> {
        let stream = (self.analyze)(term)?;
        let mut words = vec![];
        for word in stream.terms {
            let text = word.text;
            if text.is_empty() {
                return Err(format!("term: {term} analyzed to a zero-length token"));
            }
            if word.gap != 1 {
                return Err(format!(
                    "term: {term} analyzed to a token ({text}) with position increment != 1 \
                     (got: {})",
                    word.gap
                ));
            }
            words.push(text);
        }
        if words.is_empty() {
            return Err(format!(
                "term: {term} was completely eliminated by analyzer"
            ));
        }
        Ok(words)
    }
}

/// Splits a rule but not at escaped separators, and leaves out empty parts.
fn split(text: &str, separator: &str) -> Vec<String> {
    let mut parts = vec![String::new()];
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        if let Some(after) = rest.strip_prefix(separator) {
            parts.push(String::new());
            rest = after;
            continue;
        }
        let mut len = c.len_utf8();
        if c == '\\' {
            len += rest[len..].chars().next().map_or(0, char::len_utf8);
        }
        if let Some(part) = parts.last_mut() {
            part.push_str(&rest[..len]);
        }
        rest = &rest[len..];
    }
    parts.retain(|part| !part.is_empty());
    parts
}

fn unescape(text: &str) -> String {
    let mut chars = text.chars();
    std::iter::from_fn(|| match chars.next()? {
        '\\' => Some(chars.next().unwrap_or('\\')),
        c => Some(c),
    })
    .collect()
}
