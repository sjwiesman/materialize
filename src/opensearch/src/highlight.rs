// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Marks what a query found in the text of a document.
//!
//! There are three highlighters, as in OpenSearch, and each decides on its own what a match is and
//! where a fragment ends. All of them analyze the text again.

mod breaks;
mod classes;
mod plain;
mod spans;
mod text;
mod unified;
mod vectors;
mod wanted;

use std::sync::Arc;

use serde_json::{Map, Value as Json, json};

use crate::error::{Error, Result};
use crate::mapping::{Field, FieldType, Index, KeywordKind};
use crate::query::{Context, Query, flag, many, named, object, text};
use wanted::{Wanted, collect};

#[derive(Debug)]
pub struct Highlight {
    fields: Vec<Marked>,
}

#[derive(Debug)]
struct Marked {
    /// What the request calls it.
    name: String,
    field: usize,
    options: Options,
    wanted: Arc<Vec<Wanted>>,
    /// The fields whose tokens can match, and whether they have term vectors.
    analyzed: Vec<(usize, bool)>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Unified,
    Plain,
    Vectors,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Scanner {
    Chars,
    Word,
    Sentence,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fragmenter {
    /// Keeps phrases whole.
    Span,
    Simple,
}

/// The most text that OpenSearch analyzes for this.
const MAX_ANALYZED: i64 = 1_000_000;

/// What a request asks for, before looking at a field.
#[derive(Clone)]
struct Settings {
    kind: String,
    fragmenter: String,
    before: Vec<String>,
    after: Vec<String>,
    html: bool,
    size: i64,
    fragments: i64,
    without_match: i64,
    by_score: bool,
    own_field_only: bool,
    scanner: Option<Scanner>,
    boundary_chars: Vec<u16>,
    max_scan: i64,
    locale: String,
    phrases: i64,
    limit: Option<i64>,
    margin: Option<i64>,
    matched: Vec<String>,
    wanted: Option<Arc<Vec<Wanted>>>,
}

#[derive(Debug)]
struct Options {
    kind: Kind,
    fragmenter: Fragmenter,
    /// Neither these nor `after` are empty.
    before: Vec<String>,
    after: Vec<String>,
    html: bool,
    size: i64,
    /// With zero, the whole text is one fragment.
    fragments: usize,
    /// How much of a text without a match to return.
    without_match: usize,
    by_score: bool,
    own_field_only: bool,
    scanner: Option<Scanner>,
    boundary_chars: Vec<u16>,
    max_scan: usize,
    /// How many phrases to find at most.
    phrases: i64,
    /// How much of a value to analyze.
    limit: Option<usize>,
    /// How much text is at least in front of a match.
    margin: Option<i64>,
    /// Whether the request names the fields whose matches count.
    matched: bool,
}

impl Options {
    fn escape(&self, text: String) -> String {
        if !self.html {
            return text;
        }
        let mut escaped = String::with_capacity(text.len());
        for c in text.chars() {
            match c {
                '"' => escaped.push_str("&quot;"),
                '&' => escaped.push_str("&amp;"),
                '<' => escaped.push_str("&lt;"),
                '>' => escaped.push_str("&gt;"),
                '\'' => escaped.push_str("&#x27;"),
                '/' => escaped.push_str("&#x2F;"),
                c => escaped.push(c),
            }
        }
        escaped
    }
}

/// Reads an integer of 32 bits as OpenSearch does, which drops fractions.
fn integer(json: &Json, what: &str) -> Result<i64> {
    let number = match json {
        Json::String(text) => text.parse().ok(),
        json => json.as_f64(),
    };
    let number = number.map(f64::trunc);
    let number = number.filter(|x| (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(x));
    let number = number
        .ok_or_else(|| Error::parsing(format!("[{what}] must be an integer, found {json}")))?;
    #[allow(clippy::as_conversions)]
    Ok(number as i64)
}

/// Reads an option that must not be a number.
fn string(json: &Json, what: &str) -> Result<String> {
    let text = json.as_str().map(String::from);
    text.ok_or_else(|| Error::parsing(format!("[{what}] must be a string, found {json}")))
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            kind: "unified".into(),
            fragmenter: "span".into(),
            before: vec!["<em>".into()],
            after: vec!["</em>".into()],
            html: false,
            size: 100,
            fragments: 5,
            without_match: 0,
            by_score: false,
            own_field_only: true,
            scanner: None,
            boundary_chars: text::units(".,!? \t\n"),
            max_scan: 20,
            locale: String::new(),
            phrases: 256,
            limit: None,
            margin: None,
            matched: vec![],
            wanted: None,
        }
    }
}

impl Settings {
    /// Reads options on top of these. `field` is the name of the field that they are for.
    fn parse(&self, context: &Context, json: &Json, field: Option<&str>) -> Result<Self> {
        let what = field.unwrap_or("highlight");
        let mut parsed = self.clone();
        let tags = |json: &Json, key: &str| -> Result<Vec<String>> {
            many(json).iter().map(|tag| text(tag, key)).collect()
        };
        // The number that stands for no setting.
        let set = |own: &mut i64, json: &Json, key: &str| -> Result<()> {
            match integer(json, key)? {
                -1 => (),
                number => *own = number,
            }
            Ok(())
        };
        let options = object(json, what)?;
        // Of options that are at odds with each other, the last one counts.
        for (key, json) in options {
            match (key.as_str(), field) {
                ("fields", None) => (),
                ("tags_schema", None) => match &*text(json, key)? {
                    "styled" => {
                        let tags = (1..=10).map(|i| format!("<em class=\"hlt{i}\">"));
                        parsed.before = tags.collect();
                        parsed.after = vec!["</em>".into()];
                    }
                    "default" => {
                        parsed.before = vec!["<em>".into()];
                        parsed.after = vec!["</em>".into()];
                    }
                    other => return Err(Error::illegal(format!("Unknown tag schema [{other}]"))),
                },
                ("encoder", None) => parsed.html = text(json, key)? == "html",
                ("matched_fields", Some(_)) => parsed.matched = tags(json, key)?,
                ("fragment_offset", Some(_)) => {
                    parsed.margin = Some(integer(json, key)?).filter(|margin| *margin != -1);
                }
                ("pre_tags", _) => parsed.before = tags(json, key)?,
                ("post_tags", _) => parsed.after = tags(json, key)?,
                ("order", _) => {
                    parsed.by_score = string(json, key)?.eq_ignore_ascii_case("score");
                }
                ("fragment_size", _) => set(&mut parsed.size, json, key)?,
                ("number_of_fragments", _) => set(&mut parsed.fragments, json, key)?,
                ("no_match_size", _) => set(&mut parsed.without_match, json, key)?,
                ("phrase_limit", _) => set(&mut parsed.phrases, json, key)?,
                ("boundary_max_scan", _) => set(&mut parsed.max_scan, json, key)?,
                ("boundary_chars", _) => parsed.boundary_chars = text::units(&string(json, key)?),
                ("boundary_scanner", _) => {
                    let name = text(json, key)?;
                    parsed.scanner = Some(match &*name.to_ascii_lowercase() {
                        "chars" => Scanner::Chars,
                        "word" => Scanner::Word,
                        "sentence" => Scanner::Sentence,
                        _ => {
                            return Err(Error::illegal(format!("unknown [{key}] [{name}]")));
                        }
                    });
                }
                ("boundary_scanner_locale", _) => parsed.locale = text(json, key)?,
                ("require_field_match", _) => parsed.own_field_only = flag(json, key)?,
                ("type", _) => parsed.kind = string(json, key)?,
                ("fragmenter", _) => parsed.fragmenter = text(json, key)?,
                ("max_analyzer_offset", _) => parsed.limit = Some(integer(json, key)?),
                ("highlight_query", _) => {
                    parsed.wanted = Some(Arc::new(collect(&context.query(json)?)?));
                }
                // Texts are always from the source.
                ("force_source", _) => {
                    flag(json, key)?;
                }
                // OpenSearch reads these for highlighters of plugins, and for nothing else.
                ("highlight_filter", _) => {
                    flag(json, key)?;
                }
                ("options", _) => {
                    object(json, key)?;
                }
                _ => return Err(Error::parsing(format!("[{what}] unknown field [{key}]"))),
            }
        }
        if options.contains_key("pre_tags") && !options.contains_key("post_tags") {
            return Err(Error::parsing("pre_tags are set but post_tags are not set"));
        }
        Ok(parsed)
    }

    fn kind(&self, name: &str) -> Result<Kind> {
        match self.kind.as_str() {
            "unified" => Ok(Kind::Unified),
            "plain" => Ok(Kind::Plain),
            "fvh" => Ok(Kind::Vectors),
            // This one asks a model.
            "semantic" => Err(Error::unsupported("the highlighter type [semantic]")),
            other => Err(Error::illegal(format!(
                "unknown highlighter type [{other}] for the field [{name}]"
            ))),
        }
    }

    /// Checks these for a field, which some options depend on.
    fn options(&self, name: &str, field: &Field) -> Result<Options> {
        let kind = self.kind(name)?;
        let positive = |x: i64| usize::try_from(x).unwrap_or(0);
        if self.before.is_empty() || self.after.is_empty() {
            return Err(Error::illegal("[pre_tags] and [post_tags] need a tag"));
        }
        let fragments = usize::try_from(self.fragments).map_err(|_| {
            Error::illegal(format!(
                "[number_of_fragments] must not be negative, found [{}]",
                self.fragments
            ))
        })?;
        match self.limit {
            Some(limit) if limit <= 0 => {
                return Err(Error::illegal(format!(
                    "the value [{limit}] of max_analyzer_offset is invalid"
                )));
            }
            Some(limit) if limit > MAX_ANALYZED && kind != Kind::Vectors => {
                return Err(Error::illegal(format!(
                    "max_analyzer_offset has exceeded [{MAX_ANALYZED}] - maximum allowed to be \
                     analyzed for highlighting."
                )));
            }
            _ => (),
        }
        let fragmenter = match self.fragmenter.as_str() {
            "simple" => Fragmenter::Simple,
            other if other != "span" && kind == Kind::Plain && fragments > 0 => {
                return Err(Error::illegal(format!(
                    "unknown fragmenter option [{other}] for the field [{name}]"
                )));
            }
            _ => Fragmenter::Span,
        };
        let cuts = fragments > 0 && text::is_tokenized(field);
        if kind == Kind::Unified && cuts && self.scanner == Some(Scanner::Chars) {
            return Err(Error::illegal("Invalid boundary scanner type: chars"));
        }
        // Java finds the words of Thai with a dictionary.
        let language = self.locale.split(['-', '_']).next().unwrap_or("");
        if kind != Kind::Plain && language.eq_ignore_ascii_case("th") {
            return Err(Error::unsupported(format!(
                "[boundary_scanner_locale] with [{}]",
                self.locale
            )));
        }
        if self.without_match > 0 && !shows_values(field) {
            return Err(Error::unsupported(format!(
                "[no_match_size] for the field [{name}] of type [{}]",
                field.type_name()
            )));
        }
        let options = Options {
            kind,
            fragmenter,
            before: self.before.clone(),
            after: self.after.clone(),
            html: self.html,
            size: self.size,
            fragments,
            without_match: positive(self.without_match),
            by_score: self.by_score,
            own_field_only: self.own_field_only,
            scanner: self.scanner,
            boundary_chars: self.boundary_chars.clone(),
            max_scan: positive(self.max_scan),
            phrases: self.phrases,
            limit: self.limit.map(positive),
            margin: self.margin,
            matched: !self.matched.is_empty(),
        };
        if kind == Kind::Vectors {
            vectors::check(&options).map_err(Error::illegal)?;
        }
        Ok(options)
    }
}

/// Whether the values of a field in the source are what OpenSearch shows of them.
fn shows_values(field: &Field) -> bool {
    match &field.typ {
        FieldType::Keyword(keyword) => !matches!(keyword.kind, KeywordKind::Constant(_)),
        FieldType::Long(name) => *name != "token_count",
        FieldType::Text(_) | FieldType::Unsigned | FieldType::Boolean => true,
        _ => false,
    }
}

/// The fields that a request means, with the names that it gets them under.
fn requested<'a>(index: &'a Index, pattern: &'a str) -> Vec<(&'a str, usize)> {
    if !pattern.contains('*') {
        let field = index.field(pattern).filter(|(_, field)| !field.hidden);
        return field.into_iter().map(|(i, _)| (pattern, i)).collect();
    }
    let names = index.fields.iter().map(|field| field.name.as_str());
    let names = names.chain(index.renamed.keys().map(String::as_str));
    let names = names.filter(|name| named(pattern, name));
    let fields = names.filter_map(|name| Some((name, index.field(name)?)));
    fields
        .filter(|(_, (_, field))| {
            !field.hidden && matches!(field.type_name(), "text" | "keyword" | "match_only_text")
        })
        .map(|(name, (i, _))| (name, i))
        .collect()
}

impl Highlight {
    pub fn parse(context: &Context, json: &Json, query: &Query) -> Result<Self> {
        Self::parse_with(context, json, query, &|field| match &field.typ {
            FieldType::Text(text) => text.vectors,
            _ => false,
        })
    }

    /// `vectors` says whether a field has term vectors with positions and offsets.
    pub fn parse_with(
        context: &Context,
        json: &Json,
        query: &Query,
        vectors: &dyn Fn(&Field) -> bool,
    ) -> Result<Self> {
        let index = context.index;
        let settings = Settings::default().parse(context, json, None)?;
        let mut requests: Vec<(&String, &Json)> = vec![];
        match object(json, "highlight")?.get("fields") {
            None => (),
            Some(Json::Object(fields)) => requests.extend(fields),
            Some(Json::Array(fields)) => {
                for field in fields {
                    let field = object(field, "fields")?;
                    if field.len() != 1 {
                        return Err(Error::parsing(
                            "[fields] can be a single object with any number of fields or an \
                             array where each entry is an object with a single field",
                        ));
                    }
                    requests.extend(field);
                }
            }
            Some(_) => return Err(Error::parsing("[fields] must be an object or an array")),
        }
        let whole = Arc::new(collect(query)?);
        let mut fields: Vec<Marked> = vec![];
        for (pattern, json) in requests {
            let settings = settings.parse(context, json, Some(pattern))?;
            let kind = settings.kind(pattern)?;
            for (name, i) in requested(index, pattern) {
                let field = &index.fields[i];
                if kind == Kind::Vectors && !vectors(field) {
                    if pattern.contains('*') {
                        continue;
                    }
                    return Err(Error::illegal(format!(
                        "the field [{}] should be indexed with term vector with position offsets \
                         to be used with fast vector highlighter",
                        field.name
                    )));
                }
                let options = settings.options(name, field)?;
                let mut analyzed = vec![];
                for name in &settings.matched {
                    let found = index.fields.iter().position(|field| field.name == *name);
                    match (kind, found) {
                        (Kind::Plain, _) => (),
                        (Kind::Unified, None) if !vectors(field) => {
                            return Err(Error::illegal(format!(
                                "Field [{name}] has no associated analyzer"
                            )));
                        }
                        (_, Some(i)) if !analyzed.contains(&i) => analyzed.push(i),
                        _ => (),
                    }
                }
                if kind != Kind::Vectors || !options.matched {
                    // Marks also count for each time that the field itself is here.
                    analyzed.push(i);
                }
                let analyzed = analyzed.into_iter().map(|i| (i, vectors(&index.fields[i])));
                let analyzed = analyzed.filter(|(_, own)| kind != Kind::Vectors || *own);
                let marked = Marked {
                    name: name.into(),
                    field: i,
                    options,
                    wanted: Arc::clone(settings.wanted.as_ref().unwrap_or(&whole)),
                    analyzed: analyzed.collect(),
                };
                match fields.iter_mut().find(|marked| marked.name == name) {
                    Some(before) => *before = marked,
                    None => fields.push(marked),
                }
            }
        }
        Ok(Highlight { fields })
    }

    /// The fragments of each field with matches.
    pub fn apply(&self, fields: &[Field], source: &Json) -> Map<String, Json> {
        let mut out = Map::new();
        for marked in &self.fields {
            let fragments = marked.fragments(fields, source);
            if !fragments.is_empty() {
                out.insert(marked.name.clone(), json!(fragments));
            }
        }
        out
    }
}

impl Marked {
    fn fragments(&self, fields: &[Field], source: &Json) -> Vec<String> {
        let field = &fields[self.field];
        let options = &self.options;
        let values = text::values(field, source);
        if values.is_empty() {
            return vec![];
        }
        let counts = |wanted: &&Wanted| {
            !options.own_field_only || self.analyzed.iter().any(|(i, _)| *i == wanted.field)
        };
        let wanted: Vec<_> = self.wanted.iter().filter(counts).collect();
        match options.kind {
            Kind::Plain => plain::highlight(options, field, &wanted, &values),
            Kind::Unified => {
                let analyzed = self.analyzed.iter().map(|(i, own)| (&fields[*i], *own));
                let analyzed: Vec<_> = analyzed.collect();
                unified::highlight(options, field, &analyzed, &wanted, &values)
            }
            Kind::Vectors => {
                let analyzed = self.analyzed.iter().map(|(i, _)| (*i, &fields[*i]));
                let analyzed: Vec<_> = analyzed.collect();
                // The number of a term, which decides its tag, also counts the terms of others.
                let wanted: Vec<_> = self.wanted.iter().collect();
                vectors::highlight(options, &analyzed, &wanted, &values)
            }
        }
    }
}
