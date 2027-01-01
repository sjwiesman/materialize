// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads the text of `query_string` and `simple_query_string` queries.
//!
//! Both have words, `"phrases"`, `prefixes*`, and parentheses. The former also has `AND`, `OR`,
//! `NOT`, `+`, `-`, `field:`, `*` and `?` anywhere, `word~`, `/patterns/`, boosts and ranges. The latter writes `+` for
//! `AND` and `|` for `OR`, and takes whatever it cannot read for words.

use mz_search_functions::pattern::{DEFAULT_MAX_STATES, flags};
use mz_text_analysis::Analyzer;
use serde_json::{Value as Json, json};

use crate::error::{Error, Result};
use crate::query::{
    Context, Fuzziness, Leaf, MAX_EXPANSIONS, Matching, Object, Pattern, Query, wildcard,
};
use crate::query::{count, flag, known, number, on_all, operator, rewrite, scale, text};

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Word(String),
    /// With what comes right after its end.
    Phrase(String, Suffix),
    Regexp(String, f64),
    /// A field name that applies to what follows.
    Field(String),
    /// The content of a range in brackets, whether each end is included, and a boost.
    Range(String, bool, bool, f64),
    Open,
    /// With the boost of the group.
    Close(f64),
    And,
    Or,
    Not,
    Plus,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Suffix {
    slop: Option<u32>,
    boost: f64,
}

/// The options of both kinds of these queries.
struct Options {
    simple: bool,
    all: bool,
    analyzer: Option<Analyzer>,
    quoted: Option<Analyzer>,
    slop: u32,
    fuzziness: Fuzziness,
    fuzzy_prefix: u32,
    expansions: Option<usize>,
    without_swaps: bool,
    leading: bool,
    lenient: bool,
    /// Whether a field adds to the score of the best one, and how much.
    tie: f64,
    kind: Kind,
    /// What a query on all fields as one gets.
    cross: Object,
    zone: Option<Json>,
    /// What a simple query knows, or everything.
    flags: Option<Vec<String>>,
}

/// How text looks for a match in several fields.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Words,
    Phrase,
    PhrasePrefix,
    BoolPrefix,
    Cross,
}

impl Options {
    fn knows(&self, flag: &str) -> bool {
        let flags = self.flags.as_ref();
        flags.is_none_or(|flags| flags.iter().any(|known| known == flag))
    }
}

/// Reads the text of a `query_string` or `simple_query_string` with these options.
pub fn parse(context: &Context, query: &str, options: &Object, simple: bool) -> Result<Query> {
    let what = match simple {
        true => "simple_query_string",
        false => "query_string",
    };
    let own: &[&str] = match simple {
        true => &["flags"],
        false => &[
            "default_field",
            "type",
            "tie_breaker",
            "quote_analyzer",
            "phrase_slop",
            "fuzziness",
            "allow_leading_wildcard",
            "max_determinized_states",
            "enable_position_increments",
            "escape",
            "time_zone",
            "rewrite",
            "fuzzy_rewrite",
        ],
    };
    let keys = [
        "query",
        "fields",
        "default_operator",
        "boost",
        "analyzer",
        "analyze_wildcard",
        "lenient",
        "minimum_should_match",
        "fuzzy_prefix_length",
        "fuzzy_max_expansions",
        "fuzzy_transpositions",
        "auto_generate_synonyms_phrase_query",
    ];
    known(options, what, &[&keys[..], own].concat())?;
    rewrite(options, "rewrite")?;
    rewrite(options, "fuzzy_rewrite")?;
    let set = |key: &str, default| options.get(key).map_or(Ok(default), |x| flag(x, key));
    let whole = |key: &str| options.get(key).map(|x| count(x, key)).transpose();
    let named = |key: &str| {
        let name = options.get(key).map(|name| text(name, key)).transpose()?;
        name.map(|name| context.analyzer(&name)).transpose()
    };
    if set("analyze_wildcard", false)? {
        return Err(Error::unsupported("[analyze_wildcard]"));
    }
    let analyzer = named("analyzer")?;
    let given = options.get("type").map(|kind| text(kind, "type"));
    let given = given.transpose()?;
    let (tie, kind) = match given.as_deref() {
        None | Some("best_fields") => (0.0, Kind::Words),
        Some("most_fields") => (1.0, Kind::Words),
        Some("phrase") => (0.0, Kind::Phrase),
        Some("phrase_prefix") => (0.0, Kind::PhrasePrefix),
        Some("bool_prefix") => (1.0, Kind::BoolPrefix),
        Some("cross_fields") => (0.0, Kind::Cross),
        Some(other) => {
            return Err(Error::parsing(format!(
                "failed to parse [query_string] query type [{other}]. unknown type."
            )));
        }
    };
    let cross = [("default_operator", "operator"), ("analyzer", "analyzer")];
    let cross = cross
        .iter()
        .filter_map(|(key, name)| Some((name.to_string(), options.get(*key)?.clone())));
    let tie_breaker = options.get("tie_breaker").map(|x| number(x, "tie_breaker"));
    let flags = match options.get("flags") {
        None => None,
        Some(json) if json.as_i64() == Some(-1) => None,
        Some(json) => {
            let names = text(json, "flags")?.to_uppercase();
            let names: Vec<_> = names
                .split('|')
                .map(|name| name.trim().to_string())
                .collect();
            let all = [
                "ALL",
                "NONE",
                "AND",
                "NOT",
                "OR",
                "PREFIX",
                "PHRASE",
                "PRECEDENCE",
                "ESCAPE",
                "WHITESPACE",
                "FUZZY",
                "NEAR",
                "SLOP",
            ];
            if let Some(name) = names.iter().find(|name| !all.contains(&name.as_str())) {
                return Err(Error::illegal(format!(
                    "Unknown simple_query_string flag [{name}]"
                )));
            }
            (!names.iter().any(|name| name == "ALL")).then_some(names)
        }
    };
    let narrow = |x: Option<usize>| x.map_or(0, |x| u32::try_from(x).unwrap_or(u32::MAX));
    let fuzziness = options.get("fuzziness").map(Fuzziness::parse);
    let names = options.get("fields").or(options.get("default_field"));
    let settings = Options {
        simple,
        all: options
            .get("default_operator")
            .map_or(Ok(false), operator)?,
        quoted: named("quote_analyzer")?.or(analyzer.clone()),
        analyzer,
        slop: narrow(whole("phrase_slop")?),
        fuzziness: fuzziness.transpose()?.unwrap_or(match simple {
            true => Fuzziness::Edits(2),
            false => Fuzziness::default(),
        }),
        fuzzy_prefix: narrow(whole("fuzzy_prefix_length")?),
        expansions: whole("fuzzy_max_expansions")?,
        without_swaps: !set("fuzzy_transpositions", true)?,
        leading: set("allow_leading_wildcard", true)?,
        lenient: set("lenient", on_all(names))?,
        tie: tie_breaker.transpose()?.unwrap_or(tie),
        kind,
        cross: cross.collect(),
        zone: options.get("time_zone").cloned(),
        flags,
    };
    let escaped;
    let query = match set("escape", false)? {
        true => {
            let special = |c: char| "\\+-!():^[]\"{}~*?|&/".contains(c);
            let escape = |c: char| special(c).then_some('\\').into_iter().chain([c]);
            escaped = query.chars().flat_map(escape).collect::<String>();
            &escaped
        }
        false => query,
    };
    let fields = context.fields(names)?;
    let mut parser = Parser {
        context,
        tokens: tokens(query, &settings)?.into(),
        options: &settings,
        depth: 0,
    };
    let mut found = match simple {
        true => parser.simple(&fields)?,
        false => parser.group(&fields)?,
    };
    if let Some(token) = parser.tokens.pop_front() {
        return Err(failed(query, &format!("unexpected {token:?}")));
    }
    if let (
        Some(json),
        Query::Bool {
            should, minimum, ..
        },
    ) = (options.get("minimum_should_match"), &mut found)
        && !should.is_empty()
    {
        *minimum = crate::query::minimum(json, should.len())?;
    }
    Ok(found)
}

fn failed(text: &str, reason: &str) -> Error {
    Error::new(
        axum::http::StatusCode::BAD_REQUEST,
        "query_shard_exception",
        format!("Failed to parse query [{text}]: {reason}"),
    )
}

type Chars<'a> = std::iter::Peekable<std::str::Chars<'a>>;

/// Reads the number after a sign, if the sign is next.
fn suffix(chars: &mut Chars, sign: char) -> Option<String> {
    chars.next_if_eq(&sign)?;
    let digits = std::iter::from_fn(|| chars.next_if(|c| c.is_ascii_digit() || *c == '.'));
    Some(digits.collect())
}

fn factor(chars: &mut Chars, text: &str, options: &Options) -> Result<f64> {
    if options.simple {
        return Ok(1.0);
    }
    match suffix(chars, '^') {
        None => Ok(1.0),
        Some(boost) => boost
            .parse()
            .map_err(|_| failed(text, "a boost is no number")),
    }
}

fn tokens(text: &str, options: &Options) -> Result<Vec<Token>> {
    let simple = options.simple;
    let mut tokens = vec![];
    let mut chars = text.chars().peekable();
    // Without a flag these are part of words.
    let and = !simple || options.knows("AND");
    let or = !simple || options.knows("OR");
    let not = !simple || options.knows("NOT");
    let phrase = !simple || options.knows("PHRASE");
    let groups = !simple || options.knows("PRECEDENCE");
    let spaces = !simple || options.knows("WHITESPACE");
    while let Some(c) = chars.next() {
        let token = match c {
            c if c.is_whitespace() && spaces => continue,
            // One that does not end is not there.
            '"' if simple && phrase && !ends(&chars) => continue,
            '"' if phrase => {
                let mut phrase = String::new();
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some('\\') => phrase.extend(chars.next()),
                        Some(c) => phrase.push(c),
                        None => return Err(failed(text, "a phrase does not end")),
                    }
                }
                let near = !simple || options.knows("NEAR") || options.knows("SLOP");
                let slop = near.then(|| suffix(&mut chars, '~')).flatten();
                let slop = slop.map(|slop| slop.parse::<f64>());
                #[allow(clippy::as_conversions)]
                let slop = slop.and_then(|slop| slop.ok()).map(|slop| slop as u32);
                let boost = factor(&mut chars, text, options)?;
                Token::Phrase(phrase, Suffix { slop, boost })
            }
            '(' if groups => Token::Open,
            ')' if groups => Token::Close(factor(&mut chars, text, options)?),
            '+' if simple && and => Token::And,
            '+' if !simple => Token::Plus,
            '|' if simple && or => Token::Or,
            // This only counts right before something.
            '-' if simple
                && not
                && chars.peek().is_none_or(|c| {
                    (c.is_whitespace() && spaces) || (*c == '+' && and) || (*c == '|' && or)
                }) =>
            {
                continue;
            }
            '-' if not => Token::Not,
            '!' if !simple => Token::Not,
            '/' if !simple => {
                let mut pattern = String::new();
                loop {
                    match chars.next() {
                        Some('/') => break,
                        Some('\\') if chars.next_if_eq(&'/').is_some() => pattern.push('/'),
                        Some(c) => pattern.push(c),
                        None => return Err(failed(text, "a regular expression does not end")),
                    }
                }
                Token::Regexp(pattern, factor(&mut chars, text, options)?)
            }
            '[' | '{' if !simple => {
                let mut range = String::new();
                let end = loop {
                    match chars.next() {
                        Some(c @ (']' | '}')) => break c,
                        Some(c) => range.push(c),
                        None => return Err(failed(text, "a range does not end")),
                    }
                };
                let boost = factor(&mut chars, text, options)?;
                Token::Range(range, c == '[', end == ']', boost)
            }
            c => {
                let mut word = String::new();
                let mut next = Some(c);
                let mut field = false;
                while let Some(c) = next {
                    match c {
                        // Wildcards keep this, since they have escapes of their own.
                        '\\' => {
                            word.push(c);
                            word.extend(chars.next());
                        }
                        ':' if !simple => {
                            field = true;
                            break;
                        }
                        c => word.push(c),
                    }
                    let ends = |c: &char| {
                        (c.is_whitespace() && spaces)
                            || (*c == '"' && phrase)
                            || (matches!(c, '(' | ')') && groups)
                            || (simple && ((*c == '|' && or) || (*c == '+' && and)))
                    };
                    next = chars.next_if(|c| !ends(c));
                }
                match word.as_str() {
                    _ if field => Token::Field(unescape(&word)),
                    "AND" | "&&" if !simple => Token::And,
                    "OR" | "||" if !simple => Token::Or,
                    "NOT" if !simple => Token::Not,
                    _ => Token::Word(word),
                }
            }
        };
        tokens.push(token);
    }
    Ok(tokens)
}

/// Whether the phrase that starts here ends.
fn ends(chars: &Chars) -> bool {
    let mut chars = chars.clone();
    while let Some(c) = chars.next() {
        match c {
            '"' => return true,
            '\\' => drop(chars.next()),
            _ => (),
        }
    }
    false
}

/// Whether nothing in a word has a meaning.
fn is_plain(word: &str) -> bool {
    let mut chars = word.chars();
    let mut first = true;
    while let Some(c) = chars.next() {
        match c {
            '\\' => drop(chars.next()),
            '*' | '?' | '~' | '^' => return false,
            '<' | '>' if first => return false,
            _ => (),
        }
        first = false;
    }
    true
}

fn unescape(text: &str) -> String {
    let mut out = String::new();
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        out.extend(if c == '\\' { chars.next() } else { Some(c) });
    }
    out
}

struct Parser<'a> {
    context: &'a Context<'a>,
    tokens: std::collections::VecDeque<Token>,
    options: &'a Options,
    depth: usize,
}

#[derive(Clone, Copy, PartialEq)]
enum Occur {
    Must,
    Should,
    MustNot,
}

impl Parser<'_> {
    /// Reads clauses until the end or a closing parenthesis.
    ///
    /// As in Lucene, `AND` makes the clauses on both of its sides necessary, `OR` only has a meaning
    /// if `AND` is the default, and there is no other precedence.
    fn group(&mut self, fields: &[(String, f64)]) -> Result<Query> {
        self.depth += 1;
        if self.depth > 50 {
            return Err(Error::illegal("the query has too many parentheses"));
        }
        let default = if self.options.all {
            Occur::Must
        } else {
            Occur::Should
        };
        let mut clauses: Vec<(Occur, Query)> = vec![];
        let mut and = false;
        let mut or = false;
        while let Some(token) = self.tokens.front() {
            match token {
                Token::Close(_) => break,
                Token::And => and = true,
                Token::Or => or = true,
                _ => {
                    let mut occur = match (and, or) {
                        (true, _) => Occur::Must,
                        (_, true) => Occur::Should,
                        _ => default,
                    };
                    if let Some((before, _)) = clauses.last_mut()
                        && *before != Occur::MustNot
                    {
                        if and {
                            *before = Occur::Must;
                        } else if or && default == Occur::Must {
                            *before = Occur::Should;
                        }
                    }
                    if !and
                        && !or
                        && let Some(text) = self.run()
                    {
                        clauses.extend(
                            self.words(fields, &text)?
                                .into_iter()
                                .map(|query| (default, query)),
                        );
                        continue;
                    }
                    (and, or) = (false, false);
                    while let Some(token) = self.tokens.front() {
                        match token {
                            Token::Plus => occur = Occur::Must,
                            Token::Not => occur = Occur::MustNot,
                            _ => break,
                        }
                        self.tokens.pop_front();
                    }
                    clauses.extend(self.clause(fields)?.map(|query| (occur, query)));
                    continue;
                }
            }
            self.tokens.pop_front();
        }
        self.depth -= 1;
        if clauses.is_empty() {
            return Ok(Query::None);
        }
        if let [(Occur::Must | Occur::Should, _)] = &clauses[..] {
            return Ok(clauses.remove(0).1);
        }
        let mut of = |wanted| {
            let (found, rest) = std::mem::take(&mut clauses)
                .into_iter()
                .partition(|(occur, _)| *occur == wanted);
            clauses = rest;
            let found: Vec<(Occur, Query)> = found;
            found
                .into_iter()
                .map(|(_, query)| query)
                .collect::<Vec<_>>()
        };
        let (must, should, must_not) = (of(Occur::Must), of(Occur::Should), of(Occur::MustNot));
        Ok(Query::Bool {
            minimum: usize::from(must.is_empty() && !should.is_empty()),
            must,
            filter: vec![],
            should,
            must_not,
            boost: 1.0,
        })
    }

    /// Takes words that are next to each other, if there are several. Fields get to see them as one
    /// text.
    fn run(&mut self) -> Option<String> {
        let plain = |token: Option<&Token>| match token {
            Some(Token::Word(word)) => is_plain(word),
            _ => false,
        };
        let open = |token: Option<&Token>| match token {
            Some(Token::And | Token::Or) => false,
            Some(Token::Word(word)) => word != "*",
            _ => true,
        };
        let count = (1..)
            .take_while(|i| plain(self.tokens.get(*i)) && open(self.tokens.get(i + 1)))
            .count();
        if count == 0 || !plain(self.tokens.front()) {
            return None;
        }
        let words = self.tokens.drain(..=count).map(|token| match token {
            Token::Word(word) => unescape(&word),
            _ => unreachable!("checked above"),
        });
        Some(words.collect::<Vec<_>>().join(" "))
    }

    /// Finds text without any syntax. The words of a single field are clauses of their own.
    fn words(&self, fields: &[(String, f64)], text: &str) -> Result<Vec<Query>> {
        let query = self.text(fields, text, 1.0, &self.matching())?;
        Ok(match query {
            Some(Query::Leaf(Leaf::Words {
                field,
                words,
                scored,
                ..
            })) => {
                let words = words.into_iter().map(|word| {
                    Query::Leaf(Leaf::Words {
                        field,
                        words: vec![word],
                        minimum: 1,
                        scored,
                    })
                });
                words.collect()
            }
            query => query.into_iter().collect(),
        })
    }

    /// Reads a simple query until the end or a closing parenthesis. Operators apply from left to
    /// right.
    fn simple(&mut self, fields: &[(String, f64)]) -> Result<Query> {
        self.depth += 1;
        if self.depth > 50 {
            return Err(Error::illegal("the query has too many parentheses"));
        }
        let default = if self.options.all {
            Token::And
        } else {
            Token::Or
        };
        let mut clauses: Vec<Query> = vec![];
        let mut before: Option<Token> = None;
        let mut operator: Option<Token> = None;
        let mut negated = false;
        let bool = |operator: &Option<Token>, clauses: Vec<Query>| match operator {
            Some(Token::And) => Query::Bool {
                must: clauses,
                filter: vec![],
                should: vec![],
                must_not: vec![],
                minimum: 0,
                boost: 1.0,
            },
            _ => Query::Bool {
                must: vec![],
                filter: vec![],
                should: clauses,
                must_not: vec![],
                minimum: 1,
                boost: 1.0,
            },
        };
        while let Some(token) = self.tokens.front() {
            match token {
                Token::Close(_) if self.depth > 1 => break,
                Token::Close(_) => drop(self.tokens.pop_front()),
                Token::Not => {
                    negated = !negated;
                    self.tokens.pop_front();
                }
                Token::And | Token::Or => {
                    let token = self.tokens.pop_front();
                    if operator.is_none() && !clauses.is_empty() {
                        operator = token;
                    }
                    negated = false;
                }
                _ => {
                    let Some(mut query) = self.clause(fields)? else {
                        continue;
                    };
                    if std::mem::take(&mut negated) {
                        query = Query::Bool {
                            must: vec![],
                            filter: vec![],
                            should: vec![Query::All(1.0)],
                            must_not: vec![query],
                            minimum: 1,
                            boost: 1.0,
                        };
                    }
                    if !clauses.is_empty() {
                        let next = Some(operator.take().unwrap_or(default.clone()));
                        if before.is_some() && before != next {
                            clauses = vec![bool(&before, clauses)];
                        }
                        before = next;
                    }
                    clauses.push(query);
                }
            }
        }
        self.depth -= 1;
        Ok(match clauses.len() {
            0 => Query::None,
            1 => clauses.remove(0),
            _ => bool(&before, clauses),
        })
    }

    fn clause(&mut self, fields: &[(String, f64)]) -> Result<Option<Query>> {
        let Some(token) = self.tokens.pop_front() else {
            return Ok(None);
        };
        match token {
            Token::Open => {
                let query = match self.options.simple {
                    true => self.simple(fields)?,
                    false => self.group(fields)?,
                };
                match self.tokens.pop_front() {
                    Some(Token::Close(boost)) => Ok(Some(scale(query, boost)?)),
                    _ if self.options.simple => Ok(Some(query)),
                    _ => Err(Error::parsing("a parenthesis is not closed")),
                }
            }
            Token::Field(name) if name == "_exists_" => match self.tokens.pop_front() {
                Some(Token::Word(name)) => Ok(Some(self.context.exists(&unescape(&name), 1.0)?)),
                _ => Err(Error::parsing("[_exists_] needs the name of a field")),
            },
            Token::Field(mut name) => {
                // Only the last of several counts. Recursion could go as deep as the text is long.
                while let Some(Token::Field(next)) = self.tokens.front()
                    && next != "_exists_"
                {
                    name.clone_from(next);
                    self.tokens.pop_front();
                }
                let fields = self.context.fields(Some(&Json::from(name)))?;
                let query = self.clause(&fields)?;
                query
                    .map(Some)
                    .ok_or_else(|| Error::parsing("a field has no value"))
            }
            Token::Phrase(text, suffix) => {
                let slop = suffix.slop.unwrap_or(self.options.slop);
                let analyzer = &self.options.quoted;
                self.best(fields, self.options.tie, |context, name, boost| {
                    let text = Json::from(text.as_str());
                    let boost = boost * suffix.boost;
                    context.phrase(name, &text, slop, None, analyzer.clone(), boost)
                })
            }
            Token::Regexp(pattern, factor) => {
                let pattern = Pattern::Regexp {
                    pattern,
                    flags: flags::ALL,
                    fold: false,
                    max_states: DEFAULT_MAX_STATES,
                };
                pattern.check().map_err(Error::illegal)?;
                self.on_each(fields, |context, name, boost| {
                    context.word(name, pattern.clone(), boost * factor)
                })
            }
            Token::Range(range, from, to, factor) => {
                let bounds: Vec<_> = range.split_whitespace().collect();
                let &[low, "TO", high] = &bounds[..] else {
                    return Err(Error::parsing(format!("[{range}] is not a range")));
                };
                let mut options = Object::new();
                for (value, key) in [
                    (low, if from { "gte" } else { "gt" }),
                    (high, if to { "lte" } else { "lt" }),
                ] {
                    if value != "*" {
                        let value = unescape(value.trim_matches('"'));
                        options.insert(key.into(), json!(value));
                    }
                }
                self.range(fields, options, factor)
            }
            Token::Word(word) => self.word(fields, &word),
            Token::Close(_) | Token::And | Token::Or | Token::Not | Token::Plus => Ok(None),
        }
    }

    fn range(
        &self,
        fields: &[(String, f64)],
        options: Object,
        factor: f64,
    ) -> Result<Option<Query>> {
        let zone = &self.options.zone;
        self.on_each(fields, |context, name, boost| {
            let date = context.index.field(name);
            let date = date.is_some_and(|(_, field)| field.type_name() == "date");
            let mut options = options.clone();
            if let (Some(zone), true) = (zone, date) {
                options.insert("time_zone".into(), zone.clone());
            }
            context.range(name, &options, boost * factor)
        })
    }

    fn word(&self, fields: &[(String, f64)], word: &str) -> Result<Option<Query>> {
        let options = self.options;
        let prefixes = !options.simple || options.knows("PREFIX");
        if word == "*" && prefixes {
            return match fields {
                [(name, _)] => Ok(Some(self.context.exists(name, 1.0)?)),
                _ => Ok(Some(Query::All(1.0))),
            };
        }
        let (word, factor) = match word.rsplit_once('^') {
            Some((word, boost)) if !options.simple && boost.parse::<f64>().is_ok() => {
                (word, boost.parse::<f64>().expect("checked"))
            }
            _ => (word, 1.0),
        };
        if !options.simple {
            for (sign, key) in [(">=", "gte"), ("<=", "lte"), (">", "gt"), ("<", "lt")] {
                if let Some(value) = word.strip_prefix(sign) {
                    let bounds = Object::from_iter([(key.to_string(), json!(unescape(value)))]);
                    return self.range(fields, bounds, factor);
                }
            }
        }
        let mut matching = self.matching();
        let mut plain = word;
        let fuzzy = !options.simple || options.knows("FUZZY");
        if let Some((word, edits)) = word.rsplit_once('~').filter(|_| fuzzy)
            && !word.ends_with('\\')
        {
            matching.fuzzy_prefix = options.fuzzy_prefix;
            matching.without_swaps = options.without_swaps;
            matching.expansions = options.expansions;
            matching.fuzziness = match edits {
                "" => Some(options.fuzziness),
                edits => Some(Fuzziness::parse(&json!(edits))?),
            };
            plain = word;
        }
        let special = |c: char| c == '*' || (c == '?' && !options.simple);
        let bare = plain.replace("\\*", "").replace("\\?", "");
        let pattern = match options.simple {
            // Only the end of a word can be open.
            true => prefixes && bare.ends_with('*'),
            false => bare.contains(special),
        };
        if pattern && !options.leading && bare.starts_with(special) {
            return Err(failed(word, "'*' or '?' not allowed as first character"));
        }
        if !pattern {
            return self.text(fields, &unescape(plain), factor, &matching);
        }
        self.on_each(fields, |context, name, boost| {
            let boost = boost * factor;
            // Words are in lowercase, but nothing analyzes a pattern.
            let text = context
                .index
                .field(name)
                .is_some_and(|(_, f)| f.type_name() == "text");
            let plain = match text {
                true => mz_text_analysis::lowercase(plain),
                false => plain.into(),
            };
            if options.simple {
                let text = unescape(plain.strip_suffix('*').expect("checked"));
                return context.word(name, Pattern::Prefix { text, fold: false }, boost);
            }
            context.word(name, wildcard(&plain, false), boost)
        })
    }

    fn matching(&self) -> Matching<'_> {
        Matching {
            all: self.options.all,
            analyzer: self.options.analyzer.clone(),
            last_as_prefix: self.options.kind == Kind::BoolPrefix,
            ..Matching::default()
        }
    }

    /// Finds the words of a text.
    fn text(
        &self,
        fields: &[(String, f64)],
        text: &str,
        factor: f64,
        matching: &Matching,
    ) -> Result<Option<Query>> {
        let value = Json::from(text);
        let options = self.options;
        if options.kind == Kind::Cross && matching.fuzziness.is_none() {
            let query = self
                .context
                .cross(&value, fields, &options.cross, options.tie, factor);
            return query.map(Some);
        }
        let prefix = match options.kind {
            Kind::Phrase => None,
            Kind::PhrasePrefix => Some(MAX_EXPANSIONS),
            _ => {
                return self.on_each(fields, |context, name, boost| {
                    context.matches(name, &value, matching, boost * factor)
                });
            }
        };
        self.on_each(fields, |context, name, boost| {
            let analyzer = options.analyzer.clone();
            context.phrase(name, &value, 0, prefix, analyzer, boost * factor)
        })
    }

    fn on_each(
        &self,
        fields: &[(String, f64)],
        query: impl Fn(&Context, &str, f64) -> Result<Query>,
    ) -> Result<Option<Query>> {
        // The simple syntax adds up everything but phrases.
        let tie = if self.options.simple {
            1.0
        } else {
            self.options.tie
        };
        self.best(fields, tie, query)
    }

    /// Finds the best match in any of the fields.
    fn best(
        &self,
        fields: &[(String, f64)],
        tie: f64,
        query: impl Fn(&Context, &str, f64) -> Result<Query>,
    ) -> Result<Option<Query>> {
        let queries = fields.iter().map(|(name, boost)| {
            let query = query(self.context, name, *boost);
            match self.options.lenient {
                true => Ok(query.unwrap_or(Query::None)),
                false => query,
            }
        });
        let mut queries = queries.collect::<Result<Vec<_>>>()?;
        Ok(Some(match queries.len() {
            0 => Query::None,
            1 => queries.remove(0),
            _ => Query::DisMax {
                queries,
                tie,
                boost: 1.0,
            },
        }))
    }
}
