// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads the query language of OpenSearch.
//!
//! Whatever this does not know is an error and never ignored.

use std::collections::BTreeSet;

use base64::Engine;
use mz_ddir_client::Bounds;
use mz_search_functions::pattern::{DEFAULT_MAX_STATES, flags};
use mz_search_functions::positions::{PhraseTerm, PositionQuery, Positional};
use mz_text_analysis::{Analyzer, Token};
use serde_json::{Map, Value as Json};

use crate::date_format::{Format, Zone};
use crate::dates;
use crate::error::{Error, Result};
use crate::functions::Computed;
use crate::mapping::{
    Field, FieldType, Index, Keyword, KeywordKind, Scoring, Space, Text, addresses,
};
use crate::{positional, syntax, value};

pub use mz_search_functions::pattern::TermPattern as Pattern;

/// The most clauses that a query can have, as in OpenSearch.
const MAX_CLAUSES: usize = 1024;

/// The most values of a `terms` query, as in OpenSearch.
const MAX_TERMS: usize = 65_536;

/// The most terms that a fuzzy word stands for without another limit, as in OpenSearch.
pub const MAX_EXPANSIONS: usize = 50;

#[derive(Clone, Debug, PartialEq)]
pub enum Query {
    All(f64),
    None,
    Leaf(Leaf),
    Bool {
        must: Vec<Query>,
        filter: Vec<Query>,
        should: Vec<Query>,
        must_not: Vec<Query>,
        /// How many of `should` have to match.
        minimum: usize,
        boost: f64,
    },
    DisMax {
        queries: Vec<Query>,
        tie: f64,
        boost: f64,
    },
    Constant(Box<Query>, f64),
    Boosting {
        positive: Box<Query>,
        negative: Box<Query>,
        /// What the score is multiplied with if `negative` matches.
        factor: f64,
        boost: f64,
    },
}

/// Which of the closest vectors a query finds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Limit {
    Count(usize),
    /// Those with at least this score.
    Score(f64),
}

/// A query that one part of the index answers.
#[derive(Clone, Debug, PartialEq)]
pub enum Leaf {
    /// Documents with at least `minimum` of these words, which count apart by their `number`.
    Words {
        field: usize,
        words: Vec<Word>,
        minimum: usize,
        /// Whether to score with BM25 and not with the words' boosts alone.
        scored: bool,
    },
    Column {
        field: usize,
        test: Test,
        boost: f64,
    },
    Phrase {
        field: usize,
        terms: Vec<String>,
        /// Whether the last term can go on.
        /// Whether the last term is only the start of one, and then how many terms it stands for.
        prefix: Option<usize>,
        boost: f64,
    },
    /// Terms with conditions on their positions.
    Positions {
        field: usize,
        query: Positional,
        boost: f64,
    },
    /// Documents with any of the terms in any of the fields, scored as if the fields were one in
    /// which what is in each counts as often as its weight says.
    Combined {
        fields: Vec<(usize, f64)>,
        terms: Vec<String>,
        boost: f64,
    },
    Computed(Box<Computed>),
    /// Documents around those that match a query of a deeper scope.
    Nested {
        scope: usize,
        query: Box<Query>,
        mode: ScoreMode,
        boost: f64,
    },
    /// Documents that others which match name as their parent. This also finds parents that are not
    /// there.
    Parents {
        query: Box<Query>,
        mode: ScoreMode,
        /// The least and the greatest number of children.
        children: (usize, usize),
        boost: f64,
    },
    /// Documents that name one that matches as their parent.
    Children {
        query: Box<Query>,
        scored: bool,
        boost: f64,
    },
    Ids(Vec<String>, f64),
    Knn {
        field: usize,
        vector: Vec<f64>,
        limit: Limit,
        filter: Option<Box<Query>>,
        boost: f64,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Word {
    pub number: usize,
    pub pattern: Pattern,
    pub boost: f64,
    /// Words with the same number here all count as frequent as the most frequent of them.
    pub blend: Option<usize>,
    /// The most terms that a fuzzy one stands for.
    pub expansions: usize,
}

impl Word {
    pub fn new(number: usize, pattern: Pattern, boost: f64) -> Self {
        Word {
            number,
            pattern,
            boost,
            blend: None,
            expansions: MAX_EXPANSIONS,
        }
    }
}

/// What some value of a document must be.
#[derive(Clone, Debug, PartialEq)]
pub enum Test {
    Exists,
    /// From and to, both included.
    Longs(i64, i64),
    /// With whether each bound is included.
    Doubles((f64, bool), (f64, bool)),
    /// Some range of the document has the relation to this one, whose ends are literals of a
    /// program.
    Ranges {
        relation: Relation,
        from: String,
        to: String,
    },
}

/// What the scores of several documents make together.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ScoreMode {
    Avg,
    Max,
    Min,
    Sum,
    /// The score is the boost for the parents of others, and 0 around nested documents.
    None,
}

impl ScoreMode {
    fn parse(options: &Object, default: Self) -> Result<Self> {
        let Some(json) = options.get("score_mode") else {
            return Ok(default);
        };
        Ok(match text(json, "score_mode")?.as_str() {
            "avg" => ScoreMode::Avg,
            "max" => ScoreMode::Max,
            "min" => ScoreMode::Min,
            "sum" => ScoreMode::Sum,
            "none" => ScoreMode::None,
            other => {
                let error = format!("No score mode for child query [{other}] found");
                return Err(Error::illegal(error));
            }
        })
    }
}

/// How a range of a document relates to that of a query.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Relation {
    Intersects,
    Within,
    Contains,
}

/// What a query depends on.
#[derive(Clone, Copy, Debug)]
pub struct Context<'a> {
    pub index: &'a Index,
    /// In milliseconds since the epoch.
    pub now: i64,
    /// Which documents a query is about, as in [`Field::scope`].
    pub scope: usize,
}

pub type Object = Map<String, Json>;

pub fn object<'a>(json: &'a Json, what: &str) -> Result<&'a Object> {
    let object = json.as_object();
    object.ok_or_else(|| Error::parsing(format!("[{what}] must be an object")))
}

/// Refuses keys that nothing reads.
pub fn known(object: &Object, what: &str, keys: &[&str]) -> Result<()> {
    match object.keys().find(|key| !keys.contains(&key.as_str())) {
        Some(key) => Err(Error::parsing(format!("[{what}] does not support [{key}]"))),
        None => Ok(()),
    }
}

/// The only entry of an object.
pub fn single<'a>(json: &'a Json, what: &str) -> Result<(&'a str, &'a Json)> {
    let mut entries = object(json, what)?.iter();
    match (entries.next(), entries.next()) {
        (Some((key, value)), None) => Ok((key, value)),
        _ => Err(Error::parsing(format!("[{what}] needs exactly one name"))),
    }
}

/// The field of a query with its options, next to those that every query can have.
pub fn single_field<'a>(options: &'a Object, what: &str) -> Result<(&'a str, &'a Json)> {
    let own = ["boost", "_name"];
    let mut fields = options
        .iter()
        .filter(|(key, _)| !own.contains(&key.as_str()));
    match (fields.next(), fields.next()) {
        (Some((name, body)), None) => Ok((name, body)),
        _ => Err(Error::parsing(format!("[{what}] needs exactly one field"))),
    }
}

pub fn number(json: &Json, what: &str) -> Result<f64> {
    let number = match json {
        Json::String(text) => text.parse().ok(),
        json => json.as_f64(),
    };
    let number = number.filter(|x| x.is_finite());
    number.ok_or_else(|| Error::parsing(format!("[{what}] must be a number, found {json}")))
}

pub fn count(json: &Json, what: &str) -> Result<usize> {
    let count = json.as_u64().and_then(|n| usize::try_from(n).ok());
    count.ok_or_else(|| Error::illegal(format!("[{what}] must be a whole number, found {json}")))
}

pub fn flag(json: &Json, what: &str) -> Result<bool> {
    match json {
        Json::Bool(x) => Ok(*x),
        Json::String(x) if x == "true" => Ok(true),
        Json::String(x) if x == "false" => Ok(false),
        _ => Err(Error::parsing(format!(
            "[{what}] must be true or false, found {json}"
        ))),
    }
}

/// A scalar as the text that it has in an index.
pub fn text(json: &Json, what: &str) -> Result<String> {
    match json {
        Json::String(text) => Ok(text.clone()),
        Json::Number(_) | Json::Bool(_) => Ok(json.to_string()),
        _ => Err(Error::parsing(format!(
            "[{what}] must be a value, found {json}"
        ))),
    }
}

/// One item or a list of them.
pub fn many(json: &Json) -> &[Json] {
    match json {
        Json::Array(items) => items,
        item => std::slice::from_ref(item),
    }
}

pub fn boost(options: &Object) -> Result<f64> {
    let boost = options
        .get("boost")
        .map_or(Ok(1.0), |x| number(x, "boost"))?;
    if boost < 0.0 {
        return Err(Error::illegal("negative [boost] are not allowed"));
    }
    Ok(boost)
}

pub fn required<'a>(options: &'a Object, what: &str, key: &str) -> Result<&'a Json> {
    let value = options.get(key);
    value.ok_or_else(|| Error::parsing(format!("[{what}] requires [{key}]")))
}

/// How many of `count` have to match.
///
/// Conditions such as `2<-25% 9<-3` each apply to more clauses than their number, and the last of
/// those that apply counts.
pub fn minimum(json: &Json, count: usize) -> Result<usize> {
    let bad = || Error::illegal(format!("invalid [minimum_should_match] of {json}"));
    let spec = match json {
        Json::String(text) => text.trim().to_string(),
        json => json.as_i64().ok_or_else(bad)?.to_string(),
    };
    let total = i64::try_from(count).map_err(|_| bad())?;
    let simple = |spec: &str| {
        let need = match spec.strip_suffix('%') {
            Some(percent) => {
                let percent: i64 = percent.parse().map_err(|_| bad())?;
                total.checked_mul(percent).ok_or_else(bad)? / 100
            }
            None => spec.parse().map_err(|_| bad())?,
        };
        Ok::<_, Error>(if need < 0 { total + need } else { need })
    };
    let need = if spec.contains('<') {
        let mut need = total;
        // There can be spaces around the sign.
        let spec = spec.split('<').map(str::trim).collect::<Vec<_>>().join("<");
        for condition in spec.split_whitespace() {
            let (above, then) = condition.split_once('<').ok_or_else(bad)?;
            if total <= above.parse().map_err(|_| bad())? {
                break;
            }
            need = simple(then)?;
        }
        need
    } else {
        simple(&spec)?
    };
    usize::try_from(need.max(0)).map_err(|_| bad())
}

/// How a `match` query reads its text.
#[derive(Clone, Debug, Default)]
pub struct Matching<'a> {
    pub all: bool,
    pub minimum: Option<&'a Json>,
    pub fuzziness: Option<Fuzziness>,
    pub fuzzy_prefix: u32,
    /// Whether to count a swap of two characters as two edits.
    pub without_swaps: bool,
    pub analyzer: Option<Analyzer>,
    /// Whether the last word can go on.
    pub last_as_prefix: bool,
    /// The most terms that a word stands for.
    pub expansions: Option<usize>,
    /// Whether text without words finds everything.
    pub none_is_all: bool,
    /// Whether the words of a synonym do not have to be next to each other.
    pub apart: bool,
}

#[derive(Clone, Copy, Debug)]
pub enum Fuzziness {
    /// The lengths from which a word can have one edit and two.
    Auto(usize, usize),
    Edits(u32),
}

impl Default for Fuzziness {
    fn default() -> Self {
        Fuzziness::Auto(3, 6)
    }
}

impl Fuzziness {
    pub fn parse(json: &Json) -> Result<Self> {
        let spec = text(json, "fuzziness")?.to_uppercase();
        let bad = || Error::illegal(format!("Invalid fuzziness value: {spec}"));
        if spec == "AUTO" {
            return Ok(Fuzziness::default());
        }
        if let Some(lengths) = spec.strip_prefix("AUTO:") {
            let (low, high) = lengths.split_once(',').ok_or_else(bad)?;
            let low = low.trim().parse().map_err(|_| bad())?;
            let high = high.trim().parse().map_err(|_| bad())?;
            return if low <= high {
                Ok(Fuzziness::Auto(low, high))
            } else {
                Err(bad())
            };
        }
        match spec.as_str() {
            "0" | "0.0" => Ok(Fuzziness::Edits(0)),
            "1" | "1.0" => Ok(Fuzziness::Edits(1)),
            "2" | "2.0" => Ok(Fuzziness::Edits(2)),
            _ => Err(bad()),
        }
    }

    pub fn pattern(self, text: &str, prefix: u32, transpositions: bool) -> Pattern {
        let length = text.chars().count();
        let distance = match self {
            Fuzziness::Edits(n) => n,
            Fuzziness::Auto(low, _) if length < low => 0,
            Fuzziness::Auto(_, high) if length < high => 1,
            Fuzziness::Auto(..) => 2,
        };
        let text = text.to_string();
        if distance == 0 {
            return Pattern::Exact { text };
        }
        Pattern::Fuzzy {
            text,
            distance,
            prefix,
            transpositions,
        }
    }
}

/// Where a query looks for a field.
enum Target<'a> {
    Id,
    Field(usize, &'a Field),
    /// A path below a `flat_object`, as its terms spell it.
    Flat(usize, String),
    /// OpenSearch finds nothing in a field that it does not know.
    Unmapped,
}

impl<'a> Context<'a> {
    fn target(&self, name: &str) -> Target<'a> {
        if name == "_id" {
            return Target::Id;
        }
        let own = |found: &(usize, &Field)| found.1.scope == self.scope;
        if let Some((i, field)) = self.index.field(name).filter(own) {
            return match field.typ {
                FieldType::FlatObject => Target::Flat(i, "=".into()),
                _ => Target::Field(i, field),
            };
        }
        for (end, _) in name.rmatch_indices('.') {
            if let Some((i, field)) = self.index.field(&name[..end]).filter(own)
                && field.typ == FieldType::FlatObject
            {
                return Target::Flat(i, format!("{}=", &name[end + 1..]));
            }
        }
        Target::Unmapped
    }

    pub fn query(&self, json: &Json) -> Result<Query> {
        let mut clauses = 0;
        self.parse(json, &mut clauses)
    }

    fn parse(&self, json: &Json, clauses: &mut usize) -> Result<Query> {
        *clauses += 1;
        if *clauses > MAX_CLAUSES {
            let error = format!("maxClauseCount is set to {MAX_CLAUSES}");
            return Err(Error::new(
                axum::http::StatusCode::BAD_REQUEST,
                "too_many_clauses",
                error,
            ));
        }
        let (kind, body) = single(json, "query")?;
        let unnamed = without_name(body);
        let body = unnamed.as_ref().unwrap_or(body);
        let what = kind;
        let mut inner = |json: &Json| self.parse(json, clauses);
        let mut list = |options: &Object, key: &str| -> Result<Vec<Query>> {
            let queries = options.get(key).map_or(&[][..], many);
            queries.iter().map(&mut inner).collect()
        };
        match kind {
            "match_all" => {
                let options = object(body, what)?;
                known(options, what, &["boost"])?;
                Ok(Query::All(boost(options)?))
            }
            "match_none" => Ok(Query::None),
            "bool" => {
                let options = object(body, what)?;
                let keys = [
                    "must",
                    "filter",
                    "should",
                    "must_not",
                    "minimum_should_match",
                    "boost",
                    "adjust_pure_negative",
                ];
                known(options, what, &keys)?;
                let must = list(options, "must")?;
                let filter = list(options, "filter")?;
                let should = list(options, "should")?;
                let must_not = list(options, "must_not")?;
                let boost = boost(options)?;
                if must.len() + filter.len() + should.len() + must_not.len() == 0 {
                    return Ok(Query::All(boost));
                }
                let optional = !(must.is_empty() && filter.is_empty());
                let minimum = match options.get("minimum_should_match") {
                    // One has to match if nothing else does.
                    Some(json) if !optional && !should.is_empty() => {
                        minimum(json, should.len())?.max(1)
                    }
                    Some(json) => minimum(json, should.len())?,
                    None => usize::from(!optional && !should.is_empty()),
                };
                Ok(Query::Bool {
                    must,
                    filter,
                    should,
                    must_not,
                    minimum,
                    boost,
                })
            }
            "dis_max" => {
                let options = object(body, what)?;
                known(options, what, &["queries", "tie_breaker", "boost"])?;
                let tie = options.get("tie_breaker");
                Ok(Query::DisMax {
                    queries: list(options, "queries")?,
                    tie: tie.map_or(Ok(0.0), |x| number(x, "tie_breaker"))?,
                    boost: boost(options)?,
                })
            }
            "constant_score" => {
                let options = object(body, what)?;
                known(options, what, &["filter", "boost"])?;
                let query = inner(required(options, what, "filter")?)?;
                Ok(Query::Constant(Box::new(query), boost(options)?))
            }
            "boosting" => {
                let options = object(body, what)?;
                known(
                    options,
                    what,
                    &["positive", "negative", "negative_boost", "boost"],
                )?;
                let positive = inner(required(options, what, "positive")?)?;
                let negative = inner(required(options, what, "negative")?)?;
                let factor = required(options, what, "negative_boost")?;
                Ok(Query::Boosting {
                    positive: Box::new(positive),
                    negative: Box::new(negative),
                    factor: number(factor, "negative_boost")?,
                    boost: boost(options)?,
                })
            }
            "ids" => {
                let options = object(body, what)?;
                known(options, what, &["values", "boost"])?;
                let ids = many(required(options, what, "values")?).iter();
                let ids = ids.map(|id| text(id, "values")).collect::<Result<_>>()?;
                Ok(Query::Leaf(Leaf::Ids(ids, boost(options)?)))
            }
            "exists" => {
                let options = object(body, what)?;
                known(options, what, &["field", "boost"])?;
                let name = text(required(options, what, "field")?, "field")?;
                self.exists(&name, boost(options)?)
            }
            "knn" => {
                let (name, body) = single(body, what)?;
                let options = object(body, what)?;
                let keys = [
                    "vector",
                    "k",
                    "min_score",
                    "max_distance",
                    "filter",
                    "boost",
                    // Every vector is compared, so there is nothing to tune.
                    "method_parameters",
                    "rescore",
                ];
                known(options, what, &keys)?;
                let filter = options.get("filter").map(&mut inner).transpose()?;
                self.knn(name, options, filter)
            }
            "terms" => {
                let options = object(body, what)?;
                let boost = boost(options)?;
                let mut fields = options
                    .iter()
                    .filter(|(name, _)| !matches!(name.as_str(), "boost" | "value_type"));
                let (Some((name, values)), None) = (fields.next(), fields.next()) else {
                    return Err(Error::parsing("[terms] query requires exactly one field"));
                };
                let bits;
                let values = match (values, options.get("value_type")) {
                    (values, Some(typ)) if *typ == Json::from("bitmap") => {
                        let encoded = many(values).first().unwrap_or(&Json::Null);
                        bits = bitmap(&text(encoded, name)?)?;
                        &bits
                    }
                    (Json::Array(values), None) => values,
                    (Json::Array(values), Some(typ)) if *typ == Json::from("default") => values,
                    _ => return Err(Error::parsing("[terms] query does not support this value")),
                };
                if values.len() > MAX_TERMS {
                    return Err(Error::illegal(format!(
                        "The number of terms [{}] used in the Terms Query request has exceeded the \
                         allowed maximum of [{MAX_TERMS}]",
                        values.len()
                    )));
                }
                self.values(name, values, boost)
            }
            "multi_match" => self.multi_match(object(body, what)?),
            "combined_fields" => self.combined_fields(object(body, what)?),
            "query_string" | "simple_query_string" => {
                let options = object(body, what)?;
                let query = text(required(options, what, "query")?, "query")?;
                let simple = kind == "simple_query_string";
                let query = syntax::parse(self, &query, options, simple)?;
                scale(query, boost(options)?)
            }
            "wrapper" => {
                let options = object(body, what)?;
                known(options, what, &["query"])?;
                let encoded = text(required(options, what, "query")?, "query")?;
                let decoded = base64::prelude::BASE64_STANDARD.decode(encoded);
                let decoded = decoded.map_err(|e| Error::parsing(e.to_string()))?;
                let json = serde_json::from_slice(&decoded);
                inner(&json.map_err(|e| Error::parsing(e.to_string()))?)
            }
            "match"
            | "match_phrase"
            | "match_phrase_prefix"
            | "match_bool_prefix"
            | "_word"
            | "term"
            | "range"
            | "prefix"
            | "wildcard"
            | "regexp"
            | "fuzzy" => {
                let (name, body) = single(body, what)?;
                self.on_field(kind, name, body)
            }
            kind if positional::SPANS.contains(&kind) => {
                let options = object(body, what)?;
                let mut name = None;
                let query = positional::span(json, &mut name, 0)?;
                let name = name.ok_or_else(|| Error::parsing(format!("[{kind}] has no field")))?;
                // A term has its boost next to its value.
                let options = match options.get(&name) {
                    Some(Json::Object(options)) => options,
                    _ => options,
                };
                self.positions(&name, PositionQuery::Span(query), boost(options)?)
            }
            "intervals" => {
                let (name, body) = single(body, what)?;
                let mut rule = object(body, what)?.clone();
                let boost = boost(&rule)?;
                rule.remove("boost");
                let field = match self.target(name) {
                    Target::Field(_, field) => field,
                    Target::Unmapped => return Ok(Query::None),
                    _ => return Err(wrong_type("intervals", name)),
                };
                let FieldType::Text(options) = &field.typ else {
                    return Err(wrong_type("intervals", name));
                };
                let analyzer = |name: &str| self.analyzer(name);
                let query = positional::intervals(&Json::Object(rule), options, &analyzer, 0)?;
                self.positions(name, PositionQuery::Intervals(query), boost)
            }
            "script" | "script_score" | "function_score" | "terms_set" | "rank_feature"
            | "distance_feature" | "geo_distance" | "geo_bounding_box" | "geo_polygon"
            | "geo_shape" | "xy_shape" => {
                let query = self.computed(kind, body, inner)?;
                Ok(query.expect("it knows these"))
            }
            "nested" => {
                let options = object(body, what)?;
                let keys = [
                    "path",
                    "query",
                    "score_mode",
                    "ignore_unmapped",
                    "inner_hits",
                    "boost",
                ];
                known(options, what, &keys)?;
                let path = text(required(options, what, "path")?, "path")?;
                let boost = boost(options)?;
                let mode = ScoreMode::parse(options, ScoreMode::Avg)?;
                let Some(scope) = self.index.scope(&path) else {
                    return unmapped(options, || {
                        format!("[nested] failed to find nested object under path [{path}]")
                    });
                };
                let inside = Context { scope, ..*self };
                let query = inside.parse(required(options, what, "query")?, clauses)?;
                Ok(Query::Leaf(Leaf::Nested {
                    scope,
                    query: Box::new(query),
                    mode,
                    boost,
                }))
            }
            "has_child" => {
                let options = object(body, what)?;
                let keys = [
                    "type",
                    "query",
                    "score_mode",
                    "min_children",
                    "max_children",
                    "ignore_unmapped",
                    "inner_hits",
                    "boost",
                ];
                known(options, what, &keys)?;
                let child = text(required(options, what, "type")?, "type")?;
                let query = inner(required(options, what, "query")?)?;
                let relations = self.index.join().map(|(_, relations)| relations);
                let parent = relations.and_then(|relations| {
                    let mut all = relations.iter();
                    all.find(|(_, children)| children.contains(&child))
                });
                let Some((parent, _)) = parent else {
                    return unmapped(options, || {
                        format!("[has_child] join field has no parent type for [{child}]")
                    });
                };
                let least = options.get("min_children");
                let least = least.map_or(Ok(1), |x| count(x, "min_children"))?.max(1);
                let most = options.get("max_children");
                let most = most.map_or(Ok(usize::MAX), |x| count(x, "max_children"))?;
                if most < least {
                    return Err(Error::illegal("[max_children] is less than [min_children]"));
                }
                let found = Query::Leaf(Leaf::Parents {
                    query: Box::new(within(query, self.relation(&child))),
                    mode: ScoreMode::parse(options, ScoreMode::None)?,
                    children: (least, most),
                    boost: boost(options)?,
                });
                Ok(within(found, self.relation(parent)))
            }
            "has_parent" => {
                let options = object(body, what)?;
                let keys = [
                    "parent_type",
                    "query",
                    "score",
                    "ignore_unmapped",
                    "inner_hits",
                    "boost",
                ];
                known(options, what, &keys)?;
                let parent = text(required(options, what, "parent_type")?, "parent_type")?;
                let query = inner(required(options, what, "query")?)?;
                let relations = self.index.join().map(|(_, relations)| relations);
                let children = relations.and_then(|relations| relations.get(&parent));
                let Some(children) = children else {
                    return unmapped(options, || {
                        format!("[has_parent] join field has no children for [{parent}]")
                    });
                };
                let scored = options
                    .get("score")
                    .map_or(Ok(false), |x| flag(x, "score"))?;
                let found = Query::Leaf(Leaf::Children {
                    query: Box::new(within(query, self.relation(&parent))),
                    scored,
                    boost: boost(options)?,
                });
                let children = children.iter().map(|child| self.relation(child));
                Ok(within(found, any(children.collect())))
            }
            "parent_id" => {
                let options = object(body, what)?;
                known(options, what, &["type", "id", "ignore_unmapped", "boost"])?;
                let child = text(required(options, what, "type")?, "type")?;
                let id = text(required(options, what, "id")?, "id")?;
                let Some((join, relations)) = self.index.join() else {
                    return unmapped(options, || {
                        format!("[parent_id] no relation found for child [{child}]")
                    });
                };
                if !relations.values().flatten().any(|name| *name == child) {
                    return unmapped(options, || {
                        format!("[parent_id] no relation found for child [{child}]")
                    });
                }
                let field = format!("{}#parent", self.index.fields[join].name);
                let (field, _) = self.index.field(&field).expect("every join has one");
                let words = vec![Word::new(0, Pattern::Exact { text: id }, boost(options)?)];
                let named = Query::Leaf(Leaf::Words {
                    field,
                    words,
                    minimum: 1,
                    scored: true,
                });
                Ok(within(named, self.relation(&child)))
            }
            "neural_sparse" => self.sparse(body),
            "more_like_this" | "hybrid" | "neural" | "agentic" | "percolate" | "common" => {
                Err(Error::unsupported(format!("the query [{kind}]")))
            }
            _ => Err(Error::parsing(format!("unknown query [{kind}]"))),
        }
    }

    /// A query whose body has the name of a field, and then either a value or options.
    fn on_field(&self, kind: &str, name: &str, body: &Json) -> Result<Query> {
        let empty = Object::new();
        let (options, short) = match body {
            Json::Object(options) => (options, None),
            value => (&empty, Some(value)),
        };
        let boost = boost(options)?;
        let value = |key: &str| match short {
            Some(value) => Ok(value),
            None => required(options, kind, key),
        };
        let analyzer = || {
            let name = options.get("analyzer").map(|x| text(x, "analyzer"));
            name.transpose()?
                .map(|name| self.analyzer(&name))
                .transpose()
        };
        match kind {
            "match" | "match_bool_prefix" => {
                let keys = [
                    "query",
                    "operator",
                    "minimum_should_match",
                    "fuzziness",
                    "prefix_length",
                    "analyzer",
                    "boost",
                    "lenient",
                    "max_expansions",
                    "zero_terms_query",
                    "fuzzy_transpositions",
                    "fuzzy_rewrite",
                    "auto_generate_synonyms_phrase_query",
                ];
                known(options, kind, &keys)?;
                rewrite(options, "fuzzy_rewrite")?;
                let expansions = options.get("max_expansions");
                let expansions = expansions.map(|x| count(x, "max_expansions")).transpose()?;
                if expansions == Some(0) {
                    return Err(Error::illegal("[max_expansions] must be positive"));
                }
                let (fuzziness, fuzzy_prefix, without_swaps) =
                    edits(options, "fuzzy_transpositions")?;
                let matching = Matching {
                    all: options.get("operator").map_or(Ok(false), operator)?,
                    minimum: options.get("minimum_should_match"),
                    fuzziness,
                    fuzzy_prefix,
                    without_swaps,
                    analyzer: analyzer()?,
                    last_as_prefix: kind == "match_bool_prefix",
                    expansions,
                    none_is_all: none_is_all(options)?,
                    apart: options
                        .get("auto_generate_synonyms_phrase_query")
                        .map_or(Ok(true), |x| flag(x, "auto_generate_synonyms_phrase_query"))
                        .map(|phrases| !phrases)?,
                };
                lenient(
                    options,
                    self.matches(name, value("query")?, &matching, boost),
                )
            }
            "match_phrase" | "match_phrase_prefix" => {
                let keys = [
                    "query",
                    "slop",
                    "analyzer",
                    "boost",
                    "max_expansions",
                    "zero_terms_query",
                ];
                known(options, kind, &keys)?;
                let slop = options.get("slop").map_or(Ok(0), |x| count(x, "slop"))?;
                let slop = u32::try_from(slop).unwrap_or(u32::MAX);
                let expansions = options.get("max_expansions");
                let expansions = expansions.map_or(Ok(50), |x| count(x, "max_expansions"))?;
                if expansions == 0 {
                    return Err(Error::illegal("[max_expansions] must be positive"));
                }
                let prefix = (kind == "match_phrase_prefix").then_some(expansions);
                let found = self.phrase(name, value("query")?, slop, prefix, analyzer()?, boost)?;
                // Only text without words gives this for a field that is there.
                Ok(match found {
                    Query::None
                        if none_is_all(options)?
                            && matches!(
                                self.target(name),
                                Target::Field(_, field) if matches!(field.typ, FieldType::Text(_))
                            ) =>
                    {
                        Query::All(boost)
                    }
                    found => found,
                })
            }
            "term" => {
                known(options, kind, &["value", "boost", "case_insensitive"])?;
                let value = value("value")?;
                if fold(options)? {
                    let pattern = escape(&text(value, kind)?);
                    return self.word(name, wildcard(&pattern, true), boost);
                }
                self.values(name, std::slice::from_ref(value), boost)
            }
            // Only [`crate::rewrite`] makes these. Unlike others, they also score terms of keywords.
            "_word" => {
                let text = text(value("value")?, kind)?;
                let mut query = self.word(name, Pattern::Exact { text }, boost)?;
                if let Query::Leaf(Leaf::Words { scored, .. }) = &mut query {
                    *scored = true;
                }
                Ok(query)
            }
            "prefix" => {
                known(
                    options,
                    kind,
                    &["value", "boost", "case_insensitive", "rewrite"],
                )?;
                rewrite(options, "rewrite")?;
                let pattern = Pattern::Prefix {
                    text: text(value("value")?, kind)?,
                    fold: fold(options)?,
                };
                self.word(name, pattern, boost)
            }
            "wildcard" => {
                let keys = ["value", "wildcard", "boost", "case_insensitive", "rewrite"];
                known(options, kind, &keys)?;
                rewrite(options, "rewrite")?;
                let pattern = options.get("wildcard").map_or_else(|| value("value"), Ok)?;
                let pattern = wildcard(&text(pattern, kind)?, fold(options)?);
                self.word(name, pattern, boost)
            }
            "regexp" => {
                let keys = [
                    "value",
                    "flags",
                    "flags_value",
                    "max_determinized_states",
                    "boost",
                    "case_insensitive",
                    "rewrite",
                ];
                known(options, kind, &keys)?;
                rewrite(options, "rewrite")?;
                let states = options.get("max_determinized_states");
                let states = states.map(|x| count(x, "max_determinized_states"));
                let states = states.transpose()?.map(u32::try_from);
                let states = states.unwrap_or(Ok(DEFAULT_MAX_STATES));
                let pattern = Pattern::Regexp {
                    pattern: text(value("value")?, kind)?,
                    flags: match (options.get("flags"), options.get("flags_value")) {
                        (_, Some(json)) => u32::try_from(count(json, "flags_value")?)
                            .map_err(|_| Error::illegal("[flags_value] is too large"))?,
                        (Some(json), None) => operators(&text(json, "flags")?)?,
                        (None, None) => flags::ALL,
                    },
                    fold: fold(options)?,
                    max_states: states
                        .map_err(|_| Error::illegal("[max_determinized_states] is too large"))?,
                };
                pattern.check().map_err(Error::illegal)?;
                self.word(name, pattern, boost)
            }
            "fuzzy" => {
                let keys = [
                    "value",
                    "fuzziness",
                    "prefix_length",
                    "max_expansions",
                    "transpositions",
                    "boost",
                    "rewrite",
                ];
                known(options, kind, &keys)?;
                let expansions = options.get("max_expansions");
                let expansions =
                    expansions.map_or(Ok(MAX_EXPANSIONS), |x| count(x, "max_expansions"))?;
                rewrite(options, "rewrite")?;
                let constant = options.get("rewrite").is_some_and(|x| !x.is_null());
                let text = text(value("value")?, kind)?;
                let (fuzziness, prefix, without_swaps) = edits(options, "transpositions")?;
                let pattern = fuzziness.unwrap_or_default();
                let pattern = pattern.pattern(&text, prefix, !without_swaps);
                let words = vec![Word {
                    expansions,
                    ..Word::new(0, pattern, boost)
                }];
                match self.target(name) {
                    Target::Field(field, f) if f.has_terms() => Ok(Query::Leaf(Leaf::Words {
                        field,
                        words,
                        minimum: 1,
                        scored: !constant,
                    })),
                    Target::Unmapped => Ok(Query::None),
                    _ => Err(wrong_type("fuzzy", name)),
                }
            }
            "range" => {
                let keys = [
                    "gte",
                    "gt",
                    "lte",
                    "lt",
                    "boost",
                    "format",
                    "time_zone",
                    "relation",
                    "from",
                    "to",
                    "include_lower",
                    "include_upper",
                ];
                known(options, kind, &keys)?;
                if short.is_some() {
                    return Err(Error::parsing("[range] query malformed"));
                }
                let mut options = options.clone();
                for (old, included, [with, without]) in [
                    ("from", "include_lower", ["gte", "gt"]),
                    ("to", "include_upper", ["lte", "lt"]),
                ] {
                    let included = options.remove(included);
                    let included = included.map_or(Ok(true), |x| flag(&x, "include"))?;
                    if let Some(bound) = options.remove(old).filter(|bound| !bound.is_null()) {
                        options.insert(if included { with } else { without }.into(), bound);
                    }
                }
                self.range(name, &options, boost)
            }
            _ => unreachable!("the caller knows these"),
        }
    }

    /// Finds documents with a term that has this pattern, which all score the same.
    pub fn word(&self, name: &str, pattern: Pattern, boost: f64) -> Result<Query> {
        let (field, pattern) = match self.target(name) {
            Target::Field(i, field) if field.has_terms() => {
                (i, normalize(pattern, field.typ.normalizer()))
            }
            Target::Flat(i, path) => (i, below(&path, pattern)?),
            Target::Unmapped => return Ok(Query::None),
            _ => return Err(wrong_type("such", name)),
        };
        let field_type = &self.index.fields[field].typ;
        let scored = matches!(pattern, Pattern::Exact { .. })
            && matches!(field_type, FieldType::Keyword(Keyword { kind, .. }) if kind.is_scored());
        Ok(Query::Leaf(Leaf::Words {
            field,
            words: vec![Word::new(0, pattern, boost)],
            minimum: 1,
            scored,
        }))
    }

    pub fn exists(&self, name: &str, boost: f64) -> Result<Query> {
        match self.target(name) {
            Target::Id => Ok(Query::All(boost)),
            Target::Field(_, f) if matches!(f.typ, FieldType::RankFeatures(_)) => Err(
                Error::illegal("[rank_features] fields do not support [exists] queries"),
            ),
            Target::Field(field, f) if f.has_column() => Ok(Query::Leaf(Leaf::Column {
                field,
                test: Test::Exists,
                boost,
            })),
            Target::Field(..) => self.word(
                name,
                Pattern::Prefix {
                    text: String::new(),
                    fold: false,
                },
                boost,
            ),
            Target::Flat(field, path) => {
                let mut patterns = vec![path.clone()];
                if let Some(path) = path.strip_suffix('=').filter(|path| !path.is_empty()) {
                    patterns.push(format!("{path}."));
                }
                let words = patterns.into_iter().map(|prefix| {
                    Word::new(
                        0,
                        Pattern::Prefix {
                            text: prefix,
                            fold: false,
                        },
                        boost,
                    )
                });
                Ok(any_of(field, words.collect(), boost))
            }
            Target::Unmapped => {
                // An object exists if something in it does.
                let prefix = format!("{name}.");
                let fields = self.index.fields.iter();
                let fields = fields
                    .filter(|f| f.scope == self.scope && !f.hidden && f.name.starts_with(&prefix));
                let queries: Vec<_> = fields
                    .map(|f| self.exists(&f.name, 1.0))
                    .collect::<Result<_>>()?;
                Ok(match queries.is_empty() {
                    true => Query::None,
                    false => Query::Constant(Box::new(any(queries)), boost),
                })
            }
        }
    }

    /// Finds documents with one of these exact values.
    pub fn values(&self, name: &str, values: &[Json], boost: f64) -> Result<Query> {
        let texts = |field: Option<&Field>| {
            let texts = values.iter().map(|value| {
                let text = text(value, name)?;
                field.map_or(Ok(text.clone()), |field| exact(field, &text))
            });
            let mut texts = texts.collect::<Result<Vec<_>>>()?;
            texts.sort();
            texts.dedup();
            Ok::<_, Error>(texts)
        };
        let words = |field, texts: Vec<String>, scored| {
            let words = texts
                .into_iter()
                .map(|text| Word::new(0, Pattern::Exact { text }, boost));
            let words: Vec<_> = words.collect();
            if words.len() > 1 {
                return any_of(field, words, boost);
            }
            Query::Leaf(Leaf::Words {
                field,
                words,
                minimum: 1,
                scored,
            })
        };
        let column = |field, tests: Vec<Test>| {
            let leaf = |test| {
                Query::Leaf(Leaf::Column {
                    field,
                    test,
                    boost: 1.0,
                })
            };
            Query::Constant(Box::new(any(tests.into_iter().map(leaf).collect())), boost)
        };
        match self.target(name) {
            Target::Id => Ok(Query::Leaf(Leaf::Ids(texts(None)?, boost))),
            Target::Unmapped => Ok(Query::None),
            Target::Flat(i, path) => {
                let texts = texts(None)?.into_iter().map(|t| format!("{path}{t}"));
                Ok(words(i, texts.collect(), false))
            }
            Target::Field(i, field) => match &field.typ {
                FieldType::Text(_) => Ok(words(i, texts(None)?, true)),
                FieldType::Keyword(keyword) if keyword.kind == KeywordKind::Ip => {
                    let networks = values.iter().map(|value| {
                        let (from, to) = network(&text(value, name)?)?;
                        let pattern = match from == to {
                            true => Pattern::Exact { text: from },
                            false => Pattern::Between {
                                from: Some((from, true)),
                                to: Some((to, true)),
                            },
                        };
                        Ok(Word::new(0, pattern, boost))
                    });
                    Ok(any_of(i, networks.collect::<Result<_>>()?, boost))
                }
                FieldType::Keyword(_) => Ok(words(i, texts(Some(field))?, false)),
                FieldType::Point { .. } | FieldType::Shape { .. } => Err(Error::illegal(format!(
                    "Geometry fields do not support exact searching, use dedicated geometry \
                         queries instead: [{name}]"
                ))),
                FieldType::Vector { .. }
                | FieldType::FlatObject
                | FieldType::RankFeature(_)
                | FieldType::RankFeatures(_) => Err(wrong_type("term", name)),
                FieldType::Range(..) => {
                    let ranges = values.iter().map(|value| {
                        let same = [("gte", value), ("lte", value)];
                        let same = same.map(|(key, value)| (key.to_string(), value.clone()));
                        self.range(name, &Object::from_iter(same), 1.0)
                    });
                    let ranges = ranges.collect::<Result<_>>()?;
                    Ok(Query::Constant(Box::new(any(ranges)), boost))
                }
                FieldType::Unsigned => {
                    let tests = values.iter().map(|value| {
                        let x = unsigned(value, name)?;
                        Ok(x.map(|x| Test::Longs(x, x)))
                    });
                    let tests = tests.filter_map(Result::transpose);
                    Ok(column(i, tests.collect::<Result<_>>()?))
                }
                FieldType::Double { .. } => {
                    let tests = values.iter().map(|value| {
                        let x = number(value, name)?;
                        Ok(Test::Doubles((x, true), (x, true)))
                    });
                    Ok(column(i, tests.collect::<Result<_>>()?))
                }
                FieldType::Long(_) => {
                    let tests = values.iter().filter_map(|value| {
                        let x = match whole(value) {
                            Some(x) => x,
                            // No document has a fraction.
                            None => match number(value, name) {
                                Ok(_) => return None,
                                Err(e) => return Some(Err(e)),
                            },
                        };
                        Some(Ok(Test::Longs(x, x)))
                    });
                    Ok(column(i, tests.collect::<Result<_>>()?))
                }
                FieldType::Boolean => {
                    let terms = values.iter().map(|value| {
                        let term = if flag(value, name)? { '\u{1}' } else { '\0' };
                        Ok(term.to_string())
                    });
                    Ok(words(i, terms.collect::<Result<_>>()?, true))
                }
                FieldType::Date => {
                    let tests = values.iter().map(|value| {
                        let value = text(value, name)?;
                        let from = dates::parse(&value, self.now, false, 0)?;
                        let to = dates::parse(&value, self.now, true, 0)?;
                        Ok(Test::Longs(from, to))
                    });
                    Ok(column(i, tests.collect::<Result<_>>()?))
                }
            },
        }
    }

    pub fn matches(
        &self,
        name: &str,
        value: &Json,
        matching: &Matching,
        boost: f64,
    ) -> Result<Query> {
        let Target::Field(field, f) = self.target(name) else {
            return self.values(name, std::slice::from_ref(value), boost);
        };
        let FieldType::Text(options) = &f.typ else {
            let word = |text: String| match (matching.fuzziness, matching.last_as_prefix) {
                (_, true) => Pattern::Prefix { text, fold: false },
                (Some(fuzziness), _) => {
                    fuzziness.pattern(&text, matching.fuzzy_prefix, !matching.without_swaps)
                }
                _ => Pattern::Exact { text },
            };
            return match &f.typ {
                FieldType::Keyword(keyword) if keyword.kind != KeywordKind::Ip => {
                    self.word(name, word(text(value, name)?), boost)
                }
                _ => self.values(name, std::slice::from_ref(value), boost),
            };
        };
        let analyzer = matching.analyzer.as_ref().unwrap_or(&options.search);
        let tokens = analyzer.tokens(&text(value, name)?);
        if tokens.is_empty() {
            return Ok(match matching.none_is_all {
                true => Query::All(boost),
                false => Query::None,
            });
        }
        let steps = positional::steps(tokens, analyzer.makes_graphs())?;
        let count = steps.len();
        let pattern = |i: usize, term: String| match matching.fuzziness {
            _ if matching.last_as_prefix && i + 1 == count => Pattern::Prefix {
                text: term,
                fold: false,
            },
            Some(fuzziness) => {
                fuzziness.pattern(&term, matching.fuzzy_prefix, !matching.without_swaps)
            }
            None => Pattern::Exact { text: term },
        };
        let word = |i: usize, pattern: Pattern| Word {
            expansions: matching.expansions.unwrap_or(MAX_EXPANSIONS),
            ..Word::new(i, pattern, boost)
        };
        let mut distinct: BTreeSet<&str> = BTreeSet::new();
        let mut plain = true;
        for step in &steps {
            match &step[..] {
                [path] if path.len() == 1 => distinct.extend(path.iter().map(|term| &**term)),
                _ => plain = false,
            }
        }
        let needed = match matching.minimum {
            _ if matching.all => count,
            Some(json) => minimum(json, count)?.clamp(1, count),
            None => 1,
        };
        // Words that are there twice count twice, which only shows if some of them can be missing.
        let twice = distinct.len() < count && needed > 1 && needed < count;
        if plain && !twice {
            let mut words: Vec<Word> = vec![];
            for (i, term) in steps.into_iter().flatten().flatten().enumerate() {
                let pattern = pattern(i, term);
                match words.iter_mut().find(|word| word.pattern == pattern) {
                    Some(word) => word.boost += boost,
                    None => words.push(word(i, pattern)),
                }
            }
            return Ok(Query::Leaf(Leaf::Words {
                field,
                minimum: needed.min(words.len()),
                words,
                scored: true,
            }));
        }
        let one = |word: Word| {
            Query::Leaf(Leaf::Words {
                field,
                words: vec![word],
                minimum: 1,
                scored: true,
            })
        };
        let mut clauses = vec![];
        for (i, mut paths) in steps.into_iter().enumerate() {
            let is_prefix = matching.last_as_prefix && i + 1 == count;
            if paths.iter().all(|path| path.len() == 1) {
                let mut terms: Vec<_> = paths.into_iter().flatten().collect();
                clauses.push(match terms.len() {
                    1 => one(word(i, pattern(i, terms.remove(0)))),
                    _ if is_prefix => {
                        let terms = terms.into_iter();
                        any(terms.map(|term| one(word(i, pattern(i, term)))).collect())
                    }
                    _ => alternatives(field, options, terms, boost),
                });
                continue;
            }
            let queries = paths.iter_mut().map(|path| match &mut path[..] {
                [term] if !is_prefix => {
                    let text = std::mem::take(term);
                    Ok(one(word(i, Pattern::Exact { text })))
                }
                _ if matching.apart => {
                    let words = std::mem::take(path).into_iter().enumerate();
                    let words = words.map(|(i, text)| Word::new(i, Pattern::Exact { text }, boost));
                    let words: Vec<_> = words.collect();
                    Ok(Query::Leaf(Leaf::Words {
                        field,
                        minimum: words.len(),
                        words,
                        scored: true,
                    }))
                }
                _ => {
                    let terms = positional::sequence(std::mem::take(path));
                    let prefix = is_prefix.then_some(MAX_EXPANSIONS);
                    self.terms_in_order(name, terms, 0, prefix, boost)
                }
            });
            clauses.push(any(queries.collect::<Result<_>>()?));
        }
        let (must, should) = match needed == count {
            true => (clauses, vec![]),
            false => (vec![], clauses),
        };
        Ok(Query::Bool {
            minimum: if should.is_empty() { 0 } else { needed },
            must,
            filter: vec![],
            should,
            must_not: vec![],
            boost: 1.0,
        })
    }

    pub fn phrase(
        &self,
        name: &str,
        value: &Json,
        slop: u32,
        prefix: Option<usize>,
        analyzer: Option<Analyzer>,
        boost: f64,
    ) -> Result<Query> {
        let options = match self.target(name) {
            Target::Field(_, f) => match &f.typ {
                FieldType::Text(options) => options,
                FieldType::Keyword(_) if prefix.is_some() => {
                    let text = text(value, name)?;
                    return self.word(name, Pattern::Prefix { text, fold: false }, boost);
                }
                _ => return self.values(name, std::slice::from_ref(value), boost),
            },
            _ => return self.values(name, std::slice::from_ref(value), boost),
        };
        let analyzer = analyzer.as_ref().unwrap_or(&options.quote);
        let tokens = analyzer.tokens(&text(value, name)?);
        let is_graph =
            analyzer.makes_graphs() && tokens.iter().any(|token| token.position_length > 1);
        if !is_graph {
            if slop == 0
                && let Some(found) = self.shingled_phrase(name, &tokens, prefix, boost)?
            {
                return Ok(found);
            }
            let terms = positional::phrase_terms(tokens)?;
            return self.terms_in_order(name, terms, slop, prefix, boost);
        }
        let steps = positional::steps(tokens, true)?;
        if slop > 0 {
            let paths = positional::paths(steps)?.into_iter().map(|path| {
                let terms = positional::sequence(path);
                self.terms_in_order(name, terms, slop, prefix, boost)
            });
            return Ok(any(paths.collect::<Result<_>>()?));
        }
        let span = positional::span_of(steps, prefix.is_some());
        self.positions(name, PositionQuery::Span(span), boost)
    }

    /// A phrase in a field of type `search_as_you_type`, which has others for words in a row.
    fn shingled_phrase(
        &self,
        name: &str,
        tokens: &[Token],
        prefix: Option<usize>,
        boost: f64,
    ) -> Result<Option<Query>> {
        let sizes = (2..=4).filter(|n| self.index.field(&format!("{name}._{n}gram")).is_some());
        let positions = tokens
            .windows(2)
            .all(|w| w[1].position == w[0].position + 1);
        let Some(size) = sizes.take_while(|n| *n <= tokens.len()).last() else {
            return Ok(None);
        };
        if !positions {
            return Ok(None);
        }
        let grams = tokens.windows(size).map(|gram| {
            let words: Vec<_> = gram.iter().map(|token| &*token.term).collect();
            words.join(" ")
        });
        let grams: Vec<_> = grams.collect();
        if let ([gram], Some(_)) = (&grams[..], prefix)
            && gram.chars().count() <= mz_text_analysis::LONGEST_PREFIX
        {
            let (field, _) = self
                .index
                .field(&format!("{name}._index_prefix"))
                .expect("comes with the others");
            let pattern = Pattern::Exact { text: gram.clone() };
            return Ok(Some(Query::Leaf(Leaf::Words {
                field,
                words: vec![Word::new(0, pattern, boost)],
                minimum: 1,
                scored: true,
            })));
        }
        let terms = positional::sequence(grams);
        let name = format!("{name}._{size}gram");
        let found = self.terms_in_order(&name, terms, 0, prefix, boost)?;
        Ok(Some(found))
    }

    /// Finds terms at positions of a text field. With `prefix`, the last one can go on.
    fn terms_in_order(
        &self,
        name: &str,
        mut terms: Vec<PhraseTerm>,
        slop: u32,
        prefix: Option<usize>,
        boost: f64,
    ) -> Result<Query> {
        let Some((field, options)) = self.index.field(name).and_then(|(i, f)| match &f.typ {
            FieldType::Text(options) => Some((i, options)),
            _ => None,
        }) else {
            return Err(wrong_type("such", name));
        };
        let start = terms.first().map_or(0, |term| term.position);
        let plain = terms
            .iter()
            .zip(start..)
            .all(|(term, i)| term.position == i && term.any.len() == 1);
        let bm25 = matches!(options.scoring, Scoring::Bm25 { .. });
        // The fast way needs exactly one term at each position of the phrase and the documents, a
        // gap between values, and scores by frequency.
        let fast = slop == 0 && plain && !options.overlaps && options.gap > 0 && bm25;
        let single = terms.len() == 1 && terms[0].any.len() == 1;
        if !fast && !single {
            if let ([only], None) = (&mut terms[..], prefix) {
                let texts = std::mem::take(&mut only.any).into_iter();
                let texts = texts.filter_map(|pattern| match pattern {
                    Pattern::Exact { text } => Some(text),
                    _ => None,
                });
                return Ok(alternatives(field, options, texts.collect(), boost));
            }
            if let (Some(last), Some(_)) = (terms.last_mut(), prefix) {
                for pattern in &mut last.any {
                    if let Pattern::Exact { text } = pattern {
                        let text = std::mem::take(text);
                        *pattern = Pattern::Prefix { text, fold: false };
                    }
                }
            }
            return self.positions(name, PositionQuery::Phrase { terms, slop }, boost);
        }
        let terms = terms.into_iter().flat_map(|term| term.any);
        let mut terms: Vec<_> = terms
            .filter_map(|pattern| match pattern {
                Pattern::Exact { text } => Some(text),
                _ => None,
            })
            .collect();
        if terms.len() < 2 {
            let Some(term) = terms.pop() else {
                return Ok(Query::None);
            };
            if prefix.is_some() {
                let terms = vec![term];
                return Ok(Query::Leaf(Leaf::Phrase {
                    field,
                    terms,
                    prefix,
                    boost,
                }));
            }
            let words = vec![Word::new(0, Pattern::Exact { text: term }, boost)];
            return Ok(Query::Leaf(Leaf::Words {
                field,
                words,
                minimum: 1,
                scored: true,
            }));
        }
        if !options.positions {
            return Err(Error::illegal(format!(
                "field:[{name}] was indexed without position data; cannot run PhraseQuery"
            )));
        }
        Ok(Query::Leaf(Leaf::Phrase {
            field,
            terms,
            prefix,
            boost,
        }))
    }

    /// Finds the documents with this name in the field with the relations.
    fn relation(&self, name: &str) -> Query {
        let (field, _) = self
            .index
            .join()
            .expect("the caller found the relation there");
        let words = vec![Word::new(0, Pattern::Exact { text: name.into() }, 1.0)];
        any_of(field, words, 1.0)
    }

    pub fn analyzer(&self, name: &str) -> Result<Analyzer> {
        let found = self.index.definitions.analyzer(name);
        found.map_err(|e| Error::illegal(e.to_string()))
    }

    /// Finds documents by where terms are in a field.
    fn positions(&self, name: &str, query: PositionQuery, boost: f64) -> Result<Query> {
        let (field, options) = match self.target(name) {
            Target::Field(i, field) => match &field.typ {
                FieldType::Text(options) => (i, options),
                _ => return Err(wrong_type("such", name)),
            },
            Target::Unmapped => return Ok(Query::None),
            _ => return Err(wrong_type("such", name)),
        };
        if !options.positions {
            return Err(Error::illegal(format!(
                "field:[{name}] was indexed without position data; cannot run such a query"
            )));
        }
        let (k1, b, norms) = match options.scoring {
            Scoring::Bm25 { k1, b, norms } => (k1, b, norms),
            Scoring::Boolean => (0.0, 0.0, false),
        };
        let query = Positional {
            query,
            gap: options.gap,
            k1,
            b,
            norms,
        };
        query.check().map_err(Error::illegal)?;
        Ok(Query::Leaf(Leaf::Positions {
            field,
            query,
            boost,
        }))
    }

    pub fn range(&self, name: &str, options: &Object, boost: f64) -> Result<Query> {
        let bound = |included: &str, excluded: &str| match (
            options.get(included).filter(|x| !x.is_null()),
            options.get(excluded).filter(|x| !x.is_null()),
        ) {
            (Some(value), _) => Some((value, true)),
            (None, Some(value)) => Some((value, false)),
            (None, None) => None,
        };
        let (from, to) = (bound("gte", "gt"), bound("lte", "lt"));
        let (i, field) = match self.target(name) {
            Target::Field(i, field) => (i, field),
            Target::Unmapped => return Ok(Query::None),
            _ => return Err(wrong_type("range", name)),
        };
        let dates = [
            FieldType::Date,
            FieldType::Range(Bounds::Dates, "date_range"),
        ];
        if !dates.contains(&field.typ)
            && let Some(key) = ["format", "time_zone"]
                .iter()
                .find(|k| options.contains_key(**k))
        {
            return Err(Error::illegal(format!(
                "Field [{name}] does not support custom [{key}]"
            )));
        }
        let test = match &field.typ {
            FieldType::Text(_) | FieldType::Keyword(_) => {
                let bound = |bound: Option<(&Json, bool)>| {
                    let bound = bound.map(|(value, included)| {
                        Ok::<_, Error>((exact(field, &text(value, name)?)?, included))
                    });
                    bound.transpose()
                };
                let pattern = Pattern::Between {
                    from: bound(from)?,
                    to: bound(to)?,
                };
                return self.word(name, pattern, boost);
            }
            FieldType::Double { .. } => {
                let (from, to) = doubles(from, to, name)?;
                Test::Doubles(from, to)
            }
            FieldType::Long(_) | FieldType::Boolean | FieldType::Unsigned | FieldType::Date => {
                let Some((from, to)) = self.longs(&field.typ, from, to, options, name)? else {
                    return Ok(Query::None);
                };
                Test::Longs(from, to)
            }
            FieldType::Range(bounds, _) => {
                let literal = |x: i64| x.max(i64::MIN + 1).to_string();
                let (from, to) = match bounds {
                    Bounds::Longs | Bounds::Dates => {
                        let typ = match bounds {
                            Bounds::Dates => FieldType::Date,
                            _ => FieldType::Long("long"),
                        };
                        match self.longs(&typ, from, to, options, name)? {
                            Some((from, to)) => (literal(from), literal(to)),
                            None => return Ok(Query::None),
                        }
                    }
                    Bounds::Doubles => {
                        let (from, to) = doubles(from, to, name)?;
                        // Ranges have both of their ends, and so must this.
                        let end = |(x, included): (f64, bool), next: fn(f64) -> f64| {
                            value::float(if included { x } else { next(x) })
                        };
                        (end(from, f64::next_up), end(to, f64::next_down))
                    }
                    Bounds::Ips => {
                        let end = |bound: Option<(&Json, bool)>, default: u128, step: i8| {
                            let Some((value, included)) = bound else {
                                return Ok::<_, Error>(Some(default));
                            };
                            let (from, to) = network(&text(value, name)?)?;
                            let ip = if (step > 0) == included { from } else { to };
                            let ip = u128::from_str_radix(&ip, 16).expect("made of digits");
                            Ok(match (included, step > 0) {
                                (true, _) => Some(ip),
                                (false, true) => ip.checked_add(1),
                                (false, false) => ip.checked_sub(1),
                            })
                        };
                        let (Some(from), Some(to)) = (end(from, 0, 1)?, end(to, u128::MAX, -1)?)
                        else {
                            return Ok(Query::None);
                        };
                        let literal = |ip: u128| value::list(value::bytes(&format!("{ip:032x}")));
                        (literal(from), literal(to))
                    }
                };
                let relation = options.get("relation").map(|x| text(x, "relation"));
                let relation = match relation.transpose()?.map(|x| x.to_lowercase()).as_deref() {
                    None | Some("intersects") => Relation::Intersects,
                    Some("within") => Relation::Within,
                    Some("contains") => Relation::Contains,
                    Some(other) => {
                        return Err(Error::illegal(format!("No enum constant {other}")));
                    }
                };
                Test::Ranges { relation, from, to }
            }
            FieldType::Point { .. }
            | FieldType::Shape { .. }
            | FieldType::RankFeature(_)
            | FieldType::RankFeatures(_)
            | FieldType::FlatObject
            | FieldType::Vector { .. } => return Err(wrong_type("range", name)),
        };
        Ok(Query::Leaf(Leaf::Column {
            field: i,
            test,
            boost,
        }))
    }

    /// The least and greatest value within the bounds of a range, if there are any.
    fn longs(
        &self,
        typ: &FieldType,
        from: Option<(&Json, bool)>,
        to: Option<(&Json, bool)>,
        options: &Object,
        name: &str,
    ) -> Result<Option<(i64, i64)>> {
        let format = options.get("format").filter(|x| !x.is_null());
        let format = format.map_or(
            Ok("strict_date_optional_time||epoch_millis".into()),
            |format| text(format, "format"),
        );
        let format = match typ {
            FieldType::Date => Some(Format::parse(&format?)?),
            _ => None,
        };
        let zone = options.get("time_zone").map(|zone| text(zone, "time_zone"));
        let zone = zone
            .transpose()?
            .map_or(Ok(Zone::default()), |zone| Zone::parse(&zone))?;
        let bound = |bound: Option<(&Json, bool)>, lower: bool| {
            let Some((value, included)) = bound else {
                return Ok::<_, Error>(Some(if lower { i64::MIN } else { i64::MAX }));
            };
            if let Some(format) = &format {
                // `gt` and `lte` cover all of the day or month that they name.
                let up = lower != included;
                let x = format.read(&text(value, name)?, self.now, up, zone)?;
                return Ok(beside(x, included, lower));
            }
            let exact = match typ {
                FieldType::Unsigned => unsigned(value, name)?,
                _ => whole(value),
            };
            if let Some(x) = exact {
                return Ok(beside(x, included, lower));
            }
            let x = number(value, name)?;
            let x = if lower { x.ceil() } else { x.floor() };
            Ok(match typ {
                // Only what is less than 0 or beyond the greatest is not exact.
                FieldType::Unsigned if x.is_sign_negative() => lower.then_some(i64::MIN),
                FieldType::Unsigned if x >= 18_446_744_073_709_551_615.0 => {
                    (!lower).then_some(i64::MAX)
                }
                FieldType::Unsigned => unsigned(&Json::from(format!("{x:.0}")), name)?,
                _ => Some(truncate(x)),
            })
        };
        Ok(bound(from, true)?.zip(bound(to, false)?))
    }

    fn knn(&self, name: &str, options: &Object, filter: Option<Query>) -> Result<Query> {
        let Target::Field(field, f) = self.target(name) else {
            return Err(wrong_type("knn", name));
        };
        let FieldType::Vector { dimension, space } = f.typ else {
            return Err(Error::illegal(format!(
                "Field '{name}' is not knn_vector type."
            )));
        };
        let vector = many(required(options, "knn", "vector")?).iter();
        let vector: Vec<_> = vector.map(|x| number(x, "vector")).collect::<Result<_>>()?;
        if vector.len() != dimension {
            return Err(Error::illegal(format!(
                "Query vector has invalid dimension: {}. Dimension should be: {dimension}",
                vector.len()
            )));
        }
        let given = ["k", "min_score", "max_distance"].map(|key| options.get(key));
        let limit = match given {
            [Some(k), None, None] => Limit::Count(count(k, "k")?),
            [None, Some(score), None] => {
                let score = number(score, "min_score")?;
                if score <= 0.0 {
                    return Err(Error::illegal("[knn] requires min_score greater than 0"));
                }
                Limit::Score(score)
            }
            [None, None, Some(distance)] => {
                let distance = number(distance, "max_distance")?;
                // The score of a vector at this distance.
                Limit::Score(match space {
                    Space::L2 => 1.0 / (1.0 + distance),
                    Space::Cosine => (2.0 - distance) / 2.0,
                    // This distance is the negative product.
                    Space::InnerProduct if distance >= 0.0 => 1.0 / (1.0 + distance),
                    Space::InnerProduct => 1.0 - distance,
                })
            }
            _ => {
                return Err(Error::illegal(
                    "[knn] requires exactly one of k, distance or score to be set",
                ));
            }
        };
        if let Limit::Count(k) = limit
            && !(1..=10_000).contains(&k)
        {
            return Err(Error::illegal(
                "[knn] requires k to be in the range (0, 10000]",
            ));
        }
        Ok(Query::Leaf(Leaf::Knn {
            field,
            vector,
            limit,
            filter: filter.map(Box::new),
            boost: boost(options)?,
        }))
    }

    /// The fields that a query on several names, with the boost of each. Without any names these are
    /// all.
    pub fn fields(&self, json: Option<&Json>) -> Result<Vec<(String, f64)>> {
        let everything = Json::from("*");
        let mut found = vec![];
        for item in many(json.unwrap_or(&everything)) {
            let spec = text(item, "fields")?;
            let (name, boost) = match spec.rsplit_once('^') {
                Some((name, boost)) => (name, number(&Json::from(boost), "boost")?),
                None => (spec.as_str(), 1.0),
            };
            if !name.contains('*') {
                found.push((name.into(), boost));
                continue;
            }
            let fields = self.index.fields.iter().filter(|field| {
                // Those with this sign have no name in OpenSearch.
                let hidden = field.hidden && field.name.contains('#');
                !hidden && field.scope == self.scope && named(name, &field.name)
            });
            found.extend(fields.map(|field| (field.name.clone(), boost)));
        }
        Ok(found)
    }

    fn combined_fields(&self, options: &Object) -> Result<Query> {
        let what = "combined_fields";
        let keys = [
            "query",
            "fields",
            "operator",
            "minimum_should_match",
            "zero_terms_query",
            "auto_generate_synonyms_phrase_query",
            "boost",
        ];
        known(options, what, &keys)?;
        let value = text(required(options, what, "query")?, "query")?;
        let names = required(options, what, "fields")?;
        let mut fields = vec![];
        let mut analyzer = None;
        for (name, weight) in self.fields(Some(names))? {
            if weight < 1.0 {
                return Err(Error::illegal(format!(
                    "[combined_fields] requires field weights to be [>= 1], but was [{weight}] \
                     for field [{name}]"
                )));
            }
            let Some((i, field)) = self.index.field(&name) else {
                continue;
            };
            let FieldType::Text(options) = &field.typ else {
                return Err(Error::illegal(format!(
                    "Field [{name}] of type [{}] does not support [combined_fields] queries",
                    field.type_name()
                )));
            };
            if analyzer.get_or_insert(&options.search) != &&options.search {
                return Err(Error::illegal(
                    "All fields in [combined_fields] query must have the same search analyzer",
                ));
            }
            if !matches!(options.scoring, Scoring::Bm25 { norms: true, .. }) {
                return Err(Error::unsupported(
                    "[combined_fields] on a field without [norms] or with another [similarity]",
                ));
            }
            fields.push((i, weight));
        }
        let Some(analyzer) = analyzer else {
            return Ok(Query::None);
        };
        let boost = boost(options)?;
        // Synonyms are at the same position.
        let mut words: Vec<(usize, Vec<String>)> = vec![];
        for token in analyzer.tokens(&value) {
            match words.last_mut() {
                Some((position, terms)) if *position == token.position => terms.push(token.term),
                _ => words.push((token.position, vec![token.term])),
            }
        }
        if words.is_empty() {
            return Ok(match none_is_all(options)? {
                true => Query::All(boost),
                false => Query::None,
            });
        }
        let every = options.get("operator").map_or(Ok(false), operator)?;
        let needed = match options.get("minimum_should_match") {
            _ if every => words.len(),
            Some(json) => minimum(json, words.len())?.max(1),
            None => 1,
        };
        let words = words.into_iter().map(|(_, terms)| {
            Query::Leaf(Leaf::Combined {
                fields: fields.clone(),
                terms,
                boost: 1.0,
            })
        });
        Ok(Query::Bool {
            must: vec![],
            filter: vec![],
            must_not: vec![],
            minimum: needed,
            should: words.collect(),
            boost,
        })
    }

    fn multi_match(&self, options: &Object) -> Result<Query> {
        let what = "multi_match";
        let passed = [
            "operator",
            "minimum_should_match",
            "fuzziness",
            "prefix_length",
            "max_expansions",
            "fuzzy_transpositions",
            "fuzzy_rewrite",
            "analyzer",
            "slop",
            "lenient",
            "zero_terms_query",
            "auto_generate_synonyms_phrase_query",
        ];
        let own = ["query", "fields", "type", "tie_breaker", "boost"];
        known(options, what, &[&passed[..], &own].concat())?;
        let value = required(options, what, "query")?;
        let typ = options.get("type").map(|typ| text(typ, "type"));
        let typ = typ.transpose()?;
        let typ = typ.as_deref().unwrap_or("best_fields");
        let fields = self.fields(options.get("fields"))?;
        let lenient = match options.get("lenient") {
            Some(lenient) => flag(lenient, "lenient")?,
            None => on_all(options.get("fields")),
        };
        let tie = options.get("tie_breaker");
        let tie = tie.map(|x| number(x, "tie_breaker")).transpose()?;
        let boost = boost(options)?;
        let kind = match typ {
            "best_fields" | "most_fields" => "match",
            "phrase" => "match_phrase",
            "phrase_prefix" => "match_phrase_prefix",
            "bool_prefix" => "match_bool_prefix",
            "cross_fields" => {
                if let Some(key) = ["fuzziness", "prefix_length", "max_expansions"]
                    .iter()
                    .find(|key| options.contains_key(**key))
                {
                    return Err(Error::illegal(format!(
                        "[{key}] not allowed for type [cross_fields]"
                    )));
                }
                return self.cross(value, &fields, options, tie.unwrap_or(0.0), boost);
            }
            other => {
                return Err(Error::parsing(format!(
                    "failed to parse [multi_match] query type [{other}]. unknown type."
                )));
            }
        };
        if options.contains_key("slop") && matches!(typ, "bool_prefix") {
            return Err(Error::illegal("[slop] not allowed for type [bool_prefix]"));
        }
        let mut queries = vec![];
        for (name, boost) in fields {
            let mut body = Object::new();
            for key in passed {
                // Phrases have no words that match apart from each other.
                let of_words = !matches!(key, "analyzer" | "slop" | "max_expansions")
                    && key != "zero_terms_query";
                let of_phrases = matches!(key, "slop");
                let phrase = kind.starts_with("match_phrase");
                if (phrase && of_words) || (!phrase && of_phrases) {
                    continue;
                }
                if let Some(value) = options.get(key) {
                    body.insert(key.into(), value.clone());
                }
            }
            body.insert("query".into(), value.clone());
            body.insert("boost".into(), boost.into());
            match self.on_field(kind, &name, &Json::Object(body)) {
                Err(_) if lenient => (),
                query => queries.push(query?),
            }
        }
        let tie = tie.unwrap_or(match typ {
            "most_fields" | "bool_prefix" => 1.0,
            _ => 0.0,
        });
        Ok(Query::DisMax {
            queries,
            tie,
            boost,
        })
    }

    /// Finds words as if several fields were one.
    pub fn cross(
        &self,
        value: &Json,
        fields: &[(String, f64)],
        options: &Object,
        tie: f64,
        boost: f64,
    ) -> Result<Query> {
        let given = options.get("analyzer").map(|name| text(name, "analyzer"));
        let given = given.transpose()?.map(|name| self.analyzer(&name));
        let given = given.transpose()?;
        // Only fields that split the text into the same words can be one together.
        let mut groups: Vec<(Option<Analyzer>, Vec<(usize, f64)>)> = vec![];
        let mut others = vec![];
        for (name, factor) in fields {
            match self.target(name) {
                Target::Field(i, field) => match &field.typ {
                    FieldType::Text(text) => {
                        let analyzer = given.as_ref().unwrap_or(&text.search);
                        let group = groups
                            .iter_mut()
                            .find(|(found, _)| found.as_ref() == Some(analyzer));
                        match group {
                            Some((_, fields)) => fields.push((i, *factor)),
                            None => groups.push((Some(analyzer.clone()), vec![(i, *factor)])),
                        }
                    }
                    _ if field.has_terms() => {
                        match groups.iter_mut().find(|(found, _)| found.is_none()) {
                            Some((_, fields)) => fields.push((i, *factor)),
                            None => groups.push((None, vec![(i, *factor)])),
                        }
                    }
                    _ => others.extend(self.values(name, std::slice::from_ref(value), *factor)),
                },
                Target::Unmapped => (),
                _ => others.extend(self.values(name, std::slice::from_ref(value), *factor)),
            }
        }
        let all = options.get("operator").map_or(Ok(false), operator)?;
        let mut blend = 0;
        let mut queries = others;
        for (analyzer, fields) in groups {
            let value = text(value, "query")?;
            let terms: Vec<_> = match analyzer {
                Some(analyzer) => analyzer
                    .tokens(&value)
                    .into_iter()
                    .map(|t| t.term)
                    .collect(),
                None => vec![value],
            };
            let mut words = vec![];
            for term in terms {
                blend += 1;
                let leaves = fields.iter().map(|(field, boost)| {
                    let text = term.clone();
                    Query::Leaf(Leaf::Words {
                        field: *field,
                        words: vec![Word {
                            blend: Some(blend),
                            ..Word::new(0, Pattern::Exact { text }, *boost)
                        }],
                        minimum: 1,
                        scored: true,
                    })
                });
                words.push(Query::DisMax {
                    queries: leaves.collect(),
                    tie,
                    boost: 1.0,
                });
            }
            if words.is_empty() {
                if none_is_all(options)? {
                    queries.push(Query::All(1.0));
                }
                continue;
            }
            let needed = match options.get("minimum_should_match") {
                _ if all => words.len(),
                Some(json) => minimum(json, words.len())?.max(1),
                None => 1,
            };
            queries.push(Query::Bool {
                must: vec![],
                filter: vec![],
                must_not: vec![],
                minimum: needed,
                should: words,
                boost: 1.0,
            });
        }
        Ok(Query::DisMax {
            queries,
            tie,
            boost,
        })
    }
}

/// Whether to ignore the case of ASCII letters.
/// The body of a query without its `_name`, if it has one.
fn without_name(body: &Json) -> Option<Json> {
    let options = body.as_object()?;
    if options.contains_key("_name") {
        let mut options = options.clone();
        options.remove("_name");
        return Some(Json::Object(options));
    }
    // It can also be next to the options for the only field.
    let (field, inner) = options.iter().next().filter(|_| options.len() == 1)?;
    let mut inner = inner.as_object()?.clone();
    inner.remove("_name")?;
    Some(Json::Object(Map::from_iter([(
        field.clone(),
        Json::Object(inner),
    )])))
}

fn fold(options: &Object) -> Result<bool> {
    let fold = options.get("case_insensitive");
    fold.map_or(Ok(false), |x| flag(x, "case_insensitive"))
}

/// How far words can be from those of a query: the edits, the characters at the start that must be
/// the same, and whether a swap counts twice.
fn edits(options: &Object, swaps: &str) -> Result<(Option<Fuzziness>, u32, bool)> {
    let fuzziness = options.get("fuzziness").map(Fuzziness::parse).transpose()?;
    let prefix = options.get("prefix_length");
    let prefix = prefix.map_or(Ok(0), |x| count(x, "prefix_length"))?;
    let swaps = options.get(swaps).map_or(Ok(true), |x| flag(x, swaps))?;
    Ok((fuzziness, u32::try_from(prefix).unwrap_or(u32::MAX), !swaps))
}

/// The optional operators of a regular expression.
pub fn operators(names: &str) -> Result<u32> {
    let mut all = flags::NONE;
    for name in names.split('|').filter(|name| !name.is_empty()) {
        all |= match name.to_uppercase().as_str() {
            "INTERSECTION" => flags::INTERSECTION,
            "COMPLEMENT" => flags::COMPLEMENT,
            "EMPTY" => flags::EMPTY,
            "ANYSTRING" => flags::ANYSTRING,
            "INTERVAL" => flags::INTERVAL,
            "NONE" => flags::NONE,
            "ALL" => flags::ALL,
            _ => return Err(Error::illegal(format!("Unknown regexp flag [{name}]"))),
        };
    }
    Ok(all)
}

/// Checks how a query wants to score the terms that a pattern stands for.
pub fn rewrite(options: &Object, key: &str) -> Result<()> {
    let Some(json) = options.get(key).filter(|json| !json.is_null()) else {
        return Ok(());
    };
    let name = text(json, key)?;
    match name.as_str() {
        "constant_score" | "constant_score_boolean" | "constant_score_blended" => Ok(()),
        name if name.starts_with("top_terms") || name == "scoring_boolean" => {
            Err(Error::unsupported(format!("the [{key}] of [{name}]")))
        }
        name => Err(Error::illegal(format!("Failed to parse {key} [{name}]"))),
    }
}

fn none_is_all(options: &Object) -> Result<bool> {
    let Some(json) = options.get("zero_terms_query") else {
        return Ok(false);
    };
    match text(json, "zero_terms_query")?.to_lowercase().as_str() {
        "none" => Ok(false),
        "all" => Ok(true),
        other => Err(Error::parsing(format!(
            "Unsupported zero_terms_query value [{other}]"
        ))),
    }
}

/// Lets a query find nothing where it does not fit the type of a field.
pub fn lenient(options: &Object, query: Result<Query>) -> Result<Query> {
    let lenient = options.get("lenient");
    match lenient.map_or(Ok(false), |x| flag(x, "lenient"))? {
        true => Ok(query.unwrap_or(Query::None)),
        false => query,
    }
}

/// The numbers in an encoded roaring bitmap.
fn bitmap(encoded: &str) -> Result<Vec<Json>> {
    let bad = || Error::illegal("Failed to deserialize the bitmap.");
    let bytes = base64::prelude::BASE64_STANDARD.decode(encoded);
    let bytes = bytes.map_err(|_| bad())?;
    let short = |at: usize| {
        let bytes = bytes.get(at..at + 2)?;
        Some(u16::from_le_bytes([bytes[0], bytes[1]]))
    };
    let long = |at: usize| Some(u32::from(short(at)?) | u32::from(short(at + 2)?) << 16);
    let read = || {
        const WITHOUT_RUNS: u32 = 12_346;
        const WITH_RUNS: u16 = 12_347;
        let cookie = long(0)?;
        let (count, runs, mut at) = if cookie == WITHOUT_RUNS {
            (usize::try_from(long(4)?).ok()?, None, 8)
        } else if short(0)? == WITH_RUNS {
            let count = usize::from(short(2)?) + 1;
            (count, Some(4), 4 + count.div_ceil(8))
        } else {
            return None;
        };
        // There cannot be more containers than values of their 16 bits.
        if count > 1 << 16 {
            return None;
        }
        let heads = at;
        at += 4 * count;
        // Where each container starts is redundant when reading all of them.
        if runs.is_none() || count >= 4 {
            at += 4 * count;
        }
        let mut found = vec![];
        for i in 0..count {
            let high = u32::from(short(heads + 4 * i)?) << 16;
            let size = usize::from(short(heads + 4 * i + 2)?) + 1;
            let is_run = match runs {
                Some(flags) => bytes.get(flags + i / 8)? >> (i % 8) & 1 == 1,
                None => false,
            };
            if is_run {
                let count = usize::from(short(at)?);
                at += 2;
                for _ in 0..count {
                    let (start, more) = (u32::from(short(at)?), u32::from(short(at + 2)?));
                    found.extend((start..=start + more).map(|low| high | low));
                    at += 4;
                }
            } else if size > 4096 {
                for word in 0..8192_u32 {
                    let byte = *bytes.get(at + usize::try_from(word).ok()?)?;
                    let bits = (0..8).filter(|bit| byte >> bit & 1 == 1);
                    found.extend(bits.map(|bit| high | (word * 8 + bit)));
                }
                at += 8192;
            } else {
                for _ in 0..size {
                    found.push(high | u32::from(short(at)?));
                    at += 2;
                }
            }
            if found.len() > MAX_TERMS {
                break;
            }
        }
        Some(found)
    };
    let found = read().ok_or_else(bad)?;
    // OpenSearch has signed numbers in these.
    Ok(found
        .into_iter()
        .map(|x| Json::from(x.cast_signed()))
        .collect())
}

pub fn operator(json: &Json) -> Result<bool> {
    match text(json, "operator")?.to_lowercase().as_str() {
        "and" => Ok(true),
        "or" => Ok(false),
        other => Err(Error::illegal(format!(
            "No enum constant for operator [{other}]"
        ))),
    }
}

fn wrong_type(query: &str, name: &str) -> Error {
    Error::illegal(format!("Can not run {query} queries on the field [{name}]"))
}

/// What a query on something that the mapping does not have finds.
fn unmapped(options: &Object, error: impl Fn() -> String) -> Result<Query> {
    let ignore = options.get("ignore_unmapped");
    match ignore.map_or(Ok(false), |x| flag(x, "ignore_unmapped"))? {
        true => Ok(Query::None),
        false => Err(Error::new(
            axum::http::StatusCode::BAD_REQUEST,
            "query_shard_exception",
            error(),
        )),
    }
}

/// Matches what both do, with the score of the first.
fn within(query: Query, filter: Query) -> Query {
    Query::Bool {
        must: vec![query],
        filter: vec![filter],
        should: vec![],
        must_not: vec![],
        minimum: 0,
        boost: 1.0,
    }
}

/// Matches what any of these does.
pub fn any(queries: Vec<Query>) -> Query {
    Query::Bool {
        must: vec![],
        filter: vec![],
        must_not: vec![],
        should: queries,
        minimum: 1,
        boost: 1.0,
    }
}

/// Terms that count as one, which is as frequent as all of them together.
fn alternatives(field: usize, options: &Text, terms: Vec<String>, boost: f64) -> Query {
    if options.scoring == Scoring::Boolean {
        let words = terms.into_iter();
        let words = words.map(|text| Word::new(0, Pattern::Exact { text }, 1.0));
        return any_of(field, words.collect(), boost);
    }
    let terms: BTreeSet<_> = terms.into_iter().collect();
    Query::Leaf(Leaf::Combined {
        fields: vec![(field, 1.0)],
        terms: terms.into_iter().collect(),
        boost,
    })
}

/// Matches documents with any of these words, which score the same however many they have.
/// Whether a query is on all fields, for many of which its text makes no sense.
pub fn on_all(fields: Option<&Json>) -> bool {
    fields.is_none_or(|fields| many(fields) == ["*"])
}

fn any_of(field: usize, words: Vec<Word>, boost: f64) -> Query {
    let leaf = Leaf::Words {
        field,
        words,
        minimum: 1,
        scored: false,
    };
    Query::Constant(Box::new(Query::Leaf(leaf)), boost)
}

pub fn scale(query: Query, factor: f64) -> Result<Query> {
    if factor == 1.0 {
        return Ok(query);
    }
    Ok(Query::Bool {
        must: vec![query],
        filter: vec![],
        should: vec![],
        must_not: vec![],
        minimum: 0,
        boost: factor,
    })
}

/// The least or greatest value that a bound allows, if there is any.
fn beside(x: i64, included: bool, lower: bool) -> Option<i64> {
    match (included, lower) {
        (true, _) => Some(x),
        (false, true) => x.checked_add(1),
        (false, false) => x.checked_sub(1),
    }
}

/// Bounds of a range of floats, with whether each is included.
fn doubles(
    from: Option<(&Json, bool)>,
    to: Option<(&Json, bool)>,
    name: &str,
) -> Result<((f64, bool), (f64, bool))> {
    let bound = |bound: Option<(&Json, bool)>, default| match bound {
        Some((value, included)) => Ok::<_, Error>((number(value, name)?, included)),
        None => Ok((default, true)),
    };
    Ok((bound(from, f64::MIN)?, bound(to, f64::MAX)?))
}

/// What an index has for an unsigned integer, if this is one.
fn unsigned(json: &Json, name: &str) -> Result<Option<i64>> {
    let x = match json {
        Json::String(text) => text.trim().parse::<u64>().ok(),
        json => json.as_u64(),
    };
    if x.is_none() {
        number(json, name)?;
    }
    Ok(x.map(|x| (x ^ (1 << 63)).cast_signed()))
}

/// The terms of the first and last address of a network, or of an address twice.
fn network(text: &str) -> Result<(String, String)> {
    let bad = || Error::illegal(format!("'{text}' is not an IP string literal."));
    addresses(text).ok_or_else(bad)
}

/// An integer, also if it is text or has a zero fraction.
fn whole(json: &Json) -> Option<i64> {
    if let Json::String(text) = json
        && let Ok(x) = text.trim().parse()
    {
        return Some(x);
    }
    json.as_i64().or_else(|| {
        let x = number(json, "").ok()?;
        (x.fract() == 0.0).then(|| truncate(x))
    })
}

/// The nearest `i64` to a float without a fraction.
#[allow(clippy::as_conversions)]
fn truncate(x: f64) -> i64 {
    x as i64
}

pub fn wildcard(pattern: &str, fold: bool) -> Pattern {
    Pattern::Wildcard {
        pattern: pattern.into(),
        fold,
    }
}

/// Whether a name is one that a pattern with `*` stands for.
pub fn named(pattern: &str, name: &str) -> bool {
    let Some((start, rest)) = pattern.split_once('*') else {
        return pattern == name;
    };
    let Some(name) = name.strip_prefix(start) else {
        return false;
    };
    let ends = name.char_indices().map(|(i, _)| i).chain([name.len()]);
    rest.is_empty() || ends.into_iter().any(|i| named(rest, &name[i..]))
}

/// The term that a field has for a text.
fn exact(field: &Field, text: &str) -> Result<String> {
    let FieldType::Keyword(keyword) = &field.typ else {
        return Ok(text.into());
    };
    if keyword.kind == KeywordKind::Ip {
        return network(text).map(|(term, _)| term);
    }
    let Pattern::Exact { text } = normalize(
        Pattern::Exact { text: text.into() },
        keyword.normalizer.as_ref(),
    ) else {
        unreachable!("it keeps the kind of a pattern");
    };
    Ok(text)
}

/// The pattern for a field with a normalizer.
fn normalize(pattern: Pattern, normalizer: Option<&Analyzer>) -> Pattern {
    let Some(normalizer) = normalizer else {
        return pattern;
    };
    let whole = |text: &str| {
        let term = normalizer.tokens(text).into_iter().next();
        term.map_or_else(String::new, |token| token.term)
    };
    let bound = |bound: Option<(String, bool)>| bound.map(|(t, included)| (whole(&t), included));
    match pattern {
        Pattern::Exact { text } => Pattern::Exact { text: whole(&text) },
        Pattern::Prefix { text, fold } => Pattern::Prefix {
            text: whole(&text),
            fold,
        },
        Pattern::Wildcard { pattern, fold } => {
            // Only what is between the wildcards is text.
            let (mut out, mut literal) = (String::new(), String::new());
            let mut chars = pattern.chars();
            while let Some(c) = chars.next() {
                match c {
                    '*' | '?' => {
                        out.push_str(&escape(&whole(&std::mem::take(&mut literal))));
                        out.push(c);
                    }
                    '\\' => literal.extend(chars.next()),
                    c => literal.push(c),
                }
            }
            out.push_str(&escape(&whole(&literal)));
            Pattern::Wildcard { pattern: out, fold }
        }
        Pattern::Between { from, to } => Pattern::Between {
            from: bound(from),
            to: bound(to),
        },
        Pattern::Fuzzy {
            text,
            distance,
            prefix,
            transpositions,
        } => Pattern::Fuzzy {
            text: whole(&text),
            distance,
            prefix,
            transpositions,
        },
        regexp @ Pattern::Regexp { .. } => regexp,
    }
}

/// A wildcard pattern for just this text.
fn escape(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if matches!(c, '*' | '?' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// The pattern for terms that start with a path, which ends with `=`.
fn below(path: &str, pattern: Pattern) -> Result<Pattern> {
    let bound = |(text, included): (String, bool)| (format!("{path}{text}"), included);
    Ok(match pattern {
        Pattern::Exact { text } => Pattern::Exact {
            text: format!("{path}{text}"),
        },
        Pattern::Prefix { text, fold: false } => Pattern::Prefix {
            text: format!("{path}{text}"),
            fold: false,
        },
        Pattern::Wildcard {
            pattern,
            fold: false,
        } => wildcard(&format!("{}{pattern}", escape(path)), false),
        Pattern::Between { from, to } => {
            // What sorts right after everything with the path.
            let end = format!("{}>", path.strip_suffix('=').unwrap_or(path));
            Pattern::Between {
                from: Some(from.map_or((path.into(), true), bound)),
                to: Some(to.map_or((end, false), bound)),
            }
        }
        _ => return Err(Error::unsupported("this query on a [flat_object]")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn names_have_wildcards() {
        for (pattern, name, expected) in [
            ("a", "a", true),
            ("a", "ab", false),
            ("a*", "a", true),
            ("*.b", "a.b", true),
            ("a*c*e", "abcde", true),
            ("a*c*e", "abde", false),
        ] {
            assert_eq!(named(pattern, name), expected, "{pattern} {name}");
        }
    }

    #[mz_ore::test]
    fn minimum_follows_conditions() {
        for (spec, count, expected) in [
            ("2", 5, 2),
            ("-1", 5, 4),
            ("75%", 5, 3),
            ("-25%", 5, 4),
            ("3<90%", 3, 3),
            ("3<90%", 10, 9),
            ("2<-25% 9<-3", 2, 2),
            ("2<-25% 9<-3", 8, 6),
            ("2<-25% 9<-3", 10, 7),
            ("-10", 5, 0),
        ] {
            let found = minimum(&Json::from(spec), count).expect("valid");
            assert_eq!(found, expected, "{spec} of {count}");
        }
        assert!(minimum(&Json::from("2<"), 5).is_err());
    }
}
