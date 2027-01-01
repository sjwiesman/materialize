// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads queries on where terms are: `span_*` and `intervals`.

use mz_search_functions::pattern::{DEFAULT_MAX_STATES, TermPattern, flags};
use mz_search_functions::positions::{Filter, Intervals, PhraseTerm, Rule, Span};
use mz_text_analysis::{Analyzer, Token};
use serde_json::Value as Json;

use crate::error::{Error, Result};
use crate::mapping::Text;
use crate::query::{Fuzziness, count, flag, known, many, object, single, text, wildcard};

/// The names of queries that [`span`] reads.
pub const SPANS: [&str; 9] = [
    "span_term",
    "span_multi",
    "span_near",
    "span_first",
    "span_or",
    "span_not",
    "span_containing",
    "span_within",
    "field_masking_span",
];

/// The deepest nesting of queries that evaluation, which is recursive, has the stack for.
const MAX_DEPTH: usize = 50;

fn signed(json: &Json, what: &str) -> Result<i32> {
    let x = json.as_i64().and_then(|x| i32::try_from(x).ok());
    x.ok_or_else(|| Error::parsing(format!("[{what}] must be a whole number, found {json}")))
}

fn small(json: &Json, what: &str) -> Result<u32> {
    let n = u32::try_from(count(json, what)?);
    n.map_err(|_| Error::illegal(format!("[{what}] is too large")))
}

/// The terms of a text, with those that have the same position together.
pub fn phrase_terms(tokens: Vec<Token>) -> Result<Vec<PhraseTerm>> {
    let mut terms: Vec<PhraseTerm> = vec![];
    for token in tokens {
        let position = u32::try_from(token.position)
            .map_err(|_| Error::illegal("the text has too many words"))?;
        let term = TermPattern::Exact { text: token.term };
        match terms.last_mut() {
            Some(last) if last.position == position => last.any.push(term),
            _ => terms.push(PhraseTerm {
                position,
                any: vec![term],
            }),
        }
    }
    Ok(terms)
}

/// Texts that follow each other.
pub fn sequence(texts: Vec<String>) -> Vec<PhraseTerm> {
    let terms = (0..).zip(texts).map(|(position, text)| PhraseTerm {
        position,
        any: vec![TermPattern::Exact { text }],
    });
    terms.collect()
}

/// The most ways through the tokens of a text.
const MAX_PATHS: usize = 1024;

/// Splits the tokens of a text where all ways through them meet. Each part has the ways from one
/// such place to the next. If this is no graph, tokens are alternatives at their own position.
pub fn steps(tokens: Vec<Token>, is_graph: bool) -> Result<Vec<Vec<Vec<String>>>> {
    let starts: Vec<_> = tokens.iter().map(|token| token.position).collect();
    let mut places = starts.clone();
    places.dedup();
    // Positions without a token do not count.
    let place = |position: usize| places.partition_point(|p| *p < position);
    let edges = tokens.into_iter().map(|token| {
        let length = if is_graph { token.position_length } else { 1 };
        let end = place(token.position + length.max(1));
        (place(token.position), end, token.term)
    });
    let edges: Vec<_> = edges.collect();
    let mut steps = vec![];
    let mut start = 0;
    while start < places.len() {
        let mut end = start + 1;
        for (from, to, _) in &edges {
            if (start..end).contains(from) {
                end = end.max(*to);
            }
        }
        let mut paths = vec![];
        let mut open = vec![(start, vec![])];
        while let Some((at, path)) = open.pop() {
            if at == end {
                paths.push(path);
                continue;
            }
            for (_, to, term) in edges.iter().filter(|(from, ..)| *from == at).rev() {
                open.push((*to, [&path[..], &[term.clone()]].concat()));
            }
            if open.len() + paths.len() > MAX_PATHS {
                return Err(Error::illegal(format!(
                    "maxClauseCount is set to {MAX_PATHS}"
                )));
            }
        }
        steps.push(paths);
        start = end;
    }
    Ok(steps)
}

/// All ways through all steps.
pub fn paths(steps: Vec<Vec<Vec<String>>>) -> Result<Vec<Vec<String>>> {
    let mut paths = vec![vec![]];
    for step in steps {
        if paths.len() * step.len() > MAX_PATHS {
            return Err(Error::illegal(format!(
                "maxClauseCount is set to {MAX_PATHS}"
            )));
        }
        let longer = paths.iter().flat_map(|path: &Vec<String>| {
            step.iter().map(move |rest| [&path[..], &rest[..]].concat())
        });
        paths = longer.collect();
    }
    Ok(paths)
}

/// The span query for one way through each step after the other.
pub fn span_of(steps: Vec<Vec<Vec<String>>>, last_as_prefix: bool) -> Span {
    let near = |mut clauses: Vec<Span>| match clauses.len() {
        1 => clauses.remove(0),
        _ => Span::Near {
            clauses,
            slop: 0,
            in_order: true,
        },
    };
    let count = steps.len();
    let steps = steps.into_iter().enumerate().map(|(i, paths)| {
        let is_prefix = last_as_prefix && i + 1 == count;
        let paths = paths.into_iter().map(|path| {
            let last = path.len() - 1;
            let terms =
                path.into_iter()
                    .enumerate()
                    .map(|(i, text)| match is_prefix && i == last {
                        true => Span::Multi(TermPattern::Prefix { text, fold: false }),
                        false => Span::Term(text),
                    });
            near(terms.collect())
        });
        let mut paths: Vec<_> = paths.collect();
        match paths.len() {
            1 => paths.remove(0),
            _ => Span::Or(paths),
        }
    });
    near(steps.collect())
}

/// Reads a span query. All of its parts must be on the same field, whose name ends up in `field`.
pub fn span(json: &Json, field: &mut Option<String>, depth: usize) -> Result<Span> {
    if depth > MAX_DEPTH {
        return Err(Error::illegal("the query is nested too deeply"));
    }
    let (kind, body) = single(json, "span")?;
    let options = object(body, kind)?;
    let missing = |key: &str| Error::parsing(format!("[{kind}] requires [{key}]"));
    let mut same = |name: &str| match field {
        Some(field) if field != name => Err(Error::illegal("Clauses must have same field")),
        _ => {
            *field = Some(name.into());
            Ok(())
        }
    };
    if options.contains_key("boost") && depth > 0 && kind != "span_term" {
        return Err(Error::parsing(format!(
            "[{kind}] as a nested span clause can't have non-default boost value"
        )));
    }
    match kind {
        "span_term" => {
            let mut fields = options.iter().filter(|(key, _)| *key != "boost");
            let (Some((name, body)), None) = (fields.next(), fields.next()) else {
                return Err(Error::parsing("[span_term] needs exactly one field"));
            };
            same(name)?;
            let value = match body {
                Json::Object(options) => {
                    known(options, kind, &["value", "term", "boost"])?;
                    let value = options.get("value").or(options.get("term"));
                    value.ok_or_else(|| missing("value"))?
                }
                value => value,
            };
            Ok(Span::Term(text(value, kind)?))
        }
        "span_multi" => {
            known(options, kind, &["match", "boost"])?;
            let inner = options.get("match").ok_or_else(|| missing("match"))?;
            let (kind, body) = single(inner, "match")?;
            let (name, body) = single(body, kind)?;
            same(name)?;
            Ok(Span::Multi(multi_term(kind, body)?))
        }
        "span_near" => {
            known(options, kind, &["clauses", "slop", "in_order", "boost"])?;
            let ordered = options.get("in_order");
            let ordered = ordered.map_or(Ok(true), |x| flag(x, "in_order"))?;
            let clauses = many(options.get("clauses").ok_or_else(|| missing("clauses"))?);
            let clauses = clauses.iter().enumerate().map(|(i, clause)| {
                let (inner, body) = single(clause, kind)?;
                if inner != "span_gap" {
                    return span(clause, field, depth + 1);
                }
                if i == 0 || !ordered {
                    return Err(Error::illegal(
                        "[span_near] cannot have a gap as its first clause, or without [in_order]",
                    ));
                }
                Ok(Span::Gap(small(single(body, inner)?.1, inner)?))
            });
            let clauses = clauses.collect::<Result<Vec<_>>>()?;
            if clauses.is_empty() {
                return Err(Error::parsing("[span_near] must include [clauses]"));
            }
            Ok(Span::Near {
                clauses,
                slop: options.get("slop").map_or(Ok(0), |x| signed(x, "slop"))?,
                in_order: ordered,
            })
        }
        "span_first" => {
            known(options, kind, &["match", "end", "boost"])?;
            let inner = options.get("match").ok_or_else(|| missing("match"))?;
            let end = options.get("end").ok_or_else(|| missing("end"))?;
            Ok(Span::First {
                inner: Box::new(span(inner, field, depth + 1)?),
                end: signed(end, "end")?,
            })
        }
        "span_or" => {
            known(options, kind, &["clauses", "boost"])?;
            let clauses = many(options.get("clauses").ok_or_else(|| missing("clauses"))?).iter();
            let clauses = clauses.map(|clause| span(clause, field, depth + 1));
            Ok(Span::Or(clauses.collect::<Result<_>>()?))
        }
        "span_not" => {
            let keys = ["include", "exclude", "pre", "post", "dist", "boost"];
            known(options, kind, &keys)?;
            let include = options.get("include").ok_or_else(|| missing("include"))?;
            let exclude = options.get("exclude").ok_or_else(|| missing("exclude"))?;
            let around = |key: &str| {
                let x = options.get(key).or(options.get("dist"));
                x.map_or(Ok(0), |x| signed(x, key))
            };
            if options.contains_key("dist")
                && (options.contains_key("pre") || options.contains_key("post"))
            {
                return Err(Error::illegal(
                    "[span_not] can either use [dist] or [pre] & [post] (or none)",
                ));
            }
            Ok(Span::Not {
                include: Box::new(span(include, field, depth + 1)?),
                exclude: Box::new(span(exclude, field, depth + 1)?),
                pre: around("pre")?.max(0),
                post: around("post")?.max(0),
            })
        }
        "span_containing" | "span_within" => {
            known(options, kind, &["big", "little", "boost"])?;
            let big = options.get("big").ok_or_else(|| missing("big"))?;
            let little = options.get("little").ok_or_else(|| missing("little"))?;
            let big = Box::new(span(big, field, depth + 1)?);
            let little = Box::new(span(little, field, depth + 1)?);
            Ok(match kind {
                "span_within" => Span::Within { big, little },
                _ => Span::Containing { big, little },
            })
        }
        "field_masking_span" => Err(Error::unsupported("the query [field_masking_span]")),
        _ => Err(Error::parsing(format!("[{kind}] is not a span query"))),
    }
}

/// Reads the body of a `prefix`, `wildcard`, `regexp`, `fuzzy` or `range` query.
fn multi_term(kind: &str, body: &Json) -> Result<TermPattern> {
    let empty = serde_json::Map::new();
    let options = body.as_object().unwrap_or(&empty);
    let value = |keys: &[&str]| {
        let found = match body {
            Json::Object(_) => keys.iter().find_map(|key| options.get(*key)),
            value => Some(value),
        };
        let found = found.ok_or_else(|| Error::parsing(format!("[{kind}] has no value")))?;
        text(found, kind)
    };
    let fold = options.get("case_insensitive");
    let fold = fold.map_or(Ok(false), |x| flag(x, "case_insensitive"))?;
    Ok(match kind {
        "prefix" => TermPattern::Prefix {
            text: value(&["value", "prefix"])?,
            fold,
        },
        "wildcard" => wildcard(&value(&["value", "wildcard"])?, fold),
        "regexp" => TermPattern::Regexp {
            pattern: value(&["value"])?,
            flags: flags::ALL,
            fold,
            max_states: DEFAULT_MAX_STATES,
        },
        "fuzzy" => {
            let fuzziness = options.get("fuzziness").map(Fuzziness::parse).transpose()?;
            let prefix = options.get("prefix_length");
            let prefix = prefix.map_or(Ok(0), |x| small(x, "prefix_length"))?;
            let swaps = options.get("transpositions");
            let swaps = swaps.map_or(Ok(true), |x| flag(x, "transpositions"))?;
            let fuzziness = fuzziness.unwrap_or_default();
            fuzziness.pattern(&value(&["value", "term"])?, prefix, swaps)
        }
        "range" => {
            let bound = |included: &str, excluded: &str| {
                let of = |key: &str, inclusive| {
                    let value = options.get(key).filter(|x| !x.is_null());
                    value.map(|value| Ok::<_, Error>((text(value, key)?, inclusive)))
                };
                of(included, true)
                    .or_else(|| of(excluded, false))
                    .transpose()
            };
            TermPattern::Between {
                from: bound("gte", "gt")?,
                to: bound("lte", "lt")?,
            }
        }
        _ => {
            return Err(Error::parsing(
                "[span_multi] [match] must be of type multi term query",
            ));
        }
    })
}

/// Reads a rule of an `intervals` query.
pub fn intervals(
    json: &Json,
    field: &Text,
    analyzer: &dyn Fn(&str) -> Result<Analyzer>,
    depth: usize,
) -> Result<Intervals> {
    if depth > MAX_DEPTH {
        return Err(Error::illegal("the query is nested too deeply"));
    }
    let (kind, body) = single(json, "intervals")?;
    let options = object(body, kind)?;
    let inner = |json: &Json| intervals(json, field, analyzer, depth + 1);
    if options.contains_key("use_field") {
        return Err(Error::unsupported("[use_field] in [intervals]"));
    }
    let own = options
        .get("analyzer")
        .map(|name| analyzer(&text(name, "analyzer")?));
    let own = own.transpose()?;
    let own = own.as_ref().unwrap_or(&field.search);
    let filter = || {
        let Some(json) = options.get("filter") else {
            return Ok(None);
        };
        let (rule, by) = single(json, "filter")?;
        let rule = match rule {
            "after" => Rule::After,
            "before" => Rule::Before,
            "contained_by" => Rule::ContainedBy,
            "containing" => Rule::Containing,
            "not_contained_by" => Rule::NotContainedBy,
            "not_containing" => Rule::NotContaining,
            "not_overlapping" => Rule::NotOverlapping,
            "overlapping" => Rule::Overlapping,
            "script" => return Err(Error::unsupported("[script] in [intervals]")),
            other => return Err(Error::parsing(format!("Unknown filter type [{other}]"))),
        };
        Ok(Some(Box::new(Filter {
            rule,
            by: inner(by)?,
        })))
    };
    let gaps = || {
        options
            .get("max_gaps")
            .map_or(Ok(-1), |x| signed(x, "max_gaps"))
    };
    let ordered = || {
        if let Some(mode) = options.get("mode") {
            return match text(mode, "mode")?.as_str() {
                "ordered" => Ok(true),
                "unordered" => Ok(false),
                other => Err(Error::unsupported(format!("the [mode] [{other}]"))),
            };
        }
        let ordered = options.get("ordered");
        ordered.map_or(Ok(false), |x| flag(x, "ordered"))
    };
    let list = || {
        let rules = options.get("intervals").map_or(&[][..], many).iter();
        rules.map(inner).collect::<Result<Vec<_>>>()
    };
    let value = |key: &str| {
        let value = options.get(key);
        let value = value.ok_or_else(|| Error::parsing(format!("[{kind}] requires [{key}]")))?;
        text(value, key)
    };
    // The analyzer changes the text of a pattern like it does that of the field.
    let normal = |text: String| match own.definition().as_str() {
        "keyword" | "whitespace" => text,
        _ => mz_text_analysis::lowercase(&text),
    };
    match kind {
        "match" => {
            let keys = [
                "query",
                "max_gaps",
                "ordered",
                "mode",
                "analyzer",
                "filter",
                "use_field",
            ];
            known(options, kind, &keys)?;
            Ok(Intervals::Match {
                terms: phrase_terms(own.tokens(&value("query")?))?,
                max_gaps: gaps()?,
                ordered: ordered()?,
                filter: filter()?,
            })
        }
        "prefix" => {
            known(options, kind, &["prefix", "analyzer", "use_field"])?;
            Ok(Intervals::Pattern(TermPattern::Prefix {
                text: normal(value("prefix")?),
                fold: false,
            }))
        }
        "wildcard" => {
            let keys = ["pattern", "analyzer", "use_field", "max_expansions"];
            known(options, kind, &keys)?;
            let pattern = wildcard(&normal(value("pattern")?), false);
            Ok(Intervals::Pattern(pattern))
        }
        "regexp" => {
            let keys = [
                "pattern",
                "flags",
                "flags_value",
                "use_field",
                "max_expansions",
                "case_insensitive",
            ];
            known(options, kind, &keys)?;
            let fold = options.get("case_insensitive");
            Ok(Intervals::Pattern(TermPattern::Regexp {
                pattern: value("pattern")?,
                flags: flags::ALL,
                fold: fold.map_or(Ok(false), |x| flag(x, "case_insensitive"))?,
                max_states: DEFAULT_MAX_STATES,
            }))
        }
        "fuzzy" => {
            let keys = [
                "term",
                "prefix_length",
                "transpositions",
                "fuzziness",
                "analyzer",
                "use_field",
            ];
            known(options, kind, &keys)?;
            let fuzziness = options.get("fuzziness").map(Fuzziness::parse).transpose()?;
            let prefix = options.get("prefix_length");
            let prefix = prefix.map_or(Ok(0), |x| small(x, "prefix_length"))?;
            let swaps = options.get("transpositions");
            let swaps = swaps.map_or(Ok(true), |x| flag(x, "transpositions"))?;
            let term = normal(value("term")?);
            Ok(Intervals::Pattern(
                fuzziness.unwrap_or_default().pattern(&term, prefix, swaps),
            ))
        }
        "all_of" => {
            let keys = ["intervals", "max_gaps", "ordered", "mode", "filter"];
            known(options, kind, &keys)?;
            Ok(Intervals::AllOf {
                intervals: list()?,
                max_gaps: gaps()?,
                ordered: ordered()?,
                filter: filter()?,
            })
        }
        "any_of" => {
            known(options, kind, &["intervals", "filter"])?;
            Ok(Intervals::AnyOf {
                intervals: list()?,
                filter: filter()?,
            })
        }
        other => Err(Error::parsing(format!("Unknown interval type [{other}]"))),
    }
}
