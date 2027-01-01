// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Queries that say what to look for by way of what is in an index: other documents, or how common
//! words are. Each becomes one that does not.

use std::collections::{BTreeMap, BTreeSet};

use futures::future::{BoxFuture, FutureExt};
use serde_json::{Value as Json, json};

use crate::error::{Error, Result};
use crate::mapping::{FieldType, Index};
use crate::query::{Context, Object, count, flag, known, many, named, number, object, text};
use crate::reader::{Reader, Term};
use crate::search::Search;
use crate::source;

/// The most terms that a lookup can find, which is also how far OpenSearch pages.
const MAX_TERMS: usize = 10_000;

/// Finds the queries to replace, as JSON pointers.
fn find(json: &Json, at: &str, found: &mut Vec<String>) {
    let entries: Vec<_> = match json {
        Json::Object(entries) => {
            let entries = entries.iter().map(|(key, value)| {
                let key = key.replace('~', "~0").replace('/', "~1");
                (key, value)
            });
            entries.collect()
        }
        Json::Array(items) => {
            let items = items.iter().enumerate();
            items.map(|(i, item)| (i.to_string(), item)).collect()
        }
        _ => return,
    };
    if entries.iter().any(|(kind, body)| is_lookup(kind, body)) {
        found.push(at.into());
        return;
    }
    for (key, value) in entries {
        find(value, &format!("{at}/{key}"), found);
    }
}

fn is_lookup(kind: &str, body: &Json) -> bool {
    let Some(options) = body.as_object() else {
        return false;
    };
    let mut values = options.values().filter_map(|value| value.as_object());
    match kind {
        "more_like_this" => options.contains_key("like"),
        // Not if this is a field, whose options are not one level further down.
        "common" => values.any(|inner| inner.contains_key("query")),
        "terms" => values.any(|inner| inner.contains_key("id") || inner.contains_key("query")),
        "geo_shape" | "xy_shape" => values.any(|inner| inner.contains_key("indexed_shape")),
        _ => false,
    }
}

/// Whether [`rewrite`] would change a request.
pub fn needed(body: &Object) -> bool {
    let mut found = vec![];
    for (key, value) in body {
        find(value, key, &mut found);
    }
    // The query itself can be one.
    !found.is_empty()
}

/// Replaces these queries anywhere in a request.
pub fn rewrite<'a>(
    reader: Reader<'a>,
    indexes: &'a [Index],
    body: &'a Object,
    now: i64,
) -> BoxFuture<'a, Result<Object>> {
    async move {
        let mut json = Json::Object(body.clone());
        let mut found = vec![];
        find(&json, "", &mut found);
        for pointer in found {
            let query = json.pointer(&pointer).expect("it was just found").clone();
            let (kind, body) = crate::query::single(&query, "query")?;
            let context = Context {
                index: reader.index,
                now,
                scope: 0,
            };
            let options = object(body, kind)?;
            let new = match kind {
                "more_like_this" => alike(reader, indexes, &context, options).await?,
                "common" => common(reader, &context, options).await?,
                _ => values(reader, indexes, kind, options, now).await?,
            };
            *json.pointer_mut(&pointer).expect("it was just found") = new;
        }
        object(&json, "request body").cloned()
    }
    .boxed()
}

/// The reader of another index at the same time.
fn other<'a>(reader: Reader<'a>, indexes: &'a [Index], name: &str) -> Result<Reader<'a>> {
    let mut all = indexes.iter().enumerate();
    let found =
        all.find(|(_, index)| index.name == name || index.aliases.iter().any(|a| a == name));
    let (number, index) = found.ok_or_else(|| {
        Error::new(
            axum::http::StatusCode::NOT_FOUND,
            "index_not_found_exception",
            format!("no such index [{name}]"),
        )
    })?;
    Ok(Reader {
        number,
        index,
        ..reader
    })
}

fn string(options: &Object, key: &str) -> Result<Option<String>> {
    options.get(key).map(|value| text(value, key)).transpose()
}

/// Puts values from documents into a `terms` query or one for shapes.
async fn values(
    reader: Reader<'_>,
    indexes: &[Index],
    kind: &str,
    options: &Object,
    now: i64,
) -> Result<Json> {
    let mut options = options.clone();
    let names: Vec<_> = options
        .iter()
        .filter(|(_, value)| value.is_object())
        .map(|(name, _)| name.clone())
        .collect();
    let [name] = &names[..] else {
        return Err(Error::parsing(format!(
            "[{kind}] query supports only one field"
        )));
    };
    let shape = kind != "terms";
    let place = match shape {
        true => &options[name]["indexed_shape"],
        false => &options[name],
    };
    let place = object(place, name)?;
    known(place, kind, &["index", "id", "path", "query", "routing"])?;
    let index = string(place, "index")?;
    let index = match (index, shape) {
        (Some(index), _) => index,
        (None, true) => "shapes".into(),
        (None, false) => {
            return Err(Error::parsing(format!(
                "[{kind}] query lookup element requires specifying the index"
            )));
        }
    };
    let path = string(place, "path")?;
    let path = match (path, shape) {
        (Some(path), _) => path,
        (None, true) => "shape".into(),
        (None, false) => {
            return Err(Error::parsing(format!(
                "[{kind}] query lookup element requires specifying the path"
            )));
        }
    };
    let reader = other(reader, indexes, &index)?;
    let mut sources = vec![];
    match (string(place, "id")?, place.get("query")) {
        (Some(id), None) => {
            let mut found = reader.documents(std::slice::from_ref(&id)).await?;
            sources.extend(found.remove(&id));
            if sources.is_empty() && shape {
                return Err(Error::illegal(format!("Shape with ID [{id}] not found")));
            }
        }
        (None, Some(query)) if !shape => {
            let body = json!({"query": query, "size": MAX_TERMS, "_source": [&path]});
            let body = object(&body, "query")?;
            let body = rewrite(reader, indexes, body, now).await?;
            let search = Search::parse(reader.number, reader.index, &body, now)?;
            let found = search.run(reader.host, reader.at).await?;
            if found.hits.len() < usize::try_from(found.total).unwrap_or(usize::MAX) {
                return Err(Error::illegal(format!(
                    "the lookup of [{name}] finds {} documents, and the limit is {MAX_TERMS}",
                    found.total
                )));
            }
            let hits = found.hits.into_iter();
            sources.extend(hits.map(|mut hit| hit.json["_source"].take()));
        }
        _ => {
            return Err(Error::parsing(format!(
                "[{kind}] query lookup element requires specifying either the id or the query"
            )));
        }
    }
    let found = sources
        .iter()
        .flat_map(|source| source::values(source, &path));
    let mut found: Vec<_> = found.filter(|value| !value.is_null()).cloned().collect();
    if shape {
        let mut at = &sources[0];
        for part in path.split('.') {
            at = at.get(part).unwrap_or(&Json::Null);
        }
        if at.is_null() {
            return Err(Error::illegal(format!(
                "Shape found but missing [{path}] field"
            )));
        }
        let whole = at.clone();
        let inner = options[name].as_object_mut().expect("it is one");
        inner.remove("indexed_shape");
        inner.insert("shape".into(), whole);
    } else {
        found.sort_by_key(|value| value.to_string());
        found.dedup();
        options.insert(name.clone(), json!(found));
    }
    Ok(json!({ kind: options }))
}

/// Splits the words of a `common` query by how many documents have them.
async fn common(reader: Reader<'_>, context: &Context<'_>, options: &Object) -> Result<Json> {
    let (name, body) = crate::query::single_field(options, "common")?;
    let options = object(body, name)?;
    let keys = [
        "query",
        "cutoff_frequency",
        "low_freq_operator",
        "high_freq_operator",
        "minimum_should_match",
        "analyzer",
        "boost",
        "_name",
    ];
    known(options, "common", &keys)?;
    let Some((field, typed)) = context.index.field(name) else {
        return Ok(json!({"match_none": {}}));
    };
    let words = text(options.get("query").unwrap_or(&Json::Null), "query")?;
    let analyzer = string(options, "analyzer")?;
    let analyzer = analyzer.map(|name| context.analyzer(&name)).transpose()?;
    let mut terms: Vec<Term> = vec![];
    let search = match &typed.typ {
        FieldType::Text(options) => Some(&options.search),
        _ => None,
    };
    for term in terms_of(&typed.typ, analyzer.as_ref().or(search), &words) {
        if !terms.iter().any(|(_, other)| *other == term) {
            terms.push((field, term));
        }
    }
    if terms.is_empty() {
        return Ok(json!({"match_none": {}}));
    }
    let cutoff = options.get("cutoff_frequency");
    let cutoff = cutoff.map_or(Ok(0.01), |x| number(x, "cutoff_frequency"))?;
    let (all, found) = reader.frequencies(&terms).await?;
    #[allow(clippy::as_conversions)]
    let cutoff = match cutoff >= 1.0 {
        true => cutoff,
        false => (cutoff * all as f64).ceil(),
    };
    #[allow(clippy::as_conversions)]
    let is_common = |term: &Term| {
        let frequency = found.get(term).copied().unwrap_or_default();
        frequency.documents as f64 > cutoff
    };
    let (high, low): (Vec<_>, Vec<_>) = terms.iter().partition(|term| is_common(term));
    let every = |key: &str| {
        let operator = options.get(key);
        operator.map_or(Ok(false), crate::query::operator)
    };
    let minimum = options.get("minimum_should_match");
    let minimum = |key: &str| match minimum {
        Some(Json::Object(each)) => each.get(key).cloned(),
        // Alone it is for the rare words.
        Some(minimum) if key == "low_freq" => Some(minimum.clone()),
        _ => None,
    };
    let group = |terms: &[&Term], every: bool, minimum: Option<Json>| {
        let terms = terms
            .iter()
            .map(|(_, term)| json!({"term": {name: {"value": term}}}));
        let terms: Vec<_> = terms.collect();
        match every {
            true => json!({"bool": {"must": terms}}),
            false => {
                let minimum = minimum.unwrap_or(json!(1));
                json!({"bool": {"should": terms, "minimum_should_match": minimum}})
            }
        }
    };
    let (low_every, high_every) = (every("low_freq_operator")?, every("high_freq_operator")?);
    let boost = options.get("boost").cloned().unwrap_or(json!(1.0));
    Ok(match (low.is_empty(), high.is_empty()) {
        // With nothing but common words, all of them have to be there.
        (true, _) => {
            let minimum = minimum("high_freq");
            let every = high_every || minimum.is_none();
            json!({"bool": {"must": [group(&high, every, minimum)], "boost": boost}})
        }
        (_, true) => {
            let low = group(&low, low_every, minimum("low_freq"));
            json!({"bool": {"must": [low], "boost": boost}})
        }
        _ => {
            let low = group(&low, low_every, minimum("low_freq"));
            let high = group(&high, high_every, minimum("high_freq"));
            json!({"bool": {"must": [low], "should": [high], "boost": boost}})
        }
    })
}

/// The terms of a text in a field, with repetitions.
fn terms_of(
    typ: &FieldType,
    analyzer: Option<&mz_text_analysis::Analyzer>,
    text: &str,
) -> Vec<String> {
    let analyzer = analyzer.or(match typ {
        FieldType::Text(options) => Some(&options.analyzer),
        FieldType::Keyword(keyword) => keyword.normalizer.as_ref(),
        _ => None,
    });
    match analyzer {
        Some(analyzer) => {
            let tokens = analyzer.tokens(text).into_iter();
            tokens.map(|token| token.term).collect()
        }
        None => vec![text.into()],
    }
}

/// Picks the words that are typical of some documents or texts.
async fn alike(
    reader: Reader<'_>,
    indexes: &[Index],
    context: &Context<'_>,
    options: &Object,
) -> Result<Json> {
    let what = "more_like_this";
    let keys = [
        "fields",
        "like",
        "unlike",
        "max_query_terms",
        "min_term_freq",
        "min_doc_freq",
        "max_doc_freq",
        "min_word_length",
        "max_word_length",
        "stop_words",
        "analyzer",
        "minimum_should_match",
        "fail_on_unsupported_field",
        "boost_terms",
        "include",
        "boost",
        "_name",
    ];
    known(options, what, &keys)?;
    let usable = |i: &usize| {
        let field = &context.index.fields[*i];
        let typ = matches!(field.typ, FieldType::Text(_) | FieldType::Keyword(_));
        typ && field.scope == 0
    };
    let all = context.index.fields.iter().enumerate();
    let fields: Vec<usize> = match options.get("fields") {
        None => all.map(|(i, _)| i).filter(usable).collect(),
        Some(names) => {
            let mut fields = vec![];
            for name in many(names) {
                let name = text(name, "fields")?;
                let matching = all.clone().filter(|(_, field)| named(&name, &field.name));
                let matching: Vec<_> = matching.map(|(i, _)| i).collect();
                let fail = options.get("fail_on_unsupported_field");
                let fail = fail.map_or(Ok(true), |x| flag(x, "fail_on_unsupported_field"))?;
                if fail && !name.contains('*') && matching.iter().any(|i| !usable(i)) {
                    return Err(Error::illegal(format!(
                        "more_like_this only supports text/keyword fields: [{name}]"
                    )));
                }
                fields.extend(matching.into_iter().filter(usable));
            }
            if fields.is_empty() && many(names).is_empty() {
                return Err(Error::parsing(
                    "more_like_this requires 'fields' to be non-empty",
                ));
            }
            fields
        }
    };
    let analyzer = string(options, "analyzer")?;
    let analyzer = analyzer.map(|name| context.analyzer(&name)).transpose()?;
    let size = |key: &str, default| options.get(key).map_or(Ok(default), |x| count(x, key));
    let least_times = size("min_term_freq", 2)?;
    let least_documents = size("min_doc_freq", 5)?;
    let most_documents = size("max_doc_freq", usize::MAX)?;
    let shortest = size("min_word_length", 0)?;
    let longest = size("max_word_length", 0)?;
    let most = size("max_query_terms", 25)?;
    let factor = options.get("boost_terms");
    let factor = factor.map_or(Ok(0.0), |x| number(x, "boost_terms"))?;
    let include = options.get("include");
    let include = include.map_or(Ok(false), |x| flag(x, "include"))?;
    let mut stop = BTreeSet::new();
    for word in options.get("stop_words").map_or(&[][..], many) {
        stop.insert(text(word, "stop_words")?);
    }

    let Some(like) = options.get("like") else {
        return Err(Error::parsing(
            "more_like_this requires 'like' to be specified",
        ));
    };
    let mut ids = vec![];
    // Texts are only compared with the first field.
    let mut texts: BTreeMap<Term, usize> = BTreeMap::new();
    let mut documents: BTreeMap<Term, usize> = BTreeMap::new();
    let mut skipped: BTreeSet<Term> = BTreeSet::new();
    let unlike = options.get("unlike").map_or(&[][..], many);
    let items = many(like).iter().map(|item| (item, true));
    for (item, wanted) in items.chain(unlike.iter().map(|item| (item, false))) {
        let source = match item {
            Json::String(text) => {
                let first = fields.first().copied();
                if let Some(field) = first {
                    let typ = &context.index.fields[field].typ;
                    for term in terms_of(typ, analyzer.as_ref(), text) {
                        match wanted {
                            true => *texts.entry((field, term)).or_default() += 1,
                            false => _ = skipped.insert((field, term)),
                        }
                    }
                }
                continue;
            }
            Json::Object(item) => {
                known(item, "like", &["_index", "_id", "doc", "routing", "fields"])?;
                if item.contains_key("fields") {
                    return Err(Error::unsupported("[fields] of a document in [like]"));
                }
                let of = match string(item, "_index")? {
                    Some(name) => other(reader, indexes, &name)?,
                    None => reader,
                };
                match (item.get("doc"), string(item, "_id")?) {
                    (Some(doc), None) => doc.clone(),
                    (None, Some(id)) => {
                        let found = of.documents(std::slice::from_ref(&id)).await?.remove(&id);
                        if wanted && of.number == reader.number {
                            ids.push(id);
                        }
                        match found {
                            Some(source) => source,
                            None => continue,
                        }
                    }
                    _ => {
                        return Err(Error::parsing(
                            "a document in [like] needs either an [_id] or a [doc]",
                        ));
                    }
                }
            }
            _ => return Err(Error::parsing("[like] needs texts or documents")),
        };
        for field in &fields {
            let typed = &context.index.fields[*field];
            for value in typed
                .paths
                .iter()
                .flat_map(|path| source::values(&source, path))
            {
                let Ok(value) = text(value, &typed.name) else {
                    continue;
                };
                for term in terms_of(&typed.typ, analyzer.as_ref(), &value) {
                    match wanted {
                        true => *documents.entry((*field, term)).or_default() += 1,
                        false => _ = skipped.insert((*field, term)),
                    }
                }
            }
        }
    }

    let interesting = |term: &Term, times: usize| {
        let length = term.1.chars().count();
        times >= least_times
            && !skipped.contains(term)
            && !stop.contains(&term.1)
            && length >= shortest
            && (longest == 0 || length <= longest)
    };
    for terms in [&mut texts, &mut documents] {
        terms.retain(|term, times| interesting(term, *times));
    }
    let (total, found) = reader
        .frequencies(texts.keys().chain(documents.keys()))
        .await?;
    let minimum = options.get("minimum_should_match");
    let minimum = minimum.cloned().unwrap_or(json!("30%"));
    let group = |terms: Vec<(Term, usize)>| {
        // Every field has its own share of the words.
        let mut groups: BTreeMap<usize, Vec<(f64, String)>> = BTreeMap::new();
        for ((field, term), times) in terms {
            let frequency = found.get(&(field, term.clone()));
            let documents = frequency.map_or(0, |frequency| frequency.documents);
            let as_size = usize::try_from(documents).unwrap_or(0);
            if as_size == 0 || as_size < least_documents || as_size > most_documents {
                continue;
            }
            #[allow(clippy::as_conversions)]
            let (all, own, times) = (total as f64, documents as f64, times as f64);
            let rarity = ((all + 1.0) / (own + 1.0)).ln() + 1.0;
            groups
                .entry(field)
                .or_default()
                .push((times * rarity, term));
        }
        let mut clauses = vec![];
        for (field, mut terms) in groups {
            terms.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            terms.truncate(most);
            let least = terms.last().map_or(1.0, |(score, _)| *score);
            let name = &context.index.fields[field].name;
            clauses.extend(terms.into_iter().map(|(score, term)| {
                let boost = match factor > 0.0 {
                    true => factor * score / least,
                    false => 1.0,
                };
                json!({"_word": {name: {"value": term, "boost": boost}}})
            }));
        }
        clauses
    };
    let mut should = vec![];
    for terms in [documents, texts] {
        let clauses = group(terms.into_iter().collect());
        if !clauses.is_empty() {
            should.push(json!({"bool": {"should": clauses, "minimum_should_match": minimum}}));
        }
    }
    if should.is_empty() {
        return Ok(json!({"match_none": {}}));
    }
    let boost = options.get("boost").cloned().unwrap_or(json!(1.0));
    let without = match include || ids.is_empty() {
        true => json!([]),
        false => json!([{"ids": {"values": ids}}]),
    };
    let body = json!({"must": [{"bool": {"should": should}}], "must_not": without, "boost": boost});
    Ok(json!({ "bool": body }))
}
