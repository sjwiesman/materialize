// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Which hits of a list to return, and what each of them has.
//!
//! A search has one [`Page`] for its own hits, and one more for each list of hits inside of others.

use std::collections::BTreeMap;

use mz_search_functions::script::{Compiled, Env, Val};
use serde_json::{Map, Value as Json, json};

use crate::compile::Builder;
use crate::date_format::{Format, Zone};
use crate::error::{Error, Result};
use crate::functions;
use crate::highlight::Highlight;
use crate::mapping::Index;
use crate::query::{Context, Object, Query, count, flag, known, many, named, object, text};
use crate::search::single_precision;
use crate::sort::{By, Sort};
use crate::source::{self, Filter};
use crate::value::{Answer, Value};

/// The furthest that `from` and `size` reach, as in OpenSearch.
const MAX_WINDOW: usize = 10_000;

/// The most scripts of a hit, as in OpenSearch.
const MAX_SCRIPTS: usize = 32;

/// The options that a [`Page`] reads.
pub const KEYS: [&str; 14] = [
    "from",
    "size",
    "sort",
    "_source",
    "fields",
    "docvalue_fields",
    "stored_fields",
    "script_fields",
    "highlight",
    "track_scores",
    "version",
    "seq_no_primary_term",
    "explain",
    "ignore_unmapped",
];

pub struct Page {
    /// Which documents these are, as in [`crate::mapping::Field::scope`].
    pub scope: usize,
    pub from: usize,
    pub size: usize,
    pub sort: Vec<Sort>,
    /// Whether the request has a sort at all, since hits then have the values.
    pub sorted: bool,
    pub track_scores: bool,
    pub explain: bool,
    source: Filter,
    /// Patterns for names, and how to show dates.
    fields: Vec<(String, Option<Format>)>,
    doc_values: Vec<(String, Option<Format>)>,
    stored: Vec<String>,
    /// Whether hits do not even have their `_id`.
    anonymous: bool,
    scripts: Vec<Scripted>,
    highlight: Option<Highlight>,
    version: bool,
    sequence: bool,
}

struct Scripted {
    name: String,
    script: Compiled,
    ignore_failure: bool,
}

impl std::fmt::Debug for Page {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Page {
            scope,
            from,
            size,
            sort,
            ..
        } = self;
        f.debug_struct("Page")
            .field("scope", scope)
            .field("from", from)
            .field("size", size)
            .field("sort", sort)
            .finish_non_exhaustive()
    }
}

/// A document that a search found.
#[derive(Clone, Debug)]
pub struct Hit {
    /// Hits are in the order of these.
    pub order: Vec<Rank>,
    pub json: Json,
    pub score: f64,
    pub id: String,
    pub doc: i64,
    /// Goes on after this hit when it is the `after` of a search.
    pub cursor: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Rank {
    Int(i64),
    Float(f64),
    Bytes(Vec<i64>),
}

impl Rank {
    pub fn compare(a: &[Rank], b: &[Rank]) -> std::cmp::Ordering {
        #[allow(clippy::as_conversions)]
        let float = |x: i64| x as f64;
        let pairs = a.iter().zip(b).map(|pair| match pair {
            (Rank::Int(a), Rank::Int(b)) => a.cmp(b),
            (Rank::Float(a), Rank::Float(b)) => a.total_cmp(b),
            (Rank::Bytes(a), Rank::Bytes(b)) => a.cmp(b),
            (Rank::Int(a), Rank::Float(b)) => float(*a).total_cmp(b),
            (Rank::Float(a), Rank::Int(b)) => a.total_cmp(&float(*b)),
            // One of them is of an index without the field.
            _ => std::cmp::Ordering::Equal,
        });
        pairs.fold(std::cmp::Ordering::Equal, |a, b| a.then(b))
    }
}

pub fn rows<'a>(answer: &'a Answer, output: &str) -> &'a [(Value, Value, i64)] {
    answer.outputs.get(output).map_or(&[], |rows| rows)
}

/// The parts `k0` and so on of what [`Page::keyed`] adds, as a pattern and as one value.
fn keys(n: usize) -> (String, String) {
    let names: Vec<_> = (0..n).map(|i| format!("k{i}")).collect();
    let pattern = names
        .iter()
        .fold("()".to_string(), |a, k| format!("({a}, {k})"));
    (pattern, format!("({})", names.join(", ")))
}

impl Page {
    /// Reads the options in [`KEYS`]. The highlights are of what `query` looks for.
    pub fn parse(
        context: &Context,
        options: &Object,
        query: &Query,
        default_size: usize,
    ) -> Result<Self> {
        let limit = |key: &str, default| options.get(key).map_or(Ok(default), |x| count(x, key));
        let (from, size) = (limit("from", 0)?, limit("size", default_size)?);
        if from + size > MAX_WINDOW {
            return Err(Error::illegal(format!(
                "Result window is too large, from + size must be less than or equal to: \
                 [{MAX_WINDOW}] but was [{}]. See the scroll api for a more efficient way to \
                 request large data sets.",
                from + size
            )));
        }
        let mut sort = vec![];
        let given = options.get("sort").filter(|x| !x.is_null());
        for item in given.map_or(&[][..], many) {
            sort.push(Sort::parse(context, item)?);
        }
        if context.scope > 0 && sort.iter().any(|sort| sort.by == By::Id) {
            return Err(Error::unsupported("sorting nested documents by [_id]"));
        }
        let sorted = !sort.is_empty() && sort != [Sort::score()];
        if sort.is_empty() {
            sort.push(Sort::score());
        }
        let boolean = |key: &str| options.get(key).map_or(Ok(false), |x| flag(x, key));
        let mut source = Filter::parse(options.get("_source"))?;
        let mut stored = vec![];
        let mut anonymous = false;
        if let Some(names) = options.get("stored_fields") {
            for name in many(names) {
                match text(name, "stored_fields")?.as_str() {
                    "_none_" => (source.none, anonymous) = (true, true),
                    "_source" => (),
                    name => stored.push(name.to_string()),
                }
            }
            // Names of fields are instead of the source.
            source.none |= !options.contains_key("_source")
                && !many(names).iter().any(|name| *name == json!("_source"));
        }
        let mut scripts = vec![];
        if let Some(fields) = options.get("script_fields") {
            for (name, json) in object(fields, "script_fields")? {
                let options = object(json, name)?;
                known(options, name, &["script", "ignore_failure"])?;
                let script = options.get("script");
                let script =
                    script.ok_or_else(|| Error::parsing(format!("[{name}] needs a [script]")))?;
                let ignore = options.get("ignore_failure");
                scripts.push(Scripted {
                    name: name.clone(),
                    script: functions::compiled(script)?,
                    ignore_failure: ignore.map_or(Ok(false), |x| flag(x, "ignore_failure"))?,
                });
            }
            if scripts.len() > MAX_SCRIPTS {
                return Err(Error::illegal(format!(
                    "Trying to retrieve too many script_fields. Must be less than or equal to: \
                     [{MAX_SCRIPTS}] but was [{}].",
                    scripts.len()
                )));
            }
            // Asking for these also leaves out the source, unless the request wants it.
            source.none |= !options.contains_key("_source") && !scripts.is_empty();
        }
        let highlight = options.get("highlight").filter(|x| !x.is_null());
        Ok(Page {
            scope: context.scope,
            from,
            size,
            sort,
            sorted,
            track_scores: boolean("track_scores")?,
            explain: boolean("explain")?,
            source,
            fields: formatted(options, "fields")?,
            doc_values: formatted(options, "docvalue_fields")?,
            stored,
            anonymous,
            scripts,
            highlight: highlight
                .map(|json| Highlight::parse(context, json, query))
                .transpose()?,
            version: boolean("version")?,
            sequence: boolean("seq_no_primary_term")?,
        })
    }

    pub fn limit(&self) -> usize {
        self.from + self.size
    }

    /// Whether hits have their scores.
    pub fn scored(&self) -> bool {
        self.track_scores || self.sort.iter().any(|sort| sort.by == By::Score)
    }

    /// Defines `(group, (sort values, document, score))` for the rows `(document, (score, group))`.
    pub fn keyed(&self, builder: &mut Builder, members: &str) -> Result<String> {
        let own = std::mem::replace(&mut builder.scope, self.scope);
        let mut rows = builder.define(format!("{members} | map((d, (s, g)) -> (d, (s, g, ())))"));
        // Each step adds the value of one more sort, outside of those before it.
        for sort in &self.sort {
            rows = sort.add(builder, &rows)?;
        }
        builder.scope = own;
        let (pattern, all) = keys(self.sort.len());
        Ok(builder.define(format!(
            "{rows} | map((d, (s, g, {pattern})) -> (g, ({all}, d, s)))"
        )))
    }

    /// The shape of the rows of [`Page::keyed`].
    pub fn rows(&self, group: &str, index: &Index) -> String {
        let keys = self.sort.iter().map(|sort| sort.key_shape(index));
        let keys: Vec<_> = keys.collect();
        format!("({group}, (({}), int, float))", keys.join(", "))
    }

    /// Adds outputs with the first hits of each group, which has the shape `group`. [`Page::read`]
    /// finds them by the `name`.
    pub fn compile(
        &self,
        builder: &mut Builder,
        name: &str,
        group: &str,
        members: &str,
    ) -> Result<()> {
        builder.output(
            &format!("{name}_total"),
            &format!("({group}, int)"),
            format!("{members} | map((_, (_, g)) -> g) | count"),
        );
        builder.output(
            &format!("{name}_best"),
            &format!("({group}, float)"),
            format!("{members} | map((_, (s, g)) -> (g, s neg)) | min"),
        );
        if self.limit() == 0 {
            return Ok(());
        }
        let rows = self.keyed(builder, members)?;
        let limit = self.limit();
        let top = builder.define(format!(
            "{rows} | reduce(limit {limit}, (_, vals) -> vals map ((v, _) -> (v, 1)))"
        ));
        builder.output(name, &self.rows(group, builder.index), &top);
        let own = std::mem::replace(&mut builder.scope, self.scope);
        self.documents(builder, name, &top);
        builder.scope = own;
        Ok(())
    }

    /// Adds an output with what the hits in the rows of `top` say about their documents.
    pub fn documents(&self, builder: &mut Builder, name: &str, top: &str) {
        let docs = builder.docs();
        let wanted = format!("{top} | map((_, (_, d, _)) -> (d, ())) | distinct");
        let rows = match self.scope {
            0 => format!("{wanted} | join({docs}, (d, (_, doc)) -> (d, (0, doc)))"),
            scope => {
                let nested = builder.nested(scope);
                format!(
                    "{wanted} | join({nested}, (n, (_, (root, _, i))) -> (root, (n, i))) \
                     | join({docs}, (_, ((n, i), doc)) -> (n, (i, doc)))"
                )
            }
        };
        let shape = "(int, (int, (List(int), List(int))))";
        builder.output(&format!("{name}_docs"), shape, rows);
    }

    /// The hits of each group.
    pub fn hits(
        &self,
        context: &Context,
        answer: &Answer,
        name: &str,
    ) -> Result<BTreeMap<Value, Vec<Hit>>> {
        let mut docs = BTreeMap::new();
        for (doc, row, _) in rows(answer, &format!("{name}_docs")) {
            docs.insert(doc.int()?, row);
        }
        let mut groups = BTreeMap::<Value, Vec<_>>::new();
        for (group, row, _) in rows(answer, name) {
            let [keys, doc, score] = row.fields()?;
            let mut order = vec![];
            for key in keys.items()?.iter() {
                let [flag, key] = key.fields()?;
                order.push(Rank::Int(flag.int()?));
                order.push(match key {
                    Value::Int(x) => Rank::Int(*x),
                    Value::Float(x) => Rank::Float(*x),
                    list => Rank::Bytes(list.ints()?),
                });
            }
            let doc = doc.int()?;
            order.push(Rank::Int(doc));
            let found = (order, keys.clone(), doc, score.float()?);
            groups.entry(group.clone()).or_default().push(found);
        }
        let mut found = BTreeMap::new();
        for (group, mut top) in groups {
            top.sort_by(|a, b| Rank::compare(&a.0, &b.0));
            let mut hits = vec![];
            for (order, keys, doc, score) in top {
                let row = docs
                    .get(&doc)
                    .ok_or_else(|| anyhow::anyhow!("a document is missing"))?;
                hits.push(self.hit(context, order, &keys, doc, score, row)?);
            }
            found.insert(group, hits);
        }
        Ok(found)
    }

    /// The `hits` of a list inside of others, for one group.
    pub fn read(
        &self,
        context: &Context,
        answer: &Answer,
        name: &str,
    ) -> Result<BTreeMap<Value, Json>> {
        read(&[(self, context, name.into())], answer)
    }

    fn hit(
        &self,
        context: &Context,
        order: Vec<Rank>,
        keys: &Value,
        doc: i64,
        score: f64,
        row: &Value,
    ) -> Result<Hit> {
        let index = context.index;
        let [i, document] = row.fields()?;
        let [id, source] = document.fields()?;
        let id = id.text()?;
        let mut source = source::parse(index, source.text()?)?;
        let mut hit = Map::new();
        hit.insert("_index".into(), json!(index.name));
        if !self.anonymous {
            hit.insert("_id".into(), json!(id));
        }
        if self.scope > 0 {
            let place = source::place(index, &source, self.scope, i.int()?)
                .ok_or_else(|| anyhow::anyhow!("a nested document is missing"))?;
            hit.insert("_nested".into(), place.described);
            source = place.alone;
        }
        if self.version {
            hit.insert("_version".into(), json!(1));
        }
        if self.sequence {
            hit.insert("_seq_no".into(), json!(0));
            hit.insert("_primary_term".into(), json!(1));
        }
        let shown = match self.scored() {
            true => single_precision(score),
            false => Json::Null,
        };
        hit.insert("_score".into(), shown);
        if !self.source.none {
            let kept = self.source.apply(&source);
            hit.insert(
                "_source".into(),
                match self.scope {
                    0 => kept,
                    scope => source::below(kept, &index.nested[scope - 1].path),
                },
            );
        }
        let fields = self.shown_fields(index, &source, score)?;
        if !fields.is_empty() {
            hit.insert("fields".into(), Json::Object(fields));
        }
        if let Some(highlight) = &self.highlight {
            let marked = highlight.apply(&index.fields, &source);
            if !marked.is_empty() {
                hit.insert("highlight".into(), Json::Object(marked));
            }
        }
        if self.sorted {
            let keys = keys.items()?;
            let pairs = self.sort.iter().zip(keys.iter());
            let values = pairs.map(|(sort, key)| sort.shown(index, key, score));
            hit.insert("sort".into(), json!(values.collect::<Result<Vec<_>>>()?));
        }
        Ok(Hit {
            order,
            json: Json::Object(hit),
            score,
            id: id.to_string(),
            doc,
            cursor: format!("({}, {doc})", crate::search::spelled(keys)),
        })
    }

    fn shown_fields(&self, index: &Index, source: &Json, score: f64) -> Result<Map<String, Json>> {
        let mut out = Map::new();
        for name in &self.stored {
            for field in &index.fields {
                if named(name, &field.name) && index.stores(&field.name) {
                    out.extend(source::fields(index, source, &field.name, None));
                }
            }
        }
        for (pattern, format) in &self.doc_values {
            for field in index.fields.iter().filter(|field| !field.hidden) {
                if !named(pattern, &field.name) {
                    continue;
                }
                if !field.has_doc_values() {
                    if *pattern == field.name {
                        return Err(Error::illegal(format!(
                            "the field [{pattern}] of type [{}] has no doc values",
                            field.type_name()
                        )));
                    }
                    continue;
                }
                let values = functions::doc_values(field, source).into_iter();
                let values = values.map(|value| match (value, format) {
                    (Val::Date(x), Some(format)) => Ok(json!(format.show(x, Zone::default()))),
                    (value, _) => functions::shown(value),
                });
                let values = values.collect::<Result<Vec<_>>>()?;
                if !values.is_empty() {
                    out.insert(field.name.clone(), json!(values));
                }
            }
        }
        for (pattern, format) in &self.fields {
            out.extend(source::fields(index, source, pattern, format.as_ref()));
        }
        for scripted in &self.scripts {
            let names = scripted.script.fields();
            let mut values = vec![];
            for name in &names {
                let found = index.field(name);
                let (_, field) = found.ok_or_else(|| {
                    functions::failed(&format!("No field found for [{name}] in mapping"))
                })?;
                values.push((name.as_str(), functions::doc_values(field, source)));
            }
            let env = Env {
                score,
                fields: values
                    .iter()
                    .map(|(name, values)| (*name, &values[..]))
                    .collect(),
                params: BTreeMap::from([("_source", functions::seen_as(source))]),
                ..Env::default()
            };
            let result = match scripted.script.run(&env) {
                Ok(result) => functions::shown(result)?,
                Err(_) if scripted.ignore_failure => continue,
                Err(e) => return Err(functions::failed(&e)),
            };
            let result = match result {
                Json::Array(items) => Json::Array(items),
                one => json!([one]),
            };
            out.insert(scripted.name.clone(), result);
        }
        Ok(out)
    }
}

/// The `hits` for each group from several indexes, each with a page and its name. The pages are
/// from the same request.
pub fn read(parts: &[(&Page, &Context, String)], answer: &Answer) -> Result<BTreeMap<Value, Json>> {
    #[derive(Default)]
    struct Group {
        total: i64,
        best: Option<f64>,
        hits: Vec<Hit>,
    }
    let mut groups = BTreeMap::<Value, Group>::new();
    for (page, context, name) in parts {
        for (group, hits) in page.hits(context, answer, name)? {
            groups.entry(group).or_default().hits.extend(hits);
        }
        for (group, score, _) in rows(answer, &format!("{name}_best")) {
            let score = -score.float()?;
            let best = &mut groups.entry(group.clone()).or_default().best;
            *best = Some(best.map_or(score, |best| best.max(score)));
        }
        for (group, total, _) in rows(answer, &format!("{name}_total")) {
            groups.entry(group.clone()).or_default().total += total.int()?;
        }
    }
    let Some((page, _, _)) = parts.first() else {
        return Ok(BTreeMap::new());
    };
    let found = groups.into_iter().map(|(name, mut group)| {
        group.hits.sort_by(|a, b| Rank::compare(&a.order, &b.order));
        let hits = group.hits.into_iter().skip(page.from).take(page.size);
        let hits: Vec<_> = hits.map(|hit| hit.json).collect();
        let best = group.best.filter(|_| page.scored() && !hits.is_empty());
        (name, listed(group.total, best.as_ref(), hits))
    });
    Ok(found.collect())
}

/// A list of hits as a response has it.
pub fn listed(total: i64, best: Option<&f64>, hits: Vec<Json>) -> Json {
    json!({"hits": {
        "total": {"value": total, "relation": "eq"},
        "max_score": best.map(|best| single_precision(*best)),
        "hits": hits,
    }})
}

/// Reads patterns for the names of fields, and how to show dates.
fn formatted(options: &Object, key: &str) -> Result<Vec<(String, Option<Format>)>> {
    let mut found = vec![];
    for item in options.get(key).map_or(&[][..], many) {
        let (name, format) = match item {
            Json::Object(options) => {
                known(options, key, &["field", "format"])?;
                let format = options.get("format").map(|format| text(format, "format"));
                (options.get("field").unwrap_or(&Json::Null), format)
            }
            item => (item, None),
        };
        let format = format.transpose()?;
        let format = format.filter(|format| format != "use_field_mapping");
        let format = format.map(|format| Format::parse(&format)).transpose()?;
        found.push((text(name, key)?, format));
    }
    Ok(found)
}
