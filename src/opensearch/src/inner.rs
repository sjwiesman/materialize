// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What hits say about the parts of the query that they match: the names of queries, and the nested
//! and related documents that made a hit match.

use serde_json::{Map, Value as Json, json};

use crate::compile::Builder;
use crate::error::{Error, Result};
use crate::page::{self, Hit, Page};
use crate::program::PAIRS;
use crate::query::{Context, Leaf, Object, Query, flag, known, object, text};
use crate::value::{Answer, Value};

/// The size of these lists when the request does not say, as in OpenSearch.
pub const SIZE: usize = 3;

/// The queries with a `_name`, and the lists of hits that queries ask for.
#[derive(Debug, Default)]
pub struct Extras {
    pub names: Vec<(String, Query)>,
    pub inner: Vec<Inner>,
}

/// A list of hits inside of each hit.
#[derive(Debug)]
pub struct Inner {
    name: String,
    of: Of,
    query: Query,
    page: Page,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Of {
    /// The nested documents of a scope.
    Nested(usize),
    Children,
    Parent,
}

impl Extras {
    /// Finds these in a query.
    pub fn parse(context: &Context, query: &Json) -> Result<Self> {
        let mut extras = Extras::default();
        extras.collect(context, query, 0, false)?;
        Ok(extras)
    }

    fn collect(&mut self, context: &Context, json: &Json, depth: usize, deep: bool) -> Result<()> {
        // The query itself is parsed too, and then fails for this reason.
        if depth > 64 {
            return Ok(());
        }
        match json {
            Json::Array(items) => {
                for item in items {
                    self.collect(context, item, depth + 1, deep)?;
                }
            }
            Json::Object(entries) => {
                for (kind, body) in entries {
                    let Some(options) = body.as_object() else {
                        self.collect(context, body, depth + 1, deep)?;
                        continue;
                    };
                    let only = options.values().next().filter(|_| options.len() == 1);
                    let named = options.get("_name").or_else(|| only?.get("_name"));
                    // Nested documents match on their own, so hits do not name their queries.
                    if let Some(name) = named.filter(|_| !deep) {
                        let query = context.query(&json!({ kind: body }))?;
                        self.names.push((text(name, "_name")?, query));
                    }
                    let inside = matches!(kind.as_str(), "nested" | "has_child" | "has_parent");
                    if let Some(inner) = options.get("inner_hits").filter(|_| inside) {
                        if deep && kind != "nested" {
                            return Err(Error::unsupported("[inner_hits] inside of others"));
                        }
                        let inner = Inner::parse(context, kind, options, inner)?;
                        self.inner.extend(inner);
                    }
                    let related = matches!(kind.as_str(), "has_child" | "has_parent");
                    let others = options.iter().filter(|(key, _)| *key != "inner_hits");
                    for (_, value) in others {
                        if related && has_inner(value) {
                            return Err(Error::unsupported(format!(
                                "[inner_hits] inside of [{kind}]"
                            )));
                        }
                        self.collect(context, value, depth + 1, deep || inside)?;
                    }
                }
            }
            _ => (),
        }
        Ok(())
    }
}

fn has_inner(json: &Json) -> bool {
    match json {
        Json::Array(items) => items.iter().any(has_inner),
        Json::Object(entries) => {
            entries.contains_key("inner_hits") || entries.values().any(has_inner)
        }
        _ => false,
    }
}

impl Inner {
    fn parse(context: &Context, kind: &str, body: &Object, options: &Json) -> Result<Option<Self>> {
        let options = object(options, "inner_hits")?;
        known(
            options,
            "inner_hits",
            &[&page::KEYS[..], &["name"]].concat(),
        )?;
        let key = match kind {
            "nested" => "path",
            "has_child" => "type",
            _ => "parent_type",
        };
        let of = text(body.get(key).unwrap_or(&Json::Null), key)?;
        let name = options.get("name").map(|name| text(name, "name"));
        let name = name.transpose()?.unwrap_or_else(|| of.clone());
        let ignore = body
            .get("ignore_unmapped")
            .or(options.get("ignore_unmapped"));
        let ignore = ignore.map_or(Ok(false), |x| flag(x, "ignore_unmapped"))?;
        let asked = body.get("query").unwrap_or(&Json::Null);
        let (of, scope, query) = if kind == "nested" {
            let Some(scope) = context.index.scope(&of) else {
                // Without this the query itself fails.
                return Ok(None);
            };
            let within = Context { scope, ..*context };
            (Of::Nested(scope), scope, within.query(asked)?)
        } else {
            let mut body = body.clone();
            body.remove("inner_hits");
            let whole = context.query(&json!({ kind: body }))?;
            let Some(query) = related(whole) else {
                return if ignore {
                    Ok(None)
                } else {
                    Err(Error::illegal(format!("[{of}] is no relation")))
                };
            };
            let of = match kind {
                "has_child" => Of::Children,
                _ => Of::Parent,
            };
            (of, 0, query)
        };
        let within = Context { scope, ..*context };
        Ok(Some(Inner {
            name,
            of,
            page: Page::parse(&within, options, &query, SIZE)?,
            query,
        }))
    }

    /// Adds the outputs for the hits in the rows `(document, ())` of `hits`.
    pub fn compile(&self, builder: &mut Builder, name: &str, hits: &str) -> Result<()> {
        let scope = match self.of {
            Of::Nested(scope) => scope,
            _ => 0,
        };
        let found = builder.found(&self.query, scope)?;
        let members = match self.of {
            Of::Nested(scope) => {
                let nested = builder.nested(scope);
                format!(
                    "{found} | join({nested}, (n, (s, (root, _, _))) -> (root, (n, s))) \
                     | join({hits}, (g, ((n, s), _)) -> (n, (s, g)))"
                )
            }
            Of::Children => {
                let parents = builder.parents();
                format!(
                    "{found} | join({parents}, (d, (s, vs)) -> ((d, s), vs)) \
                     | flatmap((x, vs) -> (x, vs) cap_list map ((x, v) -> (v hash, x))) \
                     | join({hits}, (g, ((d, s), _)) -> (d, (s, g)))"
                )
            }
            Of::Parent => {
                let children = builder.read("children", PAIRS);
                format!(
                    "{found} | join({children}, (d, (s, c)) -> (c, (d, s))) \
                     | join({hits}, (g, ((d, s), _)) -> (d, (s, g)))"
                )
            }
        };
        let members = builder.define(members);
        self.page.compile(builder, name, "int", &members)
    }

    /// Adds the lists to the hits.
    pub fn fill(
        &self,
        context: &Context,
        answer: &Answer,
        name: &str,
        hits: &mut [Hit],
    ) -> Result<()> {
        let mut found = self.page.read(context, answer, name)?;
        for hit in hits {
            let list = found.remove(&Value::Int(hit.doc));
            let list = list.unwrap_or_else(|| page::listed(0, None, vec![]));
            let hit = hit.json.as_object_mut().expect("hits are objects");
            let inner = hit.entry("inner_hits").or_insert_with(|| json!({}));
            inner[&self.name] = list;
        }
        Ok(())
    }
}

/// What a `has_child` or `has_parent` looks for in the other documents.
fn related(query: Query) -> Option<Query> {
    match query {
        Query::Leaf(Leaf::Parents { query, .. } | Leaf::Children { query, .. }) => Some(*query),
        Query::Bool { must, filter, .. } => must.into_iter().chain(filter).find_map(related),
        _ => None,
    }
}

/// The groups of a `collapse`, which keeps the best hit of each value of a field.
#[derive(Debug)]
pub struct Collapse {
    pub field: usize,
    inner: Vec<(String, Page)>,
}

impl Collapse {
    pub fn parse(context: &Context, json: &Json, query: &Query) -> Result<Self> {
        let options = object(json, "collapse")?;
        // Groups are read in one go, whatever the last one says.
        let keys = ["field", "inner_hits", "max_concurrent_group_searches"];
        known(options, "collapse", &keys)?;
        let name = options.get("field").map(|name| text(name, "field"));
        let name = name.unwrap_or_else(|| Err(Error::illegal("[collapse] needs a [field]")))?;
        let found = context.index.field(&name).filter(|(_, f)| f.scope == 0);
        let (field, typed) = found.ok_or_else(|| {
            Error::illegal(format!(
                "no mapping found for `{name}` in order to collapse on"
            ))
        })?;
        let usable = matches!(
            typed.type_name(),
            "keyword"
                | "long"
                | "integer"
                | "short"
                | "byte"
                | "double"
                | "float"
                | "half_float"
                | "scaled_float"
                | "unsigned_long"
                | "date"
                | "boolean"
        );
        if !usable || !typed.has_doc_values() {
            return Err(Error::illegal(format!(
                "collapse is not supported for the field [{name}] of the type [{}]",
                typed.type_name()
            )));
        }
        let mut inner = vec![];
        let lists = options
            .get("inner_hits")
            .map_or(&[][..], crate::query::many);
        for json in lists {
            let options = object(json, "inner_hits")?;
            known(
                options,
                "inner_hits",
                &[&page::KEYS[..], &["name"]].concat(),
            )?;
            let name = options.get("name").map(|name| text(name, "name"));
            let name = name.unwrap_or_else(|| {
                Err(Error::illegal(
                    "inner_hits must have a [name] for the collapse",
                ))
            })?;
            inner.push((name, Page::parse(context, options, query, SIZE)?));
        }
        Ok(Collapse { field, inner })
    }

    /// Adds the outputs for the hits. `matched` has `(document, (score, _))`.
    pub fn compile(&self, builder: &mut Builder, matched: &str, hits: &str) -> Result<()> {
        let column = builder.column(self.field);
        let shape = builder.index.fields[self.field].shape();
        builder.output(
            "collapsed",
            &format!("(int, {shape})"),
            format!("{hits} | join({column}, (d, (_, vs)) -> (d, vs))"),
        );
        if self.inner.is_empty() {
            return Ok(());
        }
        // Documents without a value are a group too.
        let members = builder.define(format!(
            "{matched} | join({column}, (d, ((s, _), vs)) -> (vs, (d, s))) \
             | join({hits} | join({column}, (g, (_, vs)) -> (vs, g)), \
             (_, ((d, s), g)) -> (d, (s, g)))"
        ));
        for (i, (_, page)) in self.inner.iter().enumerate() {
            page.compile(builder, &format!("group{i}"), "int", &members)?;
        }
        Ok(())
    }

    /// Adds the value and the lists to the hits.
    pub fn fill(&self, context: &Context, answer: &Answer, hits: &mut [Hit]) -> Result<()> {
        let field = &context.index.fields[self.field];
        let mut values = std::collections::BTreeMap::new();
        for (doc, value, _) in page::rows(answer, "collapsed") {
            if let Some(value) = value.items()?.first() {
                let (shown, text) = crate::aggs::shown(field, value)?;
                values.insert(
                    doc.int()?,
                    text.filter(|_| field.type_name() == "date").unwrap_or(
                        match field.type_name() {
                            "boolean" => json!(shown == json!(1)),
                            _ => shown,
                        },
                    ),
                );
            }
        }
        for hit in hits.iter_mut() {
            let Some(value) = values.get(&hit.doc) else {
                continue;
            };
            let json = hit.json.as_object_mut().expect("hits are objects");
            let fields = json
                .entry("fields")
                .or_insert_with(|| Json::Object(Map::new()));
            fields[&field.name] = json!([value]);
        }
        for (i, (name, page)) in self.inner.iter().enumerate() {
            let mut found = page.read(context, answer, &format!("group{i}"))?;
            for hit in hits.iter_mut() {
                let list = found.remove(&Value::Int(hit.doc));
                let hit = hit.json.as_object_mut().expect("hits are objects");
                let inner = hit.entry("inner_hits").or_insert_with(|| json!({}));
                inner[name] = list.unwrap_or_else(|| page::listed(0, None, vec![]));
            }
        }
        Ok(())
    }
}

/// A second score for the best hits.
#[derive(Debug)]
pub struct Rescore {
    pub window: usize,
    pub query: Query,
    first: f64,
    second: f64,
    mode: String,
}

impl Rescore {
    pub fn parse(context: &Context, json: &Json) -> Result<Self> {
        let options = object(json, "rescore")?;
        known(options, "rescore", &["window_size", "query"])?;
        let window = options.get("window_size");
        let window = window.map_or(Ok(10), |x| crate::query::count(x, "window_size"))?;
        if window > 10_000 {
            return Err(Error::illegal(format!(
                "Rescore window [{window}] is too large. It must be less than [10000]."
            )));
        }
        let query = options.get("query");
        let query = query.ok_or_else(|| Error::parsing("missing rescore type"))?;
        let options = object(query, "query")?;
        let keys = [
            "rescore_query",
            "query_weight",
            "rescore_query_weight",
            "score_mode",
        ];
        known(options, "rescore", &keys)?;
        let query = options.get("rescore_query");
        let query = query.ok_or_else(|| Error::parsing("[rescore] needs a [rescore_query]"))?;
        let weight = |key: &str| {
            let weight = options.get(key);
            weight.map_or(Ok(1.0), |x| crate::query::number(x, key))
        };
        let mode = options
            .get("score_mode")
            .map(|mode| text(mode, "score_mode"));
        let mode = mode
            .transpose()?
            .unwrap_or_else(|| "total".into())
            .to_lowercase();
        if !["total", "multiply", "avg", "max", "min"].contains(&mode.as_str()) {
            return Err(Error::illegal(format!("illegal score_mode [{mode}]")));
        }
        Ok(Rescore {
            window,
            query: context.query(query)?,
            first: weight("query_weight")?,
            second: weight("rescore_query_weight")?,
            mode,
        })
    }

    /// The new score for one in the window, whose second score is there if it matches.
    pub fn combine(&self, score: f64, second: Option<f64>) -> f64 {
        let first = score * self.first;
        let Some(second) = second.map(|second| second * self.second) else {
            return first;
        };
        match self.mode.as_str() {
            "multiply" => first * second,
            "avg" => (first + second) / 2.0,
            "max" => first.max(second),
            "min" => first.min(second),
            _ => first + second,
        }
    }
}
