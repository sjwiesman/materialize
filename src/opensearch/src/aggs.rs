// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Aggregations.
//!
//! [`Tree::parse`] reads them, [`compile`] adds them to a program and [`Tree::assemble`] makes the
//! response from its outputs. A search of several indexes parses the request for each, compiles all
//! trees together and assembles what [`Tree::merged`] makes of them.

mod assemble;
mod compile;
mod parse;
pub mod rounding;
pub mod values;

use std::sync::Arc;

use mz_ddir_client::Bounds as Element;
use mz_search_functions::compute::Compute;
use serde_json::Value as Json;

use crate::compile::Builder;
use crate::date_format::{Format, Zone};
use crate::error::{Error, Result};
use crate::mapping::{Field, FieldType, Index};
use crate::metrics::Statistic;
use crate::page::Page;
use crate::pipeline::{self, Parent, Pipeline, Significance};
use crate::query::{Object, Query};
use crate::value::{self, Value};

pub use compile::compile;
use rounding::Rounding;
pub use rounding::integer;
use values::{Keep, Show, Values};

/// The most buckets of a response, as in OpenSearch.
const MAX_BUCKETS: usize = 65_535;

/// The aggregations of a request, as one index sees them.
#[derive(Clone, Debug, Default)]
pub struct Tree {
    nodes: Vec<Node>,
    /// The queries that nodes refer to by number.
    pub filters: Vec<Query>,
    /// Whether names in the response say what they are for.
    typed_keys: bool,
    /// What the search looks for, which hits can highlight.
    searched: Option<Query>,
}

/// What [`compile`] needs to know about an index.
#[derive(Debug)]
pub struct Part<'a> {
    pub tree: &'a Tree,
    /// The number and the index that a [`Builder`] reads.
    pub number: usize,
    pub index: &'a Index,
    /// What [`Builder::evaluate`] made of the query with the filters of the tree. Bit `i` of the
    /// flags must be for filter `i`.
    pub evaluated: String,
}

#[derive(Clone, Debug)]
struct Node {
    name: String,
    /// Names the outputs of the node.
    id: usize,
    kind: Kind,
    children: Vec<Node>,
    meta: Option<Json>,
}

#[derive(Clone, Debug)]
enum Kind {
    /// The best hits, with one page for each index.
    Hits(Vec<Arc<Page>>),
    Terms {
        values: Values,
        show: Show,
        keep: Keep,
        cut: Cut,
        /// Whether buckets say how wrong their count can be.
        errors: bool,
    },
    /// One bucket for each combination of the values of several fields.
    MultiTerms {
        terms: Vec<(Values, Show)>,
        cut: Cut,
        errors: bool,
    },
    /// The terms that at most this many documents have.
    Rare {
        values: Values,
        show: Show,
        keep: Keep,
        most: i64,
    },
    /// The terms that are more frequent than elsewhere.
    Significant {
        values: Values,
        show: Show,
        keep: Keep,
        size: usize,
        minimum: i64,
        heuristic: Significance,
        /// What to compare with, and the scope of those documents.
        background: Option<(Box<Query>, usize)>,
        /// Whether these are the words of a text.
        text: bool,
    },
    Range {
        values: Option<Values>,
        /// The distance from a point, and the unit in meters, instead of the values.
        by: Option<(Compute, f64)>,
        ranges: Vec<Range>,
        keyed: bool,
        show: Show,
    },
    Addresses {
        values: Option<Values>,
        ranges: Vec<Addresses>,
        keyed: bool,
    },
    Histogram {
        name: &'static str,
        values: Values,
        rounding: Rounding,
        minimum: i64,
        /// Buckets that exist even when they are empty.
        extended: (Option<f64>, Option<f64>),
        /// The first key that can be there, and the first after those.
        hard: (Option<i64>, Option<i64>),
        order: Vec<(Order, bool)>,
        keyed: bool,
        show: Show,
    },
    /// A histogram whose interval depends on the values.
    Auto {
        values: Option<Values>,
        buckets: i64,
        zone: Zone,
        /// The first of the [`rounding::LEVELS`] to consider.
        least: usize,
        show: Show,
    },
    /// The buckets of a `variable_width_histogram`.
    Clusters {
        values: Values,
        buckets: usize,
        show: Show,
    },
    Missing(Option<Values>),
    Filter(usize),
    Filters {
        first: usize,
        /// Without names the response has a list.
        names: Option<Vec<String>>,
        count: usize,
        /// The name of the bucket for all other documents.
        other: Option<String>,
    },
    Global,
    /// One bucket for each combination of values, in pages.
    Composite {
        sources: Vec<Source>,
        size: usize,
        /// The key of the last bucket of the page before.
        after: Option<String>,
    },
    /// Cells of a grid.
    Grid {
        values: Values,
        compute: Compute,
        size: usize,
        bounds: Option<Bounds>,
    },
    /// The members with the best scores.
    Sampler {
        size: usize,
        /// Of how many documents with the same value to take the best.
        diverse: Option<(Values, usize)>,
        scope: usize,
    },
    /// The nested documents of a scope, inside of those of another.
    Nested {
        from: usize,
        to: usize,
    },
    /// The documents of a scope around those of another.
    Around {
        from: usize,
        to: usize,
    },
    /// The children of one kind.
    Children(String),
    /// The parents.
    Parents,
    /// The members that match a query about nested documents.
    Within {
        query: Box<Query>,
        scope: usize,
    },
    /// Each filter and each pair of them.
    Adjacency {
        first: usize,
        names: Vec<String>,
        separator: String,
    },
    /// One bucket that has nothing, of the type with this name.
    Empty(&'static str),
    /// An aggregation of values that no document has.
    Unmapped {
        name: &'static str,
        result: Json,
    },
    Statistic(Statistic),
    /// This reads the results of others.
    Pipeline(Pipeline),
    Metric {
        metric: Metric,
        values: Option<Values>,
        show: Show,
        /// How many standard deviations the bounds are from the mean.
        sigma: f64,
    },
}

/// Which buckets a response has.
#[derive(Clone, Debug)]
struct Cut {
    size: usize,
    /// The count that a bucket needs. With zero there is one for each value of any document.
    minimum: i64,
    order: Vec<(Order, bool)>,
}

/// A part of the key of a composite aggregation.
#[derive(Clone, Debug)]
struct Source {
    name: String,
    values: Option<Values>,
    typ: FieldType,
    by: By,
    show: Show,
    /// How to show dates, which are numbers otherwise.
    format: Option<Format>,
    zone: Zone,
    ascending: bool,
    /// Whether there are buckets for documents without a value, and if those come first.
    missing: Option<bool>,
}

#[derive(Clone, Debug)]
enum By {
    Value,
    Interval(Rounding),
    /// Map tiles of this zoom.
    Tile(u32, Option<Bounds>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Bounds {
    top: f64,
    left: f64,
    bottom: f64,
    right: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Metric {
    Min,
    Max,
    Avg,
    Sum,
    Stats,
    ExtendedStats,
    ValueCount,
    Cardinality,
}

#[derive(Clone, Debug, PartialEq)]
enum Order {
    Count,
    Key,
    /// The number that a path such as `a>b.c` leads to from a bucket.
    Metric(String),
}

#[derive(Clone, Debug)]
struct Range {
    key: Option<String>,
    from: Option<f64>,
    to: Option<f64>,
}

/// A range of IP addresses, as terms.
#[derive(Clone, Debug)]
struct Addresses {
    key: String,
    from: Option<String>,
    to: Option<String>,
}

/// A search of one of several indexes.
#[derive(Debug)]
pub struct Target<'a> {
    pub number: usize,
    pub index: &'a Index,
    pub query: &'a Query,
    pub min_score: Option<f64>,
    pub tree: &'a Tree,
}

/// The program for the aggregations over all documents that searches of several indexes find.
/// [`Tree::merged`] assembles the answer.
pub fn query(targets: &[Target], at: Option<u64>) -> Result<value::Query> {
    let first = targets.first();
    let first = first.ok_or_else(|| Error::illegal("no index to aggregate"))?;
    let mut builder = Builder::new(first.number, first.index);
    let mut parts = vec![];
    for target in targets {
        builder.switch(target.number, target.index);
        let filters: Vec<_> = target.tree.filters.iter().collect();
        parts.push(Part {
            tree: target.tree,
            number: target.number,
            index: target.index,
            evaluated: builder.evaluate(target.query, &filters, target.min_score)?,
        });
    }
    compile(&mut builder, &parts)?;
    Ok(builder.finish(at))
}

impl Tree {
    /// Adds the outputs of all aggregations of a single index to a program that reads it. What
    /// `evaluated` must be is in [`Part`].
    pub fn compile<'a>(&'a self, builder: &mut Builder<'a>, evaluated: &str) -> Result<()> {
        let part = Part {
            tree: self,
            number: builder.number,
            index: builder.index,
            evaluated: evaluated.into(),
        };
        compile(builder, &[part])
    }

    /// The tree that assembles the response, from those of the same request for each index. Each of
    /// its aggregations is that of the first index that has the field.
    pub fn merged(trees: &[&Tree]) -> Tree {
        fn merge(levels: &[&[Node]]) -> Vec<Node> {
            let Some(first) = levels.first() else {
                return vec![];
            };
            let nodes = (0..first.len()).map(|i| {
                let mut nodes = levels.iter().map(|level| &level[i]);
                let lead = nodes.find(|node| node.kind.has_values());
                let pages = levels.iter().map(|level| match &level[i].kind {
                    Kind::Hits(pages) => &pages[..],
                    _ => &[],
                });
                let pages = pages.collect::<Vec<_>>().concat();
                let children: Vec<_> = levels.iter().map(|level| &level[i].children[..]).collect();
                let mut node = Node {
                    children: merge(&children),
                    ..lead.unwrap_or(&first[i]).clone()
                };
                if let Kind::Hits(own) = &mut node.kind {
                    *own = pages;
                }
                node
            });
            nodes.collect()
        }
        let levels: Vec<_> = trees.iter().map(|tree| &tree.nodes[..]).collect();
        Tree {
            nodes: merge(&levels),
            filters: vec![],
            typed_keys: trees.first().is_some_and(|tree| tree.typed_keys),
            searched: None,
        }
    }
}

impl Kind {
    /// Whether this cannot have others in it.
    fn is_leaf(&self) -> bool {
        matches!(
            self,
            Kind::Metric { .. }
                | Kind::Hits(_)
                | Kind::Statistic(_)
                | Kind::Pipeline(_)
                | Kind::Significant { text: true, .. }
        )
    }

    fn has_many_buckets(&self) -> bool {
        match self {
            Kind::Missing(_)
            | Kind::Filter(_)
            | Kind::Global
            | Kind::Sampler { .. }
            | Kind::Nested { .. }
            | Kind::Around { .. }
            | Kind::Children(_)
            | Kind::Parents
            | Kind::Within { .. }
            | Kind::Empty(_) => false,
            Kind::Unmapped { result, .. } => result.get("buckets").is_some(),
            kind => !kind.is_leaf() || matches!(kind, Kind::Significant { .. }),
        }
    }

    /// The order of the buckets, if the request can choose it.
    fn order(&self) -> &[(Order, bool)] {
        match self {
            Kind::Terms { cut, .. } | Kind::MultiTerms { cut, .. } => &cut.order,
            Kind::Histogram { order, .. } => order,
            _ => &[],
        }
    }
}

fn is_range(typ: &FieldType) -> bool {
    matches!(typ, FieldType::Range(..))
}

/// The type of the ends of a range, or of a value of any other type.
fn element(typ: &FieldType) -> FieldType {
    match typ {
        FieldType::Range(Element::Dates, _) => FieldType::Date,
        FieldType::Range(Element::Doubles, _) => values::double(),
        FieldType::Range(..) => FieldType::Long("long"),
        typ => typ.clone(),
    }
}

/// A value of a field as a response has it, also as text if that differs.
pub fn shown(field: &Field, value: &Value) -> Result<(Json, Option<Json>)> {
    let show = Show::parse(&Object::new(), &field.typ, Zone::default())?;
    let (key, text) = show.key(value)?;
    Ok((key, text.map(Json::String)))
}

/// A value of a field as a literal of a program.
pub fn literal(field: &Field, json: &Json) -> Result<String> {
    values::constant(&field.name, &field.typ, json, 0)
}

fn too_many_buckets() -> Error {
    Error::new(
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "too_many_buckets_exception",
        format!(
            "Trying to create too many buckets. Must be less than or equal to: [{MAX_BUCKETS}]"
        ),
    )
}

/// The pipeline aggregations of a level, in the order to run them.
fn pipelines(nodes: &[Node]) -> Result<Vec<(&String, &Pipeline, Option<&Json>)>> {
    let of = |node: &'_ Node| match &node.kind {
        Kind::Pipeline(pipeline) => Some((node.name.clone(), pipeline.clone())),
        _ => None,
    };
    let named: Vec<_> = nodes.iter().filter_map(of).collect();
    if named.is_empty() {
        return Ok(vec![]);
    }
    let all: Vec<_> = nodes
        .iter()
        .filter_map(|node| match &node.kind {
            Kind::Pipeline(pipeline) => Some((&node.name, pipeline, node.meta.as_ref())),
            _ => None,
        })
        .collect();
    Ok(pipeline::order(&named)?
        .into_iter()
        .map(|i| all[i])
        .collect())
}

/// Checks the pipeline aggregations of a level.
fn validate(nodes: &[Node], parent: Parent) -> Result<()> {
    let exists = |names: &[String]| {
        let mut level = nodes;
        names.iter().all(|name| {
            let found = level.iter().find(|node| node.name == *name);
            level = found.map_or(&[], |node| &node.children);
            found.is_some()
        })
    };
    for (name, pipeline, _) in pipelines(nodes)? {
        pipeline.validate(name, parent, &exists)?;
    }
    for node in nodes {
        let parent = match node.kind {
            Kind::Histogram { minimum, .. } => Parent::Histogram(minimum),
            Kind::Auto { .. } => Parent::Histogram(0),
            Kind::Unmapped {
                name: "histogram" | "date_histogram",
                ..
            } => Parent::Histogram(0),
            _ => Parent::Other,
        };
        validate(&node.children, parent)?;
    }
    Ok(())
}
