// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Turns aggregations into programs.
//!
//! The program has a collection of `(document, (flags, path))` for each aggregation with buckets and
//! each index, where a path is `(path of the parent, key)` and `()` at the root. What comes from
//! different indexes is put together before anything is counted or cut off, so that the result is
//! the same as if all documents were in one.

use mz_search_functions::compute::Compute;
use mz_search_functions::digest::Digest;

use crate::aggs::rounding::{Interval, LEVELS, level};
use crate::aggs::values::{Keep, Values, pairs};
use crate::aggs::{Bounds, By, Cut, Kind, MAX_BUCKETS, Metric, Node, Order, Part, Source};
use crate::compile::{Builder, code};
use crate::error::{Error, Result};
use crate::mapping::FieldType;
use crate::program::PAIRS;
use crate::query::Query;
use crate::value::{self, element};

/// Adds the outputs of all aggregations to a program. The trees must come from the same request.
pub fn compile<'a>(builder: &mut Builder<'a>, parts: &[Part<'a>]) -> Result<()> {
    let mut compiler = Compiler {
        builder,
        parts,
        failed: vec![],
    };
    let Some(first) = parts.first() else {
        return Ok(());
    };
    let roots = |compiler: &mut Compiler<'_, 'a>, global: bool| {
        let mut roots = vec![];
        for (i, part) in parts.iter().enumerate() {
            compiler.to(i);
            let evaluated = match global {
                false => part.evaluated.clone(),
                true => {
                    let filters: Vec<_> = part.tree.filters.iter().collect();
                    let builder = &mut compiler.builder;
                    builder.evaluate(&Query::All(1.0), &filters, None)?
                }
            };
            let members = compiler.builder.define(format!(
                "{evaluated} | flatmap((_, ds) -> ds map ((d, _, f) -> (d, (f, ()))))"
            ));
            roots.push((evaluated, members));
        }
        Ok::<_, Error>(roots)
    };
    for global in [false, true] {
        let is_global = |node: &Node| matches!(node.kind, Kind::Global);
        let mut found = None;
        for i in 0..first.tree.nodes.len() {
            if is_global(&first.tree.nodes[i]) != global {
                continue;
            }
            if found.is_none() {
                found = Some(roots(&mut compiler, global)?);
            }
            let own = found.iter().flatten().enumerate();
            let own = own.map(|(part, (evaluated, members))| Own {
                part,
                node: &parts[part].tree.nodes[i],
                members: members.clone(),
                path: "()".into(),
                evaluated: evaluated.clone(),
            });
            compiler.node(own.collect())?;
        }
    }
    if !compiler.failed.is_empty() {
        let failed = compiler.failed.iter().map(|rows| format!("({rows})"));
        let failed = union(&failed.collect::<Vec<_>>());
        compiler
            .builder
            .output(SEVERAL, "((), int)", format!("{failed} | distinct"));
    }
    Ok(())
}

struct Compiler<'b, 'a> {
    builder: &'b mut Builder<'a>,
    parts: &'b [Part<'a>],
    /// Collections with rows if a sampler found documents with several values.
    failed: Vec<String>,
}

/// An aggregation over the members from one index.
#[derive(Clone)]
struct Own<'a> {
    /// The position of the index in the parts.
    part: usize,
    node: &'a Node,
    /// `(document, (flags, path))`
    members: String,
    /// The shape of the paths.
    path: String,
    /// Has the scores of the documents of the root.
    evaluated: String,
}

fn union(rows: &[String]) -> String {
    match rows {
        [only] => only.clone(),
        rows => format!("({})", rows.join(" + ")),
    }
}

/// Puts the lists that expressions make in one.
fn appended(lists: impl Iterator<Item = String>) -> String {
    let mut lists: Vec<_> = lists.collect();
    while lists.len() > 1 {
        let pairs = lists.chunks(2).map(|pair| match pair {
            [a, b] => format!("({a}, {b}) append"),
            rest => rest[0].clone(),
        });
        lists = pairs.collect();
    }
    lists.pop().expect("never empty")
}

/// The output that has a row if a sampler found documents with several values.
pub const SEVERAL: &str = "agg_several";

/// Names the outputs with hits from the index at a position.
pub fn hits_of(node: &Node, part: usize) -> String {
    format!("hits{}_{part}", node.id)
}

/// The number of rows for each path.
const COUNT: &str = "map((_, (_, p)) -> p) | count";

impl<'a> Compiler<'_, 'a> {
    /// Makes the program read another index.
    fn to(&mut self, part: usize) {
        let part = &self.parts[part];
        self.builder.switch(part.number, part.index);
    }

    /// Defines an output of which nobody needs more rows than a response can have buckets. They have
    /// keys and values of these shapes.
    fn output(&mut self, name: &str, node: &Node, (key, val): (&str, &str), rows: &str) {
        let limit = MAX_BUCKETS + 1;
        self.builder.output(
            &format!("agg_{name}{}", node.id),
            &format!("({key}, {val})"),
            format!(
                "({rows}) | map((k, v) -> ((), (k, v))) \
                 | reduce(limit {limit}, (_, vals) -> vals map ((v, _) -> (v, 1))) \
                 | map((_, (k, v)) -> (k, v))"
            ),
        );
    }

    fn node(&mut self, all: Vec<Own<'a>>) -> Result<()> {
        // An index without the field has nothing to add.
        let all: Vec<_> = all
            .into_iter()
            .filter(|own| own.node.kind.has_values())
            .collect();
        let Some(first) = all.first() else {
            return Ok(());
        };
        let node = first.node;
        if all
            .iter()
            .any(|own| own.node.kind.shape() != node.kind.shape())
        {
            return Err(Error::illegal(format!(
                "Failed trying to reduce the aggregation [{}], whose field has different types in \
                 the indexes",
                node.name
            )));
        }
        match &node.kind {
            Kind::Pipeline(_) | Kind::Unmapped { .. } | Kind::Empty(_) => return Ok(()),
            Kind::Metric { metric, .. } => return self.metric(*metric, &all),
            Kind::Hits(_) => {
                for own in &all {
                    self.hits(own)?;
                }
                return Ok(());
            }
            Kind::Statistic(statistic) => {
                let mut rows = vec![];
                for own in &all {
                    self.to(own.part);
                    if let Kind::Statistic(statistic) = &own.node.kind
                        && let Some(found) = statistic.rows(self.builder, &own.members)
                    {
                        rows.push(self.builder.define(found));
                    }
                }
                if !rows.is_empty() {
                    let rows = statistic.reduce(&union(&rows));
                    let result = statistic.result_shape();
                    self.output("metric", node, (&first.path, result), &rows);
                }
                return Ok(());
            }
            _ => (),
        }
        let mut inside = match &node.kind {
            Kind::Auto { .. } => self.auto(&all)?,
            Kind::Clusters { buckets, .. } => self.clusters(&all, *buckets)?,
            _ => {
                let mut inside = vec![];
                for own in &all {
                    self.to(own.part);
                    inside.push(Own {
                        members: self.keys(own, &own.members)?,
                        ..own.clone()
                    });
                }
                inside
            }
        };
        let path = format!("({}, {})", first.path, node.kind.key_shape());
        for own in &mut inside {
            own.path.clone_from(&path);
        }
        let rows: Vec<_> = inside.iter().map(|own| own.members.clone()).collect();
        let rows = union(&rows);
        let counts = self.builder.define(format!("{rows} | {COUNT}"));
        let kept = self.cut(node, &all, counts.clone())?;
        let count = match node.kind {
            Kind::Significant { .. } => "(int, int)",
            _ => "int",
        };
        self.output("buckets", node, (&path, count), &kept);
        if node.children.is_empty() {
            return Ok(());
        }
        if kept != counts {
            for own in &mut inside {
                own.members = self.builder.define(format!(
                    "{} | map((d, (f, p)) -> (p, (d, f))) \
                     | join({kept}, (p, ((d, f), _)) -> (d, (f, p)))",
                    own.members
                ));
            }
        }
        for i in 0..node.children.len() {
            let children = inside.iter().map(|own| Own {
                node: &own.node.children[i],
                ..own.clone()
            });
            self.node(children.collect())?;
        }
        Ok(())
    }

    /// Adds the outputs for the best hits from one index.
    fn hits(&mut self, own: &Own<'a>) -> Result<()> {
        let Kind::Hits(pages) = &own.node.kind else {
            unreachable!("all have the same kind");
        };
        self.to(own.part);
        let page = &pages[0];
        let members = &own.members;
        // Nested documents have the score of the one that they are in.
        let around = match page.scope {
            0 => format!("{members} | map((d, (_, p)) -> (d, (d, p)))"),
            scope => {
                let nested = self.builder.nested(scope);
                format!("{members} | join({nested}, (n, ((_, p), (root, _, _))) -> (root, (n, p)))")
            }
        };
        let around = self.builder.define(around);
        // The search itself does not find all, for example if this is about their children.
        let scored = self.builder.define(format!(
            "({} | flatmap((_, ds) -> ds map ((d, s, _) -> (d, s neg)))) \
             + ({around} | map((d, _) -> (d, 0.0))) | min \
             | join({around}, (_, (s, (d, p))) -> (d, (s neg, p)))",
            own.evaluated
        ));
        let name = hits_of(own.node, own.part);
        page.compile(self.builder, &name, &own.path, &scored)
    }

    /// Defines the buckets that can be in the response, from the `(path, count)` of all.
    fn cut(&mut self, node: &Node, all: &[Own<'a>], counts: String) -> Result<String> {
        let filtered = |compiler: &mut Self, keep: &Keep| match keep.test() {
            None => counts.clone(),
            Some(test) => {
                let test = format!("{counts} | filter(((_, k), _) -> {test})");
                compiler.builder.define(test)
            }
        };
        let kept = match &node.kind {
            Kind::Terms {
                keep, cut, values, ..
            } => {
                let counts = filtered(self, keep);
                return self.terms(node, all, cut, counts, values.is_text(), keep);
            }
            Kind::MultiTerms { cut, .. } => {
                return self.terms(node, all, cut, counts, false, &Keep::All);
            }
            Kind::Rare { keep, most, .. } => {
                let counts = filtered(self, keep);
                format!("{counts} | filter((_, n) -> (n, {most}) le)")
            }
            Kind::Composite { size, .. } => format!(
                "{counts} | map(((p, k), n) -> (p, (k, n))) \
                 | reduce(limit {size}, (_, vals) -> vals map ((v, _) -> (v, 1))) \
                 | map((p, (k, n)) -> ((p, k), n))"
            ),
            // Cells with the same count are in the opposite order.
            Kind::Grid { size, .. } => format!(
                "{counts} | map(((p, k), n) -> \
                 (p, (n neg, (k map (c -> (255, c) sub), [256]) append, k))) \
                 | reduce(limit {size}, (_, vals) -> vals map ((v, _) -> (v, 1))) \
                 | map((p, (n, _, k)) -> ((p, k), n neg))"
            ),
            Kind::Significant { keep, minimum, .. } => {
                let counts = filtered(self, keep);
                let counts = self
                    .builder
                    .define(format!("{counts} | filter((_, n) -> (n, {minimum}) ge)"));
                return self.significant(node, all, &counts);
            }
            _ => return Ok(counts),
        };
        Ok(self.builder.define(kept))
    }

    fn terms(
        &mut self,
        node: &Node,
        all: &[Own<'a>],
        cut: &Cut,
        counts: String,
        is_text: bool,
        keep: &Keep,
    ) -> Result<String> {
        let sums = format!("{counts} | map(((p, _), n) -> (p, n)) | scale | count");
        self.output("total", node, (&all[0].path, "int"), &sums);
        if cut.minimum == 0 {
            // All keys that any document has.
            let mut keys = vec![];
            for own in all {
                self.to(own.part);
                let scope = own.node.kind.scope();
                let outer = std::mem::replace(&mut self.builder.scope, scope);
                let documents = self.builder.all();
                self.builder.scope = outer;
                let documents = format!("{documents} | map((d, _) -> (d, (0, ())))");
                let documents = self.builder.define(documents);
                let found = self.keys(own, &documents)?;
                keys.push(format!("({found} | map((_, (_, (_, k))) -> (k, ())))"));
            }
            let test = keep.test().unwrap_or_else(|| "1".into());
            let keys = format!("{} | distinct | filter((k, _) -> {test})", union(&keys));
            let keys = format!("({keys}) | map((k, _) -> ((), k))");
            self.output("keys", node, ("()", &node.kind.key_shape()), &keys);
            return Ok(counts);
        }
        let counts = match cut.minimum {
            1 => counts,
            minimum => {
                let counts = format!("{counts} | filter((_, n) -> (n, {minimum}) ge)");
                self.builder.define(counts)
            }
        };
        let sorts = cut
            .order
            .iter()
            .map(|(by, ascending)| match (by, ascending) {
                (Order::Count, true) => Some("n"),
                (Order::Count, false) => Some("n neg"),
                (Order::Key, true) => Some("k"),
                (Order::Key, false) if matches!(node.kind, Kind::MultiTerms { .. }) => None,
                (Order::Key, false) if is_text => Some("(k map (c -> (255, c) sub), [256]) append"),
                (Order::Key, false) => Some("k neg"),
                (Order::Metric(_), _) => None,
            });
        // Otherwise the response takes the first ones, once it has the metrics.
        let sorts: Option<Vec<_>> = sorts.collect();
        let Some(sorts) = sorts else {
            return Ok(counts);
        };
        Ok(self.builder.define(format!(
            "{counts} | map(((p, k), n) -> (p, (({}), k, n))) \
             | reduce(limit {}, (_, vals) -> vals map ((v, _) -> (v, 1))) \
             | map((p, (_, k, n)) -> ((p, k), n))",
            sorts.join(", "),
            cut.size
        )))
    }

    /// Defines `(path, (count, count in the background))`.
    fn significant(&mut self, node: &Node, all: &[Own<'a>], counts: &str) -> Result<String> {
        let subset: Vec<_> = all
            .iter()
            .map(|own| format!("({} | map((_, (_, p)) -> p))", own.members))
            .collect();
        let totals = format!("{} | count", union(&subset));
        self.output("total", node, (&all[0].path, "int"), &totals);
        let keys = self
            .builder
            .define(format!("{counts} | map(((_, k), _) -> (k, ())) | distinct"));
        let mut sizes = vec![];
        let mut found = vec![];
        for own in all {
            self.to(own.part);
            let Kind::Significant {
                values, background, ..
            } = &own.node.kind
            else {
                unreachable!("all have the same kind");
            };
            let source = values.source();
            let source = source.filter(|i| self.builder.index.fields[*i].has_postings());
            if let (None, Some(i)) = (background, source)
                && values.is_text()
            {
                let frequency = self.builder.read("frequency", crate::program::FREQUENCY);
                found.push(self.builder.define(format!(
                    "{keys} | map((k, _) -> (({i}, k), ())) \
                     | join({frequency}, ((_, k), (_, n)) -> (k, n))"
                )));
            } else {
                let documents = match background {
                    Some((query, scope)) => self.builder.found(query, *scope)?,
                    None => {
                        let scope = own.node.kind.scope();
                        let outer = std::mem::replace(&mut self.builder.scope, scope);
                        let documents = self.builder.all();
                        self.builder.scope = outer;
                        documents
                    }
                };
                let documents = format!("{documents} | map((d, _) -> (d, (0, ())))");
                let documents = self.builder.define(documents);
                if background.is_some() {
                    sizes.push(format!("({documents} | map(_ -> ()))"));
                }
                let rows = self.keys(own, &documents)?;
                found.push(self.builder.define(format!(
                    "{rows} | map((_, (_, (_, k))) -> (k, ())) | join({keys}, (k, _) -> k) | count"
                )));
            }
            if background.is_none() {
                // Nested documents are documents of the index as well.
                let documents = self.builder.docs();
                sizes.push(format!("({documents} | map(_ -> ()))"));
                for scope in 1..=self.builder.index.nested.len() {
                    let documents = self.builder.nested(scope);
                    sizes.push(format!("({documents} | map(_ -> ()))"));
                }
            }
        }
        let sizes = format!("{} | count", union(&sizes));
        self.output("background", node, ("()", "int"), &sizes);
        let found = self
            .builder
            .define(format!("{} | scale | count", union(&found)));
        Ok(self.builder.define(format!(
            "{counts} | map(((p, k), n) -> (k, (p, n))) \
             | join({found}, (k, ((p, n), all)) -> ((p, k), (n, all)))"
        )))
    }

    /// Adds `keys`, an expression for a list of them from the values `vs`, to paths.
    fn keyed(&mut self, members: &str, values: &Values, keys: &str) -> String {
        let column = values.collection(self.builder, members);
        self.builder.define(format!(
            "{members} | join({column}, (d, ((f, p), vs)) -> (d, (f, p, {keys}))) \
             | flatmap((d, (f, p, ks)) -> ((d, f, p), ks) cap_list \
             map (((d, f, p), k) -> (d, (f, (p, k)))))"
        ))
    }

    /// Adds one key of several parts to paths.
    fn combined<'v>(
        &mut self,
        members: &str,
        parts: impl Iterator<Item = (Option<&'v Values>, String)>,
        after: Option<&str>,
    ) -> String {
        let mut rows = format!("{members} | map((d, (f, p)) -> (d, (f, p, ())))");
        for (values, keys) in parts {
            rows = match values {
                Some(values) => {
                    let column = values.collection(self.builder, members);
                    format!(
                        "{rows} | join({column}, (d, ((f, p, ks), vs)) -> (d, (f, p, ks, {keys}))) \
                         | flatmap((d, (f, p, ks, new)) -> ((d, f, p, ks), new) cap_list \
                         map (((d, f, p, ks), k) -> (d, (f, p, (ks, k)))))"
                    )
                }
                None => format!("{rows} | map((d, (f, p, ks)) -> (d, (f, p, (ks, {keys}))))"),
            };
        }
        if let Some(after) = after {
            rows = format!("{rows} | filter((_, (_, _, ks)) -> (ks, {after}) gt)");
        }
        self.builder.define(format!(
            "{rows} | map((d, (f, p, ks)) -> (d, (f, (p, ks))))"
        ))
    }

    /// Defines the members of all buckets, before any are cut off.
    fn keys(&mut self, own: &Own<'a>, members: &str) -> Result<String> {
        let list = |values: &Values| format!("{} dedup", values.list());
        // Aggregations with one bucket.
        let one = "map((d, (f, p)) -> (d, (f, (p, 0))))";
        Ok(match &own.node.kind {
            Kind::Terms { values, .. }
            | Kind::Rare { values, .. }
            | Kind::Significant { values, .. } => self.keyed(members, values, &list(values)),
            Kind::MultiTerms { terms, .. } => {
                let parts = terms.iter();
                let parts = parts.map(|(values, _)| (Some(values), list(values)));
                self.combined(members, parts, None)
            }
            Kind::Composite { sources, after, .. } => {
                let parts = sources.iter().map(|source| match &source.values {
                    Some(values) => (Some(values), source.keys(values)),
                    None => (None, source.absent(source.missing.unwrap_or(true))),
                });
                self.combined(members, parts, after.as_deref())
            }
            Kind::Grid {
                values,
                compute,
                bounds,
                ..
            } => {
                let cells = cells(values, compute, bounds.as_ref());
                self.keyed(members, values, &cells)
            }
            Kind::Range { values: None, .. } | Kind::Addresses { values: None, .. } => {
                unreachable!("these have no values")
            }
            Kind::Range {
                values: Some(values),
                by,
                ranges,
                ..
            } => {
                let xs = match by {
                    None => values.floats(),
                    Some((compute, unit)) => format!(
                        "{} map ((lat, lon) -> (({}, 0.0, [] : List(List(int)), \
                         (lat enlist, lon enlist) append enlist, [] : List(List(List(int)))) \
                         call search_number, {}) div)",
                        values.items(),
                        code(compute),
                        value::float(*unit)
                    ),
                };
                let tests = ranges.iter().enumerate().map(|(i, range)| {
                    let from = range.from.map(|from| (from, "fge"));
                    let to = range.to.map(|to| (to, "flt"));
                    let mut test = "1".to_string();
                    for (bound, op) in from.into_iter().chain(to) {
                        test = format!("({test}, (x, {}) call {op}) and", value::float(bound));
                    }
                    format!("(xs map (x -> {test}) fold_any, {i}) enlist")
                });
                let keys = format!("let xs = {xs} in {} filter", appended(tests));
                self.keyed(members, values, &keys)
            }
            Kind::Addresses {
                values: Some(values),
                ranges,
                ..
            } => {
                let tests = ranges.iter().enumerate().map(|(i, range)| {
                    let from = range.from.as_ref().map(|from| (from, "ge"));
                    let to = range.to.as_ref().map(|to| (to, "lt"));
                    let mut test = "1".to_string();
                    for (bound, op) in from.into_iter().chain(to) {
                        let bound = value::list(value::bytes(bound));
                        test = format!("({test}, (x, {bound}) {op}) and");
                    }
                    format!("(xs map (x -> {test}) fold_any, {i}) enlist")
                });
                let xs = values.list();
                let keys = format!("let xs = {xs} in {} filter", appended(tests));
                self.keyed(members, values, &keys)
            }
            Kind::Histogram {
                values,
                rounding,
                hard,
                ..
            } => {
                let number = matches!(rounding.interval, Interval::Number(_));
                let xs = match (number, values.shape()) {
                    (true, _) => values.floats(),
                    (false, "List(float)") => format!("{} map (v -> v call fint)", values.list()),
                    (false, _) => values.list(),
                };
                let key = rounding.key();
                let mut keys = if crate::aggs::is_range(&values.typ) {
                    // A document is in all buckets that its range overlaps. One more than can be in
                    // a response is enough for an error.
                    let low = hard.0.map_or("a".into(), |low| format!("(a, {low}) max"));
                    let high = hard
                        .1
                        .map_or("b".into(), |high| format!("(b, ({high}, 1) sub) min"));
                    format!(
                        "let vs = {xs} in {} map ((a, b) -> let l = let v = a in {key} in \
                         let h = let v = b in {key} in let a = l in let b = h in let a = {low} in let b = {high} in \
                         (a, ((b, (a, {MAX_BUCKETS}) add) min, 1) add) range) flatten dedup",
                        pairs("vs")
                    )
                } else {
                    format!("{xs} map (v -> {key}) dedup")
                };
                for (bound, op) in [(hard.0, "ge"), (hard.1, "lt")] {
                    if let Some(bound) = bound {
                        keys = format!("{keys} map (k -> ((k, {bound}) {op}, k)) filter");
                    }
                }
                self.keyed(members, values, &keys)
            }
            Kind::Missing(None) | Kind::Global => self.builder.define(format!("{members} | {one}")),
            Kind::Missing(Some(values)) => {
                let keys = format!("(({} len, 0) eq, 0) enlist filter", values.list());
                self.keyed(members, values, &keys)
            }
            Kind::Filter(i) => self.builder.define(format!(
                "{members} | filter((_, (f, _)) -> (f, {}) and) | {one}",
                1u64 << i
            )),
            Kind::Filters {
                first,
                count,
                other,
                ..
            } => {
                let bit = |i: usize| 1u64 << (first + i);
                let tests = (0..*count).map(|i| format!("((f, {}) and, {i}) enlist", bit(i)));
                let mask = (0..*count).map(bit).fold(0, |a, b| a | b);
                let other = other.iter();
                let other = other.map(|_| format!("(((f, {mask}) and, 0) eq, {count}) enlist"));
                let tests = appended(tests.chain(other));
                self.flagged(members, &tests)
            }
            Kind::Adjacency { first, names, .. } => {
                let bit = |i: usize| 1u64 << (first + i);
                let pairs = (0..names.len()).flat_map(|i| (i..names.len()).map(move |j| (i, j)));
                let tests = pairs.map(|(i, j)| {
                    let both = bit(i) | bit(j);
                    let key = i * names.len() + j;
                    format!("(((f, {both}) and, {both}) eq, {key}) enlist")
                });
                let tests = appended(tests);
                self.flagged(members, &tests)
            }
            Kind::Sampler {
                size,
                diverse,
                scope,
            } => {
                let mut best = match *scope {
                    0 => {
                        let each = self.builder.each(&own.evaluated);
                        format!("{members} | join({each}, (d, ((f, p), (s, _))) -> (d, (s, f, p)))")
                    }
                    // Nested documents have no scores of their own.
                    _ => format!("{members} | map((d, (f, p)) -> (d, (0.0, f, p)))"),
                };
                if let Some((values, most)) = diverse {
                    let best_rows = self.builder.define(best);
                    let column = values.collection(self.builder, members);
                    // Documents without a value count as if they had this one.
                    let none = match values.shape() {
                        "List(int)" => "0",
                        "List(float)" => "0.0",
                        _ => "[] : List(int)",
                    };
                    let joined = self.builder.define(format!(
                        "{best_rows} | join({column}, (d, ((s, f, p), vs)) -> \
                         (d, (s, f, p, let vs = {} in let x = {none} in \
                         (vs len, vs, x enlist) select)))",
                        values.list()
                    ));
                    let several = format!(
                        "{joined} | filter((_, (_, _, _, vs)) -> (vs len, 1) gt) \
                         | map(_ -> ((), 0)) | distinct"
                    );
                    self.failed.push(several);
                    best = format!(
                        "{joined} | map((d, (s, f, p, vs)) -> ((p, vs), (s neg, d, f))) \
                         | reduce(limit {most}, (_, vals) -> vals map ((v, _) -> (v, 1))) \
                         | map(((p, _), (s, d, f)) -> (d, (s neg, f, p)))"
                    );
                }
                self.builder.define(format!(
                    "{best} | map((d, (s, f, p)) -> (p, (s neg, d, f))) \
                     | reduce(limit {size}, (_, vals) -> vals map ((v, _) -> (v, 1))) \
                     | map((p, (_, d, f)) -> (d, (f, (p, 0))))"
                ))
            }
            Kind::Nested { from, to } => {
                // From the outermost to the innermost.
                let mut scopes = vec![*to];
                while let Some(last) = scopes.last()
                    && self.builder.index.nested[last - 1].parent != *from
                {
                    scopes.push(self.builder.index.nested[last - 1].parent);
                }
                let mut rows = members.to_string();
                for scope in scopes.into_iter().rev() {
                    let inside = self.builder.read(&format!("inside{scope}"), PAIRS);
                    rows = format!("{rows} | join({inside}, (_, (x, n)) -> (n, x))");
                }
                self.builder.define(format!("{rows} | {one}"))
            }
            Kind::Around { from, to } => {
                let outer = std::mem::replace(&mut self.builder.scope, *to);
                let rows = self.builder.around(members.to_string(), *from);
                self.builder.scope = outer;
                self.builder.define(format!("{rows} | {one} | distinct"))
            }
            Kind::Children(name) => {
                let children = self.builder.read("children", PAIRS);
                let (join, _) = self.builder.index.join().expect("the parser checks this");
                let names = self.builder.column(join);
                let name = value::list(value::bytes(name));
                // Their flags are those of the parent, so nothing here may use them.
                self.builder.define(format!(
                    "{members} | join({children}, (_, (x, d)) -> (d, x)) \
                     | join({names}, (d, ((f, p), vs)) -> (d, (f, p, vs))) \
                     | filter((_, (_, _, vs)) -> \
                     ({name}, vs) cap_list map ((name, v) -> (name, v) eq) fold_any) \
                     | map((d, (f, p, _)) -> (d, (f, (p, 0))))"
                ))
            }
            Kind::Parents => {
                let column = self.builder.parents();
                self.builder.define(format!(
                    "{members} | join({column}, (d, ((f, p), vs)) -> ((f, p), vs)) \
                     | flatmap((x, vs) -> (x, vs) cap_list \
                     map (((f, p), v) -> (v hash, (0, (p, 0))))) | distinct"
                ))
            }
            Kind::Within { query, scope } => {
                let found = self.builder.found(query, *scope)?;
                self.builder.define(format!(
                    "{members} | join({found}, (d, ((f, p), _)) -> (d, (f, (p, 0))))"
                ))
            }
            Kind::Auto { .. }
            | Kind::Clusters { .. }
            | Kind::Metric { .. }
            | Kind::Statistic(_)
            | Kind::Pipeline(_)
            | Kind::Unmapped { .. }
            | Kind::Hits(_)
            | Kind::Empty(_) => unreachable!("handled before"),
        })
    }

    /// Adds the keys from a list of `(whether it applies, key)` that depends on the flags `f`.
    fn flagged(&mut self, members: &str, tests: &str) -> String {
        self.builder.define(format!(
            "{members} | flatmap((d, (f, p)) -> ((d, f, p), {tests} filter) cap_list \
             map (((d, f, p), k) -> (d, (f, (p, k)))))"
        ))
    }

    /// Defines `(document, (flags, path, values))` for each index.
    fn valued(&mut self, all: &[Own<'a>], of: &dyn Fn(&Values) -> String) -> Vec<String> {
        let rows = all.iter().map(|own| {
            self.to(own.part);
            let values = own.node.kind.values().expect("checked before");
            let column = values.collection(self.builder, &own.members);
            self.builder.define(format!(
                "{} | join({column}, (d, ((f, p), vs)) -> (d, (f, p, {})))",
                own.members,
                of(values)
            ))
        });
        rows.collect()
    }

    /// Each parent has its own interval, which depends on its first and last value.
    fn auto(&mut self, all: &[Own<'a>]) -> Result<Vec<Own<'a>>> {
        let node = all[0].node;
        let Kind::Auto {
            buckets,
            zone,
            least,
            ..
        } = &node.kind
        else {
            unreachable!("the caller checks this");
        };
        let rows = self.valued(all, &|values| match values.shape() {
            "List(float)" => format!("{} map (v -> v call fint)", values.list()),
            _ => values.list(),
        });
        let ends = rows.iter().map(|rows| {
            format!(
                "({rows} | filter((_, (_, _, vs)) -> vs len) \
                 | map((_, (_, p, vs)) -> (p, (vs fold_min, vs fold_max))))"
            )
        });
        let ends: Vec<_> = ends.collect();
        let mut lets = String::new();
        let mut choices = vec![];
        for (i, (_, inner, _)) in LEVELS.iter().enumerate().skip(*least) {
            let key = level(i, *zone).key();
            lets += &format!(
                "let a{i} = let v = low in {key} in \
                 let h{i} = let v = high in {key} in \
                 let n{i} = ((h{i}, a{i}) sub, 1) add in "
            );
            let last = i + 1 == LEVELS.len();
            for (j, inner) in inner.iter().enumerate() {
                let test = match last && j + 1 == LEVELS[i].1.len() {
                    true => "1".into(),
                    false => format!("(n{i}, {}) le", buckets * inner),
                };
                choices.push(format!("({test}, ({i}, {inner}, a{i})) enlist"));
            }
        }
        let choices = appended(choices.into_iter());
        let ranges = self.builder.define(format!(
            "{} | reduce((_, vals) -> let low = vals map (((a, _), _) -> a) fold_min in \
             let high = vals map (((_, b), _) -> b) fold_max in \
             {lets}({choices} filter head, 1) enlist)",
            union(&ends)
        ));
        self.output("range", node, (&all[0].path, "(int, int, int)"), &ranges);
        let mut inside = vec![];
        for (own, rows) in all.iter().zip(rows) {
            let levels = (*least..LEVELS.len())
                .map(|i| format!("((l, {i}) eq, {}) enlist", level(i, *zone).key()));
            let key = format!("{} filter head", appended(levels));
            let members = self.builder.define(format!(
                "{rows} | map((d, (f, p, vs)) -> (p, (d, f, vs))) \
                 | join({ranges}, (p, ((d, f, vs), (l, i, a))) -> \
                 (d, (f, p, ((l, i, a), vs) cap_list map (((l, i, a), v) -> \
                 (({key}, a) sub, i) div) dedup))) \
                 | flatmap((d, (f, p, ks)) -> ((d, f, p), ks) cap_list \
                 map (((d, f, p), k) -> (d, (f, (p, k)))))"
            ));
            inside.push(Own {
                members,
                ..own.clone()
            });
        }
        Ok(inside)
    }

    /// Each bucket is a cluster of values that are close to each other.
    fn clusters(&mut self, all: &[Own<'a>], buckets: usize) -> Result<Vec<Own<'a>>> {
        let node = all[0].node;
        let rows = self.valued(all, &|values| values.floats());
        let values = rows
            .iter()
            .map(|rows| format!("({rows} | flatmap((_, (_, p, vs)) -> (p, vs) cap_list))"));
        let values: Vec<_> = values.collect();
        let clusters = self.builder.define(format!(
            "{} | reduce((_, vals) -> (({}, vals) call search_digest, 1) enlist)",
            union(&values),
            code(&Digest::Clusters(buckets))
        ));
        self.output("metric", node, (&all[0].path, "List(float)"), &clusters);
        // Each cluster has its least value, mean and greatest value.
        let starts = "((0, (cs len, 3) div) range map (i -> (i, 3) mul), cs) gather";
        let mut inside = vec![];
        for (own, rows) in all.iter().zip(rows) {
            let members = self.builder.define(format!(
                "{rows} | map((d, (f, p, vs)) -> (p, (d, f, vs))) \
                 | join({clusters}, (p, ((d, f, vs), cs)) -> (d, (f, p, ({starts}, vs) cap_list \
                 map ((starts, v) -> ((v, starts) cap_list map ((v, c) -> (v, c) call fge) \
                 fold_add, 1) sub) dedup))) \
                 | flatmap((d, (f, p, ks)) -> ((d, f, p), ks) cap_list \
                 map (((d, f, p), k) -> (d, (f, (p, k)))))"
            ));
            inside.push(Own {
                members,
                ..own.clone()
            });
        }
        Ok(inside)
    }

    fn metric(&mut self, metric: Metric, all: &[Own<'a>]) -> Result<()> {
        let mut rows = vec![];
        for own in all {
            self.to(own.part);
            let values = own.node.kind.values().expect("checked before");
            let column = values.collection(self.builder, &own.members);
            let group = self.builder.index.group();
            let list = match metric {
                Metric::ValueCount | Metric::Cardinality => values.items(),
                _ => values.floats(),
            };
            rows.push(self.builder.define(format!(
                "{} | join({column}, (d, ((_, p), vs)) -> ((p, d {group}), {list}))",
                own.members
            )));
        }
        let joined = union(&rows);
        let found = match metric {
            Metric::ValueCount => {
                format!("{joined} | map(((p, _), vs) -> (p, vs len)) | scale | count")
            }
            Metric::Cardinality => format!(
                "{joined} | flatmap(((p, _), vs) -> (p, vs dedup) cap_list) \
                 | distinct | map((p, _) -> p) | count"
            ),
            // One reduction by block and another by path share the work between workers.
            _ => format!(
                "{joined} | flatmap((k, vs) -> (k, vs) cap_list) \
                 | reduce((_, vals) -> let xs = vals map ((x, n) -> (x, n to_float)) in \
                 ((xs map ((_, n) -> n) fold_add, xs map ((x, n) -> (x, n) mul) fold_add, \
                 xs map ((x, _) -> x) fold_min, xs map ((x, _) -> x) fold_max, \
                 xs map ((x, n) -> ((x, x) mul, n) mul) fold_add), 1) enlist) \
                 | map(((p, b), found) -> (p, (b, found))) \
                 | reduce((_, vals) -> let ts = vals map (((_, t), _) -> t) in \
                 ((ts map (t -> t.0) fold_add, ts map (t -> t.1) fold_add, \
                 ts map (t -> t.2) fold_min, ts map (t -> t.3) fold_max, \
                 ts map (t -> t.4) fold_add), 1) enlist)"
            ),
        };
        let result = match metric {
            Metric::ValueCount | Metric::Cardinality => "int",
            _ => "(float, float, float, float, float)",
        };
        self.output("metric", all[0].node, (&all[0].path, result), &found);
        Ok(())
    }
}

/// The expression for the cells of a grid that the points `vs` are in.
fn cells(values: &Values, compute: &Compute, bounds: Option<&Bounds>) -> String {
    let points = match bounds {
        None => values.list(),
        Some(bounds) => {
            let [top, left, bottom, right] =
                [bounds.top, bounds.left, bounds.bottom, bounds.right].map(value::float);
            // A box can cross the date line.
            let across = if bounds.left > bounds.right {
                "or"
            } else {
                "and"
            };
            format!(
                "{} map ((lat, lon) -> \
                 ((((lat, {bottom}) call fge, (lat, {top}) call fle) and, \
                 ((lon, {left}) call fge, (lon, {right}) call fle) {across}) and, \
                 (lat enlist, lon enlist) append)) filter flatten",
                values.items()
            )
        }
    };
    format!(
        "({}, 0.0, [] : List(List(int)), {points} enlist, [] : List(List(List(int)))) \
         call search_texts dedup",
        code(compute)
    )
}

impl Source {
    /// The parts `(whether it is missing, key)` of keys for the values `vs`, in the order of the
    /// buckets.
    fn keys(&self, values: &Values) -> String {
        let keys = match &self.by {
            By::Value => values.list(),
            By::Interval(rounding) => {
                let number = matches!(rounding.interval, Interval::Number(_));
                let xs = match (number, values.shape()) {
                    (true, _) => values.floats(),
                    (false, "List(float)") => format!("{} map (v -> v call fint)", values.list()),
                    (false, _) => values.list(),
                };
                format!("{xs} map (v -> {})", rounding.key())
            }
            By::Tile(zoom, bounds) => {
                let compute = Compute::GeoTileKey { precision: *zoom };
                cells(values, &compute, bounds.as_ref())
            }
        };
        let turned = match (self.ascending, self.shape()) {
            (true, _) => "k",
            (false, "List(List(int))") => "(k map (c -> (255, c) sub), [256]) append",
            (false, _) => "k neg",
        };
        let keys = format!("{keys} map (k -> (0, {turned})) dedup");
        match self.missing {
            None => keys,
            Some(first) => format!(
                "let ks = {keys} in (ks len, ks, {} enlist) select",
                self.absent(first)
            ),
        }
    }
}

impl Kind {
    /// Which documents the members are, as in [`crate::mapping::Field::scope`].
    fn scope(&self) -> usize {
        match self {
            Kind::MultiTerms { terms, .. } => terms[0].0.scope,
            kind => kind.values().map_or(0, |values| values.scope),
        }
    }

    /// The values that say which buckets a document is in, or what a metric is about.
    fn values(&self) -> Option<&Values> {
        match self {
            Kind::Terms { values, .. }
            | Kind::Rare { values, .. }
            | Kind::Significant { values, .. }
            | Kind::Histogram { values, .. }
            | Kind::Clusters { values, .. }
            | Kind::Grid { values, .. } => Some(values),
            Kind::Metric { values, .. }
            | Kind::Auto { values, .. }
            | Kind::Range { values, .. }
            | Kind::Addresses { values, .. } => values.as_ref(),
            _ => None,
        }
    }

    /// Whether the aggregation finds anything in an index.
    pub fn has_values(&self) -> bool {
        match self {
            Kind::Unmapped { .. } | Kind::Empty(_) => false,
            Kind::Statistic(statistic) => statistic.has_values(),
            Kind::Metric { .. }
            | Kind::Auto { .. }
            | Kind::Range { .. }
            | Kind::Addresses { .. } => self.values().is_some(),
            _ => true,
        }
    }

    /// The shape of the keys of the buckets, which [`Compiler::keys`] adds to paths.
    fn key_shape(&self) -> String {
        // Keys of several parts are in pairs, like those of sorts.
        let several = |parts: Vec<String>| {
            let pair = |before: String, part: String| format!("({before}, {part})");
            parts.into_iter().fold("()".to_string(), pair)
        };
        match self {
            Kind::Terms { values, .. }
            | Kind::Rare { values, .. }
            | Kind::Significant { values, .. } => element(values.shape()).into(),
            Kind::MultiTerms { terms, .. } => {
                let parts = terms
                    .iter()
                    .map(|(values, _)| element(values.shape()).into());
                several(parts.collect())
            }
            Kind::Composite { sources, .. } => {
                let parts = sources.iter();
                let parts = parts.map(|source| format!("(int, {})", element(source.shape())));
                several(parts.collect())
            }
            Kind::Grid { .. } => "List(int)".into(),
            _ => "int".into(),
        }
    }

    /// What must be the same for all indexes, so that their keys can be put together.
    fn shape(&self) -> Vec<&'static str> {
        match self {
            // These only have numbers.
            Kind::Metric { metric, .. } if *metric != Metric::Cardinality => vec!["metric"],
            Kind::Histogram { .. } | Kind::Range { .. } | Kind::Auto { .. } => vec!["number"],
            Kind::Clusters { .. } => vec!["number"],
            Kind::MultiTerms { terms, .. } => {
                terms.iter().map(|(values, _)| values.shape()).collect()
            }
            Kind::Composite { sources, .. } => sources.iter().map(|s| s.shape()).collect(),
            Kind::Sampler { .. } => vec!["one"],
            Kind::Statistic(statistic) => statistic.shape(),
            // Unsigned integers have the shape of others, but not their meaning.
            kind => match kind.values() {
                Some(values) if values.typ == FieldType::Unsigned => vec!["unsigned"],
                Some(values) => vec![values.shape()],
                None => vec![],
            },
        }
    }
}
