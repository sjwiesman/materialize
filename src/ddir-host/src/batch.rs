// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Runs queries with the same program as one.
//!
//! Every operator of a program costs something on every worker, however little data it sees. So
//! that many clients do not pay this many times, [`merge`] rewrites a program to answer several
//! queries that only differ in the rows they bring and in their literals. Each row that depends on
//! either says which query it is for. All other rows are the same for each of the queries, and there
//! once.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use corgi::Shape;
use interactive::ir::{Lambda, LinearOp, Reducer};
use interactive::scope_ir::{Item, Node, Program, Ref, Source};
use itertools::Itertools;
use mz_ddir_client::wire::{Input, write_int};
use mz_ddir_client::{Bytes, Query};
use serde_json::Value as Json;

/// The number of the query.
const TAG: &str = "query__";

/// The end of every name that the merged program adds.
const ADDED: &str = "__";

/// Several queries as one.
#[derive(Debug)]
pub struct Merged {
    pub query: Query,
    /// The outputs whose keys are pairs of the number of a query and the key for that query. The
    /// other outputs are the same for all of them.
    pub tagged: BTreeSet<String>,
}

/// How a collection of the original program exists in the merged one.
#[derive(Clone, Debug)]
enum Form {
    /// As it was.
    Shared,
    /// As `(query, row)`.
    Rows,
    /// As `((query, key), value)`.
    Index,
}

#[derive(Clone, Debug)]
struct Collection {
    name: String,
    form: Form,
}

struct Merge {
    text: String,
    queries: usize,
    /// The literals that differ, as lists with one for each query.
    literals: Vec<String>,
    names: usize,
    /// What [`Merge::index`] and [`Merge::keyed`] have defined, by the collection's name.
    indexes: BTreeMap<String, String>,
    keyed: BTreeMap<String, String>,
}

/// A text without its numbers and lists of numbers, but for their types.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Template(Vec<(String, &'static str)>);

/// Takes a text apart into its template and those literals. Texts of the same template need not
/// differ in literals only, as this does not know about names, strings and comments.
pub fn split(text: &str) -> (Template, Vec<&str>) {
    let bytes = text.as_bytes();
    let (mut parts, mut literals) = (vec![], vec![]);
    let (mut start, mut at) = (0, 0);
    while at < bytes.len() {
        let begins =
            at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || b"_.".contains(&bytes[at - 1]));
        let literal = match bytes[at] {
            b'[' => numbers(&text[at..]),
            b'-' | b'0'..=b'9' if begins => number(&text[at..]),
            _ => None,
        };
        let Some((length, kind)) = literal else {
            at += 1;
            continue;
        };
        // The number of rows to keep is a part of the operator.
        if !text[start..at].ends_with("limit ") {
            parts.push((text[start..at].to_string(), kind));
            literals.push(&text[at..at + length]);
            start = at + length;
        }
        at += length;
    }
    parts.push((text[start..].to_string(), ""));
    (Template(parts), literals)
}

/// Replaces the literals of lambdas in which the serialized programs `others` differ from `first`
/// by variables, and appends their values to `lists`. Nothing else may differ.
fn lift(first: &mut Json, others: &[&Json], lists: &mut Vec<String>) -> Option<()> {
    match first {
        Json::Array(items) => {
            let others: Option<Vec<_>> = others.iter().map(|other| other.as_array()).collect();
            let others = others?;
            if others.iter().any(|other| other.len() != items.len()) {
                return None;
            }
            for (i, item) in items.iter_mut().enumerate() {
                let others: Vec<_> = others.iter().map(|other| &other[i]).collect();
                lift(item, &others, lists)?;
            }
        }
        Json::Object(fields) => {
            let others: Option<Vec<_>> = others.iter().map(|other| other.as_object()).collect();
            let others = others?;
            if others.iter().any(|other| other.len() != fields.len()) {
                return None;
            }
            for (name, field) in fields.iter_mut() {
                let others: Option<Vec<_>> = others.iter().map(|other| other.get(name)).collect();
                lift(field, &others?, lists)?;
            }
        }
        _ if others.iter().all(|other| **other == *first) => (),
        Json::String(source) => {
            let others: Option<Vec<_>> = others.iter().map(|other| other.as_str()).collect();
            *source = lift_lambda(source, &others?, lists)?;
        }
        _ => return None,
    }
    Some(())
}

fn lift_lambda(first: &str, others: &[&str], lists: &mut Vec<String>) -> Option<String> {
    let (pattern, body) = pattern_and_body(first)?;
    let (Template(texts), own) = split(body);
    let mut all = vec![own];
    for other in others {
        let (same, body) = pattern_and_body(other)?;
        let (Template(other), literals) = split(body);
        // Numbers in strings and comments are not literals.
        if same != pattern || other != texts || body.contains(['"', '\'']) || body.contains("--") {
            return None;
        }
        all.push(literals);
    }
    let mut lifted = format!("let {pattern} = input in ");
    for (i, (text, _)) in texts.iter().enumerate() {
        lifted.push_str(text);
        let values: Vec<_> = all.iter().filter_map(|own| own.get(i).copied()).collect();
        if values.iter().all_equal() {
            lifted.push_str(values.first().copied().unwrap_or_default());
        } else {
            lifted.push_str(&variable(lists.len()));
            lists.push(format!("[{}]", values.join(", ")));
        }
    }
    Some(lifted)
}

/// The parts of a lambda's source, which has this form whatever the program looks like.
fn pattern_and_body(source: &str) -> Option<(&str, &str)> {
    source.strip_prefix("let ")?.split_once(" = input in ")
}

/// The length and the type of the number that a text starts with.
fn number(text: &str) -> Option<(usize, &'static str)> {
    let digits = |from: usize| {
        let rest = text[from..].bytes();
        from + rest.take_while(|b| b.is_ascii_digit()).count()
    };
    let start = usize::from(text.starts_with('-'));
    let mut end = digits(start);
    if end == start {
        return None;
    }
    let mut kind = "int";
    if text[end..].starts_with('.') && digits(end + 1) > end + 1 {
        end = digits(end + 1);
        kind = "float";
    }
    // Leave alone whatever is not just a number, like one with an exponent.
    let ends = !text[end..].starts_with(|c: char| c.is_alphanumeric() || c == '_' || c == '.');
    ends.then_some((end, kind))
}

/// The same for a list of numbers, which is not empty.
fn numbers(text: &str) -> Option<(usize, &'static str)> {
    let end = text.find(']')?;
    let mut kinds = text[1..end].split(',').map(|item| {
        let item = item.trim();
        let (length, kind) = number(item)?;
        (length == item.len()).then_some(kind)
    });
    let first = kinds.next()??;
    let list = if first == "int" { "[int]" } else { "[float]" };
    kinds
        .all(|kind| kind == Some(first))
        .then_some((end + 1, list))
}

/// Merges queries that have the same inputs and time, given with their programs before those are
/// bound to the inputs.
///
/// They must be valid, as the merged one can be valid even if they are not. There is no result if
/// they differ in more than literals and rows, or have something that this does not handle, like
/// literals that differ in a lambda within another one.
pub fn merge(queries: &[(&Program, &Query)]) -> Option<Merged> {
    let ((program, first), rest) = queries.split_first()?;
    if first.program.contains(ADDED) || !program.root.vars.is_empty() {
        return None;
    }
    let mut lists = vec![];
    let mut lifted = serde_json::to_value(program).ok()?;
    let others = rest
        .iter()
        .map(|(program, _)| serde_json::to_value(program).ok());
    let others: Vec<_> = others.collect::<Option<_>>()?;
    lift(&mut lifted, &others.iter().collect::<Vec<_>>(), &mut lists)?;
    let program: Program = serde_json::from_value(lifted).ok()?;
    let scope = &program.root;
    let queries: Vec<_> = queries.iter().map(|(_, query)| *query).collect();
    let rest = &queries[1..];
    let mut merge = Merge {
        text: String::new(),
        queries: queries.len(),
        literals: lists,
        names: 0,
        indexes: BTreeMap::new(),
        keyed: BTreeMap::new(),
    };
    let mut query = Query {
        program: String::new(),
        inputs: first.inputs.clone(),
        params: BTreeMap::new(),
        at: first.at,
    };

    let mut imports = vec![];
    for import in &scope.imports {
        let Source::Input(id) = &import.from else {
            return None;
        };
        let label = id.label();
        let shape = import.shape.as_ref()?;
        let rows = |query: &Query| query.params.get(&label).cloned().unwrap_or_default();
        let own = rows(first);
        let same = first.inputs.contains_key(&label) || rest.iter().all(|query| rows(query) == own);
        let mut declared = shape_text(shape)?;
        let form = if same {
            if !own.is_empty() {
                query.params.insert(label.clone(), own);
            }
            Form::Shared
        } else {
            let is_pair = interactive::shapes::is_pair(shape);
            let tagged = queries.iter().enumerate().flat_map(|(i, query)| {
                let mut tag = vec![];
                write_int(&mut tag, i64::try_from(i).expect("few queries"));
                let tag = Bytes::from(tag);
                rows(query).into_iter().map(move |(key, val)| {
                    // A pair has the bytes of its halves.
                    let row = if is_pair {
                        [key, val].concat().into()
                    } else {
                        key
                    };
                    (Bytes::clone(&tag), row)
                })
            });
            query.params.insert(label.clone(), tagged.collect());
            declared = format!("(int, {declared})");
            Form::Rows
        };
        let name = merge.fresh();
        writeln!(merge.text, "input {label} as {name} : {declared};").ok()?;
        imports.push(Collection { name, form });
    }

    let mut items: Vec<Collection> = vec![];
    for item in &scope.items {
        let Item::Op(node) = item else {
            return None;
        };
        let get = |r: &Ref| match r {
            Ref::Local(i) => items.get(*i).cloned(),
            Ref::Import(i) => imports.get(*i).cloned(),
            Ref::Var(_) | Ref::ChildExport(..) => None,
        };
        let made = merge.node(node, &get)?;
        items.push(made);
    }

    let mut tagged = BTreeSet::new();
    for export in &scope.exports {
        let from = match &export.value {
            Ref::Local(i) => &items[*i],
            Ref::Import(i) => &imports[*i],
            Ref::Var(_) | Ref::ChildExport(..) => return None,
        };
        let name = match from.form {
            Form::Shared => from.name.clone(),
            Form::Rows | Form::Index => {
                tagged.insert(export.name.clone());
                merge.index(from)
            }
        };
        writeln!(merge.text, "output {} = {name};", export.name).ok()?;
    }
    query.program = merge.text;
    Some(Merged { query, tagged })
}

/// The name of a literal that differs between the queries.
fn variable(i: usize) -> String {
    format!("v{i}{ADDED}")
}

impl Merge {
    /// The pattern and the body of a lambda on shared rows.
    ///
    /// Literals cannot differ there. Each row would need a copy for each query, with a copy of all
    /// their literals, which is much slower than separate programs.
    fn shared_parts(&self, lambda: &Lambda) -> Option<(String, String)> {
        let (pattern, body) = parts(lambda)?;
        let varies = (0..self.literals.len()).any(|i| body.contains(&variable(i)));
        (!varies).then_some((pattern, body))
    }

    /// The pattern and the body of a lambda on the rows of a query, whose number is in scope.
    fn parts(&self, lambda: &Lambda) -> Option<(String, String)> {
        let (pattern, mut body) = parts(lambda)?;
        for (i, literals) in self.literals.iter().enumerate() {
            let name = variable(i);
            if body.contains(&name) {
                if is_nested(&body, &name) {
                    return None;
                }
                body = format!("let {name} = ({TAG}, {literals}) get in {body}");
            }
        }
        Some((pattern, body))
    }

    fn fresh(&mut self) -> String {
        self.names += 1;
        format!("m{}__", self.names)
    }

    fn define(&mut self, expression: String) -> String {
        let name = self.fresh();
        writeln!(self.text, "let {name} = {expression};").expect("infallible");
        name
    }

    /// The collection as `(query, row)`.
    fn rows(&mut self, from: &Collection) -> String {
        let Collection { name, form } = from;
        match form {
            Form::Rows => name.clone(),
            Form::Index => self.define(format!(
                "{name} | map((({TAG}, k__), v__) -> ({TAG}, (k__, v__)))"
            )),
            Form::Shared => {
                let queries = self.queries;
                self.define(format!(
                    "{name} | flatmap(r__ -> (r__, (0, {queries}) range) cap_list \
                     map ((r__, {TAG}) -> ({TAG}, r__)))"
                ))
            }
        }
    }

    /// A tagged collection as `((query, key), value)`.
    fn index(&mut self, from: &Collection) -> String {
        if let Form::Index = from.form {
            return from.name.clone();
        }
        if let Some(found) = self.indexes.get(&from.name) {
            return found.clone();
        }
        let rows = self.rows(from);
        let made = self.define(format!(
            "{rows} | map(({TAG}, (k__, v__)) -> (({TAG}, k__), v__)) | arrange"
        ));
        self.indexes.insert(from.name.clone(), made.clone());
        made
    }

    /// A tagged collection as `(key, (query, value))`, which has the keys of a shared one.
    fn keyed(&mut self, from: &Collection) -> String {
        if let Some(found) = self.keyed.get(&from.name) {
            return found.clone();
        }
        let pattern = match from.form {
            Form::Index => format!("(({TAG}, k__), v__)"),
            Form::Rows | Form::Shared => format!("({TAG}, (k__, v__))"),
        };
        let name = &from.name;
        let made = self.define(format!(
            "{name} | map({pattern} -> (k__, ({TAG}, v__))) | arrange"
        ));
        self.keyed.insert(from.name.clone(), made.clone());
        made
    }

    fn node(
        &mut self,
        node: &Node,
        get: &dyn Fn(&Ref) -> Option<Collection>,
    ) -> Option<Collection> {
        use Form::*;
        let shared = |name| Collection { name, form: Shared };
        let tagged = |name| Collection { name, form: Rows };
        Some(match node {
            // Whatever reads this makes the index that it needs.
            Node::Arrange(input) => {
                let input = get(input)?;
                match input.form {
                    Shared => shared(self.define(format!("{} | arrange", input.name))),
                    Rows | Index => input,
                }
            }
            Node::Linear { input, ops } => {
                let input = get(input)?;
                if let Shared = input.form {
                    let mut chain = input.name;
                    for op in ops {
                        let (kind, lambda) = match op {
                            LinearOp::Project(lambda) => ("map", lambda),
                            LinearOp::Filter(lambda) => ("filter", lambda),
                            LinearOp::FlatMap(lambda) => ("flatmap", lambda),
                            LinearOp::Negate => {
                                chain.push_str(" | negate");
                                continue;
                            }
                            LinearOp::Scale => {
                                chain.push_str(" | scale");
                                continue;
                            }
                            LinearOp::Lift | LinearOp::JoinFunction(_) => return None,
                        };
                        let (pattern, body) = self.shared_parts(lambda)?;
                        write!(chain, " | {kind}({pattern} -> {body})").ok()?;
                    }
                    return Some(shared(self.define(chain)));
                }
                let mut chain = self.rows(&input);
                for op in ops {
                    match op {
                        LinearOp::Project(lambda) => {
                            let (pattern, body) = self.parts(lambda)?;
                            write!(chain, " | map(({TAG}, {pattern}) -> ({TAG}, {body}))").ok()?;
                        }
                        LinearOp::Filter(lambda) => {
                            let (pattern, body) = self.parts(lambda)?;
                            write!(chain, " | filter(({TAG}, {pattern}) -> {body})").ok()?;
                        }
                        LinearOp::FlatMap(lambda) => {
                            let (pattern, body) = self.parts(lambda)?;
                            write!(
                                chain,
                                " | flatmap(({TAG}, {pattern}) -> \
                                 let rows__ = {body} in ({TAG}, rows__) cap_list)"
                            )
                            .ok()?;
                        }
                        LinearOp::Negate => chain.push_str(" | negate"),
                        LinearOp::Scale => {
                            write!(
                                chain,
                                " | map(({TAG}, (r__, n__)) -> (({TAG}, r__), n__)) | scale"
                            )
                            .ok()?;
                        }
                        LinearOp::Lift | LinearOp::JoinFunction(_) => return None,
                    }
                }
                tagged(self.define(chain))
            }
            Node::Concat(inputs) => {
                let inputs: Vec<_> = inputs.iter().map(get).collect::<Option<_>>()?;
                let all_shared = inputs.iter().all(|input| matches!(input.form, Shared));
                let names: Vec<_> = inputs
                    .iter()
                    .map(|input| match all_shared {
                        true => input.name.clone(),
                        false => self.rows(input),
                    })
                    .collect();
                let sum = self.define(names.join(" + "));
                if all_shared { shared(sum) } else { tagged(sum) }
            }
            Node::Join {
                left,
                right,
                projection,
            } => {
                let (left, right) = (get(left)?, get(right)?);
                if let (Shared, Shared) = (&left.form, &right.form) {
                    let (pattern, body) = self.shared_parts(projection)?;
                    let (left, right) = (left.name, right.name);
                    let join = format!("{left} | join({right}, {pattern} -> {body})");
                    return Some(shared(self.define(join)));
                }
                let (pattern, body) = self.parts(projection)?;
                let (left_name, right_name, key, l, r) = match (&left.form, &right.form) {
                    (_, Shared) => {
                        let left = self.keyed(&left);
                        (
                            left,
                            right.name,
                            "k__".into(),
                            format!("({TAG}, l__)"),
                            "r__".into(),
                        )
                    }
                    (Shared, _) => {
                        let right = self.keyed(&right);
                        (
                            left.name,
                            right,
                            "k__".into(),
                            "l__".into(),
                            format!("({TAG}, r__)"),
                        )
                    }
                    _ => {
                        let (left, right) = (self.index(&left), self.index(&right));
                        (
                            left,
                            right,
                            format!("({TAG}, k__)"),
                            "l__".into(),
                            "r__".to_string(),
                        )
                    }
                };
                tagged(self.define(format!(
                    "{left_name} | join({right_name}, ({key}, ({l}, {r})) -> \
                     let {pattern} = (k__, (l__, r__)) in ({TAG}, {body}))"
                )))
            }
            Node::Reduce {
                input,
                reducer: Reducer::Expr(lambda),
                limit,
            } => {
                let input = get(input)?;
                let limit = limit.map_or(String::new(), |limit| format!("limit {limit}, "));
                if let Shared = input.form {
                    let (pattern, body) = self.shared_parts(lambda)?;
                    let name = input.name;
                    let reduce = format!("{name} | reduce({limit}{pattern} -> {body})");
                    return Some(shared(self.define(reduce)));
                }
                let (pattern, body) = self.parts(lambda)?;
                let name = self.index(&input);
                let name = self.define(format!(
                    "{name} | reduce({limit}(({TAG}, k__), vals__) -> \
                     let {pattern} = (k__, vals__) in {body})"
                ));
                Collection { name, form: Index }
            }
            Node::HalfJoin { .. } | Node::Inspect { .. } => return None,
        })
    }
}

/// Whether an expression uses this name in a lambda, where names from outside are unknown.
fn is_nested(body: &str, name: &str) -> bool {
    // For each open parenthesis, whether a lambda has begun in it.
    let mut open = vec![];
    for (i, byte) in body.bytes().enumerate() {
        match byte {
            b'(' => open.push(false),
            b')' => drop(open.pop()),
            b'>' if body[..i].ends_with('-') => {
                if let Some(lambda) = open.last_mut() {
                    *lambda = true;
                }
            }
            _ if open.contains(&true) && body.as_bytes()[i..].starts_with(name.as_bytes()) => {
                return true;
            }
            _ => (),
        }
    }
    false
}

/// The pattern and the body of a lambda.
fn parts(lambda: &Lambda) -> Option<(String, String)> {
    let source = serde_json::to_value(lambda).ok()?;
    let (pattern, body) = pattern_and_body(source.as_str()?)?;
    // `input` is the whole argument, which is another one in the merged program.
    let mut words = body.split(|c: char| !c.is_alphanumeric() && c != '_');
    if words.any(|word| word == "input") {
        return None;
    }
    Some((pattern.into(), body.into()))
}

/// A shape as programs spell it.
fn shape_text(shape: &Shape) -> Option<String> {
    Some(match shape {
        Shape::Int => "int".into(),
        Shape::Float => "float".into(),
        Shape::Unit => "()".into(),
        Shape::List(item) => format!("List({})", shape_text(item)?),
        Shape::Prod(fields) => {
            let fields: Option<Vec<_>> = fields.iter().map(shape_text).collect();
            format!("({})", fields?.join(", "))
        }
        _ => return None,
    })
}

/// The query that a row of a tagged output is for, and the key that the row has there.
pub fn untag(key: &Bytes) -> (usize, Bytes) {
    let mut input = Input(key);
    let query = input.int().expect("the merged program made it");
    let query = usize::try_from(query).expect("a position");
    (query, key.slice_ref(input.0))
}
