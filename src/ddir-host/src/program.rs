// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
//! Rewriting a program so that it can restart from a snapshot.
//!
//! A snapshot says what each input holds at some time, and not when it came to. For most operators
//! that is enough: their output at a time follows from their inputs at that time. This includes
//! `delay` and `join_function`, which take the new time from the row. At any time they hold what
//! they make of their input, without the rows that are due later.
//!
//! A *feedback variable* outside of a loop holds what its `set` held one time earlier. Its contents
//! are saved, and stand in for that earlier time after a restart.
//!
//! `lift` depends on when updates happen. Nearly always it is part of a *pulse*,
//! `x | lift` less the same `| delay(t + 1)`, which holds the changes to `x` at the current time
//! only. A pulse is right at a time if `x` is right then and one time earlier. So the restarted
//! program begins earlier than the time that it resumes from, by the largest number of pulses that
//! depend on each other ([`Prepared::lookback`]). Until it gets there some collections are wrong.
//! Variables must not remember that, so they follow their saved history and not their `set`.
//!
//! What else comes from `lift`, and all that comes from `half_join`, is *timed*. The operators that
//! need no index act on each update alone. An expression of such operators is therefore the sum of
//! its value at the restart and its response to later updates. The former is saved where an operator
//! that needs an index, or another scope, reads the expression. The latter is computed by dropping
//! earlier updates where the expression begins. Rows that a timed `join_function` has moved to a
//! time after the restart are in neither part. They are saved apart, each with the time it is due.
//!
//! `half_join` also reports the time of the row it finds. DDIR compacts such times as it runs, so
//! they are not reproducible for a row that is older than the time carried by the stream.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::anyhow;
use corgi::Shape;
use interactive::ir::LinearOp;
use interactive::lower::lower_tree_at_width;
use interactive::parse::pipe;
use interactive::scope_ir::{
    Export, Import, InputId, Item, Node, Program, Ref, Scope, ScopeKind, Source,
};
use interactive::shapes::{self, CollShape, ItemShapes, ScopeShapes};

use crate::value::ColumnShapes;

/// Persist times are scalar, so a program's root time has one coordinate.
const ROOT_WIDTH: usize = 1;

/// A collection whose contents live in the state shard.
#[derive(Clone, Debug)]
pub struct Saved {
    /// The input that takes the contents after a restart, and the output that reports them.
    pub name: String,
    pub shape: ColumnShapes,
    /// Whether the restored contents hold for the restart time only.
    pub momentary: bool,
}

#[derive(Debug)]
pub struct Prepared {
    pub program: Program,
    /// The inputs the program declares, without those of `saved`.
    pub inputs: BTreeMap<String, ColumnShapes>,
    /// The outputs the program declares, without those of `saved`.
    pub outputs: BTreeMap<String, ColumnShapes>,
    pub saved: Vec<Saved>,
    /// How many times before `as_of` the program must begin to be right from `as_of` on.
    pub lookback: u64,
}

/// The times that a restarted program runs through before it does anything new.
#[derive(Clone, Copy, Debug)]
pub struct Replay {
    /// The time of the snapshot.
    pub begin: u64,
    /// The time to resume from.
    pub as_of: u64,
}

/// Parses `source` and rewrites it to resume after `replay`, or to start afresh.
///
/// Only the program depends on `replay`. The rest is the same at each start.
pub fn prepare(source: &str, replay: Option<Replay>) -> Result<Prepared, anyhow::Error> {
    let mut program = parse(source)?;
    let outputs = interactive::validate::validate(&program, &|_| None)
        .map_err(|problems| anyhow!("invalid program: {}", problems.join("; ")))?
        .outputs()
        .map(|(name, shape)| (name.to_string(), shapes::columns(&shape)))
        .collect();
    let inputs = program
        .root
        .imports
        .iter()
        .filter_map(|import| match (&import.from, &import.shape) {
            (Source::Input(id), Some(shape)) => Some((id.label(), shapes::columns(shape))),
            _ => None,
        })
        .collect();

    split_chains(&mut program.root);
    let (inferred, _) = shapes::infer(&program, &|_| None);
    // Pick names that the program cannot already use.
    let mut prefix = "saved".to_string();
    while source.contains(&prefix) {
        prefix.push('_');
    }
    let mut rewrite = Rewrite {
        begin: replay.map_or(Ok(-1), |replay| i64::try_from(replay.begin))?,
        after: replay.map_or(Ok(-1), |replay| i64::try_from(replay.as_of))?,
        prefix,
        saved: vec![],
        next_time: next_time()?,
    };
    let depths = vec![0; program.root.imports.len()];
    let (mut root, lookback) = rewrite.scope(program.root, &inferred, ROOT_WIDTH, depths)?;
    for import in &mut root.imports {
        if matches!(import.from, Source::Parent(_)) {
            import.from = Source::Input(InputId::Name(import.name.clone()));
        }
    }
    Ok(Prepared {
        program: Program::new(root, ROOT_WIDTH),
        inputs,
        outputs,
        saved: rewrite.saved,
        lookback,
    })
}

/// The operator that moves each lifted row to the time after its own.
fn next_time() -> Result<LinearOp, anyhow::Error> {
    let source = "input i : (int, int); let o = i | delay((_, (_, (t))) -> ((t, 1) add));";
    match parse(source)?.root.items.pop() {
        Some(Item::Op(Node::Linear { mut ops, .. })) if ops.len() == 1 => Ok(ops.remove(0)),
        other => Err(anyhow!("a delay became {other:?}")),
    }
}

pub fn parse(source: &str) -> Result<Program, anyhow::Error> {
    // The parser only finds functions that are there before it runs.
    crate::functions::register();
    // The parser reports syntax errors by panicking.
    let parse = || lower_tree_at_width(pipe::parse(source), [], ROOT_WIDTH);
    mz_ore::panic::catch_unwind_str(parse)
        .map_err(|e| anyhow!("{e}"))?
        .map_err(|e| anyhow!(e))
}

/// Gives each operator of a chain its own node, and so its own inferred shape, if any is timed.
fn split_chains(scope: &mut Scope) {
    let mut items = vec![];
    let mut moved = vec![];
    for mut item in std::mem::take(&mut scope.items) {
        for_each_ref(&mut item, &mut |r| relocate(r, &moved));
        match item {
            Item::Op(Node::Linear { mut input, ops }) if ops.iter().any(is_timed) => {
                for op in ops {
                    let ops = vec![op];
                    items.push(Item::Op(Node::Linear { input, ops }));
                    input = Ref::Local(items.len() - 1);
                }
            }
            Item::Sub(mut child) => {
                split_chains(&mut child);
                items.push(Item::Sub(child));
            }
            item @ Item::Op(_) => items.push(item),
        }
        moved.push(items.len() - 1);
    }
    scope.items = items;
    for bind in &mut scope.binds {
        relocate(&mut bind.value, &moved);
    }
    for export in &mut scope.exports {
        relocate(&mut export.value, &moved);
    }
    // These describe the items for people only.
    scope.labels.clear();
    scope.names.clear();
}

fn is_timed(op: &LinearOp) -> bool {
    matches!(op, LinearOp::Lift | LinearOp::JoinFunction(_))
}

fn relocate(r: &mut Ref, moved: &[usize]) {
    if let Ref::Local(i) | Ref::ChildExport(i, _) = r {
        *i = moved[*i];
    }
}

fn for_each_ref(item: &mut Item, f: &mut dyn FnMut(&mut Ref)) {
    match item {
        Item::Op(
            Node::Linear { input, .. }
            | Node::Inspect { input, .. }
            | Node::Reduce { input, .. }
            | Node::Arrange(input),
        ) => f(input),
        Item::Op(Node::Concat(inputs)) => inputs.iter_mut().for_each(f),
        Item::Op(Node::Join { left, right, .. }) => {
            f(left);
            f(right);
        }
        Item::Op(Node::HalfJoin {
            stream,
            arrangement,
            ..
        }) => {
            f(stream);
            f(arrangement);
        }
        Item::Sub(child) => {
            for import in &mut child.imports {
                if let Source::Parent(r) = &mut import.from {
                    f(r);
                }
            }
        }
    }
}

struct Rewrite {
    /// The time to resume from. Whatever the program does up to then is not new.
    after: i64,
    /// The time of the snapshot.
    begin: i64,
    prefix: String,
    saved: Vec<Saved>,
    next_time: LinearOp,
}

/// The pulses in a scope, by its items' indexes.
#[derive(Default)]
struct Pulses {
    /// For each sum, the collections whose pulse it has, with the two inputs that make the pulse.
    sums: BTreeMap<usize, Vec<(Ref, [Ref; 2])>>,
    /// Items that are of no use outside of a pulse.
    parts: BTreeSet<usize>,
}

impl Pulses {
    fn find(scope: &Scope, next_time: &LinearOp) -> Self {
        // The input of an item that is just this operator.
        let input_of = |r: &Ref, op: &LinearOp| match r {
            Ref::Local(i) => match &scope.items[*i] {
                Item::Op(Node::Linear { input, ops }) if ops.as_slice() == [op.clone()] => {
                    Some(input.clone())
                }
                _ => None,
            },
            _ => None,
        };
        let mut found = Pulses::default();
        let mut uses = BTreeMap::<usize, usize>::new();
        let mut count = |r: &mut Ref| {
            if let Ref::Local(i) | Ref::ChildExport(i, _) = r {
                *uses.entry(*i).or_default() += 1;
            }
        };
        for item in &scope.items {
            for_each_ref(&mut item.clone(), &mut count);
        }
        for bind in &scope.binds {
            count(&mut bind.value.clone());
        }
        for export in &scope.exports {
            count(&mut export.value.clone());
        }
        for (at, item) in scope.items.iter().enumerate() {
            let Item::Op(Node::Concat(inputs)) = item else {
                continue;
            };
            let mut left = inputs.clone();
            for negated in inputs {
                let Some(delayed) = input_of(negated, &LinearOp::Negate) else {
                    continue;
                };
                let Some(lifted) = input_of(&delayed, next_time) else {
                    continue;
                };
                let Some(of) = input_of(&lifted, &LinearOp::Lift) else {
                    continue;
                };
                if !left.contains(&lifted) || !left.contains(negated) {
                    continue;
                }
                for part in [negated, &lifted] {
                    let i = left.iter().position(|r| r == part);
                    left.remove(i.expect("an input of the sum"));
                    if let Ref::Local(i) = part {
                        *uses.get_mut(i).expect("used here") -= 1;
                    }
                }
                if let Ref::Local(i) | Ref::ChildExport(i, _) = &of {
                    *uses.entry(*i).or_default() += 1;
                }
                let pulse = (of, [negated.clone(), lifted]);
                found.sums.entry(at).or_default().push(pulse);
            }
        }
        // An operator that only a useless one reads is useless too, and comes before it.
        for (i, item) in scope.items.iter().enumerate().rev() {
            let linear = matches!(item, Item::Op(Node::Linear { .. }));
            if linear && uses.get(&i) == Some(&0) {
                found.parts.insert(i);
                for_each_ref(&mut item.clone(), &mut |r| {
                    if let Ref::Local(i) = r {
                        *uses.get_mut(i).expect("used here") -= 1;
                    }
                });
            }
        }
        found
    }
}

/// What an item of the original scope became.
enum Rewritten {
    /// The same collection.
    Whole(Ref),
    /// The response of a timed collection to updates after the restart, and once something has
    /// needed it, the whole collection.
    Timed { later: Ref, whole: Option<Ref> },
    /// Nothing, since only pulses read it.
    Unused,
}

/// A scope under construction.
struct Builder<'a> {
    rewrite: &'a mut Rewrite,
    shapes: &'a ScopeShapes,
    /// The number of coordinates in this scope's times.
    width: usize,
    imports: Vec<Import>,
    items: Vec<Item>,
    exports: Vec<Export>,
    done: Vec<Rewritten>,
    /// The saved variables, with their restored contents.
    vars: BTreeMap<usize, Ref>,
    /// The later updates of collections that are not timed.
    gates: Vec<(Ref, Ref)>,
    pulses: Pulses,
    /// How many pulses in a row each import and item depends on.
    import_depths: Vec<u64>,
    depths: Vec<u64>,
}

impl Rewrite {
    /// Rewrites one scope, whose time has `width` coordinates.
    ///
    /// Imports and exports are only ever added at the end. An added import has a placeholder source,
    /// for the parent to replace by an import of its own with the same name.
    ///
    /// Also returns the largest number of pulses in a row that anything in the scope depends on.
    fn scope(
        &mut self,
        scope: Scope,
        shapes: &ScopeShapes,
        width: usize,
        import_depths: Vec<u64>,
    ) -> Result<(Scope, u64), anyhow::Error> {
        let pulses = match width {
            ROOT_WIDTH => Pulses::find(&scope, &self.next_time),
            _ => Pulses::default(),
        };
        let mut builder = Builder {
            rewrite: self,
            shapes,
            width,
            imports: scope.imports,
            items: vec![],
            exports: vec![],
            done: vec![],
            vars: BTreeMap::new(),
            gates: vec![],
            pulses,
            import_depths,
            depths: vec![],
        };
        // A loop's variables start empty at each time.
        if width == ROOT_WIDTH {
            for var in 0..scope.vars.len() {
                let shape = known(&shapes.vars[var])?;
                let restored = builder.restore_contents(shape, true)?;
                let whole = builder.push(Node::Concat(vec![Ref::Var(var), restored.contents]));
                builder.save_contents(&restored.name, &whole, shape)?;
                builder.vars.insert(var, whole);
            }
        }
        for (i, item) in scope.items.into_iter().enumerate() {
            let depth = builder.item_depth(i, &item);
            builder.depths.push(depth);
            let done = builder.item(i, item)?;
            builder.done.push(done);
        }
        let mut exports = scope.exports;
        for export in &mut exports {
            export.value = builder.whole(&export.value)?;
        }
        let mut binds = scope.binds;
        for bind in &mut binds {
            bind.value = builder.whole(&bind.value)?;
            let after = builder.rewrite.after;
            if width == ROOT_WIDTH && after >= 0 {
                // The saved history has the variable's contents up to `after`.
                bind.value = builder.apply(
                    bind.value.clone(),
                    &format!("map(x -> (x, ())) | delay((_, _) -> ({after})) | map((x, _) -> x)"),
                )?;
            }
        }
        exports.append(&mut builder.exports);
        let mut out = Scope::new(scope.kind, scope.name);
        out.imports = builder.imports;
        out.vars = scope.vars;
        out.items = builder.items;
        out.binds = binds;
        out.exports = exports;
        let depths = builder.import_depths.iter().chain(&builder.depths);
        Ok((out, depths.copied().max().unwrap_or(0)))
    }
}

struct Restored {
    name: String,
    contents: Ref,
}

impl Builder<'_> {
    fn item(&mut self, index: usize, item: Item) -> Result<Rewritten, anyhow::Error> {
        if self.pulses.parts.contains(&index) {
            return Ok(Rewritten::Unused);
        }
        let later = match item {
            Item::Op(Node::Linear { input, ops }) => match ops.as_slice() {
                [LinearOp::JoinFunction(function)] if self.is_timed(&input) => {
                    let input = self.later(&input)?;
                    let ops = vec![LinearOp::FlatMap(function.clone())];
                    let moves = self.push(Node::Linear { input, ops });
                    let shape = self.shape(index)?.clone();
                    self.delay(moves, &shape)?
                }
                ops if ops.contains(&LinearOp::Lift) || self.is_timed(&input) => {
                    let input = self.later(&input)?;
                    let ops = ops.to_vec();
                    self.push(Node::Linear { input, ops })
                }
                _ => {
                    let input = self.whole(&input)?;
                    return Ok(Rewritten::Whole(self.push(Node::Linear { input, ops })));
                }
            },
            Item::Op(Node::Concat(mut inputs)) => {
                let mut pulses = vec![];
                for (of, parts) in self.pulses.sums.remove(&index).unwrap_or_default() {
                    for part in parts {
                        let i = inputs.iter().position(|r| *r == part);
                        inputs.remove(i.expect("an input of the sum"));
                    }
                    pulses.push(self.pulse(&of)?);
                }
                let timed = inputs.iter().any(|r| self.is_timed(r));
                let inputs = inputs.iter().map(|r| match timed {
                    true => self.later(r),
                    false => self.whole(r),
                });
                let mut inputs = inputs.collect::<Result<Vec<_>, _>>()?;
                for pulse in pulses {
                    inputs.push(if timed { self.gate(pulse)? } else { pulse });
                }
                let sum = self.push(Node::Concat(inputs));
                if !timed {
                    return Ok(Rewritten::Whole(sum));
                }
                sum
            }
            Item::Op(Node::Inspect { input, label }) if self.is_timed(&input) => {
                let input = self.later(&input)?;
                self.push(Node::Inspect { input, label })
            }
            Item::Op(Node::HalfJoin {
                stream,
                arrangement,
                strict,
                projection,
            }) => {
                let stream = self.later(&stream)?;
                let arrangement = self.whole(&arrangement)?;
                self.push(Node::HalfJoin {
                    stream,
                    arrangement,
                    strict,
                    projection,
                })
            }
            Item::Sub(child) => return self.child(index, child),
            mut item @ Item::Op(_) => {
                let mut result = Ok(());
                for_each_ref(&mut item, &mut |r| match self.whole(r) {
                    Ok(whole) => *r = whole,
                    Err(e) => result = Err(e),
                });
                result?;
                self.items.push(item);
                return Ok(Rewritten::Whole(Ref::Local(self.items.len() - 1)));
            }
        };
        Ok(Rewritten::Timed { later, whole: None })
    }

    /// The changes at the current time to `of`.
    fn pulse(&mut self, of: &Ref) -> Result<Ref, anyhow::Error> {
        let input = self.whole(of)?;
        // The snapshot's rows did not all change when it was taken. Left out, they cannot start
        // work that the program never did, such as a loop that does not end.
        let begin = self.rewrite.begin;
        let ops = vec![LinearOp::Lift];
        let mut lifted = self.push(Node::Linear { input, ops });
        if begin >= 0 {
            lifted = self.apply(lifted, &format!("filter((_, (_, (t))) -> (t, {begin}) gt)"))?;
        }
        let ops = vec![self.rewrite.next_time.clone(), LinearOp::Negate];
        let input = lifted.clone();
        let ended = self.push(Node::Linear { input, ops });
        Ok(self.push(Node::Concat(vec![lifted, ended])))
    }

    fn depth(&self, r: &Ref) -> u64 {
        match r {
            Ref::Import(i) => self.import_depths[*i],
            Ref::Local(i) | Ref::ChildExport(i, _) => self.depths[*i],
            // Its history is saved.
            Ref::Var(_) if self.width == ROOT_WIDTH => 0,
            // A loop has no pulses of its own.
            Ref::Var(_) => self.import_depths.iter().copied().max().unwrap_or(0),
        }
    }

    fn item_depth(&self, index: usize, item: &Item) -> u64 {
        let mut depth = 0;
        for_each_ref(&mut item.clone(), &mut |r| depth = depth.max(self.depth(r)));
        let pulses = self.pulses.sums.get(&index).into_iter().flatten();
        let pulses = pulses.map(|(of, _)| self.depth(of) + 1);
        pulses.fold(depth, u64::max)
    }

    fn child(&mut self, index: usize, mut child: Scope) -> Result<Rewritten, anyhow::Error> {
        let ItemShapes::Sub(shapes) = &self.shapes.items[index] else {
            unreachable!("shapes follow the program");
        };
        let mut depths = vec![];
        for import in &mut child.imports {
            depths.push(match &mut import.from {
                Source::Parent(r) => {
                    let depth = self.depth(r);
                    *r = self.whole(r)?;
                    depth
                }
                _ => 0,
            });
        }
        let width = self.width + usize::from(child.kind == ScopeKind::Loop);
        let (imports, exports) = (child.imports.len(), child.exports.len());
        let (mut child, depth) = self.rewrite.scope(child, shapes, width, depths)?;
        self.depths[index] = self.depths[index].max(depth);
        for import in &mut child.imports[imports..] {
            import.from = Source::Parent(self.import(&import.name, import.shape.clone()));
        }
        let at = self.items.len();
        for (i, export) in child.exports.iter().enumerate().skip(exports) {
            self.exports.push(Export {
                name: export.name.clone(),
                value: Ref::ChildExport(at, i),
                shape: None,
            });
        }
        self.items.push(Item::Sub(child));
        Ok(Rewritten::Whole(Ref::Local(at)))
    }

    /// Moves rows to their times, given the `(row, time, diff)` that a `join_function` asks for.
    fn delay(&mut self, moves: Ref, shape: &CollShape) -> Result<Ref, anyhow::Error> {
        // A move cannot go back in time, so a row is due at the later of the two in each coordinate.
        let due = self.times("d");
        let now = self.times("t");
        let latest: Vec<_> = (0..self.width)
            .map(|i| format!("(d{i}, t{i}) max"))
            .collect();
        let latest = latest.join(", ");
        let moves = self.apply(
            moves,
            &format!(
                "map((r, d, n) -> ((r, d), n)) | lift \
                 | map(((r, {due}), (n, {now})) -> ((r, ({latest})), n)) | scale"
            ),
        )?;
        let shape = CollShape {
            row: Shape::Prod(vec![
                shape.row.clone(),
                Shape::Prod(vec![Shape::Int; self.width]),
            ]),
            ..shape.clone()
        };
        let restored = self.restore(&shape, false)?;
        let moves = self.push(Node::Concat(vec![moves, restored.contents]));
        let arrived = self.apply(moves.clone(), "delay((_, d) -> d)")?;
        let negated = self.push(Node::Linear {
            input: arrived.clone(),
            ops: vec![LinearOp::Negate],
        });
        let pending = self.push(Node::Concat(vec![moves, negated]));
        self.save(&restored.name, pending, &shape)?;
        self.apply(arrived, "map((r, _) -> r)")
    }

    fn shape(&self, index: usize) -> Result<&CollShape, anyhow::Error> {
        match &self.shapes.items[index] {
            ItemShapes::Op(shape) => known(shape),
            ItemShapes::Sub(_) => unreachable!("a scope is not a collection"),
        }
    }

    fn is_timed(&self, r: &Ref) -> bool {
        matches!(r, Ref::Local(i) if matches!(self.done[*i], Rewritten::Timed { .. }))
    }

    /// The collection that `r` was in the original scope.
    fn whole(&mut self, r: &Ref) -> Result<Ref, anyhow::Error> {
        let index = match r {
            Ref::Import(_) => return Ok(r.clone()),
            Ref::Var(var) => return Ok(self.vars.get(var).unwrap_or(r).clone()),
            Ref::Local(i) | Ref::ChildExport(i, _) => *i,
        };
        let later = match (&self.done[index], r) {
            (Rewritten::Whole(Ref::Local(at)), Ref::ChildExport(_, export)) => {
                return Ok(Ref::ChildExport(*at, *export));
            }
            (Rewritten::Whole(whole), _) => return Ok(whole.clone()),
            (Rewritten::Timed { whole: Some(r), .. }, _) => return Ok(r.clone()),
            (Rewritten::Timed { later, .. }, _) => later.clone(),
            (Rewritten::Unused, _) => unreachable!("only pulses read it"),
        };
        let shape = self.shapes.of(r);
        let shape = known(&shape)?;
        let restored = self.restore_contents(shape, false)?;
        let whole = self.push(Node::Concat(vec![later.clone(), restored.contents]));
        self.save_contents(&restored.name, &whole, shape)?;
        self.done[index] = Rewritten::Timed {
            later,
            whole: Some(whole.clone()),
        };
        Ok(whole)
    }

    /// The updates after the restart of the collection that `r` was in the original scope.
    fn later(&mut self, r: &Ref) -> Result<Ref, anyhow::Error> {
        if let Ref::Local(i) = r {
            if let Rewritten::Timed { later, .. } = &self.done[*i] {
                return Ok(later.clone());
            }
        }
        let whole = self.whole(r)?;
        self.gate(whole)
    }

    /// The updates after the restart of a collection in the new scope.
    fn gate(&mut self, whole: Ref) -> Result<Ref, anyhow::Error> {
        if let Some((_, gate)) = self.gates.iter().find(|(r, _)| *r == whole) {
            return Ok(gate.clone());
        }
        let time = self.times("t");
        let after = self.rewrite.after;
        let gate = self.apply(
            whole.clone(),
            &format!(
                "map(x -> (x, ())) | lift | filter((_, (_, {time})) -> (t0, {after}) gt) \
                 | map((x, _) -> x)"
            ),
        )?;
        self.gates.push((whole, gate.clone()));
        Ok(gate)
    }

    /// Reports a collection's rows, each with the loop rounds it appears at.
    fn save_contents(
        &mut self,
        name: &str,
        contents: &Ref,
        shape: &CollShape,
    ) -> Result<(), anyhow::Error> {
        let rounds = self.rounds();
        let time = self.times("t");
        let rows = if self.width == ROOT_WIDTH {
            self.apply(contents.clone(), "map(x -> (x, ()))")?
        } else {
            self.apply(
                contents.clone(),
                &format!("map(x -> (x, ())) | lift | map((x, (_, {time})) -> (x, {rounds}))"),
            )?
        };
        self.save(name, rows, &self.contents_shape(shape))
    }

    /// Takes back what [`Builder::save_contents`] reports.
    fn restore_contents(
        &mut self,
        shape: &CollShape,
        momentary: bool,
    ) -> Result<Restored, anyhow::Error> {
        let shape = self.contents_shape(shape);
        let Restored { name, contents } = self.restore(&shape, momentary)?;
        let contents = if self.width == ROOT_WIDTH {
            self.apply(contents, "map((x, _) -> x)")?
        } else {
            let rounds: Vec<_> = (1..self.width).map(|i| format!("t{i}")).collect();
            let rounds = rounds.join(", ");
            self.apply(
                contents,
                &format!("delay((_, ({rounds})) -> (0, {rounds})) | map((x, _) -> x)"),
            )?
        };
        Ok(Restored { name, contents })
    }

    fn contents_shape(&self, shape: &CollShape) -> CollShape {
        let rounds = match self.width - ROOT_WIDTH {
            0 => Shape::Unit,
            loops => Shape::Prod(vec![Shape::Int; loops]),
        };
        CollShape {
            row: Shape::Prod(vec![shape.row.clone(), rounds]),
            ..shape.clone()
        }
    }

    /// Reports a collection of pairs. The state shard has integer diffs, so others become values.
    fn save(&mut self, name: &str, pairs: Ref, shape: &CollShape) -> Result<(), anyhow::Error> {
        let value = if shape.diff == Shape::Int {
            pairs
        } else {
            self.apply(pairs, "count")?
        };
        self.exports.push(Export {
            name: name.into(),
            value,
            shape: None,
        });
        Ok(())
    }

    /// Takes back what [`Builder::save`] reports.
    fn restore(&mut self, shape: &CollShape, momentary: bool) -> Result<Restored, anyhow::Error> {
        let row = if shape.diff == Shape::Int {
            shape.row.clone()
        } else {
            Shape::Prod(vec![shape.row.clone(), shape.diff.clone()])
        };
        let name = format!("{}{}", self.rewrite.prefix, self.rewrite.saved.len());
        self.rewrite.saved.push(Saved {
            name: name.clone(),
            shape: shapes::columns(&row),
            momentary,
        });
        let mut contents = self.import(&name, Some(row));
        if shape.diff != Shape::Int {
            contents = self.apply(contents, "scale")?;
        }
        Ok(Restored { name, contents })
    }

    fn import(&mut self, name: &str, shape: Option<Shape>) -> Ref {
        self.imports.push(Import {
            name: name.into(),
            from: Source::Parent(Ref::Import(usize::MAX)),
            shape,
        });
        Ref::Import(self.imports.len() - 1)
    }

    fn push(&mut self, node: Node) -> Ref {
        self.items.push(Item::Op(node));
        Ref::Local(self.items.len() - 1)
    }

    /// Adds a pipeline of operators, written in DDIR, that reads `input`.
    fn apply(&mut self, input: Ref, pipeline: &str) -> Result<Ref, anyhow::Error> {
        // Lowering looks at neither this shape nor the time's width.
        let program = parse(&format!("input i : (int, int); let o = i | {pipeline};"))?;
        let base = self.items.len();
        let locate = |r: &mut Ref| match r {
            Ref::Import(_) => *r = input.clone(),
            Ref::Local(i) => *i += base,
            Ref::Var(_) | Ref::ChildExport(..) => unreachable!("a pipeline has one scope"),
        };
        for mut item in program.root.items {
            for_each_ref(&mut item, &mut { locate });
            self.items.push(item);
        }
        Ok(Ref::Local(self.items.len() - 1))
    }

    /// A pattern that names each coordinate of a time.
    fn times(&self, name: &str) -> String {
        let names: Vec<_> = (0..self.width).map(|i| format!("{name}{i}")).collect();
        format!("({})", names.join(", "))
    }

    fn rounds(&self) -> String {
        let names: Vec<_> = (1..self.width).map(|i| format!("t{i}")).collect();
        format!("({})", names.join(", "))
    }
}

fn known(shape: &Option<CollShape>) -> Result<&CollShape, anyhow::Error> {
    shape
        .as_ref()
        .ok_or_else(|| anyhow!("a collection in the program has no shape"))
}
