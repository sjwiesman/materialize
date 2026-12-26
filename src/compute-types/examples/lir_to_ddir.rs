// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Exploration: translate an LIR plan to a DDIR program (`.ddp` text).
//!
//! Reads `{"explain": <EXPLAIN PHYSICAL PLAN AS JSON>, "relations": {"u1": [type, ..]}}` on stdin,
//! where a type is a serialized `ReprColumnType`. Writes `{"ddp", "inputs", "unsupported"}`.
//! See `doc/developer/design/20261226_lir_to_ddir.md`.
//!
//! # Encoding
//!
//! A row is a tuple of its columns. A nullable column is `(is_null, value)`, with the value
//! zeroed when null so that equal datums have equal encodings. Key columns are always encoded
//! as nullable, because the two sides of a join may disagree about nullability and DDIR
//! requires them to have the same shape.
//!
//! An error is a nonzero integer. Every fallible operator is emitted twice, once for its rows
//! and once for its errors. Infallible operators have no error path at all.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::Read as _;

use mz_compute_types::plan::join::{JoinClosure, JoinPlan};
use mz_compute_types::plan::reduce::{
    BasicPlan, HierarchicalPlan, KeyValPlan, LirAggregateExpr, ReducePlan,
};
use mz_compute_types::plan::scalar::{LirScalarExpr, mfp_mir_to_lir_plan};
use mz_compute_types::plan::threshold::ThresholdPlan;
use mz_compute_types::plan::top_k::TopKPlan;
use mz_compute_types::plan::{AvailableCollections, GetPlan, LirRelationExpr, LirRelationNode};
use mz_expr::{
    AggregateFunc, ColumnOrder, Id, LocalId, MapFilterProject, MfpPlan, SafeMfpPlan, TableFunc,
    permutation_for_arrangement,
};
use mz_repr::{Datum, Diff, ReprColumnType, ReprScalarType, StableRow, Timestamp};
use serde_json::{Value, json};

/// A column's type. `ty` is `None` where LIR does not determine it, as for a `NULL` in a
/// `Constant`, whose rows carry no types.
#[derive(Clone, Debug, PartialEq)]
struct Col {
    ty: Option<ReprScalarType>,
    nullable: bool,
}

impl Col {
    fn new(ty: ReprScalarType, nullable: bool) -> Self {
        let ty = Some(ty);
        Col { ty, nullable }
    }
    fn nullable(&self) -> Self {
        let ty = self.ty.clone();
        Col { ty, nullable: true }
    }
    fn repr(&self) -> ReprColumnType {
        ReprColumnType {
            scalar_type: self.ty.clone().unwrap_or(ReprScalarType::Int64),
            nullable: self.nullable,
        }
    }
    fn is_list(&self) -> bool {
        matches!(
            self.ty,
            Some(ReprScalarType::String | ReprScalarType::Bytes)
        )
    }
    fn is_float(&self) -> bool {
        matches!(
            self.ty,
            Some(ReprScalarType::Float32 | ReprScalarType::Float64)
        )
    }
    fn zero(&self) -> &'static str {
        match () {
            _ if self.is_list() => "\"\"",
            _ if self.is_float() => "0.0",
            _ => "0",
        }
    }
    fn shape(&self) -> String {
        let base = match () {
            _ if self.is_list() => "List(int)",
            _ if self.is_float() => "float",
            _ => "int",
        };
        match self.nullable {
            true => format!("(int, {base})"),
            false => base.into(),
        }
    }
}

fn nullable(cols: &[Col]) -> Vec<Col> {
    cols.iter().map(Col::nullable).collect()
}

fn shape(cols: &[Col]) -> String {
    tuple(cols.iter().map(Col::shape))
}

fn tuple(parts: impl IntoIterator<Item = String>) -> String {
    format!("({})", parts.into_iter().collect::<Vec<_>>().join(", "))
}

/// The least type both sides can be coerced to.
fn unify(a: &[Col], b: &[Col]) -> Vec<Col> {
    let col = |(a, b): (&Col, &Col)| Col {
        ty: a.ty.clone().or_else(|| b.ty.clone()),
        nullable: a.nullable || b.nullable,
    };
    a.iter().zip(b).map(col).collect()
}

/// A scalar bound to names in a lambda under construction.
#[derive(Clone)]
struct Val {
    v: String,
    /// An `int` that is nonzero when the value is null. `None` when it cannot be.
    null: Option<String>,
    /// An `int` that is nonzero when evaluation failed. `None` when it cannot.
    err: Option<String>,
    col: Col,
}

/// Builds a lambda body as a chain of `let`s. Naming every step avoids parentheses, which in
/// corgi build one-field tuples and do not group.
#[derive(Default)]
struct Body {
    text: String,
    next: usize,
}

/// A row as it leaves a [`Body`]: its columns, whether it survives, and its error if any.
struct RowOut {
    cols: Vec<Val>,
    keep: Option<String>,
    err: Option<String>,
}

impl Body {
    fn bind(&mut self, expr: impl std::fmt::Display) -> String {
        let name = format!("x{}", self.next);
        self.next += 1;
        write!(self.text, "let {name} = {expr} in ").unwrap();
        name
    }
    /// Read `cols` out of the tuple at `path`.
    fn read(&mut self, path: &str, cols: &[Col]) -> Vec<Val> {
        let mut out = Vec::new();
        for (i, col) in cols.iter().enumerate() {
            let (v, null) = match col.nullable {
                true => (format!("{path}.{i}.1"), Some(format!("{path}.{i}.0"))),
                false => (format!("{path}.{i}"), None),
            };
            let col = col.clone();
            out.push(Val {
                v,
                null,
                err: None,
                col,
            });
        }
        out
    }
    /// The column's encoding at the type `to`.
    fn encode(&mut self, val: &Val, to: &Col) -> String {
        match (&val.null, to.nullable) {
            // A null whose type was unknown where it was made is given its zero here.
            (Some(n), true) if val.col.ty.is_none() => format!("({n}, {})", to.zero()),
            (Some(n), true) => format!("({n}, {})", val.v),
            (None, true) => format!("(0, {})", val.v),
            (_, false) => val.v.clone(),
        }
    }
    fn encode_row(&mut self, vals: &[Val], to: &[Col]) -> String {
        tuple(
            vals.iter()
                .zip(to)
                .map(|(v, c)| self.encode(v, c))
                .collect::<Vec<_>>(),
        )
    }
    fn or(&mut self, a: Option<String>, b: Option<String>) -> Option<String> {
        match (a, b) {
            (Some(a), Some(b)) => Some(self.bind(format!("({a}, {b}) or"))),
            (a, b) => a.or(b),
        }
    }
    /// The first of two errors.
    fn first(&mut self, a: Option<String>, b: Option<String>) -> Option<String> {
        match (a, b) {
            (Some(a), Some(b)) => Some(self.bind(format!("({a}, {a}, {b}) select"))),
            (a, b) => a.or(b),
        }
    }
    fn not(&mut self, a: &str) -> String {
        self.bind(format!("({a}, 0) eq"))
    }
    fn and(&mut self, a: Option<String>, b: String) -> String {
        match a {
            Some(a) => self.bind(format!("({a}, {b}) and")),
            None => b,
        }
    }
    /// Finish a null-propagating call: errors of arguments come first, then nulls, then
    /// the call's own error.
    fn call(&mut self, args: &[Val], v: String, own: Option<String>, col: Col) -> Val {
        let mut null = None;
        let mut err = None;
        for arg in args {
            null = self.or(null, arg.null.clone());
            err = self.first(err, arg.err.clone());
        }
        let own = match (&null, own) {
            (Some(n), Some(e)) => Some(self.bind(format!("({n}, 0, {e}) select"))),
            (_, own) => own,
        };
        let err = self.first(err, own);
        let v = match &null {
            Some(n) => self.bind(format!("({n}, {}, {v}) select", col.zero())),
            None => v,
        };
        let nullable = null.is_some();
        Val {
            v,
            null,
            err,
            col: Col { nullable, ..col },
        }
    }
}

/// An arrangement: its name, and the types of its key and value columns.
#[derive(Clone, Debug)]
struct Arr {
    key: Vec<LirScalarExpr>,
    name: String,
    key_cols: Vec<Col>,
    val_cols: Vec<Col>,
    permutation: Vec<usize>,
}

/// A collection in the forms in which it is available, as the renderer's `CollectionBundle`.
#[derive(Clone, Debug)]
struct Bundle {
    cols: Vec<Col>,
    raw: Option<String>,
    arranged: Vec<Arr>,
}

/// Why a subplan has no translation yet.
enum Defer {
    /// It reads a recursive binding whose type is not known yet.
    Untyped,
    /// It is a constant with no rows, whose column types LIR does not record.
    Empty,
}

type Tr<T> = Result<T, Defer>;

/// A program input the host must feed or bind.
#[derive(Clone)]
struct Input {
    label: String,
    spec: Value,
}

struct Translator {
    /// The types of the relations a plan can import, by global id.
    relations: BTreeMap<String, Vec<Col>>,
    /// The operators pushed into source imports.
    source_ops: BTreeMap<String, MfpPlan<LirScalarExpr>>,
    globals: BTreeMap<String, Bundle>,
    locals: BTreeMap<LocalId, Option<Bundle>>,
    /// Statements by open scope, innermost last, and the error collections of each.
    scopes: Vec<(Vec<String>, Vec<String>)>,
    inputs: Vec<Input>,
    unsupported: BTreeMap<String, usize>,
    names: usize,
}

fn local(id: &LocalId) -> String {
    format!("{id}")
}

/// The variant name of an externally tagged enum, for matching functions by name.
fn tag(x: &impl serde::Serialize) -> String {
    match serde_json::to_value(x).expect("serializable") {
        Value::String(s) => s,
        Value::Object(m) => m.keys().next().expect("tagged").clone(),
        other => other.to_string(),
    }
}

fn integer_range(ty: &ReprScalarType) -> Option<(i64, i64)> {
    use ReprScalarType::*;
    match ty {
        Int16 => Some((i16::MIN.into(), i16::MAX.into())),
        Int32 => Some((i32::MIN.into(), i32::MAX.into())),
        UInt16 => Some((0, u16::MAX.into())),
        UInt32 => Some((0, u32::MAX.into())),
        _ => None,
    }
}

/// Error codes. A real lowering would use a sum type that carries `EvalError`'s payloads.
const DIVISION_BY_ZERO: i64 = 1;
const OUT_OF_RANGE: i64 = 2;
const LITERAL_ERROR: i64 = 3;
const RECURSION_LIMIT: i64 = 4;
const SUBQUERY_SIZE: i64 = 5;

impl Translator {
    fn fresh(&mut self, stem: &str) -> String {
        self.names += 1;
        format!("{stem}_{}", self.names)
    }
    fn stmt(&mut self, text: String) {
        let indent = "    ".repeat(self.scopes.len() - 1);
        let (stmts, _) = self.scopes.last_mut().expect("open scope");
        stmts.push(format!("{indent}{text}"));
    }
    fn let_(&mut self, stem: &str, expr: String) -> String {
        let name = self.fresh(stem);
        self.stmt(format!("let {name} = {expr};"));
        name
    }
    fn error_from(&mut self, name: String) {
        self.scopes.last_mut().expect("open scope").1.push(name);
    }
    fn unsupported(&mut self, what: String) {
        *self.unsupported.entry(what).or_default() += 1;
    }

    // Scalars.

    fn datum(&mut self, datum: Datum) -> (String, bool) {
        let int = |i: i64| (i.to_string(), false);
        match datum {
            Datum::Null => ("0".into(), true),
            Datum::True => int(1),
            Datum::False => int(0),
            Datum::Int16(i) => int(i.into()),
            Datum::Int32(i) => int(i.into()),
            Datum::Int64(i) => int(i),
            Datum::UInt32(i) => int(i.into()),
            Datum::Float64(f) => (format!("{:?}", f.0), false),
            Datum::MzTimestamp(t) => int(i64::try_from(u64::from(t)).unwrap_or(i64::MAX)),
            Datum::String(s) => {
                let bytes = s
                    .bytes()
                    .map(|b| b.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                (format!("[{bytes}] : List(int)"), false)
            }
            other => {
                let kind = format!("{other:?}");
                let kind = kind.split('(').next().unwrap_or_default().to_string();
                self.unsupported(format!("literal {kind}"));
                ("0".into(), false)
            }
        }
    }

    fn scalar(&mut self, b: &mut Body, cols: &[Val], expr: &LirScalarExpr) -> Val {
        match expr {
            LirScalarExpr::Column(c, _) => cols[*c].clone(),
            LirScalarExpr::Literal(Ok(row), typ) => {
                let (v, null) = self.datum(row.0.unpack_first());
                let col = Col::new(typ.scalar_type.clone(), null);
                let v = if null { col.zero().to_string() } else { v };
                let v = if v.contains(':') { b.bind(v) } else { v };
                Val {
                    v,
                    null: null.then(|| "1".into()),
                    err: None,
                    col,
                }
            }
            LirScalarExpr::Literal(Err(_), typ) => {
                let col = Col::new(typ.scalar_type.clone(), false);
                let (v, err) = (col.zero().into(), Some(LITERAL_ERROR.to_string()));
                Val {
                    v,
                    null: None,
                    err,
                    col,
                }
            }
            LirScalarExpr::CallUnary { func, expr } => {
                let arg = self.scalar(b, cols, expr);
                let out = func.output_type(arg.col.repr());
                self.unary(b, &tag(func), arg, out)
            }
            LirScalarExpr::CallBinary { func, expr1, expr2 } => {
                let args = [self.scalar(b, cols, expr1), self.scalar(b, cols, expr2)];
                let out = func.output_type(&[args[0].col.repr(), args[1].col.repr()]);
                self.binary(b, &tag(func), args, out)
            }
            LirScalarExpr::CallVariadic { func, exprs } => {
                let args: Vec<_> = exprs.iter().map(|e| self.scalar(b, cols, e)).collect();
                let out = func.output_type(args.iter().map(|a| a.col.repr()).collect());
                self.variadic(b, &tag(func), args, out)
            }
            LirScalarExpr::If { cond, then, els } => {
                let c = self.scalar(b, cols, cond);
                let t = self.scalar(b, cols, then);
                let e = self.scalar(b, cols, els);
                // Both arms are evaluated, which is sound because evaluation is total. Only
                // the chosen arm's error counts.
                let test = match &c.null {
                    Some(n) => b.bind(format!("({n}, 0, {}) select", c.v)),
                    None => c.v.clone(),
                };
                let mut pick = |t: Option<String>, e: Option<String>| match (t, e) {
                    (None, None) => None,
                    (t, e) => {
                        let (t, e) = (t.unwrap_or("0".into()), e.unwrap_or("0".into()));
                        Some(b.bind(format!("({test}, {t}, {e}) select")))
                    }
                };
                let null = pick(t.null.clone(), e.null.clone());
                let arm = pick(t.err.clone(), e.err.clone());
                let col = Col {
                    ty: t.col.ty.clone().or(e.col.ty.clone()),
                    nullable: null.is_some(),
                };
                let v = b.bind(format!("({test}, {}, {}) select", t.v, e.v));
                let err = b.first(c.err, arm);
                Val { v, null, err, col }
            }
        }
    }

    fn unary(&mut self, b: &mut Body, name: &str, arg: Val, out: ReprColumnType) -> Val {
        let col = Col::new(out.scalar_type, false);
        let args = std::slice::from_ref(&arg);
        let a = &arg.v;
        match name {
            "IsNull" | "IsTrue" | "IsFalse" => {
                let null = arg.null.clone();
                let test = match name {
                    "IsNull" => None,
                    "IsTrue" => Some(a.clone()),
                    _ => Some(b.not(a)),
                };
                let v = match (test, null) {
                    (None, null) => null.unwrap_or("0".into()),
                    (Some(t), None) => t,
                    (Some(t), Some(n)) => b.bind(format!("({n}, 0, {t}) select")),
                };
                Val {
                    v,
                    null: None,
                    err: arg.err,
                    col,
                }
            }
            "Not" => {
                let v = b.not(a);
                b.call(args, v, None, col)
            }
            "NegInt16" | "NegInt32" | "NegInt64" => {
                let v = b.bind(format!("{a} neg"));
                let own = match integer_range(col.ty.as_ref().expect("typed")) {
                    Some(range) => Some(self.out_of_range(b, &v, range)),
                    None => {
                        let min = b.bind(format!("({a}, {}) eq", i64::MIN));
                        Some(b.bind(format!("({min}, {OUT_OF_RANGE}) mul")))
                    }
                };
                b.call(args, v, own, col)
            }
            // Widening casts, and casts between types that share an encoding.
            "CastInt16ToInt32" | "CastInt16ToInt64" | "CastInt32ToInt64" | "CastBoolToInt32"
            | "CastBoolToInt64" | "CastUint16ToInt32" | "CastUint16ToInt64"
            | "CastUint32ToInt64" => b.call(args, a.clone(), None, col),
            "CastInt64ToInt32" | "CastInt64ToInt16" | "CastInt32ToInt16" => {
                let range = integer_range(col.ty.as_ref().expect("typed")).expect("narrow");
                let own = self.out_of_range(b, a, range);
                b.call(args, a.clone(), Some(own), col)
            }
            "CastInt32ToFloat64" | "CastInt64ToFloat64" => {
                let v = b.bind(format!("{a} to_float"));
                b.call(args, v, None, col)
            }
            "CastInt64ToMzTimestamp" => {
                let own = b.bind(format!("({a}, 0) lt"));
                let own = b.bind(format!("({own}, {OUT_OF_RANGE}) mul"));
                b.call(args, a.clone(), Some(own), col)
            }
            _ => {
                self.unsupported(format!("unary {name}"));
                b.call(args, col.zero().into(), None, col)
            }
        }
    }

    fn out_of_range(&mut self, b: &mut Body, v: &str, (lo, hi): (i64, i64)) -> String {
        let under = b.bind(format!("({v}, {lo}) lt"));
        let over = b.bind(format!("({v}, {hi}) gt"));
        b.bind(format!("(({under}, {over}) or, {OUT_OF_RANGE}) mul"))
    }

    fn binary(&mut self, b: &mut Body, name: &str, args: [Val; 2], out: ReprColumnType) -> Val {
        let col = Col::new(out.scalar_type, false);
        let (x, y) = (args[0].v.clone(), args[1].v.clone());
        let compare = match name {
            "Eq" => Some("eq"),
            "NotEq" => Some("ne"),
            "Lt" => Some("lt"),
            "Lte" => Some("le"),
            "Gt" => Some("gt"),
            "Gte" => Some("ge"),
            _ => None,
        };
        if let Some(op) = compare {
            let v = b.bind(format!("({x}, {y}) {op}"));
            return b.call(&args, v, None, col);
        }
        let split = name.find("Int").or_else(|| name.find("Float"));
        let (op, ty) = name.split_at(split.unwrap_or(name.len()));
        let op = match op {
            "Add" => "add",
            "Sub" => "sub",
            "Mul" => "mul",
            "Div" => "div",
            "Mod" => "rem",
            _ => {
                self.unsupported(format!("binary {name}"));
                return b.call(&args, col.zero().into(), None, col);
            }
        };
        let v = b.bind(format!("({x}, {y}) {op}"));
        let own = match (op, integer_range(col.ty.as_ref().expect("typed"))) {
            // Corgi's floats do not report overflow, and neither do we here.
            _ if ty == "Float64" && op != "div" => None,
            ("div" | "rem", _) => {
                let zero = if ty == "Float64" { "0.0" } else { "0" };
                let zero = b.bind(format!("({y}, {zero}) eq"));
                Some(b.bind(format!("({zero}, {DIVISION_BY_ZERO}) mul")))
            }
            (_, Some(range)) => Some(self.out_of_range(b, &v, range)),
            // A 64-bit sum wrapped if its sign differs from that of both addends.
            ("add", None) => {
                let s = b.bind(format!("((({x}, {v}) xor, ({y}, {v}) xor) and, 0) lt"));
                Some(b.bind(format!("({s}, {OUT_OF_RANGE}) mul")))
            }
            ("sub", None) => {
                let s = b.bind(format!("((({x}, {y}) xor, ({x}, {v}) xor) and, 0) lt"));
                Some(b.bind(format!("({s}, {OUT_OF_RANGE}) mul")))
            }
            _ => {
                let back = b.bind(format!("(({v}, {x}) div, {y}) ne"));
                let nonzero = b.bind(format!("({x}, 0) ne"));
                let s = b.bind(format!("({back}, {nonzero}) and"));
                Some(b.bind(format!("({s}, {OUT_OF_RANGE}) mul")))
            }
        };
        b.call(&args, v, own, col)
    }

    fn variadic(&mut self, b: &mut Body, name: &str, args: Vec<Val>, out: ReprColumnType) -> Val {
        let col = Col::new(out.scalar_type, false);
        match name {
            // An argument that decides the result hides the nulls and errors of the others.
            "And" | "Or" => {
                let decisive = if name == "And" { "0" } else { "1" };
                let (mut decided, mut null, mut err) = (None, None, None);
                for arg in &args {
                    let mut hit = b.bind(format!("({}, {decisive}) eq", arg.v));
                    for flag in [&arg.null, &arg.err].into_iter().flatten() {
                        let clear = b.not(flag);
                        hit = b.bind(format!("({hit}, {clear}) and"));
                    }
                    decided = b.or(decided, Some(hit));
                    null = b.or(null, arg.null.clone());
                    err = b.first(err, arg.err.clone());
                }
                let decided = decided.unwrap_or("0".into());
                let mut unless = |flag: Option<String>| {
                    flag.map(|f| b.bind(format!("({decided}, 0, {f}) select")))
                };
                let (null, err) = (unless(null), unless(err));
                let free = if name == "And" { "1" } else { "0" };
                let mut v = b.bind(format!("({decided}, {decisive}, {free}) select"));
                if let Some(n) = &null {
                    v = b.bind(format!("({n}, 0, {v}) select"));
                }
                let nullable = null.is_some();
                Val {
                    v,
                    null,
                    err,
                    col: Col { nullable, ..col },
                }
            }
            "Coalesce" => {
                let mut rest: Option<Val> = None;
                for arg in args.into_iter().rev() {
                    let Some(r) = rest.take() else {
                        rest = Some(arg);
                        continue;
                    };
                    let Some(n) = arg.null.clone() else {
                        rest = Some(arg);
                        continue;
                    };
                    let v = b.bind(format!("({n}, {}, {}) select", r.v, arg.v));
                    let null = r.null.map(|rn| b.bind(format!("({n}, {rn}) and")));
                    let late = r.err.map(|re| b.bind(format!("({n}, {re}, 0) select")));
                    let err = b.first(arg.err, late);
                    let col = Col {
                        ty: arg.col.ty.or(r.col.ty),
                        nullable: null.is_some(),
                    };
                    rest = Some(Val { v, null, err, col });
                }
                rest.expect("nonempty")
            }
            _ => {
                self.unsupported(format!("variadic {name}"));
                b.call(&args, col.zero().into(), None, col)
            }
        }
    }

    // Row logic.

    /// `MapFilterProject::evaluate`, after requiring the members of each equivalence be equal.
    /// The first error or false predicate, in evaluation order, decides the row's fate.
    fn row_logic(
        &mut self,
        b: &mut Body,
        mut cols: Vec<Val>,
        equivalences: &[Vec<LirScalarExpr>],
        mfp: &MapFilterProject<LirScalarExpr>,
    ) -> RowOut {
        let (mut keep, mut err): (Option<String>, Option<String>) = (None, None);
        let mut fail = |b: &mut Body, keep: &Option<String>, e: Option<String>| {
            let e = match (keep, e) {
                (Some(k), Some(e)) => Some(b.bind(format!("({k}, {e}, 0) select"))),
                (_, e) => e,
            };
            let prior = err.take();
            err = b.first(prior, e);
        };
        for class in equivalences {
            let vals: Vec<_> = class.iter().map(|e| self.scalar(b, &cols, e)).collect();
            let to = vals[0].col.nullable();
            let first = b.encode(&vals[0], &to);
            fail(b, &keep, vals[0].err.clone());
            for val in &vals[1..] {
                fail(b, &keep, val.err.clone());
                let next = b.encode(val, &to);
                let same = b.bind(format!("({first}, {next}) eq"));
                keep = Some(b.and(keep, same));
            }
        }
        let mut predicates = mfp.predicates.iter().peekable();
        for step in 0..=mfp.expressions.len() {
            while let Some((_, p)) = predicates.next_if(|(at, _)| *at <= mfp.input_arity + step) {
                let p = self.scalar(b, &cols, p);
                fail(b, &keep, p.err.clone());
                let mut pass = p.v.clone();
                if let Some(n) = &p.null {
                    pass = b.bind(format!("({n}, 0, {pass}) select"));
                }
                // A failed predicate must not also discard the row, or its error is lost.
                if let Some(e) = &p.err {
                    pass = b.bind(format!("({e}, 1, {pass}) select"));
                }
                keep = Some(b.and(keep, pass));
            }
            if let Some(e) = mfp.expressions.get(step) {
                let mut val = self.scalar(b, &cols, e);
                let e = val.err.take();
                fail(b, &keep, e);
                cols.push(val);
            }
        }
        let cols = mfp.projection.iter().map(|c| cols[*c].clone()).collect();
        RowOut { cols, keep, err }
    }

    /// Give `source` the shape `(keep, err, out)` with `body`, then split rows from errors.
    /// `source` is a prefix to which a lambda and a closing parenthesis are appended.
    fn split(
        &mut self,
        stem: &str,
        source: &str,
        arg: &str,
        b: Body,
        row: RowOut,
        out: String,
    ) -> String {
        let text = b.text;
        match (row.keep, row.err) {
            (None, None) => self.let_(stem, format!("{source}{arg} -> {text}{out})")),
            (Some(k), None) => {
                let keep = format!("| flatmap((k, r) -> (k, r) enlist filter)");
                self.let_(stem, format!("{source}{arg} -> {text}({k}, {out})) {keep}"))
            }
            (keep, Some(e)) => {
                let k = keep.unwrap_or("1".into());
                let all = self.let_(stem, format!("{source}{arg} -> {text}({k}, {e}, {out}))"));
                let errs = "flatmap((_, e, _) -> ((e, 0) ne, e) enlist filter)";
                let errs = self.let_("err", format!("{all} | {errs}"));
                self.error_from(errs);
                let oks = "flatmap((k, e, r) -> ((k, (e, 0) eq) and, r) enlist filter)";
                self.let_(stem, format!("{all} | {oks}"))
            }
        }
    }

    /// Read a bundle as rows, applying `mfp`.
    fn rows(
        &mut self,
        stem: &str,
        input: &Bundle,
        key: Option<&Vec<LirScalarExpr>>,
        mfp: &MfpPlan<LirScalarExpr>,
        seek: Option<&StableRow>,
    ) -> Bundle {
        let (safe, lower, upper) = mfp.clone().into_parts();
        let mut mfp = safe.into_mfp();
        let mut b = Body::default();
        let (name, arg, vals) = self.read_input(&mut b, input, key);
        // A literal lookup becomes a filter. DDIR can only seek by joining with an input.
        let mut classes = Vec::new();
        for (i, d) in seek.iter().flat_map(|row| row.0.iter()).enumerate() {
            let lit = LirScalarExpr::literal(Ok(d), vals[i].col.repr().scalar_type);
            classes.push(vec![LirScalarExpr::column(i), lit]);
        }
        let temporal = !lower.is_empty() || !upper.is_empty();
        if mfp.is_identity() && arg == "r" && !temporal {
            return input.clone();
        }
        // Bounds are evaluated on the mapped columns, so carry them through the projection.
        let arity = mfp.projection.len();
        let bounds = mfp.input_arity + mfp.expressions.len();
        mfp.expressions.extend(lower.iter().cloned());
        mfp.expressions.extend(upper.iter().cloned());
        mfp.projection
            .extend(bounds..bounds + lower.len() + upper.len());
        let mut row = self.row_logic(&mut b, vals, &classes, &mfp);
        let limits = row.cols.split_off(arity);
        let cols: Vec<_> = row.cols.iter().map(|v| v.col.clone()).collect();
        let mut out = b.encode_row(&row.cols, &cols);
        if temporal {
            // Rows appear at the greatest lower bound and vanish at the least upper bound. The
            // operator joins each with the row's own time.
            let (lo, hi) = limits.split_at(lower.len());
            for v in &limits {
                if let Some(n) = &v.null {
                    let some = b.not(n);
                    row.keep = Some(b.and(row.keep.take(), some));
                }
            }
            let mut from = "0".to_string();
            for v in lo {
                from = b.bind(format!("({from}, {}) max", v.v));
            }
            let mut to = i64::MAX.to_string();
            for v in hi {
                to = b.bind(format!("({to}, {}) min", v.v));
            }
            let live = b.bind(format!("({from}, {to}) lt"));
            // An empty window drops the row, but not the error it may have raised.
            let live = match &row.err {
                Some(e) => b.bind(format!("({e}, 1, {live}) select")),
                None => live,
            };
            row.keep = Some(b.and(row.keep.take(), live));
            out = format!("({out}, ({from}, {to}))");
        }
        let mut raw = self.split(stem, &format!("{name} | map("), arg, b, row, out);
        if temporal {
            let zeros = ", 0".repeat(self.scopes.len() - 1);
            raw = self.let_(stem, format!(
                "{raw} | join_function((r, (lo, hi)) -> ((r, (lo{zeros}), 1) enlist, (r, (hi{zeros}), -1) enlist) append)"
            ));
        }
        Bundle {
            cols,
            raw: Some(raw),
            arranged: vec![],
        }
    }

    // Arrangements.

    /// The collection to read `input` from, the pattern that binds its records, and its
    /// columns. LIR addresses an arrangement it names by `key` in the arrangement's own
    /// layout, key columns first. Without a `key` the columns are those of the row.
    fn read_input(
        &mut self,
        b: &mut Body,
        input: &Bundle,
        key: Option<&Vec<LirScalarExpr>>,
    ) -> (String, &'static str, Vec<Val>) {
        let arr = match (key, &input.raw) {
            (Some(key), _) => self.arrangement(input, key),
            (None, Some(raw)) => return (raw.clone(), "r", b.read("r", &input.cols)),
            (None, None) => input.arranged[0].clone(),
        };
        let mut vals = b.read("k", &arr.key_cols);
        vals.extend(b.read("v", &arr.val_cols));
        if key.is_none() {
            vals = arr.permutation.iter().map(|p| vals[*p].clone()).collect();
        }
        (arr.name, "(k, v)", vals)
    }

    fn find<'a>(input: &'a Bundle, key: &[LirScalarExpr]) -> Option<&'a Arr> {
        input.arranged.iter().find(|a| a.key == key)
    }

    /// The arrangement of `input` by `key`. The plan promises it exists.
    fn arrangement(&mut self, input: &Bundle, key: &[LirScalarExpr]) -> Arr {
        if let Some(arr) = Self::find(input, key) {
            return arr.clone();
        }
        let (permutation, thinning) = permutation_for_arrangement(key, input.cols.len());
        self.unsupported("plan reads an arrangement the translation did not provide".into());
        self.arrange(input, key, permutation, &thinning)
    }

    fn arrange(
        &mut self,
        input: &Bundle,
        key: &[LirScalarExpr],
        permutation: Vec<usize>,
        thinning: &[usize],
    ) -> Arr {
        let identity = MfpPlan::from_parts(
            SafeMfpPlan::from_mfp(MapFilterProject::new(input.cols.len())),
            vec![],
            vec![],
        );
        let input = match input.raw {
            Some(_) => input.clone(),
            None => self.rows("flat", input, None, &identity, None),
        };
        let raw = input.raw.expect("raw");
        let (name, key_cols, val_cols) = self.key_by("arr", &raw, &input.cols, key, thinning);
        let name = self.let_("arr", format!("{name} | arrange"));
        Arr {
            key: key.to_vec(),
            name,
            key_cols,
            val_cols,
            permutation,
        }
    }

    /// Rows as `(key, thinned row)`.
    fn key_by(
        &mut self,
        stem: &str,
        raw: &str,
        cols: &[Col],
        key: &[LirScalarExpr],
        thinning: &[usize],
    ) -> (String, Vec<Col>, Vec<Col>) {
        let mut b = Body::default();
        let vals = b.read("r", cols);
        let mut mfp = MapFilterProject::new(cols.len());
        mfp.expressions = key.to_vec();
        mfp.projection = (cols.len()..cols.len() + key.len())
            .chain(thinning.iter().copied())
            .collect();
        let row = self.row_logic(&mut b, vals, &[], &mfp);
        let (k, v) = row.cols.split_at(key.len());
        let key_cols: Vec<_> = k.iter().map(|v| v.col.nullable()).collect();
        let val_cols: Vec<_> = v.iter().map(|v| v.col.clone()).collect();
        let out = format!(
            "({}, {})",
            b.encode_row(k, &key_cols),
            b.encode_row(v, &val_cols)
        );
        let name = self.split(stem, &format!("{raw} | map("), "r", b, row, out);
        (name, key_cols, val_cols)
    }

    /// Convert rows to a type that [`unify`] produced.
    fn coerce(&mut self, input: &Bundle, to: &[Col]) -> String {
        let raw = input.raw.clone().expect("raw");
        if input
            .cols
            .iter()
            .zip(to)
            .all(|(a, b)| a.nullable == b.nullable && a.ty.is_some())
        {
            return raw;
        }
        let mut b = Body::default();
        let vals = b.read("r", &input.cols);
        let out = b.encode_row(&vals, to);
        self.let_("coerce", format!("{raw} | map(r -> {}{out})", b.text))
    }

    fn consolidate(&mut self, raw: String) -> String {
        self.let_(
            "net",
            format!("{raw} | map(r -> (r, ())) | arrange | map((r, _) -> r)"),
        )
    }

    // Relations.

    fn relation(&mut self, expr: &LirRelationExpr) -> Tr<Bundle> {
        let stem = format!("l{}", u64::from(expr.lir_id));
        Ok(match &expr.node {
            LirRelationNode::Constant { rows } => match rows {
                Ok(rows) => self.constant(&stem, rows)?,
                Err(_) => {
                    self.constant_error(&stem);
                    return Err(Defer::Empty);
                }
            },
            LirRelationNode::Get { id, keys, plan } => {
                let input = match id {
                    Id::Local(id) => match &self.locals[id] {
                        Some(bundle) => bundle.clone(),
                        None => return Err(Defer::Untyped),
                    },
                    Id::Global(id) => self.import(&id.to_string(), keys),
                };
                match plan {
                    GetPlan::PassArrangements => {
                        let mut out = input;
                        out.arranged
                            .retain(|a| keys.arranged.iter().any(|(k, _, _)| *k == a.key));
                        out
                    }
                    GetPlan::Arrangement(key, seek, mfp) => {
                        self.rows(&stem, &input, Some(key), mfp, seek.as_ref())
                    }
                    GetPlan::Collection(mfp) => self.rows(&stem, &input, None, mfp, None),
                }
            }
            LirRelationNode::Let { id, value, body } => {
                let value = self.relation(value);
                match value {
                    Ok(value) => self.locals.insert(*id, Some(value)),
                    Err(Defer::Untyped) => self.locals.insert(*id, None),
                    Err(Defer::Empty) => return Err(Defer::Empty),
                };
                self.relation(body)?
            }
            LirRelationNode::LetRec {
                ids,
                values,
                limits,
                body,
            } => {
                self.let_rec(ids, values, limits)?;
                self.relation(body)?
            }
            LirRelationNode::Mfp {
                input,
                mfp,
                input_key_val,
            } => {
                let input = self.relation(input)?;
                let (key, seek) = match input_key_val {
                    Some((key, seek)) => (Some(key), seek.as_ref()),
                    None => (None, None),
                };
                match mfp.is_identity() {
                    true => input,
                    false => self.rows(&stem, &input, key, mfp, seek),
                }
            }
            LirRelationNode::FlatMap {
                input_key,
                input,
                exprs,
                func,
                mfp_after,
            } => {
                let input = self.relation(input)?;
                let input = match (input_key, &input.raw) {
                    (None, Some(_)) => input,
                    _ => {
                        let identity = MfpPlan::from_parts(
                            SafeMfpPlan::from_mfp(MapFilterProject::new(input.cols.len())),
                            vec![],
                            vec![],
                        );
                        self.rows(&stem, &input, input_key.as_ref(), &identity, None)
                    }
                };
                let out = self.flat_map(&stem, &input, exprs, func);
                self.rows(&stem, &out, None, mfp_after, None)
            }
            LirRelationNode::Join { inputs, plan } => {
                let inputs = inputs
                    .iter()
                    .map(|i| self.relation(i))
                    .collect::<Tr<Vec<_>>>()?;
                self.join(&stem, &inputs, plan)
            }
            LirRelationNode::Reduce {
                input_key,
                input,
                key_val_plan,
                plan,
                mfp_after,
                ..
            } => {
                let input = self.relation(input)?;
                self.reduce(
                    &stem,
                    &input,
                    input_key.as_ref(),
                    key_val_plan,
                    plan,
                    &mfp_after.clone().into_mfp(),
                )
            }
            LirRelationNode::TopK {
                input, top_k_plan, ..
            } => {
                let input = self.relation(input)?;
                self.top_k(&stem, &input, top_k_plan)
            }
            LirRelationNode::Negate { input } => {
                let input = self.relation(input)?;
                let raw = input.raw.clone().expect("raw");
                let raw = self.let_(&stem, format!("{raw} | negate"));
                Bundle {
                    raw: Some(raw),
                    arranged: vec![],
                    ..input
                }
            }
            LirRelationNode::Threshold {
                input,
                threshold_plan,
            } => {
                let ThresholdPlan::Basic(plan) = threshold_plan;
                let input = self.relation(input)?;
                let mut arr = self.arrangement(&input, &plan.ensure_arrangement.0);
                let positive =
                    "reduce((_, vals) -> vals map ((v, d) -> ((d, 0) gt, (v, d))) filter)";
                arr.name = self.let_(&stem, format!("{} | {positive}", arr.name));
                Bundle {
                    cols: input.cols,
                    raw: None,
                    arranged: vec![arr],
                }
            }
            LirRelationNode::Union {
                inputs,
                consolidate_output,
                ..
            } => {
                let mut parts = Vec::new();
                let mut why = Defer::Empty;
                for input in inputs {
                    match self.relation(input) {
                        Ok(part) => parts.push(part),
                        Err(Defer::Empty) => {}
                        Err(Defer::Untyped) => why = Defer::Untyped,
                    }
                }
                let Some(first) = parts.first() else {
                    return Err(why);
                };
                let cols = parts
                    .iter()
                    .fold(first.cols.clone(), |c, p| unify(&c, &p.cols));
                let names: Vec<_> = parts.iter().map(|p| self.coerce(p, &cols)).collect();
                let mut raw = self.let_(&stem, names.join(" + "));
                if *consolidate_output {
                    raw = self.consolidate(raw);
                }
                Bundle {
                    cols,
                    raw: Some(raw),
                    arranged: vec![],
                }
            }
            LirRelationNode::ArrangeBy {
                input_key,
                input,
                input_mfp,
                forms,
                ..
            } => {
                let input = self.relation(input)?;
                let mut out = input;
                let missing = forms
                    .arranged
                    .iter()
                    .any(|(k, _, _)| Self::find(&out, k).is_none());
                if out.raw.is_none() && (forms.raw || missing) {
                    let rows = self.rows(&stem, &out, input_key.as_ref(), input_mfp, None);
                    (out.cols, out.raw) = (rows.cols, rows.raw);
                }
                for (key, permutation, thinning) in &forms.arranged {
                    if Self::find(&out, key).is_none() {
                        let arr = self.arrange(&out, key, permutation.clone(), thinning);
                        out.arranged.push(arr);
                    }
                }
                if !forms.raw && !out.arranged.is_empty() {
                    out.raw = None;
                }
                out
            }
        })
    }

    /// Constants have no source in DDIR, so the host feeds them.
    fn constant(&mut self, stem: &str, rows: &[(StableRow, Timestamp, Diff)]) -> Tr<Bundle> {
        if rows.is_empty() {
            return Err(Defer::Empty);
        }
        let mut cols: Vec<Col> = Vec::new();
        for (row, _, _) in rows {
            let next: Vec<_> = row.0.iter().map(datum_col).collect();
            cols = if cols.is_empty() {
                next
            } else {
                unify(&cols, &next)
            };
        }
        let feed: Vec<_> = rows
            .iter()
            .map(|(row, _, diff)| {
                let datums: Vec<_> = row.0.iter().map(datum_json).collect();
                json!([datums, diff.into_inner()])
            })
            .collect();
        let label = format!("const_{stem}");
        let raw = self.input(
            &label,
            &format!("({}, ())", shape(&cols)),
            json!({"constant": feed, "cols": spec(&cols)}),
        );
        let raw = self.let_(stem, format!("{raw} | map((r, _) -> r)"));
        Ok(Bundle {
            cols,
            raw: Some(raw),
            arranged: vec![],
        })
    }

    fn constant_error(&mut self, stem: &str) {
        let label = format!("const_err_{stem}");
        let raw = self.input(&label, "(int, ())", json!({"error": LITERAL_ERROR}));
        let errs = self.let_("err", format!("{raw} | map((e, _) -> e)"));
        self.error_from(errs);
    }

    /// Declare a root input, wherever the translation currently is.
    fn input(&mut self, label: &str, shape: &str, spec: Value) -> String {
        let name = format!("in_{label}");
        if !self.inputs.iter().any(|i| i.label == label) {
            self.inputs.push(Input {
                label: label.into(),
                spec,
            });
            self.scopes[0]
                .0
                .insert(0, format!("let {name} = input \"{label}\" : {shape};"));
        }
        name
    }

    fn import(&mut self, id: &str, keys: &AvailableCollections) -> Bundle {
        let cols = self
            .relations
            .get(id)
            .unwrap_or_else(|| panic!("no type for {id}"))
            .clone();
        let mut out = match self.globals.get(id) {
            Some(bundle) => bundle.clone(),
            None => Bundle {
                cols: cols.clone(),
                raw: None,
                arranged: vec![],
            },
        };
        if keys.raw && out.raw.is_none() {
            let raw = self.input(
                id,
                &format!("({}, ())", shape(&cols)),
                json!({"relation": id, "cols": spec(&cols)}),
            );
            // A source import is shared by all its readers, so it belongs to the root.
            let nested = self.scopes.split_off(1);
            let raw = self.let_("src", format!("{raw} | map((r, _) -> r)"));
            out.raw = Some(raw);
            if let Some(op) = self.source_ops.get(id).cloned() {
                out = self.rows("src", &out, None, &op, None);
            }
            self.scopes.extend(nested);
        }
        for (n, (key, permutation, thinning)) in keys.arranged.iter().enumerate() {
            if keys.raw || Self::find(&out, key).is_some() {
                continue;
            }
            // An index. It arrives as a trace, so its shape is that of the arrangement.
            let mut b = Body::default();
            let vals = b.read("r", &cols);
            let key_cols: Vec<_> = key
                .iter()
                .map(|k| self.scalar(&mut b, &vals, k).col.nullable())
                .collect();
            let val_cols: Vec<_> = thinning.iter().map(|c| cols[*c].clone()).collect();
            let label = format!("{id}_by{n}");
            let columns: Vec<_> = key
                .iter()
                .map(|k| match k {
                    LirScalarExpr::Column(c, _) => json!(c),
                    other => json!(other.to_string()),
                })
                .collect();
            let spec = json!({"relation": id, "key": columns, "thinning": thinning, "key_cols": spec(&key_cols), "cols": spec(&cols)});
            let name = self.input(
                &label,
                &format!("({}, {})", shape(&key_cols), shape(&val_cols)),
                spec,
            );
            out.arranged.push(Arr {
                key: key.clone(),
                name,
                key_cols,
                val_cols,
                permutation: permutation.clone(),
            });
        }
        self.globals.insert(id.into(), out.clone());
        out
    }

    fn flat_map(
        &mut self,
        stem: &str,
        input: &Bundle,
        exprs: &[LirScalarExpr],
        func: &TableFunc,
    ) -> Bundle {
        let raw = input.raw.clone().expect("raw");
        if let TableFunc::GuardSubquerySize { column_type } = func {
            // It has no rows, only an error when a group has more than one row.
            let mut b = Body::default();
            let vals = b.read("r", &input.cols);
            let count = self.scalar(&mut b, &vals, &exprs[0]);
            let many = b.bind(format!("({}, 1) gt", count.v));
            let many = b.bind(format!("({many}, {SUBQUERY_SIZE}) mul"));
            let mut vals = vals;
            let col = Col::new(ReprScalarType::from(column_type), false);
            vals.push(Val {
                v: col.zero().into(),
                null: None,
                err: None,
                col,
            });
            // A discarded row keeps its error, since `split` tests them apart.
            let row = RowOut {
                cols: vals,
                keep: Some("0".into()),
                err: Some(many),
            };
            return self.finish(stem, &format!("{raw} | map("), "r", b, row);
        }
        let ty = match func {
            TableFunc::GenerateSeriesInt32 => ReprScalarType::Int32,
            TableFunc::GenerateSeriesInt64 => ReprScalarType::Int64,
            other => {
                let name = format!("{other:?}");
                let name = name
                    .split([' ', '{', '('])
                    .next()
                    .unwrap_or_default()
                    .to_string();
                self.unsupported(format!("table function {name}"));
                let mut cols = input.cols.clone();
                for c in &func.output_type().column_types {
                    cols.push(Col::new(c.scalar_type.clone(), c.nullable));
                }
                let mut b = Body::default();
                let mut vals = b.read("r", &input.cols);
                for col in &cols[input.cols.len()..] {
                    let (v, null) = (col.zero().into(), col.nullable.then(|| "1".into()));
                    vals.push(Val {
                        v,
                        null,
                        err: None,
                        col: col.clone(),
                    });
                }
                let row = RowOut {
                    cols: vals,
                    keep: None,
                    err: None,
                };
                return self.finish(stem, &format!("{raw} | map("), "r", b, row);
            }
        };
        let mut cols = input.cols.clone();
        cols.push(Col::new(ty, false));
        let mut b = Body::default();
        let vals = b.read("r", &input.cols);
        let args: Vec<_> = exprs
            .iter()
            .map(|e| self.scalar(&mut b, &vals, e))
            .collect();
        let [start, stop, step] = &args[..] else {
            return Bundle {
                cols: input.cols.clone(),
                raw: Some(raw),
                arranged: vec![],
            };
        };
        let mut keep = None;
        let mut err = None;
        for a in &args {
            if let Some(n) = &a.null {
                let some = b.not(n);
                keep = Some(b.and(keep, some));
            }
            err = b.first(err, a.err.clone());
        }
        let zero = b.bind(format!("({}, 0) eq", step.v));
        let zero = b.bind(format!("({zero}, {OUT_OF_RANGE}) mul"));
        let err = b.first(err, Some(zero));
        // Division rounds toward zero, so a span of the wrong sign needs its own test.
        let span = b.bind(format!("({}, {}) sub", stop.v, start.v));
        let same = b.bind(format!(
            "((({span}, {}) xor, 0) ge, ({span}, 0) eq) or",
            step.v
        ));
        let count = b.bind(format!(
            "({same}, (({span}, {}) div, 1) add, 0) select",
            step.v
        ));
        let row = RowOut {
            cols: vec![],
            keep,
            err,
        };
        let out = format!("(r, ({}, {}, {count}))", start.v, step.v);
        let args = self.split(stem, &format!("{raw} | map("), "r", b, row, out);
        let fields = (0..input.cols.len())
            .map(|i| format!("r.{i}"))
            .chain(["((i, step) mul, start) add".into()]);
        let raw = self.let_(stem, format!(
            "{args} | flatmap((r, (start, step, n)) -> ((r, start, step), (0, n) range) cap_list map (((r, start, step), i) -> {}))",
            tuple(fields)
        ));
        Bundle {
            cols,
            raw: Some(raw),
            arranged: vec![],
        }
    }

    fn closure(&mut self, b: &mut Body, vals: Vec<Val>, c: Option<&JoinClosure>) -> RowOut {
        match c {
            Some(c) => self.row_logic(b, vals, &c.ready_equivalences, &c.before.clone().into_mfp()),
            None => RowOut {
                cols: vals,
                keep: None,
                err: None,
            },
        }
    }

    fn join(&mut self, stem: &str, inputs: &[Bundle], plan: &JoinPlan) -> Bundle {
        match plan {
            JoinPlan::Linear(plan) => {
                let source = &inputs[plan.source_relation];
                // The first stage reads the source's arrangement in place when there is one.
                let mut arranged = plan
                    .source_key
                    .as_ref()
                    .map(|k| self.arrangement(source, k));
                let mut stream = Bundle {
                    arranged: vec![],
                    ..source.clone()
                };
                if let Some(c) = &plan.initial_closure {
                    let mut b = Body::default();
                    let vals = b.read("r", &stream.cols);
                    let row = self.closure(&mut b, vals, Some(c));
                    stream = self.finish(
                        stem,
                        &format!("{} | map(", stream.raw.clone().expect("raw")),
                        "r",
                        b,
                        row,
                    );
                }
                for stage in &plan.stage_plans {
                    let lookup =
                        self.arrangement(&inputs[stage.lookup_relation], &stage.lookup_key);
                    let (left, key_cols, val_cols) = match arranged.take() {
                        Some(a) => (a.name, a.key_cols, a.val_cols),
                        None => {
                            let raw = stream.raw.clone().expect("raw");
                            self.key_by(
                                stem,
                                &raw,
                                &stream.cols,
                                &stage.stream_key,
                                &stage.stream_thinning,
                            )
                        }
                    };
                    let mut b = Body::default();
                    let mut vals = b.read("k", &key_cols);
                    vals.extend(b.read("l", &val_cols));
                    vals.extend(b.read("r", &lookup.val_cols));
                    let row = self.closure(&mut b, vals, Some(&stage.closure));
                    stream = self.finish(
                        stem,
                        &format!("{left} | join({}, ", lookup.name),
                        "(k, (l, r))",
                        b,
                        row,
                    );
                }
                if let Some(c) = &plan.final_closure {
                    let mut b = Body::default();
                    let vals = b.read("r", &stream.cols);
                    let row = self.closure(&mut b, vals, Some(c));
                    stream = self.finish(
                        stem,
                        &format!("{} | map(", stream.raw.clone().expect("raw")),
                        "r",
                        b,
                        row,
                    );
                }
                stream
            }
            JoinPlan::Delta(plan) => {
                let mut paths: Vec<Bundle> = Vec::new();
                for path in &plan.path_plans {
                    paths.push(self.delta_path(stem, inputs, path));
                }
                let cols = paths
                    .iter()
                    .fold(paths[0].cols.clone(), |c, p| unify(&c, &p.cols));
                let names: Vec<_> = paths.iter().map(|p| self.coerce(p, &cols)).collect();
                let raw = self.let_(stem, names.join(" + "));
                Bundle {
                    cols,
                    raw: Some(raw),
                    arranged: vec![],
                }
            }
        }
    }

    /// [`Self::split`] into a bundle.
    fn finish(&mut self, stem: &str, source: &str, arg: &str, mut b: Body, row: RowOut) -> Bundle {
        let cols: Vec<_> = row.cols.iter().map(|v| v.col.clone()).collect();
        let out = b.encode_row(&row.cols, &cols);
        let raw = self.split(stem, source, arg, b, row, out);
        Bundle {
            cols,
            raw: Some(raw),
            arranged: vec![],
        }
    }

    fn delta_path(
        &mut self,
        stem: &str,
        inputs: &[Bundle],
        path: &mz_compute_types::plan::join::delta_join::DeltaPathPlan,
    ) -> Bundle {
        let source = &inputs[path.source_relation];
        let mut b = Body::default();
        let (name, arg, vals) = match &path.source_key {
            // The closure addresses the arrangement's `(key, val)` layout, not the row's.
            Some(key) => {
                let a = self.arrangement(source, key);
                let mut vals = b.read("k", &a.key_cols);
                vals.extend(b.read("v", &a.val_cols));
                (a.name, "(k, v)", vals)
            }
            None => (
                source.raw.clone().expect("raw"),
                "r",
                b.read("r", &source.cols),
            ),
        };
        let row = self.closure(&mut b, vals, Some(&path.initial_closure));
        let mut stream = self.finish(stem, &format!("{name} | map("), arg, b, row);
        // Once lifted, a stream row is `(row, time)`.
        let mut lifted = false;
        for stage in &path.stage_plans {
            let lookup = self.arrangement(&inputs[stage.lookup_relation], &stage.lookup_key);
            let raw = stream.raw.clone().expect("raw");
            let mut b = Body::default();
            let vals = b.read("r", &stream.cols);
            let mut mfp = MapFilterProject::new(stream.cols.len());
            mfp.expressions = stage.stream_key.clone();
            mfp.projection = (stream.cols.len()..stream.cols.len() + stage.stream_key.len())
                .chain(stage.stream_thinning.iter().copied())
                .collect();
            let row = self.row_logic(&mut b, vals, &[], &mfp);
            let (k, v) = row.cols.split_at(stage.stream_key.len());
            let key_cols: Vec<_> = k.iter().map(|v| v.col.nullable()).collect();
            let val_cols: Vec<_> = v.iter().map(|v| v.col.clone()).collect();
            let (k, v) = (b.encode_row(k, &key_cols), b.encode_row(v, &val_cols));
            let keyed = match lifted {
                true => self.split(
                    stem,
                    &format!("{raw} | map("),
                    "(r, t)",
                    b,
                    row,
                    format!("({k}, ({v}, t))"),
                ),
                false => {
                    let keyed = self.split(
                        stem,
                        &format!("{raw} | map("),
                        "r",
                        b,
                        row,
                        format!("({k}, {v})"),
                    );
                    self.let_(stem, format!("{keyed} | lift"))
                }
            };
            lifted = true;
            // Relations are totally ordered to break ties. A change meets later relations at
            // its own time and earlier relations strictly before it.
            let strict = u8::from(stage.lookup_relation < path.source_relation);
            let mut b = Body::default();
            let mut vals = b.read("k", &key_cols);
            vals.extend(b.read("l", &val_cols));
            vals.extend(b.read("r", &lookup.val_cols));
            let row = self.closure(&mut b, vals, Some(&stage.closure));
            let cols: Vec<_> = row.cols.iter().map(|v| v.col.clone()).collect();
            let out = format!("({}, t)", b.encode_row(&row.cols, &cols));
            let source = format!("{keyed} | half_join({}, {strict}, ", lookup.name);
            let raw = self.split(stem, &source, "(k, ((l, r), t))", b, row, out);
            stream = Bundle {
                cols,
                raw: Some(raw),
                arranged: vec![],
            };
        }
        let raw = stream.raw.clone().expect("raw");
        if lifted {
            stream.raw = Some(self.let_(
                stem,
                format!("{raw} | delay((_, t) -> t) | map((r, _) -> r)"),
            ));
        }
        if let Some(c) = &path.final_closure {
            let mut b = Body::default();
            let vals = b.read("r", &stream.cols);
            let row = self.closure(&mut b, vals, Some(c));
            stream = self.finish(
                stem,
                &format!("{} | map(", stream.raw.clone().expect("raw")),
                "r",
                b,
                row,
            );
        }
        stream
    }

    fn reduce(
        &mut self,
        stem: &str,
        input: &Bundle,
        input_key: Option<&Vec<LirScalarExpr>>,
        key_val: &KeyValPlan,
        plan: &ReducePlan,
        mfp_after: &MapFilterProject<LirScalarExpr>,
    ) -> Bundle {
        let mut b = Body::default();
        let (name, arg, vals) = self.read_input(&mut b, input, input_key);
        // One pass computes the key and the aggregates' arguments.
        let key = self.row_logic(
            &mut b,
            vals.clone(),
            &[],
            &key_val.key_plan.clone().into_mfp(),
        );
        let val = self.row_logic(&mut b, vals, &[], &key_val.val_plan.clone().into_mfp());
        let err = b.first(key.err, val.err);
        let keep = match (key.keep, val.keep) {
            (Some(k), Some(v)) => Some(b.and(Some(k), v)),
            (k, v) => k.or(v),
        };
        let key_cols: Vec<_> = key.cols.iter().map(|v| v.col.clone()).collect();
        let arr_key = nullable(&key_cols);
        let val_cols: Vec<_> = val.cols.iter().map(|v| v.col.clone()).collect();
        let k = b.encode_row(&key.cols, &arr_key);
        let source = format!("{name} | map(");

        // Each plan yields an index by key, and an expression that gives, from `k` and
        // `vals`, whether the group exists and its aggregates.
        let mut f = Body::default();
        let (index, exists, aggs): (String, String, Vec<Val>) = match plan {
            ReducePlan::Distinct => {
                let row = RowOut {
                    cols: vec![],
                    keep,
                    err,
                };
                let keyed = self.split(stem, &source, arg, b, row, format!("({k}, ())"));
                let index = self.let_(stem, format!("{keyed} | arrange"));
                (index, "1".into(), vec![])
            }
            ReducePlan::Accumulable(plan) => self.accumulable(
                &mut f,
                stem,
                &source,
                arg,
                b,
                k,
                keep,
                err,
                &val.cols,
                &plan.full_aggrs,
            ),
            ReducePlan::Hierarchical(plan) => {
                let v = b.encode_row(&val.cols, &val_cols);
                let row = RowOut {
                    cols: vec![],
                    keep,
                    err,
                };
                let mut keyed = self.split(stem, &source, arg, b, row, format!("({k}, {v})"));
                // DDIR diffs add, so the monotonic plan, which keeps the best value in the
                // diff, has no counterpart. It gets one unbucketed reduction.
                if let HierarchicalPlan::Bucketed(plan) = plan {
                    keyed = self.hierarchy(stem, keyed, &plan.buckets, &val_cols, &plan.aggr_funcs);
                }
                let index = self.let_(stem, format!("{keyed} | arrange"));
                let aggs = self.extrema(&mut f, &val_cols, plan.aggr_funcs());
                (index, "1".into(), aggs)
            }
            ReducePlan::Basic(plan) => {
                let funcs = match plan {
                    BasicPlan::Single(p) => vec![&p.expr],
                    BasicPlan::Multiple(ps) => ps.iter().collect(),
                };
                let mut aggs = Vec::new();
                for (f, c) in funcs.into_iter().zip(&val_cols) {
                    self.unsupported(format!("aggregate {}", tag(&f.func)));
                    let out = f.func.output_type(c.repr());
                    aggs.push(Val {
                        v: "0".into(),
                        null: None,
                        err: None,
                        col: Col::new(out.scalar_type, false),
                    });
                }
                let row = RowOut {
                    cols: vec![],
                    keep,
                    err,
                };
                let keyed = self.split(stem, &source, arg, b, row, format!("({k}, ())"));
                (
                    self.let_(stem, format!("{keyed} | arrange")),
                    "1".into(),
                    aggs,
                )
            }
        };

        // The key keeps its own type in the output, though its encoding admits null.
        let mut cols = f.read("k", &arr_key);
        for (v, c) in cols.iter_mut().zip(&key_cols) {
            if !c.nullable {
                v.null = None;
                v.col.nullable = false;
            }
        }
        cols.extend(aggs);
        let row = self.row_logic(&mut f, cols, &[], mfp_after);
        let arity = key_cols.len();
        let out_cols: Vec<_> = row.cols.iter().map(|v| v.col.clone()).collect();
        let v = f.encode_row(&row.cols[arity..], &out_cols[arity..]);
        let mut keep = f.and(row.keep, exists);
        if let Some(e) = &row.err {
            let bad = f.bind(format!("({keep}, ({e}, 0) ne) and"));
            let errs = format!(
                "reduce((k, vals) -> {}({bad}, ({e}, 1)) enlist filter)",
                f.text
            );
            let errs = self.let_("err", format!("{index} | {errs} | map((_, e) -> e)"));
            self.error_from(errs);
            let good = f.not(e);
            keep = f.and(Some(keep), good);
        }
        let name = self.let_(
            stem,
            format!(
                "{index} | reduce((k, vals) -> {}({keep}, ({v}, 1)) enlist filter)",
                f.text
            ),
        );
        let key: Vec<_> = (0..arity).map(LirScalarExpr::column).collect();
        let (permutation, _) = permutation_for_arrangement(&key, out_cols.len());
        let arr = Arr {
            key,
            name,
            key_cols: arr_key,
            val_cols: out_cols[arity..].to_vec(),
            permutation,
        };
        Bundle {
            cols: out_cols,
            raw: None,
            arranged: vec![arr],
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn accumulable(
        &mut self,
        f: &mut Body,
        stem: &str,
        source: &str,
        arg: &str,
        mut b: Body,
        k: String,
        keep: Option<String>,
        err: Option<String>,
        args: &[Val],
        aggrs: &[LirAggregateExpr],
    ) -> (String, String, Vec<Val>) {
        // The diff is `(rows, (a_0, b_0), (a_1, b_1), ..)`, with each aggregate's pair being
        // its non-null count and sum, or for booleans its counts of true and of false.
        let mut pairs = Vec::new();
        for (aggr, v) in aggrs.iter().zip(args) {
            let some = match &v.null {
                Some(n) => b.not(n),
                None => "1".into(),
            };
            pairs.push(match &aggr.func {
                AggregateFunc::Count => format!("({some}, 0)"),
                AggregateFunc::Any | AggregateFunc::All => {
                    let no = b.bind(format!("({some}, {}) sub", v.v));
                    format!("({}, {no})", v.v)
                }
                AggregateFunc::SumInt16 | AggregateFunc::SumInt32 => format!("({some}, {})", v.v),
                other => {
                    self.unsupported(format!("aggregate {}", tag(other)));
                    format!("({some}, 0)")
                }
            });
        }
        let zero = "(0, 0)".to_string();
        let plain = pairs
            .iter()
            .zip(aggrs)
            .map(|(p, a)| if a.distinct { zero.clone() } else { p.clone() });
        let mut outs = vec![format!(
            "(({k}, ()), {})",
            tuple(["1".to_string()].into_iter().chain(plain))
        )];
        let distinct: Vec<_> = (0..aggrs.len()).filter(|i| aggrs[*i].distinct).collect();
        for i in &distinct {
            let to = args[*i].col.nullable();
            let v = b.encode(&args[*i], &to);
            outs.push(format!("({k}, ({v}, {}))", pairs[*i]));
        }
        let row = RowOut {
            cols: vec![],
            keep,
            err,
        };
        let text = tuple(outs);
        let text = if distinct.is_empty() {
            text[1..text.len() - 1].to_string()
        } else {
            text
        };
        let all = self.split(stem, source, arg, b, row, text);
        let mut parts = vec![all.clone()];
        if !distinct.is_empty() {
            parts = vec![self.let_(stem, format!("{all} | map(r -> r.0)"))];
            for (n, i) in distinct.iter().enumerate() {
                let slots =
                    (0..aggrs.len()).map(|j| if j == *i { "p".into() } else { zero.clone() });
                let diff = tuple(["0".to_string()].into_iter().chain(slots));
                parts.push(self.let_(
                    stem,
                    format!(
                        "{all} | map(r -> r.{}) | distinct | map((k, (_, p)) -> ((k, ()), {diff}))",
                        n + 1
                    ),
                ));
            }
        }
        let index = self.let_(stem, format!("{} | scale | arrange", parts.join(" + ")));
        let d = f.bind("(0, vals) get .1");
        let mut aggs = Vec::new();
        for (i, (aggr, v)) in aggrs.iter().zip(args).enumerate() {
            let (x, y) = (format!("{d}.{}.0", i + 1), format!("{d}.{}.1", i + 1));
            let out = Col::new(aggr.func.output_type(v.col.repr()).scalar_type, false);
            let val = |v: String, null: Option<String>| {
                let nullable = null.is_some();
                Val {
                    v,
                    null,
                    err: None,
                    col: Col {
                        nullable,
                        ..out.clone()
                    },
                }
            };
            aggs.push(match &aggr.func {
                AggregateFunc::Count => val(x, None),
                // Any is true if any is, and null if none is and some input was null.
                AggregateFunc::Any => {
                    let t = f.bind(format!("({x}, 0) gt"));
                    let unknown = f.bind(format!("({t}, 0, ({y}, {d}.0) lt) select"));
                    val(t, Some(unknown))
                }
                AggregateFunc::All => {
                    let no = f.bind(format!("({y}, 0) gt"));
                    let all = f.bind(format!("({x}, {d}.0) eq"));
                    let unknown = f.bind(format!("(({no}, {all}) or, 0) eq"));
                    val(all, Some(unknown))
                }
                _ => {
                    let none = f.not(&x);
                    val(y, Some(none))
                }
            });
        }
        let exists = f.bind(format!("({d}.0, 0) gt"));
        (index, exists, aggs)
    }

    /// The least or greatest non-null value of each column of `vals`.
    fn extrema(&mut self, f: &mut Body, cols: &[Col], funcs: &[AggregateFunc]) -> Vec<Val> {
        let mut out = Vec::new();
        for (i, (col, func)) in cols.iter().zip(funcs).enumerate() {
            let name = tag(func);
            let numeric = name.contains("Numeric") || name.contains("Interval") || col.is_float();
            if numeric || !(name.starts_with("Min") || name.starts_with("Max")) {
                self.unsupported(format!("aggregate {name}"));
            }
            let min = name.starts_with("Min");
            // Order nulls so that they are chosen only when nothing else can be.
            let item = match (col.nullable, min) {
                (true, true) => "v".into(),
                (true, false) => "((v.0, 0) eq, v.1)".to_string(),
                (false, _) => "(0, v)".into(),
            };
            let list = f.bind(format!("vals map ((v, _) -> v.{i}) map (v -> {item}) sort"));
            let at = if min {
                "0".into()
            } else {
                f.bind(format!("({list} len, 1) sub"))
            };
            let best = f.bind(format!("({at}, {list}) get"));
            let null = match (col.nullable, min) {
                (true, true) => Some(format!("{best}.0")),
                (true, false) => Some(f.bind(format!("({best}.0, 0) eq"))),
                (false, _) => None,
            };
            out.push(Val {
                v: format!("{best}.1"),
                null,
                err: None,
                col: col.clone(),
            });
        }
        out
    }

    fn hierarchy(
        &mut self,
        stem: &str,
        keyed: String,
        buckets: &[u64],
        cols: &[Col],
        funcs: &[AggregateFunc],
    ) -> String {
        let Some(first) = buckets.first() else {
            return keyed;
        };
        // Bucket counts are decreasing powers of two, so masking a hash nests them.
        let mut stream = self.let_(
            stem,
            format!(
                "{keyed} | map((k, v) -> ((k, v hash and {}), v))",
                first - 1
            ),
        );
        for next in buckets.iter().skip(1).map(Some).chain([None]) {
            let mut f = Body::default();
            let best = self.extrema(&mut f, cols, funcs);
            let v = f.encode_row(&best, cols);
            let rekey = match next {
                Some(b) => format!("((k, h and {}), v)", b - 1),
                None => "(k, v)".into(),
            };
            stream = self.let_(stem, format!("{stream} | reduce((_, vals) -> {}({v}, 1) enlist) | map(((k, h), v) -> {rekey})", f.text));
        }
        stream
    }

    fn top_k(&mut self, stem: &str, input: &Bundle, plan: &TopKPlan) -> Bundle {
        let one = LirScalarExpr::literal(Ok(Datum::Int64(1)), ReprScalarType::Int64);
        let (group, order, limit, offset, buckets): (
            &Vec<usize>,
            &Vec<ColumnOrder>,
            _,
            usize,
            &[u64],
        ) = match plan {
            TopKPlan::MonotonicTop1(p) => (&p.group_key, &p.order_key, Some(&one), 0, &[]),
            TopKPlan::MonotonicTopK(p) => (&p.group_key, &p.order_key, p.limit.as_ref(), 0, &[]),
            TopKPlan::Basic(p) => (
                &p.group_key,
                &p.order_key,
                p.limit.as_ref(),
                p.offset,
                &p.buckets,
            ),
        };
        let limit = match limit.map(|l| l.as_literal_int64()) {
            None => None,
            Some(Some(l)) => Some(l),
            Some(None) => {
                self.unsupported("top k: limit that is not a literal".into());
                Some(1)
            }
        };
        let raw = input.raw.clone().expect("raw");
        // The value is the order key, encoded so that structural order is the requested
        // order, and then the row, which breaks ties.
        let mut b = Body::default();
        let vals = b.read("r", &input.cols);
        let group_cols: Vec<_> = group.iter().map(|c| input.cols[*c].nullable()).collect();
        let group_vals: Vec<_> = group.iter().map(|c| vals[*c].clone()).collect();
        let g = b.encode_row(&group_vals, &group_cols);
        let mut sort = Vec::new();
        for o in order {
            let v = &vals[o.column];
            let x = match (o.desc, v.col.is_list(), v.col.is_float()) {
                (false, _, _) => v.v.clone(),
                (true, false, true) => b.bind(format!("{} neg", v.v)),
                (true, false, false) => b.bind(format!("(-1, {}) sub", v.v)),
                // A terminator above every negated byte puts prefixes last.
                (true, true, _) => b.bind(format!("({} map (c -> c neg), 1 enlist) append", v.v)),
            };
            let null = match (&v.null, o.nulls_last) {
                (None, _) => "0".into(),
                (Some(n), true) => n.clone(),
                (Some(n), false) => b.not(n),
            };
            // A descending null's value is not zero, but it is the same for all nulls.
            sort.push(format!("({null}, {x})"));
        }
        let keyed = format!("({g}, ({}, r))", tuple(sort));
        let mut stream = self.let_(stem, format!("{raw} | map(r -> {}{keyed})", b.text));
        let bound = limit.map(|l| l + i64::try_from(offset).expect("small"));
        let take = |skip: i64, bound: Option<i64>| {
            // `limit` counts distinct values, and each counts at least once.
            let limit = bound.map_or(String::new(), |b| format!("limit {}, ", b.max(1)));
            let hi = bound.map_or("e".to_string(), |b| format!("(e, {b}) min"));
            format!(
                "reduce({limit}(_, vals) -> let ends = vals map ((_, d) -> d) scan_add in \
                 (vals, ends) zip map (((v, d), e) -> let c = ({hi}, ((e, d) sub, {skip}) max) sub in ((c, 0) gt, (v, c))) filter)"
            )
        };
        if let (Some(bound), [first, ..]) = (bound, buckets) {
            stream = self.let_(
                stem,
                format!(
                    "{stream} | map((k, v) -> ((k, v hash and {}), v))",
                    first - 1
                ),
            );
            for next in buckets.iter().skip(1).map(Some).chain([None]) {
                let rekey = match next {
                    Some(b) => format!("((k, h and {}), v)", b - 1),
                    None => "(k, v)".into(),
                };
                stream = self.let_(
                    stem,
                    format!(
                        "{stream} | {} | map(((k, h), v) -> {rekey})",
                        take(0, Some(bound))
                    ),
                );
            }
        }
        let offset = i64::try_from(offset).expect("small");
        let raw = self.let_(
            stem,
            format!("{stream} | {} | map((_, (_, r)) -> r)", take(offset, bound)),
        );
        let mut out = Bundle {
            cols: input.cols.clone(),
            raw: Some(raw),
            arranged: vec![],
        };
        if let TopKPlan::MonotonicTop1(_) = plan {
            // The plan advertises an arrangement by the group key, and only that.
            let key: Vec<_> = group.iter().map(|c| LirScalarExpr::column(*c)).collect();
            let (permutation, thinning) = permutation_for_arrangement(&key, out.cols.len());
            let arr = self.arrange(&out, &key, permutation, &thinning);
            out.arranged.push(arr);
        }
        out
    }

    fn let_rec(
        &mut self,
        ids: &[LocalId],
        values: &[LirRelationExpr],
        limits: &[Option<mz_expr::LetRecLimit>],
    ) -> Tr<()> {
        // LIR does not say what types recursive bindings have, and a DDIR program needs them
        // to coerce both the initial and the fed back rows. Translate the bindings for their
        // types alone until all are known, then once more for the program.
        let mut types: BTreeMap<LocalId, Vec<Col>> = BTreeMap::new();
        let mut stuck = false;
        while types.len() < ids.len() && !stuck {
            stuck = true;
            let saved = (
                self.locals.clone(),
                self.globals.clone(),
                self.inputs.clone(),
                self.unsupported.clone(),
                self.names,
                self.scopes.clone(),
            );
            self.scopes.push(Default::default());
            for id in ids {
                let known = types.get(id).map(|cols| Bundle {
                    cols: cols.clone(),
                    raw: Some("untyped".into()),
                    arranged: vec![],
                });
                self.locals.insert(*id, known);
            }
            for (id, value) in ids.iter().zip(values) {
                if let (Ok(b), false) = (self.relation(value), types.contains_key(id)) {
                    types.insert(*id, nullable(&b.cols));
                    stuck = false;
                }
            }
            (
                self.locals,
                self.globals,
                self.inputs,
                self.unsupported,
                self.names,
                self.scopes,
            ) = saved;
        }
        if stuck {
            return Err(Defer::Untyped);
        }

        let name = self.fresh("rec");
        self.scopes.push(Default::default());
        for id in ids {
            let (var, cols) = (format!("{}_var", local(id)), types[id].clone());
            self.stmt(format!("var {var} : {};", shape(&cols)));
            self.locals.insert(
                *id,
                Some(Bundle {
                    cols,
                    raw: Some(var),
                    arranged: vec![],
                }),
            );
        }
        for ((id, value), limit) in ids.iter().zip(values).zip(limits) {
            let cols = types[id].clone();
            let bundle = match self.relation(value) {
                Ok(bundle) => bundle,
                Err(why) => {
                    self.scopes.pop();
                    return Err(why);
                }
            };
            // Later bindings and the body read this round's value. Only reads that precede the
            // binding see the variable, which holds the last round's.
            let raw = self.coerce(&bundle, &cols);
            let this = local(id);
            self.stmt(format!("let {this} = {raw};"));
            // Its arrangements serve later bindings too, but do not leave the loop.
            let arranged = bundle.arranged;
            self.locals.insert(
                *id,
                Some(Bundle {
                    cols,
                    raw: Some(this.clone()),
                    arranged,
                }),
            );
            // Net the updates, so that canceled ones do not circulate forever.
            let mut next = self.consolidate(this);
            if let Some(limit) = limit {
                let round = tuple(
                    (1..self.scopes.len())
                        .map(|_| "_".to_string())
                        .chain(["n".into()]),
                );
                let max = limit.max_iters.get() - 1;
                let split = self.let_(
                    "round",
                    format!("{next} | map(r -> (r, ())) | lift | map((r, (_, {round})) -> (n, r))"),
                );
                next = self.let_(
                    "round",
                    format!("{split} | flatmap((n, r) -> ((n, {max}) lt, r) enlist filter)"),
                );
                if !limit.return_at_limit {
                    let errs = self.let_("err", format!("{split} | flatmap((n, _) -> ((n, {max}) ge, {RECURSION_LIMIT}) enlist filter)"));
                    self.error_from(errs);
                }
            }
            self.stmt(format!("set {}_var = {next};", local(id)));
        }
        let (stmts, errs) = self.scopes.pop().expect("open scope");
        let mut text = stmts;
        if !errs.is_empty() {
            text.push(format!(
                "{}    let errs = {};",
                "    ".repeat(self.scopes.len() - 1),
                errs.join(" + ")
            ));
        }
        self.stmt(format!("let {name} = loop {{"));
        self.scopes.last_mut().expect("open").0.extend(text);
        self.stmt("};".into());
        if !errs.is_empty() {
            self.error_from(format!("{name}::errs"));
        }
        for id in ids {
            let raw = self.let_(&local(id), format!("{name}::{}", local(id)));
            let cols = types[id].clone();
            self.locals.insert(
                *id,
                Some(Bundle {
                    cols,
                    raw: Some(raw),
                    arranged: vec![],
                }),
            );
        }
        Ok(())
    }
}

fn spec(cols: &[Col]) -> Value {
    json!(
        cols.iter()
            .map(|c| json!([c.is_list(), c.is_float(), c.nullable]))
            .collect::<Vec<_>>()
    )
}

fn datum_col(d: Datum) -> Col {
    let ty = match d {
        Datum::Null => None,
        Datum::True | Datum::False => Some(ReprScalarType::Bool),
        Datum::Int16(_) => Some(ReprScalarType::Int16),
        Datum::Int32(_) => Some(ReprScalarType::Int32),
        Datum::String(_) => Some(ReprScalarType::String),
        Datum::Float64(_) => Some(ReprScalarType::Float64),
        _ => Some(ReprScalarType::Int64),
    };
    let nullable = d.is_null();
    Col { ty, nullable }
}

fn datum_json(d: Datum) -> Value {
    match d {
        Datum::Null => Value::Null,
        Datum::True => json!(1),
        Datum::False => json!(0),
        Datum::Int16(i) => json!(i),
        Datum::Int32(i) => json!(i),
        Datum::Int64(i) => json!(i),
        Datum::Float64(f) => json!(f.0),
        Datum::String(s) => json!(s),
        other => json!(format!("{other:?}")),
    }
}

fn main() {
    let mut text = String::new();
    std::io::stdin().read_to_string(&mut text).expect("stdin");
    let request: Value = serde_json::from_str(&text).expect("json");
    let explain = &request["explain"];
    let global = |v: &Value| match v.as_object().and_then(|o| o.iter().next()) {
        Some((kind, n)) => format!("{}{n}", kind.to_lowercase().chars().next().unwrap_or('?')),
        None => v.to_string(),
    };
    let parse = |v: &Value| -> Vec<Col> {
        let cols: Vec<ReprColumnType> = serde_json::from_value(v.clone()).expect("types");
        cols.into_iter()
            .map(|c| Col::new(c.scalar_type, c.nullable))
            .collect()
    };
    let mut t = Translator {
        relations: request["relations"]
            .as_object()
            .expect("relations")
            .iter()
            .map(|(k, v)| (k.clone(), parse(v)))
            .collect(),
        source_ops: BTreeMap::new(),
        globals: BTreeMap::new(),
        locals: BTreeMap::new(),
        scopes: vec![Default::default()],
        inputs: vec![],
        unsupported: BTreeMap::new(),
        names: 0,
    };
    for source in explain["sources"].as_array().into_iter().flatten() {
        if !source["op"].is_null() {
            let op = serde_json::from_value(source["op"].clone()).expect("source operators");
            t.source_ops
                .insert(global(&source["id"]), mfp_mir_to_lir_plan(op));
        }
    }
    let plans = explain["plans"].as_array().expect("plans");
    assert_eq!(plans.len(), 1, "one object at a time");
    let plan: LirRelationExpr = serde_json::from_value(plans[0]["plan"].clone()).expect("LIR");
    let mut seen = BTreeSet::new();
    let mut cols = Vec::new();
    match t.relation(&plan) {
        Ok(bundle) => {
            let identity = MfpPlan::from_parts(
                SafeMfpPlan::from_mfp(MapFilterProject::new(bundle.cols.len())),
                vec![],
                vec![],
            );
            let rows = t.rows("result", &bundle, None, &identity, None);
            t.stmt(format!(
                "output \"oks\" = {} | map(r -> (r, ()));",
                rows.raw.expect("raw")
            ));
            cols = rows.cols;
        }
        Err(Defer::Empty) => {}
        Err(Defer::Untyped) => t.unsupported("recursion whose types LIR does not determine".into()),
    }
    let (mut stmts, errs) = t.scopes.pop().expect("root");
    let errs: Vec<_> = errs
        .into_iter()
        .filter(|e| seen.insert(e.clone()))
        .collect();
    if !errs.is_empty() {
        stmts.push(format!(
            "output \"errs\" = {} | map(e -> (e, ()));",
            errs.join(" + ")
        ));
    }
    let inputs: BTreeMap<_, _> = t
        .inputs
        .iter()
        .map(|i| (i.label.clone(), i.spec.clone()))
        .collect();
    let reply = json!({
        "ddp": stmts.join("\n") + "\n",
        "inputs": inputs,
        "cols": spec(&cols),
        "errs": !errs.is_empty(),
        "unsupported": t.unsupported,
    });
    println!("{reply}");
}
