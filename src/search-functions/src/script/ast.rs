// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What the parser makes of a script.

use std::sync::Arc;

use super::value::V;

pub type Name = Arc<str>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Base {
    Any,
    Void,
    Bool,
    Byte,
    Short,
    Char,
    Int,
    Long,
    Float,
    Double,
    Number,
    Text,
    List,
    Map,
    Set,
    Collection,
    Iterator,
    Entry,
    Builder,
    Joiner,
    Date,
    Instant,
    Duration,
    Unit,
    Month,
    Weekday,
    Zone,
    Formatter,
    Point,
    Function,
    Comparator,
    Optional,
    Stream,
    Failure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Type {
    pub base: Base,
    /// Whether it can be null although the base is primitive.
    pub boxed: bool,
    /// Of how many levels of arrays.
    pub dims: u8,
}

pub const ANY: Type = Type::of(Base::Any);

impl Type {
    pub const fn of(base: Base) -> Type {
        Type {
            base,
            boxed: false,
            dims: 0,
        }
    }

    pub fn named(name: &str) -> Option<Type> {
        let boxed = |base| {
            Some(Type {
                base,
                boxed: true,
                dims: 0,
            })
        };
        let base = match name {
            "Boolean" => return boxed(Base::Bool),
            "Byte" => return boxed(Base::Byte),
            "Short" => return boxed(Base::Short),
            "Character" => return boxed(Base::Char),
            "Integer" => return boxed(Base::Int),
            "Long" => return boxed(Base::Long),
            "Float" => return boxed(Base::Float),
            "Double" => return boxed(Base::Double),
            "def" | "Object" | "Comparable" => Base::Any,
            "void" => Base::Void,
            "boolean" => Base::Bool,
            "byte" => Base::Byte,
            "short" => Base::Short,
            "char" => Base::Char,
            "int" => Base::Int,
            "long" => Base::Long,
            "float" => Base::Float,
            "double" => Base::Double,
            "Number" => Base::Number,
            "String" | "CharSequence" => Base::Text,
            "List" | "ArrayList" => Base::List,
            "Map" | "HashMap" | "LinkedHashMap" | "TreeMap" | "SortedMap" => Base::Map,
            "Set" | "HashSet" | "LinkedHashSet" | "TreeSet" | "SortedSet" => Base::Set,
            "Collection" | "Iterable" => Base::Collection,
            "Iterator" => Base::Iterator,
            "Map.Entry" => Base::Entry,
            "StringBuilder" => Base::Builder,
            "StringJoiner" => Base::Joiner,
            "ZonedDateTime" => Base::Date,
            "Instant" => Base::Instant,
            "Duration" => Base::Duration,
            "ChronoUnit" => Base::Unit,
            "Month" => Base::Month,
            "DayOfWeek" => Base::Weekday,
            "ZoneId" | "ZoneOffset" => Base::Zone,
            "DateTimeFormatter" => Base::Formatter,
            "GeoPoint" => Base::Point,
            "Function"
            | "BiFunction"
            | "Predicate"
            | "BiPredicate"
            | "Consumer"
            | "BiConsumer"
            | "Supplier"
            | "UnaryOperator"
            | "BinaryOperator"
            | "ToDoubleFunction"
            | "ToIntFunction"
            | "ToLongFunction"
            | "IntFunction"
            | "DoubleUnaryOperator"
            | "IntUnaryOperator"
            | "DoubleBinaryOperator"
            | "IntBinaryOperator" => Base::Function,
            "Comparator" => Base::Comparator,
            "Optional" | "OptionalInt" | "OptionalLong" | "OptionalDouble" => Base::Optional,
            "Stream" | "IntStream" | "LongStream" | "DoubleStream" => Base::Stream,
            name if super::value::failure(name).is_some() => Base::Failure,
            _ => return None,
        };
        Some(Type::of(base))
    }

    pub fn is_primitive(self) -> bool {
        use Base::*;
        self.dims == 0
            && !self.boxed
            && matches!(
                self.base,
                Bool | Byte | Short | Char | Int | Long | Float | Double
            )
    }

    pub fn is_number(self) -> bool {
        use Base::*;
        self.dims == 0 && matches!(self.base, Byte | Short | Char | Int | Long | Float | Double)
    }

    /// The type that two numbers have after an operation on both.
    pub fn promoted(self, other: Type) -> Type {
        let bases = [Base::Double, Base::Float, Base::Long];
        let found = bases
            .into_iter()
            .find(|base| self.base == *base || other.base == *base);
        Type::of(found.unwrap_or(Base::Int))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
    Shl,
    Shr,
    UnsignedShr,
    And,
    Or,
    Xor,
    Eq,
    Ne,
    Same,
    NotSame,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Op {
    pub fn symbol(self) -> &'static str {
        match self {
            Op::Add => "+",
            Op::Sub => "-",
            Op::Mul => "*",
            Op::Div => "/",
            Op::Rem => "%",
            Op::Shl => "<<",
            Op::Shr => ">>",
            Op::UnsignedShr => ">>>",
            Op::And => "&",
            Op::Or => "|",
            Op::Xor => "^",
            Op::Eq => "==",
            Op::Ne => "!=",
            Op::Same => "===",
            Op::NotSame => "!==",
            Op::Lt => "<",
            Op::Le => "<=",
            Op::Gt => ">",
            Op::Ge => ">=",
        }
    }
}

#[derive(Clone, Debug)]
pub enum Expr {
    Const(V),
    Local(usize),
    /// A variable that the environment gives.
    Variable(Name),
    Score,
    Params,
    /// The doc values of a field.
    Doc(usize),
    Binary(Op, Box<(Expr, Expr)>),
    And(Box<(Expr, Expr)>),
    Or(Box<(Expr, Expr)>),
    Not(Box<Expr>),
    Negate(Box<Expr>),
    Plus(Box<Expr>),
    Complement(Box<Expr>),
    Cast(Type, Box<Expr>),
    InstanceOf(Box<Expr>, Type),
    If(Box<(Expr, Expr, Expr)>),
    Elvis(Box<(Expr, Expr)>),
    List(Vec<Expr>),
    Map(Vec<(Expr, Expr)>),
    /// An array of the type with zeros, of the given sizes.
    NewArray(Type, Vec<Expr>),
    Array(Type, Vec<Expr>),
    New(Name, Vec<Expr>),
    Get {
        of: Box<Expr>,
        name: Name,
        safe: bool,
    },
    Index(Box<(Expr, Expr)>),
    Call {
        of: Box<Expr>,
        name: Name,
        args: Vec<Expr>,
        safe: bool,
    },
    Static {
        class: Name,
        name: Name,
        args: Vec<Expr>,
    },
    /// A function that OpenSearch adds.
    Global(Name, Vec<Expr>),
    /// A function of the script.
    Own(usize, Vec<Expr>),
    /// A function and the local variables that it captures.
    Lambda(usize, Vec<usize>),
    /// `Class::name`
    Reference(Name, Name),
    /// `value::name`
    Bound(Box<Expr>, Name),
    Assign {
        to: Box<Target>,
        op: Option<Op>,
        value: Box<Expr>,
        /// Whether the result is what was there before.
        before: bool,
    },
}

#[derive(Clone, Debug)]
pub enum Target {
    Local(usize, Type),
    Field(Expr, Name),
    Index(Expr, Expr),
}

#[derive(Clone, Debug)]
pub enum Stmt {
    Let(usize, Type, Option<Expr>),
    Expr(Expr),
    If(Expr, Vec<Stmt>, Vec<Stmt>),
    /// A test, what follows each iteration, and the body. The flag says that the test comes last.
    Loop {
        test: Option<Expr>,
        step: Vec<Expr>,
        body: Vec<Stmt>,
        test_last: bool,
    },
    Each {
        local: usize,
        typ: Type,
        of: Expr,
        body: Vec<Stmt>,
    },
    Block(Vec<Stmt>),
    Break,
    Continue,
    Return(Option<Expr>),
    Throw(Expr),
    /// The body, and for each class of errors the variable that gets it and what to do then.
    Try(Vec<Stmt>, Vec<(Name, usize, Vec<Stmt>)>),
}

#[derive(Clone, Debug, Default)]
pub struct Function {
    /// The types of the first locals.
    pub params: Vec<Type>,
    /// The locals that a lambda gets from where it is.
    pub captures: Vec<usize>,
    pub locals: usize,
    pub returns: Option<Type>,
    pub body: Vec<Stmt>,
}

#[derive(Clone, Debug)]
pub struct Program {
    /// The first is the script itself.
    pub functions: Vec<Function>,
    pub fields: Vec<Name>,
    /// The fields that functions for vectors take.
    pub vectors: Vec<Name>,
    pub uses_score: bool,
}
