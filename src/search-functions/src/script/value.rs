// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The values of a running script, with the equality, order and texts that they have in Java.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::ast::Name;
use super::time::{Moment, Zone};

#[derive(Clone, Debug, PartialEq)]
pub enum V {
    Null,
    Bool(bool),
    Char(u16),
    /// Also bytes and shorts, since only conversions to them make a difference.
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Text(Name),
    Date(Moment, Zone),
    Instant(Moment),
    /// In nanoseconds.
    Duration(i128),
    /// From 1 for January.
    Month(u32),
    /// From 1 for Monday.
    Weekday(u32),
    Unit(Unit),
    /// One of `ChronoField`, by its name.
    Part(&'static str),
    Zone(Zone),
    Formatter(Name),
    Point(f64, f64),
    Failure(Arc<Fail>),
    /// The doc values of a field.
    Doc(usize),
    Params,
    /// Something in the heap of the run.
    Ref(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Unit {
    Nanos,
    Micros,
    Millis,
    Seconds,
    Minutes,
    Hours,
    HalfDays,
    Days,
    Weeks,
    Months,
    Years,
    Decades,
    Centuries,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Any,
    Int,
    Long,
    Double,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sort {
    /// In the order of Java's `HashMap`.
    Hash,
    Insertion,
    Natural,
}

/// A map or, without the values, a set.
#[derive(Clone, Debug)]
pub struct Table {
    pub sort: Sort,
    buckets: usize,
    next: u64,
    entries: BTreeMap<Key, (u64, V, V)>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Key {
    Null,
    Bool(bool),
    Char(u16),
    Int(i32),
    Long(i64),
    Float(u32),
    Double(u64),
    Text(Name),
    List(Vec<Key>),
    Other(String),
}

/// How the heap holds a list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Growth {
    Free,
    /// An array of the type.
    Fixed(super::ast::Type),
    ReadOnly,
}

#[derive(Clone, Debug)]
pub enum Object {
    List(Vec<V>, Growth),
    Map(Table),
    Set(Table),
    Entry(V, V),
    Iterator(Vec<V>, usize),
    Builder(String),
    Joiner {
        parts: Vec<String>,
        separator: String,
        around: (String, String),
    },
    Stream(Vec<V>, Kind),
    Optional(Option<V>),
    Function(Function),
    Comparator(Comparator),
    Collector(Collector),
}

#[derive(Clone, Debug)]
pub enum Function {
    /// The number of the function and what it captures.
    Lambda(usize, Vec<V>),
    Reference(Name, Name),
    Bound(V, Name),
}

/// The values are functions or comparators.
#[derive(Clone, Debug)]
pub enum Comparator {
    Natural,
    Reversed(V),
    /// Compares keys that a function finds, with another comparator if there is one.
    By(V, Option<V>),
    Then(V, V),
    /// Whether nulls are first.
    Nulls(bool, V),
    /// Compares keys of entries, or else values.
    Entry(bool, Option<V>),
}

/// The values are functions, comparators or collectors.
#[derive(Clone, Debug)]
pub enum Collector {
    List,
    Set,
    Count,
    Join(String, String, String),
    Average(V),
    Sum(V, Kind),
    Extreme(V, bool),
    Mapping(V, V),
    Reducing(Option<V>, Option<V>, V),
    Grouping(V, Option<V>),
    Partitioning(V, Option<V>),
    Map(V, V, Option<V>),
    Then(V, V),
    To(V),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fail {
    /// The class in Java without its package.
    pub class: &'static str,
    pub message: String,
}

pub type Result<T = V> = std::result::Result<T, Box<Fail>>;

pub fn fail<T>(class: &'static str, message: impl Into<String>) -> Result<T> {
    Err(Box::new(Fail {
        class,
        message: message.into(),
    }))
}

/// Nothing can catch this class.
pub const LIMIT: &str = "PainlessError";
pub const ARGUMENT: &str = "IllegalArgumentException";
pub const STATE: &str = "IllegalStateException";
pub const CAST: &str = "ClassCastException";
pub const NULL: &str = "NullPointerException";
pub const INDEX: &str = "IndexOutOfBoundsException";
pub const ARITHMETIC: &str = "ArithmeticException";
pub const UNSUPPORTED: &str = "UnsupportedOperationException";
pub const NUMBER_FORMAT: &str = "NumberFormatException";
pub const DATE_TIME: &str = "DateTimeException";

/// Classes of errors, each with its base.
const FAILURES: &[(&str, &str)] = &[
    ("Exception", ""),
    ("RuntimeException", "Exception"),
    (ARGUMENT, "RuntimeException"),
    (STATE, "RuntimeException"),
    (CAST, "RuntimeException"),
    (NULL, "RuntimeException"),
    (INDEX, "RuntimeException"),
    ("ArrayIndexOutOfBoundsException", INDEX),
    ("StringIndexOutOfBoundsException", INDEX),
    (ARITHMETIC, "RuntimeException"),
    (UNSUPPORTED, "RuntimeException"),
    (NUMBER_FORMAT, ARGUMENT),
    (DATE_TIME, "RuntimeException"),
    ("DateTimeParseException", DATE_TIME),
    ("NoSuchElementException", "RuntimeException"),
];

pub fn failure(name: &str) -> Option<&'static str> {
    let mut classes = FAILURES.iter().map(|(class, _)| *class);
    classes.find(|class| *class == name)
}

impl Fail {
    pub fn is_a(&self, class: &str) -> bool {
        let mut own = self.class;
        loop {
            if own == class {
                return true;
            }
            match FAILURES.iter().find(|(name, _)| *name == own) {
                Some((_, base)) => own = base,
                None => return false,
            }
        }
    }
}

impl V {
    pub fn text(text: impl AsRef<str>) -> V {
        V::Text(Arc::from(text.as_ref()))
    }

    #[allow(clippy::as_conversions)]
    pub fn number(&self) -> Option<f64> {
        Some(match self {
            V::Char(n) => f64::from(*n),
            V::Int(n) => f64::from(*n),
            V::Long(n) => *n as f64,
            V::Float(n) => f64::from(*n),
            V::Double(n) => *n,
            _ => return None,
        })
    }

    /// A number without a fraction.
    pub fn integer(&self) -> Option<i64> {
        match self {
            V::Char(n) => Some(i64::from(*n)),
            V::Int(n) => Some(i64::from(*n)),
            V::Long(n) => Some(*n),
            _ => None,
        }
    }
}

impl Table {
    pub fn new(sort: Sort) -> Table {
        Table {
            sort,
            buckets: 16,
            next: 0,
            entries: BTreeMap::new(),
        }
    }

    /// Prepared for a number of entries like the constructors of Java that copy.
    pub fn sized(sort: Sort, len: usize, least: usize) -> Table {
        let buckets = (len.saturating_mul(4) / 3 + 1)
            .max(least)
            .next_power_of_two();
        Table {
            buckets,
            ..Table::new(sort)
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn get(&self, key: &Key) -> Option<&V> {
        self.entries.get(key).map(|(_, _, value)| value)
    }

    /// Returns what was there.
    pub fn put(&mut self, key: Key, name: V, value: V) -> Option<V> {
        if let Some((_, _, old)) = self.entries.get_mut(&key) {
            return Some(std::mem::replace(old, value));
        }
        self.entries.insert(key, (self.next, name, value));
        self.next += 1;
        if self.entries.len() > self.buckets / 4 * 3 {
            self.buckets *= 2;
        }
        None
    }

    pub fn remove(&mut self, key: &Key) -> Option<V> {
        self.entries.remove(key).map(|(_, _, value)| value)
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// The entries in the order that Java iterates over them.
    pub fn entries(&self) -> Vec<(V, V)> {
        let mut entries: Vec<_> = self.entries.iter().collect();
        match self.sort {
            Sort::Natural => {}
            Sort::Insertion => entries.sort_by_key(|(_, (number, _, _))| *number),
            Sort::Hash => entries.sort_by_cached_key(|(key, (number, _, _))| {
                let hash = hash(key).cast_unsigned();
                #[allow(clippy::as_conversions)]
                let bucket = (hash ^ (hash >> 16)) as usize & (self.buckets - 1);
                (bucket, *number)
            }),
        }
        let entries = entries.into_iter();
        entries
            .map(|(_, (_, key, value))| (key.clone(), value.clone()))
            .collect()
    }
}

/// `hashCode` of Java.
#[allow(clippy::as_conversions)]
pub fn hash(key: &Key) -> i32 {
    let long = |bits: u64| (bits ^ (bits >> 32)) as u32;
    let text = |text: &str| {
        let units = text.encode_utf16();
        units.fold(0i32, |h, unit| {
            h.wrapping_mul(31).wrapping_add(i32::from(unit))
        })
    };
    match key {
        Key::Null => 0,
        Key::Bool(true) => 1231,
        Key::Bool(false) => 1237,
        Key::Char(n) => i32::from(*n),
        Key::Int(n) => *n,
        Key::Long(n) => long(n.cast_unsigned()).cast_signed(),
        Key::Float(bits) => bits.cast_signed(),
        Key::Double(bits) => long(*bits).cast_signed(),
        Key::Text(name) => text(name),
        Key::List(keys) => keys
            .iter()
            .fold(1i32, |h, key| h.wrapping_mul(31).wrapping_add(hash(key))),
        Key::Other(name) => text(name),
    }
}

/// The text of a number in Java from its shortest digits like `1.5e-7`.
fn java_number(shortest: &str) -> String {
    let (sign, shortest) = match shortest.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", shortest),
    };
    let (mantissa, exponent) = shortest.split_once('e').unwrap_or((shortest, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let or_zero = |text: &str| if text.is_empty() { "0" } else { text }.to_owned();
    if digits == "0" {
        return format!("{sign}0.0");
    }
    if (-3..7).contains(&exponent) {
        let whole = usize::try_from(exponent + 1).unwrap_or(0);
        if exponent < 0 {
            let zeros = "0".repeat(usize::try_from(-exponent - 1).unwrap_or(0));
            return format!("{sign}0.{zeros}{digits}");
        }
        let padded = format!("{digits:0<whole$}");
        let (whole, fraction) = padded.split_at(whole);
        return format!("{sign}{whole}.{}", or_zero(fraction));
    }
    let (first, rest) = digits.split_at(1);
    format!("{sign}{first}.{}E{exponent}", or_zero(rest))
}

/// The digits that Java shows. Where one would do, it takes the closest number with two.
fn shortest(digits: String, two: impl FnOnce() -> String) -> String {
    if digits.contains('.') {
        return digits;
    }
    two().replace(".0e", "e")
}

pub fn double_text(n: f64) -> String {
    if n.is_nan() {
        "NaN".to_owned()
    } else if n.is_infinite() {
        if n > 0.0 { "Infinity" } else { "-Infinity" }.to_owned()
    } else {
        java_number(&shortest(format!("{n:e}"), || format!("{n:.1e}")))
    }
}

pub fn float_text(n: f32) -> String {
    if n.is_finite() {
        java_number(&shortest(format!("{n:e}"), || format!("{n:.1e}")))
    } else {
        double_text(f64::from(n))
    }
}

/// A number with a fixed count of decimals, rounded half up from its shortest digits as Java does.
pub fn fixed_text(n: f64, decimals: usize) -> String {
    if !n.is_finite() {
        return double_text(n);
    }
    let plain = format!("{}", n.abs());
    let (whole, fraction) = plain.split_once('.').unwrap_or((&plain, ""));
    let mut digits: Vec<u8> = whole.bytes().collect();
    digits.extend(
        fraction
            .bytes()
            .chain(std::iter::repeat(b'0'))
            .take(decimals),
    );
    if fraction
        .as_bytes()
        .get(decimals)
        .is_some_and(|d| *d >= b'5')
    {
        let mut carry = true;
        for digit in digits.iter_mut().rev() {
            if !carry {
                break;
            }
            carry = *digit == b'9';
            *digit = if carry { b'0' } else { *digit + 1 };
        }
        if carry {
            digits.insert(0, b'1');
        }
    }
    let digits: String = digits.into_iter().map(char::from).collect();
    let (whole, fraction) = digits.split_at(digits.len() - decimals);
    let sign = if n.is_sign_negative() { "-" } else { "" };
    match decimals {
        0 => format!("{sign}{whole}"),
        _ => format!("{sign}{whole}.{fraction}"),
    }
}

/// `Integer.toString` and its like in any base from 2 to 36.
pub fn radix_text(n: i128, radix: u32) -> String {
    let mut rest = n.unsigned_abs();
    let mut digits = Vec::new();
    loop {
        let digit = u32::try_from(rest % u128::from(radix)).unwrap_or(0);
        digits.push(char::from_digit(digit, radix).unwrap_or('0'));
        rest /= u128::from(radix);
        if rest == 0 {
            break;
        }
    }
    if n < 0 {
        digits.push('-');
    }
    digits.into_iter().rev().collect()
}
