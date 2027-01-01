// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Values as DDIR spells them in programs, and as bytes in rows.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;

use anyhow::{anyhow, bail, ensure};
use mz_ddir_client::Bytes;
use mz_ddir_client::wire::{Input, write_byte_list, write_int, write_uint};

/// The type of a [`Value`]. The bytes of a value do not say which it is.
#[derive(Clone, Debug, PartialEq)]
pub enum Shape {
    Int,
    Float,
    List(Box<Shape>),
    Tuple(Vec<Shape>),
}

impl Shape {
    /// Reads a shape as programs spell it.
    pub fn parse(text: &str) -> Result<Self, anyhow::Error> {
        let mut rest = text;
        let shape = Self::read(&mut rest)?;
        ensure!(rest.trim().is_empty(), "unexpected {rest:?} after a shape");
        Ok(shape)
    }

    fn read(rest: &mut &str) -> Result<Self, anyhow::Error> {
        *rest = rest.trim_start();
        for (name, shape) in [("int", Shape::Int), ("float", Shape::Float)] {
            if let Some(after) = rest.strip_prefix(name) {
                *rest = after;
                return Ok(shape);
            }
        }
        if let Some(inner) = rest.strip_prefix("List(") {
            *rest = inner;
            let item = Self::read(rest)?;
            let after = rest.trim_start().strip_prefix(')');
            *rest = after.ok_or_else(|| anyhow!("expected ) in a shape"))?;
            return Ok(Shape::List(Box::new(item)));
        }
        let inner = rest.strip_prefix('(');
        *rest = inner.ok_or_else(|| anyhow!("{rest:?} is no shape"))?;
        let mut fields = vec![];
        loop {
            *rest = rest.trim_start();
            if let Some(after) = rest.strip_prefix(')') {
                *rest = after;
                return Ok(Shape::Tuple(fields));
            }
            if !fields.is_empty() {
                let after = rest.strip_prefix(',');
                *rest = after.ok_or_else(|| anyhow!("expected , or ) in a shape"))?;
            }
            fields.push(Self::read(rest)?);
        }
    }
}

impl fmt::Display for Shape {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Shape::Int => f.write_str("int"),
            Shape::Float => f.write_str("float"),
            Shape::List(item) => write!(f, "List({item})"),
            Shape::Tuple(fields) => {
                let fields: Vec<_> = fields.iter().map(|field| field.to_string()).collect();
                write!(f, "({})", fields.join(", "))
            }
        }
    }
}

/// The shape of the elements of a list, as programs spell both.
pub fn element(list: &str) -> &str {
    let inner = list.strip_prefix("List(");
    let inner = inner.and_then(|inner| inner.strip_suffix(')'));
    inner.expect("the shape of a list")
}

#[derive(Clone, Debug)]
pub enum Value {
    Int(i64),
    Float(f64),
    /// A list of integers that are all from 0 to 255, such as a text. `List` only has those if it
    /// is empty.
    Bytes(Bytes),
    List(Vec<Value>),
    Tuple(Vec<Value>),
}

/// Equal values have equal bytes, so these tell 0.0 from -0.0.
impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        let rank = |value: &Value| match value {
            Value::Int(_) => 0,
            Value::Float(_) => 1,
            Value::Bytes(_) => 2,
            Value::List(_) => 3,
            Value::Tuple(_) => 4,
        };
        match (self, other) {
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (Value::Float(a), Value::Float(b)) => a.total_cmp(b),
            (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
            (Value::List(a), Value::List(b)) | (Value::Tuple(a), Value::Tuple(b)) => a.cmp(b),
            (a, b) => rank(a).cmp(&rank(b)),
        }
    }
}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Value {}

impl From<&[u8]> for Value {
    fn from(bytes: &[u8]) -> Self {
        match bytes.is_empty() {
            true => Value::List(vec![]),
            false => Value::Bytes(Bytes::copy_from_slice(bytes)),
        }
    }
}

impl From<&str> for Value {
    fn from(text: &str) -> Self {
        text.as_bytes().into()
    }
}

impl Value {
    pub fn unit() -> Self {
        Value::Tuple(vec![])
    }

    /// Reads the only value of some bytes, which share their memory with its texts.
    pub fn from_bytes(bytes: &Bytes, shape: &Shape) -> Result<Self, anyhow::Error> {
        let mut input = Input(bytes);
        let value = Self::read(&mut input, bytes, shape)?;
        input.end()?;
        Ok(value)
    }

    fn read(input: &mut Input<'_>, all: &Bytes, shape: &Shape) -> Result<Self, anyhow::Error> {
        Ok(match shape {
            Shape::Int => Value::Int(input.int()?),
            Shape::Float => {
                let bytes = input.take(8)?.try_into().expect("eight bytes");
                Value::Float(f64::from_le_bytes(bytes))
            }
            Shape::Tuple(fields) if fields.is_empty() => {
                ensure!(input.take(1)? == [0], "expected an empty tuple");
                Value::unit()
            }
            Shape::Tuple(fields) => {
                let fields = fields.iter().map(|field| Self::read(input, all, field));
                Value::Tuple(fields.collect::<Result<_, _>>()?)
            }
            Shape::List(item) => {
                let header = input.uint()?;
                let len = usize::try_from(header / 2)?;
                ensure!(len <= input.0.len(), "unexpected end of a list");
                if header % 2 == 1 {
                    ensure!(**item == Shape::Int, "expected a list of {item}");
                    return Ok(Value::Bytes(all.slice_ref(input.take(len)?)));
                }
                let items = (0..len).map(|_| Self::read(input, all, item));
                Value::List(items.collect::<Result<_, _>>()?)
            }
        })
    }

    /// The bytes of a row's key or value.
    pub fn to_bytes(&self) -> Bytes {
        let mut out = vec![];
        self.write(&mut out);
        out.into()
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Value::Int(x) => write_int(out, *x),
            Value::Float(x) => out.extend_from_slice(&x.to_le_bytes()),
            Value::Bytes(bytes) => write_byte_list(out, bytes),
            Value::List(items) => {
                write_uint(out, u64::try_from(items.len() * 2).expect("lengths fit"));
                items.iter().for_each(|item| item.write(out));
            }
            Value::Tuple(fields) if fields.is_empty() => out.push(0),
            Value::Tuple(fields) => fields.iter().for_each(|field| field.write(out)),
        }
    }

    pub fn int(&self) -> Result<i64, anyhow::Error> {
        match self {
            Value::Int(x) => Ok(*x),
            other => bail!("expected an integer, found {other:?}"),
        }
    }

    pub fn float(&self) -> Result<f64, anyhow::Error> {
        match self {
            Value::Float(x) => Ok(*x),
            other => bail!("expected a float, found {other:?}"),
        }
    }

    pub fn items(&self) -> Result<Cow<'_, [Value]>, anyhow::Error> {
        match self {
            Value::List(items) | Value::Tuple(items) => Ok(Cow::Borrowed(items)),
            Value::Bytes(bytes) => {
                let items = bytes.iter().map(|byte| Value::Int((*byte).into()));
                Ok(Cow::Owned(items.collect()))
            }
            other => bail!("expected a list or tuple, found {other:?}"),
        }
    }

    /// The elements of a list of integers.
    pub fn ints(&self) -> Result<Vec<i64>, anyhow::Error> {
        match self {
            Value::Bytes(bytes) => Ok(bytes.iter().map(|byte| (*byte).into()).collect()),
            Value::List(items) => items.iter().map(|item| item.int()).collect(),
            other => bail!("expected a list, found {other:?}"),
        }
    }

    /// The fields of a tuple of this size.
    pub fn fields<const N: usize>(&self) -> Result<&[Value; N], anyhow::Error> {
        let Value::Tuple(items) = self else {
            bail!("expected a tuple, found {self:?}");
        };
        let count = items.len();
        let fields = items.as_slice().try_into();
        fields.map_err(|_| anyhow!("expected {N} fields, found {count}"))
    }

    pub fn text(&self) -> Result<&str, anyhow::Error> {
        match self {
            Value::Bytes(bytes) => Ok(std::str::from_utf8(bytes)?),
            Value::List(items) if items.is_empty() => Ok(""),
            other => bail!("expected a text, found {other:?}"),
        }
    }
}

/// A program to run once, with the shapes of what it returns.
#[derive(Clone, Debug)]
pub struct Query {
    pub query: mz_ddir_client::Query,
    /// The shape of each output's rows, which are pairs of a key and a value.
    pub shapes: BTreeMap<String, Shape>,
}

/// The rows of each output as key, value and number of copies.
#[derive(Clone, Debug, Default)]
pub struct Answer {
    pub outputs: BTreeMap<String, Vec<(Value, Value, i64)>>,
}

impl Query {
    /// Reads the host's answer to this query.
    pub fn read(&self, answer: &mz_ddir_client::Answer) -> Result<Answer, anyhow::Error> {
        let mut outputs = BTreeMap::new();
        for (name, rows) in &answer.outputs {
            let Some(Shape::Tuple(shape)) = self.shapes.get(name) else {
                bail!("the query has no output {name}");
            };
            let [key_shape, val_shape] = shape.as_slice() else {
                bail!("the rows of {name} are no pairs");
            };
            let rows = rows.iter().map(|(key, val, diff)| {
                let key = Value::from_bytes(key, key_shape)?;
                let val = Value::from_bytes(val, val_shape)?;
                Ok::<_, anyhow::Error>((key, val, *diff))
            });
            let rows = rows.collect::<Result<Vec<_>, _>>();
            let rows = rows.map_err(|e| e.context(format!("reading the output {name}")))?;
            outputs.insert(name.clone(), rows);
        }
        Ok(Answer { outputs })
    }
}

/// Bytes, or numbers that sort between them, as a literal of a program.
pub fn list(items: impl IntoIterator<Item = i64>) -> String {
    let items: Vec<_> = items.into_iter().map(|x| x.to_string()).collect();
    if items.is_empty() {
        "[] : List(int)".into()
    } else {
        format!("[{}]", items.join(","))
    }
}

/// The text of a key that sorts in the opposite order, which has each byte subtracted from 255
/// and 256 at the end.
pub fn turned(key: &Value) -> Result<String, anyhow::Error> {
    let mut items = key.ints()?;
    items.pop();
    let bytes = items.into_iter().map(|x| u8::try_from(255 - x));
    Ok(String::from_utf8(bytes.collect::<Result<_, _>>()?)?)
}

pub fn bytes(text: &str) -> impl Iterator<Item = i64> + '_ {
    text.bytes().map(i64::from)
}

/// A number as a literal of a program, which has no exponents.
pub fn float(x: f64) -> String {
    let text = format!("{x}");
    if text.contains('.') {
        text
    } else {
        format!("{text}.0")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn values_are_read_back() {
        let shape = "(List(int), (), List(int), int, float, List((int, List(int))), List(int))";
        let shape = Shape::parse(shape).unwrap();
        assert_eq!(Shape::parse(&shape.to_string()).unwrap(), shape);
        let pair = Value::Tuple(vec![Value::Int(-1), "é".into()]);
        let wide = Value::List(vec![Value::Int(1), Value::Int(256)]);
        let value = Value::Tuple(vec![
            "hi".into(),
            Value::unit(),
            "".into(),
            Value::Int(-3),
            Value::Float(2e300),
            Value::List(vec![pair]),
            wide.clone(),
        ]);
        let bytes = value.to_bytes();
        let back = Value::from_bytes(&bytes, &shape).unwrap();
        assert_eq!(back, value);
        let items = back.items().unwrap();
        assert_eq!(items[0].text().unwrap(), "hi");
        assert_eq!(items[2].text().unwrap(), "");
        assert_eq!(wide.ints().unwrap(), [1, 256]);
        assert!(Value::from_bytes(&bytes.slice(1..), &shape).is_err());
        assert!(Value::from_bytes(&bytes.slice(..bytes.len() - 1), &shape).is_err());
        for bad in ["(int", "int int", "text", "List(int", "(int int)", ""] {
            assert!(Shape::parse(bad).is_err(), "{bad}");
        }
    }
}
