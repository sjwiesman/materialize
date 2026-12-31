// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Translation between Materialize rows and DDIR rows.
//!
//! DDIR stores a row as a key column and a value column. A Materialize row lists the key's fields
//! followed by the value's, so `(int, (List(int), int))` is three SQL columns. DDIR has no NULL, so
//! a nullable column is an `Option`. It has no strings, so `text` is a `List(int)` of UTF-8 bytes.
//!
//! A `jsonb` column takes a field of any shape. Lists and tuples become arrays, and a variant becomes
//! an object whose one key is the variant's position.

use std::fmt::{self, Write};

use anyhow::{anyhow, bail};
use corgi::{Field, Shape};
use interactive::runtime::feed::FeedDecoder;
use itertools::Itertools;
use mz_repr::adt::jsonb::{JsonbPacker, JsonbRef};
use mz_repr::{Datum, RelationDesc, Row, SqlColumnType, SqlScalarType};

use crate::HostError;
use crate::projection::Projection;

/// The key and value shapes of a DDIR collection.
pub type ColumnShapes = (Shape, Shape);

/// `Option`'s lanes, in the order DDIR declares them.
const NONE: usize = 0;
const SOME: usize = 1;

/// A key and a value in the text spelling that DDIR feeds read.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TextRow {
    pub key: String,
    pub val: String,
}

/// One DDIR value. Its `Display` is the spelling that a feed reads back.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Int(i64),
    Float(f64),
    List(Vec<Value>),
    Tuple(Vec<Value>),
    Variant(usize, Box<Value>),
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut out = String::new();
        self.write(&mut out);
        f.write_str(&out)
    }
}

impl Value {
    /// Appends the spelling that DDIR feeds use.
    ///
    /// Text is a list of its bytes, so most of what this writes is small integers. Those skip the
    /// formatting machinery, which made a replayed workload take 10% longer.
    pub fn write(&self, out: &mut String) {
        let list = |out: &mut String, name, values: &[Value]| {
            out.push_str(name);
            for (i, value) in values.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                value.write(out);
            }
            out.push(')');
        };
        let written = match self {
            Value::Int(x @ 0..1000) => {
                let digit = |n: i64| char::from(b'0' + u8::try_from(n % 10).expect("a digit"));
                if *x >= 100 {
                    out.push(digit(x / 100));
                }
                if *x >= 10 {
                    out.push(digit(x / 10));
                }
                out.push(digit(*x));
                Ok(())
            }
            Value::Int(x) => write!(out, "{x}"),
            Value::Float(x) => write!(out, "{x:?}"),
            Value::List(values) => {
                list(out, "list(", values);
                Ok(())
            }
            Value::Tuple(values) => {
                list(out, "tuple(", values);
                Ok(())
            }
            Value::Variant(lane, value) => {
                let lane = write!(out, "inject({lane},");
                value.write(out);
                out.push(')');
                lane
            }
        };
        written.expect("writing to a string succeeds");
    }
}

/// The spelling of a key that [`Value`] has, if it fits the shape.
pub fn spell(key: &str, shape: &Shape) -> Result<String, String> {
    let mut rows = FeedDecoder::new(shape, &Shape::Unit);
    rows.push(key, None, 1)?;
    let rows = rows.finish();
    Ok(values(rows.keys.root())[0].to_string())
}

fn decoder<'a>(
    rows: impl IntoIterator<Item = &'a TextRow>,
    (key, val): &ColumnShapes,
) -> Result<FeedDecoder, String> {
    let mut decoder = FeedDecoder::new(key, val);
    for row in rows {
        decoder.push(&row.key, Some(&row.val), 1)?;
    }
    Ok(decoder)
}

/// Fails unless all of these rows fit the shapes.
pub fn check<'a>(
    rows: impl IntoIterator<Item = &'a TextRow>,
    shapes: &ColumnShapes,
) -> Result<(), String> {
    decoder(rows, shapes).map(drop)
}

/// Reads rows back from text, in order, if all of them fit the shapes.
pub fn parse<'a>(
    rows: impl IntoIterator<Item = &'a TextRow>,
    shapes: &ColumnShapes,
) -> Result<Vec<(Value, Value)>, String> {
    let rows = decoder(rows, shapes)?.finish();
    Ok(values(rows.keys.root())
        .into_iter()
        .zip_eq(values(rows.vals.root()))
        .collect())
}

/// Reads every row of a DDIR column.
pub fn values(field: Field<'_>) -> Vec<Value> {
    let child = |i| values(field.child(i).expect("child of its own shape"));
    match field.shape() {
        Shape::Int => field.ints().iter().map(|x| Value::Int(*x)).collect(),
        Shape::Float => field.floats().iter().map(|x| Value::Float(*x)).collect(),
        Shape::Unit => vec![Value::Tuple(vec![]); field.len()],
        Shape::Prod(fields) => {
            let mut rows = vec![Vec::with_capacity(fields.len()); field.len()];
            for i in 0..fields.len() {
                for (row, value) in rows.iter_mut().zip_eq(child(i)) {
                    row.push(value);
                }
            }
            rows.into_iter().map(Value::Tuple).collect()
        }
        Shape::List(_) => {
            let mut elements = child(0).into_iter();
            let mut start = 0;
            let ends = field.ends();
            ends.iter()
                .map(|end| {
                    let len = usize::try_from(end - start).expect("list ends ascend");
                    start = *end;
                    Value::List(elements.by_ref().take(len).collect())
                })
                .collect()
        }
        Shape::Sum(lanes) => {
            let mut lanes: Vec<_> = (0..lanes.len()).map(|i| child(i).into_iter()).collect();
            field
                .tags()
                .iter()
                .map(|tag| {
                    let tag = usize::from(*tag);
                    let payload = lanes[tag].next().expect("a payload for each tag");
                    Value::Variant(tag, Box::new(payload))
                })
                .collect()
        }
        Shape::Opaque(_) => unreachable!("data has concrete shapes"),
    }
}

/// How many SQL columns a key or value spans, and whether a tuple wraps them.
#[derive(Clone, Copy, Debug)]
enum Group {
    Single,
    Tuple(usize),
}

impl Group {
    fn new(shape: &Shape) -> (Group, Vec<Shape>) {
        match shape {
            Shape::Unit => (Group::Tuple(0), vec![]),
            Shape::Prod(fields) => (Group::Tuple(fields.len()), fields.clone()),
            other => (Group::Single, vec![other.clone()]),
        }
    }

    fn arity(&self) -> usize {
        match self {
            Group::Single => 1,
            Group::Tuple(n) => *n,
        }
    }
}

/// The types that both SQL and DDIR have.
pub fn scalar_type(name: &str) -> Option<SqlScalarType> {
    Some(match name {
        "boolean" | "bool" => SqlScalarType::Bool,
        "smallint" | "int2" => SqlScalarType::Int16,
        "integer" | "int" | "int4" => SqlScalarType::Int32,
        "bigint" | "int8" => SqlScalarType::Int64,
        "double precision" | "double" | "float8" => SqlScalarType::Float64,
        "text" => SqlScalarType::String,
        "bytea" => SqlScalarType::Bytes,
        "jsonb" => SqlScalarType::Jsonb,
        _ => return None,
    })
}

/// The name of an SQL type without its modifiers, and with `[]` after that of each element.
pub fn type_name(typ: &SqlScalarType) -> String {
    use SqlScalarType::*;
    let name = match typ {
        Array(element) => return format!("{}[]", type_name(element)),
        List { element_type, .. } => return format!("{}[]", type_name(element_type)),
        Bool => "boolean",
        Int16 => "smallint",
        Int32 => "integer",
        Int64 => "bigint",
        UInt16 => "uint2",
        UInt32 => "uint4",
        UInt64 => "uint8",
        Float32 => "real",
        Float64 => "double precision",
        Numeric { .. } => "numeric",
        String => "text",
        Char { .. } => "character",
        VarChar { .. } => "character varying",
        Uuid => "uuid",
        Bytes => "bytea",
        Jsonb => "jsonb",
        Record { .. } => "record",
        Map { .. } => "map",
        Date => "date",
        Time => "time",
        Timestamp { .. } => "timestamp",
        TimestampTz { .. } => "timestamp with time zone",
        Interval => "interval",
        MzTimestamp => "mz_timestamp",
        // Names and the like, which are text to everybody else.
        _ => "other",
    };
    name.into()
}

/// Describes a relation with these column names and SQL types, whose rows have the given shapes.
pub fn relation_desc(
    columns: &[(String, String)],
    (key, val): &ColumnShapes,
) -> Result<RelationDesc, anyhow::Error> {
    let mut shapes = Group::new(key).1;
    shapes.extend(Group::new(val).1);
    if shapes.len() != columns.len() {
        bail!(
            "the program has {} columns but the manifest has {}",
            shapes.len(),
            columns.len()
        );
    }
    let mut desc = RelationDesc::builder();
    for ((name, typ), shape) in columns.iter().zip_eq(shapes) {
        let scalar_type = scalar_type(&typ.to_lowercase())
            .ok_or_else(|| anyhow!("column {name} has unsupported type {typ}"))?;
        // Of the SQL types only `jsonb` can have a sum for its shape, so this one stands for a null.
        let nullable = matches!(shape, Shape::Sum(_)) && scalar_type != SqlScalarType::Jsonb;
        let typ = scalar_type.nullable(nullable);
        desc = desc.with_column(name.as_str(), typ);
    }
    let desc = desc.finish();
    if let Some(name) = desc.iter_names().duplicates().next() {
        bail!("column {name} appears more than once");
    }
    Ok(desc)
}

/// Describes a relation with these column names and SQL types, all of them nullable.
pub fn append_desc(columns: &[(String, String)]) -> Result<RelationDesc, anyhow::Error> {
    let mut desc = RelationDesc::builder();
    for (name, typ) in columns {
        let scalar_type = scalar_type(&typ.to_lowercase())
            .ok_or_else(|| anyhow!("column {name} has unsupported type {typ}"))?;
        desc = desc.with_column(name.as_str(), scalar_type.nullable(true));
    }
    let desc = desc.finish();
    if let Some(name) = desc.iter_names().duplicates().next() {
        bail!("column {name} appears more than once");
    }
    Ok(desc)
}

/// The shapes of a relation that no program declares. The key is a tuple of all columns.
pub fn plain_shapes(desc: &RelationDesc) -> Result<ColumnShapes, anyhow::Error> {
    let shapes = desc.iter().map(|(name, typ)| {
        column_shape(typ)
            .ok_or_else(|| anyhow!("column {name} has unsupported type {:?}", typ.scalar_type))
    });
    let shapes = shapes.collect::<Result<_, _>>()?;
    Ok((Shape::Prod(shapes), Shape::Unit))
}

/// Converts between rows of one `RelationDesc` and rows of one DDIR shape.
#[derive(Clone, Debug)]
pub struct RowCodec {
    /// Comes before everything else in [`RowCodec::encode`].
    projection: Option<Projection>,
    columns: Vec<(SqlColumnType, Shape)>,
    key: Group,
    val: Group,
}

impl RowCodec {
    /// For a collection of which the program takes [these columns](Projection::new). The program
    /// may use `Option` for a column that has no nulls, since it may not know that.
    pub fn input(
        desc: &RelationDesc,
        columns: Option<&Vec<(String, String)>>,
        shapes: &ColumnShapes,
    ) -> Result<Self, anyhow::Error> {
        let (projection, desc) = Projection::new(desc, columns)?;
        let mut fields = Group::new(&shapes.0).1;
        fields.extend(Group::new(&shapes.1).1);
        let mut widened = RelationDesc::builder();
        for (i, (name, typ)) in desc.iter().enumerate() {
            let nullable = typ.scalar_type.clone().nullable(true);
            let optional = fields
                .get(i)
                .is_some_and(|f| column_shape(&nullable).as_ref() == Some(f));
            let typ = if optional { nullable } else { typ.clone() };
            widened = widened.with_column(name.clone(), typ);
        }
        let codec = RowCodec::new(&widened.finish(), shapes)?;
        Ok(RowCodec {
            projection: Some(projection),
            ..codec
        })
    }

    /// For a collection that the program does not declare, whose rows have the shapes of
    /// [`plain_shapes`].
    pub fn stream(
        desc: &RelationDesc,
        columns: Option<&Vec<(String, String)>>,
    ) -> Result<Self, anyhow::Error> {
        let (projection, desc) = Projection::new(desc, columns)?;
        let codec = RowCodec::new(&desc, &plain_shapes(&desc)?)?;
        Ok(RowCodec {
            projection: Some(projection),
            ..codec
        })
    }

    /// Fails if some column cannot be represented at its DDIR shape.
    pub fn new(desc: &RelationDesc, (key, val): &ColumnShapes) -> Result<Self, anyhow::Error> {
        let (key, mut shapes) = Group::new(key);
        let (val, val_shapes) = Group::new(val);
        shapes.extend(val_shapes);
        if shapes.len() != desc.arity() {
            bail!(
                "the program has {} columns but the relation has {}",
                shapes.len(),
                desc.arity()
            );
        }
        let mut columns = Vec::with_capacity(shapes.len());
        for ((name, typ), shape) in desc.iter().zip_eq(&shapes) {
            if typ.scalar_type != SqlScalarType::Jsonb || typ.nullable {
                let expected = column_shape(typ).ok_or_else(|| {
                    anyhow!("column {name} has unsupported type {:?}", typ.scalar_type)
                })?;
                if expected != *shape {
                    bail!("column {name} needs shape {expected} but the program has {shape}");
                }
            }
            columns.push((typ.clone(), shape.clone()));
        }
        Ok(RowCodec {
            projection: None,
            columns,
            key,
            val,
        })
    }

    /// Spells a Materialize row as DDIR text.
    pub fn encode(&self, row: &Row) -> Result<TextRow, HostError> {
        let projected;
        let row = match &self.projection {
            Some(projection) => {
                let row = projection.apply(row);
                projected = row.map_err(|e| HostError::Input(e.to_string()))?;
                &projected
            }
            None => row,
        };
        let mut fields = row
            .iter()
            .zip_eq(&self.columns)
            .map(|(datum, (typ, shape))| {
                if typ.scalar_type == SqlScalarType::Jsonb {
                    let json = JsonbRef::from_datum(datum).to_serde_json();
                    let value = from_json(json, shape).expect("written by `decode`");
                    return value.to_string();
                }
                let mut out = String::new();
                write_datum(&mut out, datum, typ);
                out
            });
        let mut group = |group: Group| match group {
            Group::Single => fields.next().expect("arity checked"),
            Group::Tuple(n) => {
                let fields: Vec<_> = fields.by_ref().take(n).collect();
                format!("tuple({})", fields.join(","))
            }
        };
        Ok(TextRow {
            key: group(self.key),
            val: group(self.val),
        })
    }

    /// Packs a DDIR row as a Materialize row. Fails if a value is out of range for its column.
    pub fn decode(&self, key: Value, val: Value) -> Result<Row, anyhow::Error> {
        let mut fields = Vec::with_capacity(self.columns.len());
        for (group, value) in [(self.key, key), (self.val, val)] {
            match (group, value) {
                (Group::Tuple(_), Value::Tuple(values)) => fields.extend(values),
                (_, value) => fields.push(value),
            }
        }
        debug_assert_eq!(fields.len(), self.key.arity() + self.val.arity());
        let mut row = Row::default();
        let mut packer = row.packer();
        for (value, (typ, _)) in fields.into_iter().zip_eq(&self.columns) {
            if typ.scalar_type == SqlScalarType::Jsonb {
                JsonbPacker::new(&mut packer).pack_serde_json(to_json(value)?)?;
                continue;
            }
            let value = match value {
                Value::Variant(NONE, _) => {
                    packer.push(Datum::Null);
                    continue;
                }
                Value::Variant(SOME, value) => *value,
                value => value,
            };
            match (&typ.scalar_type, value) {
                (SqlScalarType::Bool, Value::Int(x)) => packer.push(Datum::from(x != 0)),
                (SqlScalarType::Int16, Value::Int(x)) => packer.push(Datum::Int16(x.try_into()?)),
                (SqlScalarType::Int32, Value::Int(x)) => packer.push(Datum::Int32(x.try_into()?)),
                (SqlScalarType::Int64, Value::Int(x)) => packer.push(Datum::Int64(x)),
                (SqlScalarType::Float64, Value::Float(x)) => packer.push(Datum::from(x)),
                (SqlScalarType::Bytes, value) => packer.push(Datum::Bytes(&bytes(value)?)),
                (SqlScalarType::String, value) => {
                    packer.push(Datum::String(std::str::from_utf8(&bytes(value)?)?))
                }
                (typ, value) => bail!("cannot store {value} as {typ:?}"),
            }
        }
        Ok(row)
    }
}

fn to_json(value: Value) -> Result<serde_json::Value, anyhow::Error> {
    Ok(match value {
        Value::Int(x) => x.into(),
        Value::Float(x) => serde_json::Number::from_f64(x)
            .ok_or_else(|| anyhow!("jsonb cannot store {x}"))?
            .into(),
        Value::List(values) | Value::Tuple(values) => {
            let values = values.into_iter().map(to_json);
            values.collect::<Result<Vec<_>, _>>()?.into()
        }
        Value::Variant(lane, value) => {
            serde_json::Map::from_iter([(lane.to_string(), to_json(*value)?)]).into()
        }
    })
}

/// Takes back what [`to_json`] made of a value of this shape. Returns `None` for anything else.
fn from_json(json: serde_json::Value, shape: &Shape) -> Option<Value> {
    use serde_json::Value as Json;
    Some(match (json, shape) {
        (Json::Number(x), Shape::Int) => Value::Int(x.as_i64()?),
        (Json::Number(x), Shape::Float) => Value::Float(x.as_f64()?),
        (Json::Array(values), Shape::Unit) if values.is_empty() => Value::Tuple(vec![]),
        (Json::Array(values), Shape::Prod(fields)) if values.len() == fields.len() => {
            let values = values.into_iter().zip_eq(fields);
            let values = values.map(|(value, shape)| from_json(value, shape));
            Value::Tuple(values.collect::<Option<_>>()?)
        }
        (Json::Array(values), Shape::List(shape)) => {
            let values = values.into_iter().map(|value| from_json(value, shape));
            Value::List(values.collect::<Option<_>>()?)
        }
        (Json::Object(variant), Shape::Sum(lanes)) => {
            let (lane, value) = variant.into_iter().exactly_one().ok()?;
            let lane = lane.parse::<usize>().ok()?;
            Value::Variant(lane, Box::new(from_json(value, lanes.get(lane)?)?))
        }
        _ => return None,
    })
}

pub fn column_shape(typ: &SqlColumnType) -> Option<Shape> {
    let shape = match typ.scalar_type {
        SqlScalarType::Bool
        | SqlScalarType::Int16
        | SqlScalarType::Int32
        | SqlScalarType::Int64 => Shape::Int,
        SqlScalarType::Float64 => Shape::Float,
        SqlScalarType::String | SqlScalarType::Bytes => Shape::List(Box::new(Shape::Int)),
        _ => return None,
    };
    Some(if typ.nullable {
        Shape::Sum(vec![Shape::Unit, shape])
    } else {
        shape
    })
}

fn write_datum(out: &mut String, datum: Datum<'_>, typ: &SqlColumnType) {
    if typ.nullable {
        if datum.is_null() {
            write!(out, "inject({NONE},tuple())").expect("infallible");
            return;
        }
        write!(out, "inject({SOME},").expect("infallible");
    }
    match datum {
        Datum::True => out.push('1'),
        Datum::False => out.push('0'),
        Datum::Int16(x) => write!(out, "{x}").expect("infallible"),
        Datum::Int32(x) => write!(out, "{x}").expect("infallible"),
        Datum::Int64(x) => write!(out, "{x}").expect("infallible"),
        Datum::Float64(x) => write!(out, "{:?}", *x).expect("infallible"),
        Datum::String(x) => write_bytes(out, x.as_bytes()),
        Datum::Bytes(x) => write_bytes(out, x),
        other => unreachable!("{other:?} in a column of type {typ:?}"),
    }
    if typ.nullable {
        out.push(')');
    }
}

fn write_bytes(out: &mut String, bytes: &[u8]) {
    out.push_str("list(");
    for (i, byte) in bytes.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write!(out, "{byte}").expect("infallible");
    }
    out.push(')');
}

fn bytes(value: Value) -> Result<Vec<u8>, anyhow::Error> {
    let Value::List(values) = value else {
        bail!("expected a list of bytes, found {value}");
    };
    let mut bytes = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Value::Int(x) => bytes.push(u8::try_from(x)?),
            other => bail!("expected a byte, found {other}"),
        }
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn jsonb_columns_take_any_shape() {
        let text = Shape::List(Box::new(Shape::Int));
        let sum = Shape::Sum(vec![
            Shape::Unit,
            Shape::Prod(vec![text.clone(), Shape::Int]),
        ]);
        let nested = Shape::Prod(vec![text, sum.clone()]);
        let shapes = (Shape::Int, Shape::Prod(vec![nested, sum]));
        let columns = [("id", "bigint"), ("nested", "jsonb"), ("choice", "jsonb")];
        let columns = columns.map(|(name, typ)| (name.to_string(), typ.to_string()));
        let desc = relation_desc(&columns, &shapes).unwrap();
        assert!(desc.iter_types().all(|typ| !typ.nullable));

        let pair = |x| Value::Tuple(vec![Value::List(vec![]), Value::Int(x)]);
        let some = |x| Value::Variant(1, Box::new(pair(x)));
        let none = Value::Variant(0, Box::new(Value::Tuple(vec![])));
        let list = Value::List(vec![Value::Int(1), Value::Int(2)]);
        let val = Value::Tuple(vec![Value::Tuple(vec![list, some(i64::MIN)]), none]);
        let codec = RowCodec::new(&desc, &shapes).unwrap();
        let row = codec.decode(Value::Int(7), val.clone()).unwrap();
        let expected = TextRow {
            key: "7".into(),
            val: val.to_string(),
        };
        assert_eq!(codec.encode(&row).unwrap(), expected);
    }
}
