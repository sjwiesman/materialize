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

use anyhow::{anyhow, bail};
use corgi::Shape;
use itertools::Itertools;
use mz_ddir_client::Bytes;
use mz_ddir_client::wire::{Input, write_byte_list, write_int, write_uint};
use mz_repr::adt::jsonb::{JsonbPacker, JsonbRef};
use mz_repr::{Datum, RelationDesc, Row, RowPacker, SqlColumnType, SqlScalarType};

use crate::HostError;
use crate::encoding::{
    EncodedRow, ListOf, read_float, read_lane, read_list, read_unit, write_header, write_ints,
};
use crate::projection::Projection;

/// The key and value shapes of a DDIR collection.
pub type ColumnShapes = (Shape, Shape);

/// `Option`'s lanes, in the order DDIR declares them.
const NONE: u8 = 0;
const SOME: u8 = 1;

/// One DDIR value, for the columns whose shape says nothing about their type.
#[derive(Clone, Debug, PartialEq)]
enum Value {
    Int(i64),
    Float(f64),
    List(Vec<Value>),
    Tuple(Vec<Value>),
    Variant(usize, Box<Value>),
}

impl Value {
    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Value::Int(x) => write_int(out, *x),
            Value::Float(x) => out.extend_from_slice(&x.to_le_bytes()),
            Value::List(values) => {
                let ints = values.iter().map(|value| match value {
                    Value::Int(x) => Some(*x),
                    _ => None,
                });
                match ints.collect::<Option<Vec<_>>>() {
                    Some(ints) => write_ints(out, &ints),
                    None => {
                        write_header(out, values.len());
                        values.iter().for_each(|value| value.write(out));
                    }
                }
            }
            Value::Tuple(values) if values.is_empty() => out.push(0),
            Value::Tuple(values) => values.iter().for_each(|value| value.write(out)),
            Value::Variant(lane, value) => {
                write_uint(out, u64::try_from(*lane).expect("few lanes"));
                value.write(out);
            }
        }
    }

    fn read(input: &mut Input<'_>, shape: &Shape) -> Result<Self, anyhow::Error> {
        Ok(match shape {
            Shape::Int => Value::Int(input.int()?),
            Shape::Float => Value::Float(read_float(input)?),
            Shape::Unit => {
                read_unit(input)?;
                Value::Tuple(vec![])
            }
            Shape::Prod(fields) => {
                let fields = fields.iter().map(|field| Value::read(input, field));
                Value::Tuple(fields.collect::<Result<_, _>>()?)
            }
            Shape::List(item) => match read_list(input, **item == Shape::Int)? {
                ListOf::Bytes(bytes) => {
                    Value::List(bytes.iter().map(|x| Value::Int((*x).into())).collect())
                }
                ListOf::Elements(len) => {
                    let items = (0..len).map(|_| Value::read(input, item));
                    Value::List(items.collect::<Result<_, _>>()?)
                }
            },
            Shape::Sum(lanes) => {
                let lane = read_lane(input, lanes.len())?;
                Value::Variant(lane, Box::new(Value::read(input, &lanes[lane])?))
            }
            Shape::Opaque(_) => bail!("data has concrete shapes"),
        })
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

    /// The DDIR row of a Materialize row.
    pub fn encode(&self, row: &Row) -> Result<EncodedRow, HostError> {
        let mut out = vec![];
        let (middle, _) = self.write(row, &mut out, None)?;
        let bytes = Bytes::from(out);
        Ok(EncodedRow {
            key: bytes.slice(..middle),
            val: bytes.slice(middle..),
        })
    }

    pub fn arity(&self) -> usize {
        self.columns.len()
    }

    /// Writes the DDIR row of a Materialize row. Returns where the key ends, and where the first `by`
    /// columns end, or the key without that.
    pub fn write(
        &self,
        row: &Row,
        out: &mut Vec<u8>,
        by: Option<usize>,
    ) -> Result<(usize, usize), HostError> {
        let projected;
        let row = match &self.projection {
            Some(projection) => {
                let row = projection.apply(row);
                projected = row.map_err(|e| HostError::Input(e.to_string()))?;
                &projected
            }
            None => row,
        };
        let mut fields = row.iter().zip_eq(&self.columns);
        let (mut written, mut prefix) = (0, out.len());
        let mut group = |group: Group| {
            if group.arity() == 0 {
                out.push(0);
            }
            for (datum, (typ, shape)) in fields.by_ref().take(group.arity()) {
                if typ.scalar_type == SqlScalarType::Jsonb {
                    let json = JsonbRef::from_datum(datum).to_serde_json();
                    let value = from_json(json, shape).expect("written by `decode`");
                    value.write(out);
                } else {
                    write_datum(out, datum, typ);
                }
                written += 1;
                if by == Some(written) {
                    prefix = out.len();
                }
            }
            out.len()
        };
        let middle = group(self.key);
        group(self.val);
        Ok((middle, if by.is_some() { prefix } else { middle }))
    }

    /// Packs a DDIR row as a Materialize row. Fails if it does not fit the shapes, or a value is out of
    /// range for its column.
    pub fn decode(&self, encoded: &EncodedRow) -> Result<Row, anyhow::Error> {
        let mut row = Row::default();
        let mut packer = row.packer();
        let mut columns = self.columns.iter();
        for (group, bytes) in [(self.key, &encoded.key), (self.val, &encoded.val)] {
            let mut input = Input(bytes);
            if group.arity() == 0 {
                read_unit(&mut input)?;
            }
            for (typ, shape) in columns.by_ref().take(group.arity()) {
                if typ.scalar_type == SqlScalarType::Jsonb {
                    let value = Value::read(&mut input, shape)?;
                    JsonbPacker::new(&mut packer).pack_serde_json(to_json(value)?)?;
                } else {
                    read_datum(&mut input, typ, &mut packer)?;
                }
            }
            input.end()?;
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
        SqlScalarType::List {
            ref element_type, ..
        } => {
            let element = (**element_type).clone().nullable(false);
            Shape::List(Box::new(column_shape(&element)?))
        }
        _ => return None,
    };
    Some(if typ.nullable {
        Shape::Sum(vec![Shape::Unit, shape])
    } else {
        shape
    })
}

fn write_datum(out: &mut Vec<u8>, datum: Datum<'_>, typ: &SqlColumnType) {
    if typ.nullable {
        out.push(if datum.is_null() { NONE } else { SOME });
    }
    match datum {
        Datum::Null => out.push(0),
        Datum::Float64(x) => out.extend_from_slice(&x.to_le_bytes()),
        Datum::String(x) => write_byte_list(out, x.as_bytes()),
        Datum::Bytes(x) => write_byte_list(out, x),
        Datum::List(list) => {
            let element = typ.scalar_type.unwrap_list_element_type();
            let element = element.clone().nullable(false);
            if column_shape(&element) == Some(Shape::Int) {
                let ints: Vec<_> = list.iter().map(datum_int).collect();
                write_ints(out, &ints);
                return;
            }
            write_header(out, list.iter().count());
            for datum in list.iter() {
                write_datum(out, datum, &element);
            }
        }
        other => write_int(out, datum_int(other)),
    }
}

/// The integer of a datum whose column has the shape of one.
fn datum_int(datum: Datum<'_>) -> i64 {
    match datum {
        Datum::True => 1,
        Datum::False => 0,
        Datum::Int16(x) => x.into(),
        Datum::Int32(x) => x.into(),
        Datum::Int64(x) => x,
        other => unreachable!("{other:?} in a column of integers"),
    }
}

fn read_datum(
    input: &mut Input<'_>,
    typ: &SqlColumnType,
    packer: &mut RowPacker<'_>,
) -> Result<(), anyhow::Error> {
    if typ.nullable && read_lane(input, 2)? == usize::from(NONE) {
        read_unit(input)?;
        packer.push(Datum::Null);
        return Ok(());
    }
    packer.push(match typ.scalar_type {
        SqlScalarType::Bool => Datum::from(input.int()? != 0),
        SqlScalarType::Int16 => Datum::Int16(input.int()?.try_into()?),
        SqlScalarType::Int32 => Datum::Int32(input.int()?.try_into()?),
        SqlScalarType::Int64 => Datum::Int64(input.int()?),
        SqlScalarType::Float64 => Datum::from(read_float(input)?),
        SqlScalarType::Bytes => Datum::Bytes(read_bytes(input)?),
        SqlScalarType::String => Datum::String(std::str::from_utf8(read_bytes(input)?)?),
        _ => unreachable!("other types have no shape"),
    });
    Ok(())
}

/// Reads a list whose elements must all be bytes.
fn read_bytes<'a>(input: &mut Input<'a>) -> Result<&'a [u8], anyhow::Error> {
    match read_list(input, true)? {
        ListOf::Bytes(bytes) => Ok(bytes),
        ListOf::Elements(0) => Ok(&[]),
        ListOf::Elements(_) => bail!("expected a list of bytes"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoding::check_row;

    #[mz_ore::test]
    fn lists_have_their_canonical_form() {
        let list = |element: SqlScalarType| SqlScalarType::List {
            element_type: Box::new(element),
            custom_id: None,
        };
        let text = |text| Datum::String(text);
        let mut row = Row::default();
        let mut packer = row.packer();
        packer.push_list([Datum::Int64(1), Datum::Int64(255)]);
        packer.push_list([Datum::Int64(1), Datum::Int64(256)]);
        packer.push_list([Datum::True, Datum::False]);
        packer.push_list([Datum::from(0.5)]);
        packer.push_list([text("a"), text("")]);
        packer.push_list_with(|packer| {
            packer.push_list([Datum::Int64(7)]);
            packer.push_list(std::iter::empty::<Datum>());
        });
        packer.push_list(std::iter::empty::<Datum>());
        let elements = [
            SqlScalarType::Int64,
            SqlScalarType::Int64,
            SqlScalarType::Bool,
            SqlScalarType::Float64,
            SqlScalarType::String,
            list(SqlScalarType::Int64),
            SqlScalarType::String,
        ];
        for (datum, element) in row.iter().zip_eq(elements) {
            let typ = list(element).nullable(false);
            let mut bytes = vec![];
            write_datum(&mut bytes, datum, &typ);
            crate::encoding::check_value(&bytes, &column_shape(&typ).unwrap()).unwrap();
        }
    }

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
        let (mut key, mut bytes) = (vec![], vec![]);
        Value::Int(7).write(&mut key);
        val.write(&mut bytes);
        let encoded = EncodedRow {
            key: key.into(),
            val: bytes.into(),
        };
        check_row(&encoded, &shapes).unwrap();
        let row = codec.decode(&encoded).unwrap();
        assert_eq!(codec.encode(&row).unwrap(), encoded);
    }
}
