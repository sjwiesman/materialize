// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Moves keys and values between DDIR's columns and the bytes that [`mz_ddir_client::wire`] defines.

use std::borrow::Cow;

use anyhow::{Context, bail, ensure};
use corgi::{Field, Handle, Heap, Shape, build};
use interactive::runtime::container::Updates;
use mz_ddir_client::Bytes;
use mz_ddir_client::wire::{Input, write_byte_list, write_int, write_uint};

use crate::value::ColumnShapes;

/// The bytes of a key and a value. Equal rows have equal bytes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct EncodedRow {
    pub key: Bytes,
    pub val: Bytes,
}

/// What a list has before its elements.
pub enum ListOf<'a> {
    /// The list has only integers from 0 to 255, which are these.
    Bytes(&'a [u8]),
    /// This many elements follow, each with its own form.
    Elements(usize),
}

/// Reads what a list has before its elements, given whether those are integers.
pub fn read_list<'a>(input: &mut Input<'a>, ints: bool) -> Result<ListOf<'a>, anyhow::Error> {
    let header = input.uint()?;
    let len = usize::try_from(header / 2)?;
    // Each element takes at least a byte, so this also limits the memory that a wrong length can take.
    ensure!(len <= input.0.len(), "unexpected end");
    if header % 2 == 0 {
        return Ok(ListOf::Elements(len));
    }
    ensure!(ints && len > 0, "a list has the form of a list of bytes");
    Ok(ListOf::Bytes(input.take(len)?))
}

/// Fails if these elements of a list should have been [`ListOf::Bytes`].
fn check_wide(mut elements: impl Iterator<Item = i64>, len: usize) -> Result<(), anyhow::Error> {
    ensure!(
        len == 0 || elements.any(|x| u8::try_from(x).is_err()),
        "a list of bytes has the form of another list"
    );
    Ok(())
}

pub fn read_unit(input: &mut Input<'_>) -> Result<(), anyhow::Error> {
    ensure!(input.take(1)? == [0], "expected the byte of an empty tuple");
    Ok(())
}

pub fn read_float(input: &mut Input<'_>) -> Result<f64, anyhow::Error> {
    let bytes = input.take(8)?.try_into().expect("eight bytes");
    Ok(f64::from_le_bytes(bytes))
}

pub fn read_lane(input: &mut Input<'_>, lanes: usize) -> Result<usize, anyhow::Error> {
    let lane = usize::try_from(input.uint()?)?;
    ensure!(lane < lanes, "expected a lane below {lanes}, found {lane}");
    Ok(lane)
}

/// Reads past one value of a shape.
fn skip(input: &mut Input<'_>, shape: &Shape) -> Result<(), anyhow::Error> {
    match shape {
        Shape::Int => drop(input.int()?),
        Shape::Float => drop(read_float(input)?),
        Shape::Unit => read_unit(input)?,
        Shape::Prod(fields) => fields.iter().try_for_each(|field| skip(input, field))?,
        Shape::List(item) => match read_list(input, **item == Shape::Int)? {
            ListOf::Bytes(_) => (),
            ListOf::Elements(len) if **item == Shape::Int => {
                let elements = (0..len).map(|_| input.int());
                let elements = elements.collect::<Result<Vec<_>, _>>()?;
                check_wide(elements.into_iter(), len)?;
            }
            ListOf::Elements(len) => (0..len).try_for_each(|_| skip(input, item))?,
        },
        Shape::Sum(lanes) => {
            let lane = read_lane(input, lanes.len())?;
            skip(input, &lanes[lane])?;
        }
        Shape::Opaque(_) => bail!("data has concrete shapes"),
    }
    Ok(())
}

/// Fails unless these are the bytes of one value of the shape.
pub fn check_value(bytes: &[u8], shape: &Shape) -> Result<(), anyhow::Error> {
    let mut input = Input(bytes);
    skip(&mut input, shape)?;
    input.end()
}

/// Fails unless a row fits the shapes.
pub fn check_row(row: &EncodedRow, (key, val): &ColumnShapes) -> Result<(), anyhow::Error> {
    check_value(&row.key, key).context("key")?;
    check_value(&row.val, val).context("val")
}

/// Builds the columns of an input.
#[derive(Debug)]
pub struct Decoder {
    keys: Column,
    vals: Column,
    diffs: Vec<i64>,
}

impl Decoder {
    pub fn new((key, val): &ColumnShapes) -> Self {
        Decoder {
            keys: Column::new(key),
            vals: Column::new(val),
            diffs: vec![],
        }
    }

    /// After an error this is not usable.
    pub fn push(&mut self, key: &[u8], val: &[u8], diff: i64) -> Result<(), anyhow::Error> {
        for (column, bytes) in [(&mut self.keys, key), (&mut self.vals, val)] {
            let mut input = Input(bytes);
            column.push(&mut input)?;
            input.end()?;
        }
        self.diffs.push(diff);
        Ok(())
    }

    pub fn finish(self) -> Updates {
        let root = |column: Column| build(|h| column.finish(h)).expect("columns are well formed");
        Updates {
            keys: root(self.keys),
            vals: root(self.vals),
            diffs: self.diffs.into(),
        }
    }
}

#[derive(Debug)]
enum Column {
    /// As long as all integers are from 0 to 255.
    Bytes(Vec<u8>),
    Ints(Vec<i64>),
    Floats(Vec<f64>),
    Unit(usize),
    Prod(Vec<Column>),
    /// The end of each list in the column of elements.
    List(Vec<usize>, Box<Column>),
    /// The lane of each row, and the rows of each lane.
    Sum(Vec<usize>, Vec<Column>),
}

impl Column {
    fn new(shape: &Shape) -> Self {
        match shape {
            Shape::Int => Column::Bytes(vec![]),
            Shape::Float => Column::Floats(vec![]),
            Shape::Unit => Column::Unit(0),
            Shape::Prod(fields) => Column::Prod(fields.iter().map(Column::new).collect()),
            Shape::List(item) => Column::List(vec![], Box::new(Column::new(item))),
            Shape::Sum(lanes) => Column::Sum(vec![], lanes.iter().map(Column::new).collect()),
            Shape::Opaque(_) => unreachable!("data has concrete shapes"),
        }
    }

    fn len(&self) -> usize {
        match self {
            Column::Bytes(xs) => xs.len(),
            Column::Ints(xs) => xs.len(),
            Column::Floats(xs) => xs.len(),
            Column::Unit(n) => *n,
            Column::Prod(fields) => fields.first().map_or(0, Column::len),
            Column::List(ends, _) => ends.len(),
            Column::Sum(tags, _) => tags.len(),
        }
    }

    fn push(&mut self, input: &mut Input<'_>) -> Result<(), anyhow::Error> {
        match self {
            Column::Bytes(xs) => {
                let x = input.int()?;
                match u8::try_from(x) {
                    Ok(x) => xs.push(x),
                    Err(_) => {
                        let mut wide: Vec<_> = xs.iter().copied().map(i64::from).collect();
                        wide.push(x);
                        *self = Column::Ints(wide);
                    }
                }
            }
            Column::Ints(xs) => xs.push(input.int()?),
            Column::Floats(xs) => xs.push(read_float(input)?),
            Column::Unit(n) => {
                read_unit(input)?;
                *n += 1;
            }
            Column::Prod(fields) => fields.iter_mut().try_for_each(|field| field.push(input))?,
            Column::List(ends, items) => {
                let ints = matches!(**items, Column::Bytes(_) | Column::Ints(_));
                match (read_list(input, ints)?, &mut **items) {
                    (ListOf::Bytes(bytes), Column::Bytes(xs)) => xs.extend_from_slice(bytes),
                    (ListOf::Bytes(bytes), Column::Ints(xs)) => {
                        xs.extend(bytes.iter().copied().map(i64::from));
                    }
                    (ListOf::Bytes(_), _) => unreachable!("only for integers"),
                    (ListOf::Elements(len), items) => {
                        let start = items.len();
                        for _ in 0..len {
                            items.push(input)?;
                        }
                        match items {
                            Column::Bytes(_) => check_wide(std::iter::empty(), len)?,
                            Column::Ints(xs) => check_wide(xs[start..].iter().copied(), len)?,
                            _ => (),
                        }
                    }
                }
                ends.push(items.len());
            }
            Column::Sum(tags, lanes) => {
                let lane = read_lane(input, lanes.len())?;
                lanes[lane].push(input)?;
                tags.push(lane);
            }
        }
        Ok(())
    }

    fn finish(self, h: &mut Heap) -> Handle {
        let all = |h: &mut Heap, columns: Vec<Column>| -> Vec<_> {
            columns.into_iter().map(|c| c.finish(h)).collect()
        };
        match self {
            Column::Bytes(xs) => h.u8(xs),
            Column::Ints(xs) => h.i64(xs),
            Column::Floats(xs) => h.f64(xs),
            Column::Unit(n) => h.unit(n),
            Column::Prod(fields) => {
                let fields = all(h, fields);
                h.prod(fields)
            }
            Column::List(ends, items) => {
                let items = items.finish(h);
                h.list_from_ends(ends, items).expect("ends ascend")
            }
            Column::Sum(tags, lanes) => {
                let lanes = all(h, lanes);
                h.sum_from_tags(tags, lanes).expect("a payload for each")
            }
        }
    }
}

/// A column to read single rows from.
#[derive(Debug)]
enum View<'a> {
    Ints(Cow<'a, [i64]>),
    Floats(&'a [f64]),
    Unit,
    Prod(Vec<View<'a>>),
    List(Cow<'a, [i64]>, Box<View<'a>>),
    /// The lane of each row, where its payload is in the lane, and the lanes.
    Sum(Cow<'a, [u8]>, Vec<usize>, Vec<View<'a>>),
}

impl<'a> View<'a> {
    fn new(field: Field<'a>) -> Self {
        let child = |i| View::new(field.child(i).expect("child of its own shape"));
        match field.shape() {
            Shape::Int => View::Ints(field.ints()),
            Shape::Float => View::Floats(field.floats()),
            Shape::Unit => View::Unit,
            Shape::Prod(fields) => View::Prod((0..fields.len()).map(child).collect()),
            Shape::List(_) => View::List(field.ends(), Box::new(child(0))),
            Shape::Sum(lanes) => {
                let tags = field.tags();
                let mut next = vec![0; lanes.len()];
                let payloads = tags.iter().map(|tag| {
                    let next = &mut next[usize::from(*tag)];
                    *next += 1;
                    *next - 1
                });
                let payloads = payloads.collect();
                View::Sum(tags, payloads, (0..lanes.len()).map(child).collect())
            }
            Shape::Opaque(_) => unreachable!("data has concrete shapes"),
        }
    }

    fn write(&self, row: usize, out: &mut Vec<u8>) {
        match self {
            View::Ints(xs) => write_int(out, xs[row]),
            View::Floats(xs) => out.extend_from_slice(&xs[row].to_le_bytes()),
            View::Unit => out.push(0),
            View::Prod(fields) => fields.iter().for_each(|field| field.write(row, out)),
            View::List(ends, items) => {
                let position = |end: i64| usize::try_from(end).expect("list ends ascend");
                let start = row.checked_sub(1).map_or(0, |last| position(ends[last]));
                let range = start..position(ends[row]);
                if let View::Ints(xs) = &**items {
                    write_ints(out, &xs[range]);
                    return;
                }
                write_header(out, range.len());
                range.for_each(|item| items.write(item, out));
            }
            View::Sum(tags, payloads, lanes) => {
                write_uint(out, tags[row].into());
                lanes[usize::from(tags[row])].write(payloads[row], out);
            }
        }
    }
}

/// The length of a list whose elements follow.
pub fn write_header(out: &mut Vec<u8>, len: usize) {
    write_uint(out, u64::try_from(len * 2).expect("lengths fit"));
}

/// Writes a list of integers.
pub fn write_ints(out: &mut Vec<u8>, xs: &[i64]) {
    let bytes = xs.iter().map(|x| u8::try_from(*x));
    if let Ok(bytes) = bytes.collect::<Result<Vec<_>, _>>() {
        write_byte_list(out, &bytes);
        return;
    }
    write_header(out, xs.len());
    xs.iter().for_each(|x| write_int(out, *x));
}

/// The rows of two columns. They share their memory.
pub fn encode(keys: Field<'_>, vals: Field<'_>) -> Vec<EncodedRow> {
    let (len, keys, vals) = (keys.len(), View::new(keys), View::new(vals));
    let mut out = vec![];
    let mut ends = Vec::with_capacity(len);
    for row in 0..len {
        keys.write(row, &mut out);
        let middle = out.len();
        vals.write(row, &mut out);
        ends.push((middle, out.len()));
    }
    let bytes = Bytes::from(out);
    let mut start = 0;
    let rows = ends.into_iter().map(|(middle, end)| {
        let key = bytes.slice(start..middle);
        start = end;
        let val = bytes.slice(middle..end);
        EncodedRow { key, val }
    });
    rows.collect()
}
