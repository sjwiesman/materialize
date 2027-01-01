// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The binary form of keys, values and the messages that have them.
//!
//! # Messages
//!
//! | Name | Bytes |
//! |---|---|
//! | `uint` | LEB128: seven bits in each byte, the lowest first, and the high bit set in all but the last, which is not 0 unless it is the only one |
//! | `int` | the `uint` of `(x << 1) ^ (x >> 63)` |
//! | `bytes` | the length as a `uint`, and that many bytes |
//! | `text` | `bytes` in UTF-8 |
//! | `option T` | the `uint` 0, or the `uint` 1 and a `T` |
//! | `list T` | the number of elements as a `uint`, and each `T` |
//!
//! ```text
//! POST /events    events  = at: uint, after: option uint, wait: uint, hold: option uint,
//!                           names: list text, events: list event
//!                 event   = input: uint, before: uint, diff: int, key: bytes, val: bytes
//! GET /events     kept    = at: uint, events: list (input: text, diff: int, key: bytes, val: bytes)
//! GET /changes    changes = (length: four bytes, the lowest first, cut: that many bytes) ...
//!                 cut     = upper: option uint, changes: list (text, list change)
//!                 change  = time: int, diff: int, key: bytes, val: bytes
//! POST /query     query   = program: text, inputs: list (text, text),
//!                           params: list (text, list (key: bytes, val: bytes)), at: option uint
//!                 answer  = at: uint, outputs: list (text, list (diff: int, key: bytes, val: bytes))
//! POST /lookup    lookups = list (output: text, key: bytes, at: uint)
//!                 found   = list (list (diff: int, val: bytes))
//! ```
//!
//! The `input` of an event is a position in `names`. Its `before` is 0 for an event at the time of the
//! commit, or else one more than how long before the message's `at` it is. The `time` of a change is
//! relative to the cut's `upper`, or to 0 without one.
//!
//! # Keys and values
//!
//! The bytes depend on the DDIR shape:
//!
//! | Shape | Bytes |
//! |---|---|
//! | `int` | `int` |
//! | `float` | the eight bytes of the IEEE 754 double, the lowest first |
//! | `()` | one byte, 0 |
//! | tuple | each field |
//! | sum | the lane as a `uint`, and its payload |
//! | list of n integers from 0 to 255, for n > 0 | the `uint` 2n + 1, and a byte for each |
//! | any other list of n elements | the `uint` 2n, and each element |
//!
//! Each value has only one form, and the host refuses any other. So equal rows have equal bytes, and
//! the host can compare them without a shape.

use std::collections::BTreeMap;

use anyhow::{Context, bail, ensure};
use hyper::body::Bytes;

use crate::{Answer, Change, Cut, Event, Events, Found, Kept, Lookup, Query};

pub fn write_uint(out: &mut Vec<u8>, mut x: u64) {
    while x >= 128 {
        out.push(x.to_le_bytes()[0] | 128);
        x >>= 7;
    }
    out.push(x.to_le_bytes()[0]);
}

pub fn write_int(out: &mut Vec<u8>, x: i64) {
    write_uint(out, ((x << 1) ^ (x >> 63)).cast_unsigned());
}

fn write_len(out: &mut Vec<u8>, len: usize) {
    write_uint(out, u64::try_from(len).expect("lengths fit"));
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    write_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

fn write_option(out: &mut Vec<u8>, x: Option<u64>) {
    write_uint(out, u64::from(x.is_some()));
    if let Some(x) = x {
        write_uint(out, x);
    }
}

/// Writes a list of integers from 0 to 255, such as a text, as a key or value or a part of one.
pub fn write_byte_list(out: &mut Vec<u8>, bytes: &[u8]) {
    write_len(out, bytes.len() * 2 + usize::from(!bytes.is_empty()));
    out.extend_from_slice(bytes);
}

/// Reads from the front of a slice, which has what is left.
#[derive(Clone, Debug)]
pub struct Input<'a>(pub &'a [u8]);

impl<'a> Input<'a> {
    pub fn take(&mut self, len: usize) -> Result<&'a [u8], anyhow::Error> {
        let (taken, rest) = self.0.split_at_checked(len).context("unexpected end")?;
        self.0 = rest;
        Ok(taken)
    }

    pub fn uint(&mut self) -> Result<u64, anyhow::Error> {
        let mut x = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.take(1)?[0];
            let bits = u64::from(byte & 127);
            ensure!(shift < 63 || bits < 2, "an integer has more than 64 bits");
            x |= bits << shift;
            if byte < 128 {
                ensure!(
                    byte > 0 || shift == 0,
                    "an integer has a form that is too long"
                );
                return Ok(x);
            }
        }
        bail!("an integer has more than 64 bits")
    }

    pub fn int(&mut self) -> Result<i64, anyhow::Error> {
        let x = self.uint()?;
        Ok((x >> 1).cast_signed() ^ -(x & 1).cast_signed())
    }

    /// The number of things that follow, each of which takes at least one byte. So this is never more
    /// than what there can be memory for.
    pub fn count(&mut self) -> Result<usize, anyhow::Error> {
        let count = usize::try_from(self.uint()?)?;
        ensure!(count <= self.0.len(), "unexpected end");
        Ok(count)
    }

    pub fn end(&self) -> Result<(), anyhow::Error> {
        ensure!(self.0.is_empty(), "{} bytes too many", self.0.len());
        Ok(())
    }

    fn option(&mut self) -> Result<Option<u64>, anyhow::Error> {
        Ok(self.flag()?.then(|| self.uint()).transpose()?)
    }

    fn flag(&mut self) -> Result<bool, anyhow::Error> {
        match self.uint()? {
            0 => Ok(false),
            1 => Ok(true),
            other => bail!("expected 0 or 1, found {other}"),
        }
    }

    fn text(&mut self) -> Result<String, anyhow::Error> {
        let len = self.count()?;
        Ok(std::str::from_utf8(self.take(len)?)?.into())
    }

    /// A part of `body`, which this reads.
    fn bytes(&mut self, body: &Bytes) -> Result<Bytes, anyhow::Error> {
        let len = self.count()?;
        Ok(body.slice_ref(self.take(len)?))
    }
}

impl Events {
    /// Fails if an event is later than `at`.
    pub fn to_binary(&self) -> Result<Vec<u8>, anyhow::Error> {
        let mut out = vec![];
        write_uint(&mut out, self.at);
        write_option(&mut out, self.after);
        write_uint(&mut out, u64::from(self.wait));
        write_option(&mut out, self.hold);
        let mut names = BTreeMap::new();
        for event in &self.events {
            names.insert(event.input.as_str(), 0);
        }
        write_len(&mut out, names.len());
        for (position, (name, at)) in names.iter_mut().enumerate() {
            write_bytes(&mut out, name.as_bytes());
            *at = position;
        }
        write_len(&mut out, self.events.len());
        for event in &self.events {
            write_len(&mut out, names[event.input.as_str()]);
            let before = match event.at {
                Some(at) => {
                    let before = self.at.checked_sub(at).context("an event is too late")?;
                    before.checked_add(1).context("an event is too early")?
                }
                None => 0,
            };
            write_uint(&mut out, before);
            write_int(&mut out, event.diff);
            write_bytes(&mut out, &event.key);
            write_bytes(&mut out, &event.val);
        }
        Ok(out)
    }

    pub fn from_binary(body: &Bytes) -> Result<Self, anyhow::Error> {
        let mut input = Input(body);
        let at = input.uint()?;
        let after = input.option()?;
        let wait = input.flag()?;
        let hold = input.option()?;
        let names = (0..input.count()?).map(|_| input.text());
        let names = names.collect::<Result<Vec<_>, _>>()?;
        let count = input.count()?;
        let mut events = Vec::with_capacity(count);
        for _ in 0..count {
            let name = names.get(usize::try_from(input.uint()?)?);
            let name = name.context("an event has no input")?;
            let before = input.uint()?.checked_sub(1);
            let own = before.map(|before| at.checked_sub(before).context("an event is too early"));
            events.push(Event {
                at: own.transpose()?,
                input: name.clone(),
                diff: input.int()?,
                key: input.bytes(body)?,
                val: input.bytes(body)?,
            });
        }
        input.end()?;
        Ok(Events {
            at,
            after,
            wait,
            hold,
            events,
        })
    }
}

impl Query {
    pub fn to_binary(&self) -> Vec<u8> {
        let mut out = vec![];
        write_bytes(&mut out, self.program.as_bytes());
        write_len(&mut out, self.inputs.len());
        for (label, output) in &self.inputs {
            write_bytes(&mut out, label.as_bytes());
            write_bytes(&mut out, output.as_bytes());
        }
        write_len(&mut out, self.params.len());
        for (label, rows) in &self.params {
            write_bytes(&mut out, label.as_bytes());
            write_len(&mut out, rows.len());
            for (key, val) in rows {
                write_bytes(&mut out, key);
                write_bytes(&mut out, val);
            }
        }
        write_option(&mut out, self.at);
        out
    }

    pub fn from_binary(body: &Bytes) -> Result<Self, anyhow::Error> {
        let mut input = Input(body);
        let mut query = Query {
            program: input.text()?,
            ..Query::default()
        };
        for _ in 0..input.count()? {
            query.inputs.insert(input.text()?, input.text()?);
        }
        for _ in 0..input.count()? {
            let label = input.text()?;
            let rows = (0..input.count()?).map(|_| Ok((input.bytes(body)?, input.bytes(body)?)));
            let rows = rows.collect::<Result<_, anyhow::Error>>()?;
            query.params.insert(label, rows);
        }
        query.at = input.option()?;
        input.end()?;
        Ok(query)
    }
}

impl Answer {
    pub fn to_binary(&self) -> Vec<u8> {
        let mut out = vec![];
        write_uint(&mut out, self.at);
        write_len(&mut out, self.outputs.len());
        for (name, rows) in &self.outputs {
            write_bytes(&mut out, name.as_bytes());
            write_len(&mut out, rows.len());
            for (key, val, diff) in rows {
                write_int(&mut out, *diff);
                write_bytes(&mut out, key);
                write_bytes(&mut out, val);
            }
        }
        out
    }

    pub fn from_binary(body: &Bytes) -> Result<Self, anyhow::Error> {
        let mut input = Input(body);
        let mut answer = Answer {
            at: input.uint()?,
            ..Answer::default()
        };
        for _ in 0..input.count()? {
            let name = input.text()?;
            let rows = (0..input.count()?).map(|_| {
                let diff = input.int()?;
                Ok((input.bytes(body)?, input.bytes(body)?, diff))
            });
            let rows = rows.collect::<Result<_, anyhow::Error>>()?;
            answer.outputs.insert(name, rows);
        }
        input.end()?;
        Ok(answer)
    }
}

impl Cut {
    /// With its length in front. Fails if that does not fit.
    pub fn to_binary(&self) -> Result<Vec<u8>, anyhow::Error> {
        let mut out = vec![0; 4];
        write_option(&mut out, self.upper);
        let base = self.upper.unwrap_or(0);
        write_len(&mut out, self.changes.len());
        for (name, changes) in &self.changes {
            write_bytes(&mut out, name.as_bytes());
            write_len(&mut out, changes.len());
            for change in changes {
                write_int(&mut out, change.time.wrapping_sub(base).cast_signed());
                write_int(&mut out, change.diff);
                write_bytes(&mut out, &change.key);
                write_bytes(&mut out, &change.val);
            }
        }
        let len = u32::try_from(out.len() - 4).context("a cut has more than 4 GiB")?;
        out[..4].copy_from_slice(&len.to_le_bytes());
        Ok(out)
    }

    /// Without its length.
    pub fn from_binary(body: &Bytes) -> Result<Self, anyhow::Error> {
        let mut input = Input(body);
        let upper = input.option()?;
        let base = upper.unwrap_or(0);
        let mut changes = BTreeMap::new();
        for _ in 0..input.count()? {
            let name = input.text()?;
            let rows = (0..input.count()?).map(|_| {
                Ok(Change {
                    time: base.wrapping_add(input.int()?.cast_unsigned()),
                    diff: input.int()?,
                    key: input.bytes(body)?,
                    val: input.bytes(body)?,
                })
            });
            changes.insert(name, rows.collect::<Result<_, anyhow::Error>>()?);
        }
        input.end()?;
        Ok(Cut { upper, changes })
    }
}

impl Kept {
    pub fn to_binary(&self) -> Vec<u8> {
        let mut out = vec![];
        write_uint(&mut out, self.at);
        write_len(&mut out, self.events.len());
        for event in &self.events {
            write_bytes(&mut out, event.input.as_bytes());
            write_int(&mut out, event.diff);
            write_bytes(&mut out, &event.key);
            write_bytes(&mut out, &event.val);
        }
        out
    }

    pub fn from_binary(body: &Bytes) -> Result<Self, anyhow::Error> {
        let mut input = Input(body);
        let at = input.uint()?;
        let events = (0..input.count()?).map(|_| {
            Ok(Event {
                at: None,
                input: input.text()?,
                diff: input.int()?,
                key: input.bytes(body)?,
                val: input.bytes(body)?,
            })
        });
        let events = events.collect::<Result<_, anyhow::Error>>()?;
        input.end()?;
        Ok(Kept { at, events })
    }
}

pub fn write_lookups(lookups: &[Lookup]) -> Vec<u8> {
    let mut out = vec![];
    write_len(&mut out, lookups.len());
    for Lookup { output, key, at } in lookups {
        write_bytes(&mut out, output.as_bytes());
        write_bytes(&mut out, key);
        write_uint(&mut out, *at);
    }
    out
}

pub fn read_lookups(body: &Bytes) -> Result<Vec<Lookup>, anyhow::Error> {
    let mut input = Input(body);
    let lookups = (0..input.count()?).map(|_| {
        Ok(Lookup {
            output: input.text()?,
            key: input.bytes(body)?,
            at: input.uint()?,
        })
    });
    let lookups = lookups.collect::<Result<_, anyhow::Error>>()?;
    input.end()?;
    Ok(lookups)
}

pub fn write_found(found: &[Vec<Found>]) -> Vec<u8> {
    let mut out = vec![];
    write_len(&mut out, found.len());
    for rows in found {
        write_len(&mut out, rows.len());
        for Found { val, diff } in rows {
            write_int(&mut out, *diff);
            write_bytes(&mut out, val);
        }
    }
    out
}

pub fn read_found(body: &Bytes) -> Result<Vec<Vec<Found>>, anyhow::Error> {
    let mut input = Input(body);
    let found = (0..input.count()?).map(|_| {
        let rows = (0..input.count()?).map(|_| {
            Ok(Found {
                diff: input.int()?,
                val: input.bytes(body)?,
            })
        });
        rows.collect()
    });
    let found = found.collect::<Result<_, anyhow::Error>>()?;
    input.end()?;
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every message round trips, and no part of one is a message.
    #[mz_ore::test]
    fn messages_round_trip() {
        let event = |at, input: &str, diff| Event {
            at,
            input: input.into(),
            key: Bytes::from_static(b"key"),
            val: Bytes::new(),
            diff,
        };
        let events = Events {
            at: 1 << 40,
            after: Some(7),
            wait: true,
            hold: None,
            events: vec![
                event(None, "b", i64::MIN),
                event(Some(1 << 40), "a", 1),
                event(Some(0), "b", i64::MAX),
            ],
        };
        let row = (Bytes::from_static(&[0]), Bytes::from_static(&[255; 300]));
        let query = Query {
            program: "output é = a;".into(),
            inputs: BTreeMap::from([("a".into(), "b".into())]),
            params: BTreeMap::from([("p".into(), vec![row.clone()]), ("q".into(), vec![])]),
            at: Some(u64::MAX),
        };
        let answer = Answer {
            at: 0,
            outputs: BTreeMap::from([("o".into(), vec![(row.0.clone(), row.1.clone(), -3)])]),
        };
        let change = |time| Change {
            key: row.0.clone(),
            val: row.1.clone(),
            time,
            diff: 1,
        };
        let cut = |upper| Cut {
            upper,
            changes: BTreeMap::from([("i".into(), vec![change(0), change(9), change(u64::MAX)])]),
        };

        fn check<T: std::fmt::Debug>(
            message: &T,
            bytes: Vec<u8>,
            read: impl Fn(&Bytes) -> Result<T, anyhow::Error>,
        ) {
            let bytes = Bytes::from(bytes);
            let back = read(&bytes).unwrap();
            assert_eq!(format!("{back:?}"), format!("{message:?}"));
            for len in 0..bytes.len() {
                assert!(read(&bytes.slice(..len)).is_err(), "{len} bytes");
            }
            let longer = [&bytes[..], &[0]].concat();
            assert!(read(&longer.into()).is_err());
        }
        check(&events, events.to_binary().unwrap(), Events::from_binary);
        check(&query, query.to_binary(), Query::from_binary);
        check(&answer, answer.to_binary(), Answer::from_binary);
        let kept = Kept {
            at: 3,
            events: vec![event(None, "a", -1)],
        };
        check(&kept, kept.to_binary(), Kept::from_binary);
        let lookups = vec![Lookup {
            output: "o".into(),
            key: row.1.clone(),
            at: 300,
        }];
        check(&lookups, write_lookups(&lookups), read_lookups);
        let (val, diff) = (row.1.clone(), 2);
        let found = vec![vec![], vec![Found { val, diff }]];
        check(&found, write_found(&found), read_found);
        for cut in [cut(Some(9)), cut(None)] {
            let bytes = cut.to_binary().unwrap();
            let len = u32::from_le_bytes(bytes[..4].try_into().unwrap());
            assert_eq!(usize::try_from(len).unwrap(), bytes.len() - 4);
            check(&cut, bytes[4..].to_vec(), Cut::from_binary);
        }
    }

    /// The worker of `misc/ddir-flink` has its own code for these, and tests the same bytes.
    #[mz_ore::test]
    fn messages_have_known_bytes() {
        let bytes = |hex: &str| {
            let digits: Vec<_> = hex.chars().map(|c| c.to_digit(16).unwrap()).collect();
            let bytes = digits.chunks(2).map(|d| u8::try_from(d[0] * 16 + d[1]));
            Bytes::from(bytes.collect::<Result<Vec<_>, _>>().unwrap())
        };
        // `((9, [255]), ([1], [0, 2]))`
        let (key, val) = (bytes("1203ff"), bytes("0301050002"));
        let event = |at, diff| Event {
            at,
            input: "entry".into(),
            key: key.clone(),
            val: val.clone(),
            diff,
        };
        let events = Events {
            at: 45,
            after: Some(42),
            wait: false,
            hold: Some(42),
            events: vec![event(Some(44), -1), event(None, 1)],
        };
        let expected = "2d012a00012a0105656e74727902000201031203ff050301050002\
                        000002031203ff050301050002";
        assert_eq!(events.to_binary().unwrap(), bytes(expected));
        let query = Query {
            program: "p".into(),
            inputs: BTreeMap::from([("index".into(), "i".into())]),
            params: BTreeMap::from([("wanted".into(), vec![(key.clone(), bytes("00"))])]),
            at: Some(41),
        };
        let expected = "01700105696e6465780169010677616e74656401031203ff01000129";
        assert_eq!(query.to_binary(), bytes(expected));
        let answer = Answer {
            at: 41,
            outputs: BTreeMap::from([("found".into(), vec![(key.clone(), val.clone(), 1)])]),
        };
        let expected = "290105666f756e640102031203ff050301050002";
        assert_eq!(answer.to_binary(), bytes(expected));
        // `(1, "a", 2, 0)`, whose columns are all nullable.
        let change = Change {
            key: bytes("010201036101040100"),
            val: bytes("00"),
            time: 41,
            diff: 1,
        };
        let cut = Cut {
            upper: Some(42),
            changes: BTreeMap::from([("events".into(), vec![change])]),
        };
        let expected = "19000000012a01066576656e7473010102090102010361010401000100";
        assert_eq!(cut.to_binary().unwrap(), bytes(expected));
    }

    #[mz_ore::test]
    fn integers_have_known_bytes() {
        let bytes = |x| {
            let mut out = vec![];
            write_int(&mut out, x);
            assert_eq!(Input(&out).int().unwrap(), x);
            out
        };
        assert_eq!(bytes(0), [0]);
        assert_eq!(bytes(-1), [1]);
        assert_eq!(bytes(64), [128, 1]);
        assert_eq!(bytes(i64::MIN), [[255; 9].as_slice(), &[1]].concat());
        assert!(Input(&[255; 10]).uint().is_err());
        assert!(Input(&[128; 11]).uint().is_err());
        assert!(Input(&[128, 0]).uint().is_err());
    }
}
