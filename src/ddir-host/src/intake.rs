// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Prepares events for the log and the dataflow before they are committed.
//!
//! This is the part of a commit whose work grows with its rows. Each [`Frame`] is prepared without the
//! others and without the host, so that many threads can do it. Nothing outside sees a frame before
//! [`Host::commit_frames`](crate::Host::commit_frames) appends it.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::anyhow;
use futures::future::join_all;
use itertools::Itertools;
use mz_ddir_client::wire::{EventRow, Events};
use mz_ddir_client::{Bytes, Event, Retention};
use mz_ore::task::spawn_blocking;
use mz_persist_types::codec_impls::UnitSchema;
use mz_persist_types::part::{Part, PartBuilder};
use mz_repr::{Datum, RelationDesc, Row, Timestamp};
use mz_storage_types::sources::SourceData;
use tokio::sync::Semaphore;

use crate::HostError;
use crate::encoding::{EncodedRow, check_row};
use crate::engine::{Changes, Update};
use crate::shard::{Batch, Batches};
use crate::value::{ColumnShapes, RowCodec};

/// A part that reaches this size is finished. Persist cannot split parts.
const PART_BYTES: usize = 32 << 20;

/// What a row of the log takes besides its bytes.
const ROW_BYTES: usize = 32;

/// A part with a row of this size more than [`PART_BYTES`] still has offsets of 32 bits.
const MAX_ROW_BYTES: usize = 1 << 30;

/// What a program allows in its events.
#[derive(Debug)]
pub struct Intake {
    pub inputs: BTreeMap<String, (Retention, ColumnShapes)>,
    /// The outputs that events change without the program.
    pub appends: BTreeMap<String, RowCodec>,
    pub log: Batches,
    /// No event can come before this.
    pub start: u64,
    /// Limits how many frames are prepared at the same time.
    pub threads: Semaphore,
}

/// The times of a commit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Interval {
    /// The log's upper before the commit.
    pub lower: u64,
    pub at: u64,
}

impl Interval {
    fn update(&self, at: Option<u64>, key: Bytes, val: Bytes, diff: i64) -> Update {
        Update {
            row: EncodedRow { key, val },
            time: at.unwrap_or(self.at),
            diff,
        }
    }
}

/// Events that are ready for a commit at a certain [`Interval`]. Whoever does not commit a frame must
/// call [`Frame::discard`].
#[derive(Debug, Default)]
pub struct Frame {
    pub(crate) interval: Interval,
    pub(crate) events: usize,
    /// The frame's rows of the log are in either of these.
    pub(crate) batch: Option<Batch>,
    pub(crate) parts: Vec<Part>,
    /// What ends the frame's pulses at the time after the commit, in the log and in the dataflow.
    pub(crate) ends: Ends,
    pub(crate) updates: BTreeMap<String, Vec<Update>>,
    pub(crate) appended: BTreeMap<String, Changes>,
}

#[derive(Debug, Default)]
pub(crate) struct Ends {
    /// The rows of the log are in either of these.
    pub batches: Vec<Batch>,
    pub parts: Vec<Part>,
    pub updates: BTreeMap<String, Vec<Update>>,
}

impl Ends {
    pub fn extend(&mut self, other: Ends) {
        self.batches.extend(other.batches);
        self.parts.extend(other.parts);
        for (input, updates) in other.updates {
            self.updates.entry(input).or_default().extend(updates);
        }
    }
}

impl Frame {
    /// Deletes what the frame has stored.
    pub async fn discard(self) {
        let batches = self.batch.into_iter().chain(self.ends.batches);
        join_all(batches.map(Batch::delete)).await;
    }
}

impl Intake {
    /// Fails with [`HostError::InvalidEvent`] if the program cannot read some event or its time is not
    /// in the interval. The log is replayed at each restart, so such a row must stay out.
    pub async fn frame(
        self: &Arc<Self>,
        events: Vec<Event>,
        interval: Interval,
    ) -> Result<Frame, HostError> {
        self.run(
            move |intake| {
                let mut inputs = BTreeMap::<String, Vec<Update>>::new();
                for Event {
                    at,
                    input,
                    key,
                    val,
                    diff,
                } in events
                {
                    let update = interval.update(at, key, val, diff);
                    match inputs.get_mut(&input) {
                        Some(updates) => updates.push(update),
                        None => drop(inputs.insert(input, vec![update])),
                    }
                }
                intake.prepare(inputs, interval)
            },
            interval,
        )
        .await
    }

    /// Like [`Intake::frame`], for a frame of a message whose header says `at`. If the host chose the
    /// interval, events from before it move to its start.
    pub async fn read(
        self: &Arc<Self>,
        body: Bytes,
        at: u64,
        interval: Interval,
        chosen: bool,
    ) -> Result<Frame, HostError> {
        let malformed = |e: anyhow::Error| HostError::InvalidEvent(format!("{e:#}"));
        let read = move |intake: &Intake| {
            let first = if chosen { intake.first(interval) } else { 0 };
            let events = Events::new(&body, at).map_err(malformed)?;
            let names = events.names.clone();
            for name in &names {
                intake.input(name)?;
            }
            let mut inputs: Vec<_> = names.iter().map(|_| vec![]).collect();
            for event in events {
                let (name, EventRow { at, key, val, diff }) = event.map_err(malformed)?;
                let at = at.map(|at| at.max(first));
                inputs[name].push(interval.update(at, key, val, diff));
            }
            let mut merged = BTreeMap::<String, Vec<Update>>::new();
            for (name, updates) in names.into_iter().zip_eq(inputs) {
                merged.entry(name.into()).or_default().extend(updates);
            }
            intake.prepare(merged, interval)
        };
        self.run(read, interval).await
    }

    fn input(&self, input: &str) -> Result<&(Retention, ColumnShapes), HostError> {
        let error = || HostError::InvalidEvent(format!("{input}: there is no such event input"));
        self.inputs.get(input).ok_or_else(error)
    }

    /// The earliest time that an event can have.
    pub(crate) fn first(&self, interval: Interval) -> u64 {
        interval.lower.max(self.start)
    }

    async fn run(
        self: &Arc<Self>,
        prepare: impl FnOnce(&Intake) -> Result<Frame, HostError> + Send + 'static,
        interval: Interval,
    ) -> Result<Frame, HostError> {
        let _thread = self.threads.acquire().await.expect("never closed");
        let intake = Arc::clone(self);
        let prepare = move || prepare(&intake);
        let mut frame = spawn_blocking(|| "ddir-host-frame", prepare).await?;
        let Interval { lower, at } = interval;
        frame.batch = self
            .log
            .build(&mut frame.parts, lower, Some(at + 1))
            .await?;
        // Nobody knows yet when the next commit will be.
        let ends = self.log.build(&mut frame.ends.parts, at + 1, None).await;
        match ends {
            Ok(ends) => frame.ends.batches.extend(ends),
            Err(e) => {
                frame.discard().await;
                return Err(e.into());
            }
        }
        Ok(frame)
    }

    /// Like [`Intake::frame`], for several frames at once.
    pub async fn frames(
        self: &Arc<Self>,
        frames: Vec<Vec<Event>>,
        interval: Interval,
    ) -> Result<Vec<Frame>, HostError> {
        let frames = frames
            .into_iter()
            .map(|events| self.frame(events, interval));
        all(join_all(frames).await).await
    }

    fn prepare(
        &self,
        inputs: BTreeMap<String, Vec<Update>>,
        interval: Interval,
    ) -> Result<Frame, HostError> {
        let invalid =
            |input: &str, e: anyhow::Error| HostError::InvalidEvent(format!("{input}: {e:#}"));
        let Interval { at, .. } = interval;
        let first = self.first(interval);
        let mut frame = Frame {
            interval,
            events: inputs.values().map(Vec::len).sum(),
            ..Frame::default()
        };
        let mut stays = LogParts::default();
        for (input, mut updates) in inputs {
            let (retention, shapes) = self.input(&input)?;
            for Update { row, time, diff } in &updates {
                let bytes = row.key.len() + row.val.len();
                if bytes > MAX_ROW_BYTES {
                    return Err(invalid(&input, anyhow!("a row has {bytes} bytes")));
                }
                // Sums of these must not overflow.
                if i32::try_from(*diff).is_err() {
                    return Err(invalid(&input, anyhow!("an event has a diff of {diff}")));
                }
                if *time < first || *time > at {
                    let e = format!("an event at {time} is not in its commit, {first} to {at}");
                    return Err(invalid(&input, anyhow!(e)));
                }
            }
            // Persist sorts unordered parts when it compacts them, in the same order as this. That costs
            // little if they are sorted already, and comparing the rows here is cheaper.
            updates.sort_unstable_by(|a, b| (&a.row, a.time).cmp(&(&b.row, b.time)));
            if let Some(codec) = self.appends.get(&input) {
                let rows = updates
                    .iter()
                    .map(|Update { row, time, diff }| Ok((codec.decode(row)?, *time, *diff)));
                let rows = rows
                    .collect::<Result<_, _>>()
                    .map_err(|e| invalid(&input, e))?;
                frame.appended.insert(input.clone(), rows);
            } else {
                let checked = updates.iter().try_for_each(|u| check_row(&u.row, shapes));
                checked.map_err(|e| invalid(&input, e))?;
            }
            if *retention == Retention::Keep {
                for update in &updates {
                    stays.push(&input, update);
                }
                frame.updates.insert(input, updates);
                continue;
            }
            let mut pulses = LogParts::default();
            let mut ended = vec![];
            for update in &updates {
                if update.time == at {
                    pulses.push(&input, update);
                } else {
                    stays.push(&input, update);
                    let end = end(update);
                    stays.push(&input, &end);
                    ended.push(end);
                }
            }
            let pulses = pulses.finish();
            frame
                .ends
                .parts
                .extend(pulses.iter().map(|part| ends(part, at + 1)));
            frame.parts.extend(pulses);
            if *retention == Retention::Pulse {
                let pulses = updates.iter().filter(|update| update.time == at);
                frame
                    .ends
                    .updates
                    .insert(input.clone(), pulses.map(end).collect());
                updates.extend(ended);
                frame.updates.insert(input, updates);
            }
        }
        frame.parts.extend(stays.finish());
        Ok(frame)
    }
}

/// The frames, unless one failed. Then this discards the others.
pub(crate) async fn all(frames: Vec<Result<Frame, HostError>>) -> Result<Vec<Frame>, HostError> {
    let mut done = vec![];
    let mut failed = None;
    for frame in frames {
        match frame {
            Ok(frame) => done.push(frame),
            Err(e) => failed = Some(e),
        }
    }
    match failed {
        None => Ok(done),
        Some(e) => {
            join_all(done.into_iter().map(Frame::discard)).await;
            Err(e)
        }
    }
}

/// The end of a pulse, one after its time.
fn end(Update { row, time, diff }: &Update) -> Update {
    Update {
        row: row.clone(),
        time: time + 1,
        diff: -diff,
    }
}

/// The same rows at another time, with the opposite sign.
pub(crate) fn ends(part: &Part, time: u64) -> Part {
    let time = i64::from_le_bytes(time.to_le_bytes());
    Part {
        key: Arc::clone(&part.key),
        val: Arc::clone(&part.val),
        time: part.time.unary(|_| time),
        diff: part.diff.unary(|diff: i64| -diff),
    }
}

/// Collects rows of the log.
pub(crate) struct LogParts {
    schema: RelationDesc,
    builder: PartBuilder<SourceData, RelationDesc, (), UnitSchema>,
    /// The size of what the builder has, roughly.
    bytes: usize,
    finished: Vec<Part>,
    /// Takes one row after the other.
    data: SourceData,
}

impl Default for LogParts {
    fn default() -> Self {
        let schema = mz_ddir_client::log_desc();
        LogParts {
            builder: PartBuilder::new(&schema, &UnitSchema),
            schema,
            bytes: 0,
            finished: vec![],
            data: SourceData(Ok(Row::default())),
        }
    }
}

impl LogParts {
    pub fn push(&mut self, name: &str, Update { row, time, diff }: &Update) {
        let data = self.data.0.as_mut().expect("always a row");
        data.packer().extend([
            Datum::String(name),
            Datum::Bytes(&row.key),
            Datum::Bytes(&row.val),
        ]);
        self.builder
            .push(&self.data, &(), Timestamp::new(*time), *diff);
        self.bytes += ROW_BYTES + name.len() + row.key.len() + row.val.len();
        if self.bytes >= PART_BYTES {
            self.bytes = 0;
            let part = self.builder.finish_and_replace(&self.schema, &UnitSchema);
            self.finished.push(part);
        }
    }

    pub fn finish(mut self) -> Vec<Part> {
        if self.builder.len() > 0 {
            self.finished.push(self.builder.finish());
        }
        self.finished
    }
}
