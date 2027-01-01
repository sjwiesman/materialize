// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Follows what a program's inputs and outputs hold.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;
use std::ops::Range;
use std::sync::Arc;

use anyhow::{Context, anyhow};
use futures::future::{join_all, select_all};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use itertools::Itertools;
use mz_ddir_client::wire::{self, ChangeRef, write_cut};
use mz_ddir_client::{Bytes, Collection, Event, Kept, Manifest, Retention};
use mz_persist_client::PersistClient;
use mz_persist_types::ShardId;
use mz_repr::Row;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;

use crate::encoding::EncodedRow;
use crate::engine::Changes;
use crate::live::{Live, Step};
use crate::shard::{Upper, meet, passed, reached};
use crate::value::{RowCodec, plain_shapes};
use crate::{HostError, program, shard, unpack_named};

type Collections = BTreeMap<String, (Collection, RowCodec)>;
type Named = Arc<[(String, (Collection, RowCodec))]>;

/// Everything needed to read a running program's inputs and outputs.
#[derive(Clone, Debug)]
pub struct Reader {
    client: PersistClient,
    inputs: Collections,
    outputs: Collections,
    live: Live,
    log: Collection,
    /// The inputs whose events stay.
    kept: BTreeSet<String>,
}

/// How many rows of the contents a part has.
const PART: usize = 10_000;

/// How many cuts are encoded at the same time, and how many wait for the client.
const AHEAD: usize = 4;

/// How a stream divides its rows, see [`mz_ddir_client::wire`].
#[derive(Clone, Debug)]
pub struct Frames {
    pub count: NonZero<usize>,
    /// How many columns decide, for each collection. If this is empty, the keys do.
    pub by: Vec<usize>,
}

impl Default for Frames {
    fn default() -> Self {
        Frames {
            count: NonZero::<usize>::MIN,
            by: vec![],
        }
    }
}

/// The messages of a [`Cut`](mz_ddir_client::Cut), one for each frame.
pub type Messages = Vec<Bytes>;

/// What a stream follows. It cannot mix both, because a client that chooses the time of events would
/// wait for the outputs before it sends what they wait for.
#[derive(Clone, Copy, Debug)]
pub enum Side {
    Inputs,
    Outputs,
}

impl Reader {
    pub fn new(
        client: PersistClient,
        manifest: &Manifest,
        inputs: BTreeMap<String, Collection>,
        outputs: BTreeMap<String, Collection>,
        log: ShardId,
        live: Live,
    ) -> Result<Self, anyhow::Error> {
        let prepared = program::prepare(&manifest.program, None)?;
        let codecs = |collections: BTreeMap<String, Collection>, side| {
            let shapes = match side {
                Side::Inputs => &prepared.inputs,
                Side::Outputs => &prepared.outputs,
            };
            let collections = collections.into_iter().map(|(name, collection)| {
                let desc = &collection.desc;
                let columns = manifest.inputs.get(&name);
                let append = manifest.events.get(&name) == Some(&Retention::Append);
                let codec = match (side, shapes.get(&name)) {
                    (Side::Inputs, Some(shapes)) => RowCodec::input(desc, columns, shapes)?,
                    (Side::Inputs, None) => RowCodec::stream(desc, columns)?,
                    (Side::Outputs, Some(shapes)) => RowCodec::new(desc, shapes)?,
                    (Side::Outputs, None) if append => RowCodec::new(desc, &plain_shapes(desc)?)?,
                    (Side::Outputs, None) => return Err(anyhow!("the program has no {name}")),
                };
                Ok((name, (collection, codec)))
            });
            collections.collect::<Result<_, anyhow::Error>>()
        };
        Ok(Reader {
            client,
            inputs: codecs(inputs, Side::Inputs)?,
            outputs: codecs(outputs, Side::Outputs)?,
            live,
            log: shard::log(log),
            kept: manifest
                .events
                .iter()
                .filter(|(_, retention)| **retention == Retention::Keep)
                .map(|(name, _)| name.clone())
                .collect(),
        })
    }

    /// The events that are in effect at the latest time.
    pub async fn kept(&self) -> Result<Kept, HostError> {
        let upper = shard::appender(&self.client, &self.log).await?.upper();
        let at = upper.map_or(u64::MAX, |upper| upper - 1);
        let rows = shard::snapshot(&self.client, &self.log, at).await?;
        let events = rows.into_iter().filter_map(|(row, diff)| {
            let (input, EncodedRow { key, val }) = unpack_named(&row);
            self.kept.contains(&input).then_some(Event {
                at: None,
                input,
                key,
                val,
                diff,
            })
        });
        Ok(Kept {
            at,
            events: events.collect(),
        })
    }

    /// Streams the changes to some inputs or outputs at `from` and later.
    ///
    /// Without `from`, the first cut has the contents at the latest time that is complete for all
    /// of them, as changes at that time.
    pub async fn follow(
        &self,
        side: Side,
        names: &[String],
        from: Option<u64>,
        frames: Frames,
    ) -> Result<BoxStream<'static, Result<Messages, HostError>>, HostError> {
        let collections = self.named(side, names, &frames)?;
        let cuts = match side {
            Side::Inputs => self.stored(&collections, from).await?.1,
            Side::Outputs => {
                let (steps, upper) = self.live.follow();
                let (start, stored) = self.stored(&collections, from).await?;
                let names = collections.clone();
                self.clone().live(names, from, stored, start, steps, upper)
            }
        };
        Ok(messages(collections, cuts, frames))
    }

    fn named(&self, side: Side, names: &[String], frames: &Frames) -> Result<Named, HostError> {
        let all = match side {
            Side::Inputs => &self.inputs,
            Side::Outputs => &self.outputs,
        };
        let mut collections = vec![];
        if !frames.by.is_empty() && frames.by.len() != names.len() {
            let error = "frames need a number of columns for each collection";
            return Err(HostError::InvalidRead(error.into()));
        }
        for (i, name) in names.iter().enumerate() {
            let collection = all.get(name).ok_or_else(|| {
                HostError::InvalidRead(format!("the program stores no {name:?} in its {side:?}"))
            })?;
            if frames
                .by
                .get(i)
                .is_some_and(|by| *by > collection.1.arity())
            {
                let error = format!("{name:?} has fewer columns than what its frames depend on");
                return Err(HostError::InvalidRead(error));
            }
            collections.push((name.clone(), collection.clone()));
        }
        if collections.is_empty() {
            return Err(HostError::InvalidRead("nothing to follow".into()));
        }
        Ok(collections.into())
    }

    /// Streams the contents of some inputs at `at` in parts, and then their changes.
    ///
    /// Each part has rows at that time and says that only what is before it is complete. A cut without
    /// changes follows the last one. The order of the rows can be different each time. Without `at`,
    /// this is the latest time that is complete for all of them.
    pub async fn parts(
        &self,
        names: &[String],
        at: Option<u64>,
        frames: Frames,
    ) -> Result<BoxStream<'static, Result<Messages, HostError>>, HostError> {
        let collections = self.named(Side::Inputs, names, &frames)?;
        let latest = self.latest(&collections).await?;
        let at = at.unwrap_or(latest);
        if at > latest {
            return Err(HostError::TooNew);
        }
        let size = PART * frames.count.get();
        let mut contents = vec![];
        for (i, (_, (collection, _))) in collections.iter().enumerate() {
            let rows = shard::contents(&self.client, collection, at).await?;
            let parts = rows.map(move |rows| {
                let rows = Arc::new(rows?);
                let starts = (0..rows.len()).step_by(size);
                let parts = starts.map(|start| {
                    let end = rows.len().min(start + size);
                    Ok(Raw {
                        upper: Some(at),
                        part: true,
                        changes: BTreeMap::from([(i, (Arc::clone(&rows), start..end))]),
                        times: (Some(0), None),
                    })
                });
                Ok::<_, HostError>(parts.collect::<Vec<_>>())
            });
            contents.push(parts);
        }
        // This has to hold the changes back before the contents are read, which can take long.
        let later = match at.checked_add(1) {
            Some(from) => self.stored(&collections, Some(from)).await?.1,
            None => stream::empty().boxed(),
        };
        let parts = stream::iter(contents).flatten();
        let parts = parts.map_ok(stream::iter).try_flatten();
        let end = Raw::empty(at.checked_add(1));
        let cuts = parts.chain(stream::iter([Ok(end)])).chain(later);
        Ok(messages(collections, cuts.boxed(), frames))
    }

    /// The latest time that is complete for all of these.
    async fn latest(&self, collections: &Named) -> Result<u64, HostError> {
        let mut uppers = vec![];
        for (_, (collection, _)) in collections.iter() {
            uppers.push(shard::complete(&self.client, collection).await?);
        }
        match meet(uppers) {
            Some(0) => Err(HostError::TooNew),
            upper => Ok(upper.map_or(u64::MAX, |upper| upper - 1)),
        }
    }

    /// Streams what the shards hold, after the time that this returns too. The contents at that time
    /// come first if `from` does not say where to start.
    async fn stored(
        &self,
        collections: &Named,
        from: Option<u64>,
    ) -> Result<(u64, BoxStream<'static, Result<Raw, HostError>>), HostError> {
        // A listen excludes its start, so the contents are only read where nothing precedes them.
        let (start, contents) = match from {
            Some(0) => (0, true),
            Some(from) => (from - 1, false),
            None => (self.latest(collections).await?, true),
        };

        let mut batches = vec![];
        for (_, (collection, _)) in collections.iter() {
            batches.push(shard::follow(&self.client, collection, start, contents).await?);
        }
        let sent = from.unwrap_or(0);
        let cuts = cuts(sent, batches);
        Ok((start, cuts.boxed()))
    }

    /// Continues a stream of what the shards hold with the steps, which follow `joined`. A follower
    /// that is too slow for them returns to the shards.
    fn live(
        self,
        collections: Named,
        from: Option<u64>,
        stored: BoxStream<'static, Result<Raw, HostError>>,
        start: u64,
        steps: broadcast::Receiver<Arc<Step>>,
        joined: Upper,
    ) -> BoxStream<'static, Result<Raw, HostError>> {
        /// What comes next, given everything before `sent`.
        struct State {
            sent: Upper,
            /// Read until it reaches the steps.
            stored: Option<BoxStream<'static, Result<Raw, HostError>>>,
            joined: Upper,
            steps: broadcast::Receiver<Arc<Step>>,
        }
        // The contents at the start can be later than the steps' beginning after a restart.
        // Nothing is left for the steps if the outputs are finished.
        let after = |joined: Upper, start: u64| Some(joined?.max(start.checked_add(1)?));
        let state = State {
            sent: Some(from.unwrap_or(0)),
            stored: Some(stored),
            joined: after(joined, start),
            steps,
        };
        stream::try_unfold(
            (self, collections, state),
            move |(reader, names, mut state)| async move {
                loop {
                    if state.sent.is_none() {
                        return Ok(None);
                    }
                    if reached(state.sent, state.joined) {
                        state.stored = None;
                    }
                    let cut = if let Some(stored) = &mut state.stored {
                        let Some(mut cut) = stored.next().await.transpose()? else {
                            return Ok(None);
                        };
                        if reached(cut.upper, state.joined) {
                            cut.upper = state.joined;
                            cut.times.1 = state.joined;
                        }
                        cut
                    } else {
                        match state.steps.recv().await {
                            Ok(step) => {
                                let mut changes = BTreeMap::new();
                                for (i, (name, _)) in names.iter().enumerate() {
                                    if let Some(rows) = step.updates.get(name) {
                                        changes.insert(i, (Arc::clone(rows), 0..rows.len()));
                                    }
                                }
                                Raw {
                                    upper: step.upper,
                                    part: false,
                                    changes,
                                    times: (state.sent, None),
                                }
                            }
                            Err(RecvError::Lagged(_)) => {
                                let (steps, joined) = reader.live.follow();
                                let (start, stored) = reader.stored(&names, state.sent).await?;
                                state.stored = Some(stored);
                                state.joined = after(joined, start);
                                state.steps = steps;
                                continue;
                            }
                            Err(RecvError::Closed) => return Ok(None),
                        }
                    };
                    if !reached(state.sent, cut.upper) {
                        state.sent = cut.upper;
                        return Ok(Some((cut, (reader, names, state))));
                    }
                }
            },
        )
        .boxed()
    }
}

/// Lines the collections up by time, after everything before `sent`.
fn cuts(
    sent: u64,
    batches: Vec<BoxStream<'static, shard::Updates>>,
) -> impl StreamExt<Item = Result<Raw, HostError>> + Send {
    struct State {
        batches: Vec<BoxStream<'static, shard::Updates>>,
        uppers: Vec<Upper>,
        pending: Vec<Changes>,
        sent: Upper,
    }
    let state = State {
        uppers: vec![Some(sent); batches.len()],
        pending: vec![vec![]; batches.len()],
        sent: Some(sent),
        batches,
    };
    stream::try_unfold(state, |mut state| async move {
        while state.sent.is_some() {
            // Only these hold the others back, whose next rows would pile up here.
            let last = state.batches.iter_mut().zip_eq(&state.uppers).enumerate();
            let last = last.filter(|(_, (_, upper))| **upper == state.sent);
            let last = last.map(|(i, (batches, _))| batches.next().map(move |batch| (i, batch)));
            let ((i, batch), _, _) = select_all(last).await;
            let (rows, upper) = batch.context("a collection ended before its last time")??;
            state.pending[i].extend(rows);
            state.uppers[i] = upper;
            let upper = meet(state.uppers.iter().copied());
            if upper == state.sent {
                continue;
            }
            state.sent = upper;
            let mut changes = BTreeMap::new();
            for (i, pending) in state.pending.iter_mut().enumerate() {
                let ready = pending.extract_if(.., |(_, time, _)| passed(upper, *time));
                let ready = ready.collect::<Vec<_>>();
                if !ready.is_empty() {
                    let all = 0..ready.len();
                    changes.insert(i, (Arc::new(ready), all));
                }
            }
            let cut = Raw {
                changes,
                ..Raw::empty(upper)
            };
            return Ok(Some((cut, state)));
        }
        Ok(None)
    })
}

/// A [`Cut`](mz_ddir_client::Cut) before its rows are encoded.
#[derive(Debug)]
struct Raw {
    upper: Upper,
    /// Whether a client would take this for the end of the contents if it had no changes.
    part: bool,
    /// Some rows of each collection, by its position.
    changes: BTreeMap<usize, (Arc<Changes>, Range<usize>)>,
    /// The cut has only what is at the first of these or later, and before the second.
    times: (Upper, Upper),
}

impl Raw {
    fn empty(upper: Upper) -> Self {
        Raw {
            upper,
            part: false,
            changes: BTreeMap::new(),
            times: (Some(0), None),
        }
    }
}

/// Encodes cuts. The next ones are fetched and encoded meanwhile.
fn messages(
    collections: Named,
    cuts: BoxStream<'static, Result<Raw, HostError>>,
    frames: Frames,
) -> BoxStream<'static, Result<Messages, HostError>> {
    let messages = cuts.map(move |cut| {
        let (collections, frames) = (Arc::clone(&collections), frames.clone());
        mz_ore::task::spawn(|| "ddir-host-encode", async move {
            encode(collections, cut?, frames).await
        })
        .abort_on_drop()
    });
    let messages = messages.buffered(AHEAD);
    messages.try_filter_map(async |cut| Ok(cut)).boxed()
}

/// How many rows one thread encodes at a time.
const CHUNK: usize = 16 * 1024;

/// Some encoded rows of one collection.
struct Chunk {
    collection: usize,
    bytes: Vec<u8>,
    frames: Vec<Vec<Line>>,
}

/// Where a row is in the bytes of its chunk.
struct Line {
    time: u64,
    diff: i64,
    start: usize,
    middle: usize,
    end: usize,
}

impl Chunk {
    fn new(
        codec: &RowCodec,
        collection: usize,
        rows: &[(Row, u64, i64)],
        (from, to): (Upper, Upper),
        Frames { count, by }: &Frames,
    ) -> Result<Self, HostError> {
        let (count, by) = (count.get(), by.get(collection).copied());
        let mut bytes = vec![];
        let mut frames: Vec<_> = (0..count).map(|_| vec![]).collect();
        for (row, time, diff) in rows {
            if passed(from, *time) || !passed(to, *time) {
                continue;
            }
            let start = bytes.len();
            let (middle, prefix) = codec.write(row, &mut bytes, by)?;
            frames[wire::frame(&bytes[start..prefix], count)].push(Line {
                time: *time,
                diff: *diff,
                start,
                middle,
                end: bytes.len(),
            });
        }
        Ok(Chunk {
            collection,
            bytes,
            frames,
        })
    }

    fn changes(&self, frame: usize) -> impl Iterator<Item = ChangeRef<'_>> {
        self.frames[frame].iter().map(|line| ChangeRef {
            time: line.time,
            key: &self.bytes[line.start..line.middle],
            val: &self.bytes[line.middle..line.end],
            diff: line.diff,
        })
    }
}

/// Returns nothing if a part has no changes.
async fn encode(
    collections: Named,
    cut: Raw,
    frames: Frames,
) -> Result<Option<Messages>, HostError> {
    let Raw {
        upper,
        part,
        changes,
        times,
    } = cut;
    let mut chunks = vec![];
    for (i, (rows, range)) in changes {
        for start in range.clone().step_by(CHUNK) {
            let (collections, rows) = (Arc::clone(&collections), Arc::clone(&rows));
            let frames = frames.clone();
            let range = start..range.end.min(start + CHUNK);
            chunks.push(move || {
                let (_, (_, codec)) = &collections[i];
                Chunk::new(codec, i, &rows[range], times, &frames)
            });
        }
    }
    let chunks = on_threads(chunks).await;
    let chunks = Arc::new(chunks.into_iter().collect::<Result<Vec<_>, _>>()?);
    let message = |frame| {
        let (collections, chunks) = (Arc::clone(&collections), Arc::clone(&chunks));
        move || write_frame(&collections, &chunks, upper, frame)
    };
    let messages = on_threads((0..frames.count.get()).map(message).collect()).await;
    let messages = messages.into_iter().collect::<Result<Vec<_>, _>>()?;
    let changed = messages.iter().any(|(_, changed)| *changed);
    let messages = messages.into_iter().map(|(message, _)| message);
    Ok((changed || !part).then(|| messages.collect()))
}

/// Also returns whether there are changes.
fn write_frame(
    collections: &Named,
    chunks: &[Chunk],
    upper: Upper,
    frame: usize,
) -> Result<(Bytes, bool), anyhow::Error> {
    let mut changes = BTreeMap::<usize, Vec<ChangeRef>>::new();
    for chunk in chunks {
        let all = changes.entry(chunk.collection).or_default();
        all.extend(chunk.changes(frame));
    }
    for changes in changes.values_mut() {
        changes.sort_unstable();
        // An input can change in columns that the program does not take.
        changes.dedup_by(|next, last| {
            let same = (next.time, next.key, next.val) == (last.time, last.key, last.val);
            if same {
                last.diff += next.diff;
            }
            same
        });
        changes.retain(|change| change.diff != 0);
    }
    changes.retain(|_, changes| !changes.is_empty());
    let changed = !changes.is_empty();
    let changes = changes.iter().map(|(i, changes)| {
        let (name, _) = &collections[*i];
        (name.as_str(), changes.iter().copied())
    });
    Ok((write_cut(upper, changes)?.into(), changed))
}

/// Runs each of these on a thread of its own, unless there is only one.
async fn on_threads<T: Send + 'static>(
    mut work: Vec<impl FnOnce() -> T + Send + 'static>,
) -> Vec<T> {
    if work.len() == 1 {
        let work = work.pop().expect("just checked");
        return vec![work()];
    }
    let work = work.into_iter();
    join_all(work.map(|work| mz_ore::task::spawn_blocking(|| "ddir-host-encode", work))).await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    #[mz_ore::test(tokio::test)]
    async fn nothing_piles_up_behind_a_stalled_collection() {
        let read = Arc::new(AtomicU64::new(0));
        let fast = stream::iter(1..).map({
            let read = Arc::clone(&read);
            move |time| {
                read.store(time, Ordering::SeqCst);
                Ok((vec![(Row::default(), time, 1)], Some(time + 1)))
            }
        });
        let slow = stream::iter([Ok((vec![], Some(4)))]).chain(stream::pending());
        let mut cuts = Box::pin(cuts(0, vec![fast.boxed(), slow.boxed()]));
        let mut uppers = vec![];
        while let Some(cut) = cuts.next().now_or_never() {
            uppers.push(cut.unwrap().unwrap().upper);
        }
        assert_eq!(uppers, [Some(2), Some(3), Some(4)]);
        assert_eq!(read.load(Ordering::SeqCst), 4);
    }
}
