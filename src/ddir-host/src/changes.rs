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
use std::sync::Arc;

use anyhow::anyhow;
use differential_dataflow::consolidation::consolidate_updates;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use mz_ddir_client::{Change, Collection, Cut, Event, Kept, Manifest, Retention};
use mz_persist_client::PersistClient;
use mz_persist_types::ShardId;
use mz_repr::Row;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;

use crate::encoding::EncodedRow;
use crate::live::{Live, Step};
use crate::shard::{Upper, meet, passed, reached};
use crate::value::{RowCodec, plain_shapes};
use crate::{HostError, program, shard, unpack_named};

type Collections = BTreeMap<String, (Collection, RowCodec)>;
type Named = Vec<(String, (Collection, RowCodec))>;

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
    ) -> Result<BoxStream<'static, Result<Cut, HostError>>, HostError> {
        let collections = self.named(side, names)?;
        match side {
            Side::Inputs => Ok(self.stored(&collections, from).await?.1),
            Side::Outputs => {
                let (steps, upper) = self.live.follow();
                let (start, stored) = self.stored(&collections, from).await?;
                Ok(self.clone().live(collections, stored, start, steps, upper))
            }
        }
    }

    fn named(&self, side: Side, names: &[String]) -> Result<Named, HostError> {
        let all = match side {
            Side::Inputs => &self.inputs,
            Side::Outputs => &self.outputs,
        };
        let mut collections = vec![];
        for name in names {
            let collection = all.get(name).ok_or_else(|| {
                HostError::InvalidRead(format!("the program stores no {name:?} in its {side:?}"))
            })?;
            collections.push((name.clone(), collection.clone()));
        }
        if collections.is_empty() {
            return Err(HostError::InvalidRead("nothing to follow".into()));
        }
        Ok(collections)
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
    ) -> Result<BoxStream<'static, Result<Cut, HostError>>, HostError> {
        let collections = self.named(Side::Inputs, names)?;
        let latest = self.latest(&collections).await?;
        let at = at.unwrap_or(latest);
        if at > latest {
            return Err(HostError::TooNew);
        }
        let mut contents = vec![];
        for (name, (collection, codec)) in &collections {
            let rows = shard::contents(&self.client, collection, at).await?;
            let (name, codec) = (name.clone(), codec.clone());
            let parts = rows.map(move |rows| {
                let rows = rows?;
                let parts = rows.chunks(PART).map(|rows| {
                    let changes = BTreeMap::from([(name.clone(), encode(&codec, rows.iter())?)]);
                    Ok(Cut {
                        upper: Some(at),
                        changes,
                    })
                });
                parts.collect::<Result<Vec<_>, HostError>>()
            });
            contents.push(parts);
        }
        // This has to hold the changes back before the contents are read, which can take long.
        let later = match at.checked_add(1) {
            Some(from) => self.stored(&collections, Some(from)).await?.1,
            None => stream::empty().boxed(),
        };
        let parts = stream::iter(contents).flatten();
        let parts = parts.map_ok(|parts| stream::iter(parts.into_iter().map(Ok)));
        let end = Cut {
            upper: at.checked_add(1),
            changes: BTreeMap::new(),
        };
        let end = stream::iter([Ok(end)]);
        Ok(parts.try_flatten().chain(end).chain(later).boxed())
    }

    /// The latest time that is complete for all of these.
    async fn latest(&self, collections: &Named) -> Result<u64, HostError> {
        let mut uppers = vec![];
        for (_, (collection, _)) in collections {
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
    ) -> Result<(u64, BoxStream<'static, Result<Cut, HostError>>), HostError> {
        // A listen excludes its start, so the contents are only read where nothing precedes them.
        let (start, contents) = match from {
            Some(0) => (0, true),
            Some(from) => (from - 1, false),
            None => (self.latest(collections).await?, true),
        };

        let mut batches = vec![];
        for (i, (_, (collection, _))) in collections.iter().enumerate() {
            let batch = shard::follow(&self.client, collection, start, contents).await?;
            batches.push(batch.map(move |batch| (i, batch)));
        }
        let cuts = cuts(collections.clone(), stream::select_all(batches));
        Ok((start, cuts.boxed()))
    }

    /// Continues a stream of what the shards hold with the steps, which follow `joined`. A follower
    /// that is too slow for them returns to the shards.
    fn live(
        self,
        collections: Named,
        stored: BoxStream<'static, Result<Cut, HostError>>,
        start: u64,
        steps: broadcast::Receiver<Arc<Step>>,
        joined: Upper,
    ) -> BoxStream<'static, Result<Cut, HostError>> {
        /// What comes next, given everything before `sent`.
        struct State {
            sent: Upper,
            /// Read until it reaches the steps.
            stored: Option<BoxStream<'static, Result<Cut, HostError>>>,
            joined: Upper,
            steps: broadcast::Receiver<Arc<Step>>,
        }
        // The contents at the start can be later than the steps' beginning after a restart.
        let after = |joined: Upper, start: u64| joined.map(|joined| joined.max(start + 1));
        let state = State {
            sent: Some(0),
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
                    let cut = if let Some(stored) = &mut state.stored {
                        let Some(mut cut) = stored.next().await.transpose()? else {
                            return Ok(None);
                        };
                        if reached(cut.upper, state.joined) {
                            state.stored = None;
                            cut.upper = state.joined;
                            for changes in cut.changes.values_mut() {
                                changes.retain(|change| passed(state.joined, change.time));
                            }
                            cut.changes.retain(|_, changes| !changes.is_empty());
                        }
                        cut
                    } else {
                        match state.steps.recv().await {
                            Ok(step) => {
                                let mut changes = BTreeMap::new();
                                for (name, (_, codec)) in &names {
                                    let rows = step.updates.get(name).into_iter();
                                    let rows = rows.flat_map(|rows| rows.iter());
                                    let new = rows.filter(|(_, t, _)| !passed(state.sent, *t));
                                    let new = encode(codec, new)?;
                                    if !new.is_empty() {
                                        changes.insert(name.clone(), new);
                                    }
                                }
                                let upper = step.upper;
                                Cut { upper, changes }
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

/// In the form and order of a [`Cut`].
fn encode<'a>(
    codec: &RowCodec,
    rows: impl Iterator<Item = &'a (Row, u64, i64)>,
) -> Result<Vec<Change>, HostError> {
    let rows = rows.map(|(row, time, diff)| Ok((codec.encode(row)?, *time, *diff)));
    let mut rows = rows.collect::<Result<Vec<_>, HostError>>()?;
    // An input can change in columns that the program does not take.
    consolidate_updates(&mut rows);
    let rows = rows
        .into_iter()
        .map(|(EncodedRow { key, val }, time, diff)| Change {
            key,
            val,
            time,
            diff,
        });
    let mut changes: Vec<_> = rows.collect();
    changes.sort_by(|a, b| (a.time, a).cmp(&(b.time, b)));
    Ok(changes)
}

/// Lines the collections up by time.
fn cuts(
    collections: Named,
    batches: impl StreamExt<Item = (usize, shard::Batch)> + Send + Unpin + 'static,
) -> impl StreamExt<Item = Result<Cut, HostError>> + Send {
    struct State<S> {
        batches: S,
        uppers: Vec<Upper>,
        pending: Vec<Vec<(Row, u64, i64)>>,
        sent: Upper,
        collections: Named,
    }
    let state = State {
        batches,
        uppers: vec![Some(0); collections.len()],
        pending: vec![vec![]; collections.len()],
        sent: Some(0),
        collections,
    };
    stream::try_unfold(state, |mut state| async move {
        while let Some((i, batch)) = state.batches.next().await {
            let (rows, upper) = batch?;
            state.pending[i].extend(rows);
            state.uppers[i] = upper;
            let upper = meet(state.uppers.iter().copied());
            if upper == state.sent {
                continue;
            }
            state.sent = upper;
            let mut changes = BTreeMap::new();
            for (i, (name, (_, codec))) in state.collections.iter().enumerate() {
                let ready = state.pending[i].extract_if(.., |(_, time, _)| passed(upper, *time));
                let ready = encode(codec, ready.collect::<Vec<_>>().iter())?;
                if !ready.is_empty() {
                    changes.insert(name.clone(), ready);
                }
            }
            return Ok(Some((Cut { upper, changes }, state)));
        }
        Ok(None)
    })
}
