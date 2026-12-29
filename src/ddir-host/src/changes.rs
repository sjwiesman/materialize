// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Follows what a program's inputs and outputs durably hold.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::anyhow;
use differential_dataflow::consolidation::consolidate_updates;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use mz_ddir_client::{Change, Collection, Cut, Event, Kept, Manifest, Retention};
use mz_persist_client::PersistClient;
use mz_persist_types::ShardId;
use mz_repr::Row;

use crate::shard::{Upper, meet, passed};
use crate::value::{RowCodec, TextRow};
use crate::{HostError, program, shard, unpack_text};

type Collections = BTreeMap<String, (Collection, RowCodec)>;

/// Everything needed to read a running program's inputs and outputs.
#[derive(Clone, Debug)]
pub struct Reader {
    client: PersistClient,
    inputs: Collections,
    outputs: Collections,
    log: Collection,
    /// The inputs whose events stay.
    kept: BTreeSet<String>,
}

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
    ) -> Result<Self, anyhow::Error> {
        let prepared = program::prepare(&manifest.program, None)?;
        let codecs = |collections: BTreeMap<String, Collection>, side| {
            let shapes = match side {
                Side::Inputs => &prepared.inputs,
                Side::Outputs => &prepared.outputs,
            };
            let collections = collections.into_iter().map(|(name, collection)| {
                let shapes = shapes
                    .get(&name)
                    .ok_or_else(|| anyhow!("the program has no {name}"))?;
                let desc = &collection.desc;
                let codec = match side {
                    Side::Inputs => RowCodec::input(desc, manifest.inputs.get(&name), shapes)?,
                    Side::Outputs => RowCodec::new(desc, shapes)?,
                };
                Ok((name, (collection, codec)))
            });
            collections.collect::<Result<_, anyhow::Error>>()
        };
        Ok(Reader {
            client,
            inputs: codecs(inputs, Side::Inputs)?,
            outputs: codecs(outputs, Side::Outputs)?,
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
            let (input, TextRow { key, val }) = unpack_text(&row);
            self.kept.contains(&input).then_some(Event {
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

        // A listen excludes its start, so the contents are only read where nothing precedes them.
        let (start, contents) = match from {
            Some(0) => (0, true),
            Some(from) => (from - 1, false),
            None => {
                let mut uppers = vec![];
                for (_, (collection, _)) in &collections {
                    uppers.push(shard::complete(&self.client, collection).await?);
                }
                match meet(uppers) {
                    Some(0) => return Err(HostError::TooNew),
                    upper => (upper.map_or(u64::MAX, |upper| upper - 1), true),
                }
            }
        };

        let mut batches = vec![];
        for (i, (_, (collection, _))) in collections.iter().enumerate() {
            let batch = shard::follow(&self.client, collection, start, contents).await?;
            batches.push(batch.map(move |batch| (i, batch)));
        }
        Ok(cuts(collections, stream::select_all(batches)).boxed())
    }
}

/// Lines the collections up by time.
fn cuts(
    collections: Vec<(String, (Collection, RowCodec))>,
    batches: impl StreamExt<Item = (usize, shard::Batch)> + Send + Unpin + 'static,
) -> impl StreamExt<Item = Result<Cut, HostError>> + Send {
    struct State<S> {
        batches: S,
        uppers: Vec<Upper>,
        pending: Vec<Vec<(Row, u64, i64)>>,
        sent: Upper,
        collections: Vec<(String, (Collection, RowCodec))>,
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
                let ready = ready.map(|(row, time, diff)| Ok((codec.encode(&row)?, time, diff)));
                let mut ready = ready.collect::<Result<Vec<_>, HostError>>()?;
                // An input can change in columns that the program does not take.
                consolidate_updates(&mut ready);
                if !ready.is_empty() {
                    let ready = ready.into_iter();
                    let mut ready: Vec<_> = ready
                        .map(|(TextRow { key, val }, time, diff)| Change {
                            key,
                            val,
                            time,
                            diff,
                        })
                        .collect();
                    ready.sort_by(|a, b| (a.time, a).cmp(&(b.time, b)));
                    changes.insert(name.clone(), ready);
                }
            }
            return Ok(Some((Cut { upper, changes }, state)));
        }
        Ok(None)
    })
}
