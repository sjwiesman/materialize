// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
//! Reading and writing persist shards of Materialize rows.

use std::sync::Arc;

use anyhow::anyhow;
use futures::StreamExt;
use futures::future::join_all;
use futures::stream::{self, BoxStream};
use mz_ddir_client::Collection;
use mz_persist_client::read::{Listen, ListenEvent, ReadHandle, Since};
use mz_persist_client::write::WriteHandle;
use mz_persist_client::{Diagnostics, PersistClient, ShardId};
use mz_persist_types::codec_impls::UnitSchema;
use mz_persist_types::part::Part;
use mz_persist_types::txn::TxnsCodec;
use mz_repr::{Row, Timestamp};
use mz_storage_types::StorageDiff;
use mz_storage_types::controller::TxnsCodecRow;
use mz_storage_types::sources::SourceData;
use mz_txn_wal::txn_cache::TxnsCache;
use mz_txn_wal::txn_read::DataListenNext;
use timely::progress::Antichain;

use crate::HostError;

/// A time that everything before is complete, or `None` once nothing more can happen.
pub type Upper = Option<u64>;

/// The least of some uppers, where `None` is the greatest.
pub fn meet(uppers: impl IntoIterator<Item = Upper>) -> Upper {
    uppers.into_iter().flatten().min()
}

/// Whether `upper` lies beyond `time`.
pub fn passed(upper: Upper, time: u64) -> bool {
    upper.is_none_or(|upper| upper > time)
}

/// Whether `upper` is at `goal` or beyond.
pub fn reached(upper: Upper, goal: Upper) -> bool {
    match (upper, goal) {
        (None, _) => true,
        (Some(upper), Some(goal)) => upper >= goal,
        (Some(_), None) => false,
    }
}

pub fn to_antichain(upper: Upper) -> Antichain<Timestamp> {
    upper.map(Timestamp::new).into_iter().collect()
}

pub fn from_antichain(upper: &Antichain<Timestamp>) -> Upper {
    upper.as_option().map(|ts| u64::from(*ts))
}

pub fn log(shard: ShardId) -> Collection {
    let desc = mz_ddir_client::log_desc();
    Collection {
        shard,
        desc,
        txns: None,
    }
}

pub fn state(shard: ShardId) -> Collection {
    let desc = mz_ddir_client::state_desc();
    Collection {
        shard,
        desc,
        txns: None,
    }
}

fn diagnostics(shard: ShardId) -> Diagnostics {
    Diagnostics {
        shard_name: shard.to_string(),
        handle_purpose: "ddir-host".into(),
    }
}

pub async fn reader(
    client: &PersistClient,
    Collection { shard, desc, .. }: &Collection,
) -> Result<ReadHandle<SourceData, (), Timestamp, StorageDiff>, anyhow::Error> {
    let desc = Arc::new(desc.clone());
    Ok(client
        .open_leased_reader(
            *shard,
            desc,
            Arc::new(UnitSchema),
            diagnostics(*shard),
            true,
        )
        .await?)
}

/// Rows with their times, and what is complete with them.
pub type Updates = Result<(Vec<(Row, u64, i64)>, Upper), HostError>;

/// Streams a collection from `start`, and only what comes later unless `contents` is set. The
/// contents come at `start`. Fails with [`HostError::TooOld`] if the shard is compacted past it.
pub async fn follow(
    client: &PersistClient,
    collection: &Collection,
    start: u64,
    contents: bool,
) -> Result<BoxStream<'static, Updates>, HostError> {
    let too_old =
        |since: Since<Timestamp>| HostError::TooOld(from_antichain(&since.0).unwrap_or(u64::MAX));
    let mut reader = reader(client, collection).await?;
    let as_of = Timestamp::new(start);
    let mut read_to = Timestamp::MIN;
    let mut txns = None;
    let snapshot = match collection.txns {
        Some(id) => {
            let mut cache = TxnsCache::open(client, id, Some(collection.shard)).await;
            let _ = cache.update_gt(&as_of).await;
            let snapshot = cache.data_snapshot(collection.shard, as_of);
            read_to = *snapshot.empty_to();
            txns = Some(cache);
            // The shard itself stands still between writes. Either call takes it past `start`, and
            // the listen below needs that. The cursor fetches nothing before its first use.
            if contents {
                Some(snapshot.snapshot_and_fetch(&mut reader).await)
            } else {
                let cursor = snapshot.snapshot_cursor(&mut reader, |_| true).await;
                cursor.map_err(too_old)?;
                None
            }
        }
        None if contents => Some(reader.snapshot_and_fetch(Antichain::from_elem(as_of)).await),
        None => None,
    };
    let rows = snapshot.transpose().map_err(too_old)?;
    let first = match rows {
        Some(rows) if contents => {
            let rows = rows.into_iter();
            let rows = rows.map(|((data, ()), _, diff)| Ok((row(data)?, start, diff)));
            let rows = rows.collect::<Result<_, HostError>>()?;
            Some(Ok((rows, start.checked_add(1))))
        }
        _ => None,
    };
    if start == u64::MAX {
        // Only a finished collection has reached this, and nothing can follow.
        return Ok(stream::iter(first).boxed());
    }
    let listen = reader
        .listen(Antichain::from_elem(as_of))
        .await
        .map_err(too_old)?;
    let follower = Follower {
        shard: collection.shard,
        listen,
        txns,
        read_to,
        upper: as_of.step_forward(),
    };
    let later = stream::unfold(Some(follower), async |follower| {
        let mut follower = follower?;
        let batch = follower.next().await;
        let more = matches!(&batch, Ok((_, Some(_))));
        Some((batch, more.then_some(follower)))
    });
    Ok(stream::iter(first).chain(later).boxed())
}

/// Streams the rows of a collection at `as_of`, a time that it has passed, without having all of them
/// in memory. Fails with [`HostError::TooOld`] if the shard is compacted past it.
pub async fn contents(
    client: &PersistClient,
    collection: &Collection,
    as_of: u64,
) -> Result<BoxStream<'static, Result<Vec<(Row, u64, i64)>, HostError>>, HostError> {
    let too_old =
        |since: Since<Timestamp>| HostError::TooOld(from_antichain(&since.0).unwrap_or(u64::MAX));
    let mut reader = reader(client, collection).await?;
    let at = Timestamp::new(as_of);
    let cursor = match collection.txns {
        Some(id) => {
            let mut cache: TxnsCache<Timestamp, TxnsCodecRow> =
                TxnsCache::open(client, id, Some(collection.shard)).await;
            let _ = cache.update_gt(&at).await;
            let snapshot = cache.data_snapshot(collection.shard, at);
            snapshot.snapshot_cursor(&mut reader, |_| true).await
        }
        None => {
            let at = Antichain::from_elem(at);
            reader.snapshot_cursor(at, |_| true).await
        }
    };
    // The reader keeps the cursor's parts from being deleted, so it has to stay.
    let state = (cursor.map_err(too_old)?, reader);
    let parts = stream::unfold(state, move |(mut cursor, reader)| async move {
        let rows = cursor.next().await?;
        let rows = rows.map(|((data, ()), _, diff)| Ok((row(data)?, as_of, diff)));
        let rows = rows.collect::<Result<Vec<_>, HostError>>();
        Some((rows, (cursor, reader)))
    });
    Ok(parts.boxed())
}

struct Follower {
    shard: ShardId,
    listen: Listen<SourceData, (), Timestamp, StorageDiff>,
    /// Knows that times are complete which the shard itself has yet to reach.
    txns: Option<TxnsCache<Timestamp, TxnsCodecRow>>,
    /// The shard itself will get this far, so `txns` has nothing to add before.
    read_to: Timestamp,
    /// What [`Follower::next`] has returned everything before.
    upper: Timestamp,
}

impl Follower {
    async fn next(&mut self) -> Updates {
        if let Some(txns) = &mut self.txns {
            while self.read_to <= self.upper {
                let _ = txns.update_ge(&self.upper).await;
                match txns.data_listen_next(&self.shard, &self.upper) {
                    DataListenNext::ReadDataTo(time) => self.read_to = time,
                    DataListenNext::EmitLogicalProgress(upper) => {
                        self.upper = upper;
                        return Ok((vec![], Some(upper.into())));
                    }
                    DataListenNext::WaitForTxnsProgress => {
                        let _ = txns.update_gt(&self.upper).await;
                    }
                }
            }
        }
        let mut rows = vec![];
        loop {
            for event in self.listen.fetch_next().await {
                match event {
                    ListenEvent::Updates(updates) => {
                        for ((data, ()), time, diff) in updates {
                            rows.push((row(data)?, time.into(), diff));
                        }
                    }
                    ListenEvent::Progress(upper) => {
                        let Some(upper) = upper.into_option() else {
                            return Ok((rows, None));
                        };
                        self.upper = self.upper.max(upper);
                        return Ok((rows, Some(self.upper.into())));
                    }
                }
            }
        }
    }
}

/// Everything before this time is complete in a collection by now.
pub async fn complete(
    client: &PersistClient,
    collection: &Collection,
) -> Result<Upper, anyhow::Error> {
    let Some(txns) = collection.txns else {
        return Ok(appender(client, collection).await?.upper());
    };
    let (keys, vals) = TxnsCodecRow::schemas();
    let mut writer = client
        .open_writer::<SourceData, (), Timestamp, i64>(
            txns,
            Arc::new(keys),
            Arc::new(vals),
            diagnostics(txns),
        )
        .await?;
    Ok(from_antichain(writer.fetch_recent_upper().await))
}

/// The accumulated rows as of a time that the shard has passed.
pub async fn snapshot(
    client: &PersistClient,
    collection: &Collection,
    as_of: u64,
) -> Result<Vec<(Row, i64)>, HostError> {
    let mut reader = reader(client, collection).await?;
    let updates = reader
        .snapshot_and_fetch(to_antichain(Some(as_of)))
        .await
        .map_err(|since| {
            let shard = collection.shard;
            anyhow!("{shard} is compacted to {since:?}, past {as_of}")
        })?;
    reader.expire().await;
    updates
        .into_iter()
        .map(|((data, ()), _, diff)| Ok((row(data)?, diff)))
        .collect()
}

/// A batch of this size is worth a blob of its own.
pub const BATCH_BYTES: usize = 1 << 18;

type Writer = WriteHandle<SourceData, (), Timestamp, StorageDiff>;

/// Rows that are stored, but not in any shard yet. Dropping one leaves them in the blob store.
pub type Batch = mz_persist_client::batch::Batch<SourceData, (), Timestamp, StorageDiff>;

async fn writer(
    client: &PersistClient,
    Collection { shard, desc, .. }: &Collection,
) -> Result<Writer, anyhow::Error> {
    let desc = Arc::new(desc.clone());
    let writer = client.open_writer(*shard, desc, Arc::new(UnitSchema), diagnostics(*shard));
    Ok(writer.await?)
}

pub async fn appender(
    client: &PersistClient,
    collection: &Collection,
) -> Result<Appender, anyhow::Error> {
    let mut writer = writer(client, collection).await?;
    let upper = from_antichain(writer.fetch_recent_upper().await);
    Ok(Appender { writer, upper })
}

/// Stores rows that an [`Appender`] adds to the shard later.
#[derive(Debug)]
pub struct Batches(Writer);

impl Batches {
    pub async fn new(
        client: &PersistClient,
        collection: &Collection,
    ) -> Result<Self, anyhow::Error> {
        Ok(Batches(writer(client, collection).await?))
    }

    /// Stores parts if that is worth a batch, and returns the others. They must only have times in
    /// `[lower, upper)`, and the append can end before `upper` if they do.
    pub async fn build(
        &self,
        parts: &mut Vec<Part>,
        lower: u64,
        upper: Upper,
    ) -> Result<Option<Batch>, anyhow::Error> {
        if parts.iter().map(Part::goodbytes).sum::<usize>() < BATCH_BYTES {
            return Ok(None);
        }
        let parts = std::mem::take(parts);
        Ok(Some(build(&self.0, parts, Some(lower), upper).await?))
    }
}

/// What goes into a batch of its own. Batches are written at the same time, and each is a blob.
fn groups(parts: Vec<Part>) -> Vec<Vec<Part>> {
    let mut groups = vec![];
    let (mut group, mut bytes) = (vec![], 0);
    for part in parts {
        bytes += part.goodbytes();
        group.push(part);
        if bytes >= BATCH_BYTES {
            groups.push(std::mem::take(&mut group));
            bytes = 0;
        }
    }
    if !group.is_empty() {
        groups.push(group);
    }
    groups
}

async fn build(
    writer: &Writer,
    parts: Vec<Part>,
    lower: Upper,
    upper: Upper,
) -> Result<Batch, anyhow::Error> {
    let mut builder = writer.builder(to_antichain(lower));
    for part in parts {
        builder.add_part(part).await?;
    }
    Ok(builder.finish(to_antichain(upper)).await?)
}

/// The row of an update, or the error that stands in its place.
pub fn row(data: SourceData) -> Result<Row, HostError> {
    data.0.map_err(|e| HostError::Input(e.to_string()))
}

/// The only writer of a shard. A second one makes [`Appender::append`] fail.
#[derive(Debug)]
pub struct Appender {
    writer: Writer,
    upper: Upper,
}

impl Appender {
    pub fn upper(&self) -> Upper {
        self.upper
    }

    /// Durably adds updates at times in `[self.upper(), upper)`.
    pub async fn append(
        &mut self,
        updates: Vec<(Row, u64, i64)>,
        upper: Upper,
    ) -> Result<(), HostError> {
        let updates = updates
            .into_iter()
            .map(|(row, time, diff)| ((SourceData(Ok(row)), ()), Timestamp::new(time), diff));
        self.writer
            .compare_and_append(updates, to_antichain(self.upper), to_antichain(upper))
            .await
            .map_err(anyhow::Error::from)?
            .map_err(|mismatch| HostError::Fenced {
                shard: self.writer.shard_id(),
                expected: self.upper,
                found: from_antichain(&mismatch.current),
            })?;
        self.upper = upper;
        Ok(())
    }

    /// Durably adds batches, whose lower is [`Appender::upper`] and whose upper is `upper` or later, along
    /// with some parts. Everything becomes visible at once.
    pub async fn append_batches(
        &mut self,
        mut batches: Vec<Batch>,
        parts: Vec<Part>,
        upper: Upper,
    ) -> Result<(), HostError> {
        let groups = groups(parts).into_iter();
        let built = groups.map(|parts| build(&self.writer, parts, self.upper, upper));
        let mut failed = None;
        for batch in join_all(built).await {
            match batch {
                Ok(batch) => batches.push(batch),
                Err(e) => failed = Some(e),
            }
        }
        if let Some(e) = failed {
            join_all(batches.into_iter().map(Batch::delete)).await;
            return Err(e.into());
        }
        let mut all: Vec<_> = batches.iter_mut().collect();
        let (expected, new) = (to_antichain(self.upper), to_antichain(upper));
        let appended = self
            .writer
            .compare_and_append_batch(&mut all, expected, new, true)
            .await;
        let failed = match appended {
            Ok(Ok(())) => None,
            Ok(Err(mismatch)) => Some(HostError::Fenced {
                shard: self.writer.shard_id(),
                expected: self.upper,
                found: from_antichain(&mismatch.current),
            }),
            Err(invalid) => Some(anyhow::Error::from(invalid).into()),
        };
        if let Some(e) = failed {
            // Nothing refers to these, and nobody else knows them. Persist retries by itself while it does
            // not know whether an append happened.
            join_all(batches.into_iter().map(Batch::delete)).await;
            return Err(e);
        }
        self.upper = upper;
        Ok(())
    }
}
