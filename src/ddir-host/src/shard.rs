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
use futures::stream::{self, BoxStream};
use mz_ddir_client::Collection;
use mz_persist_client::read::{Listen, ListenEvent, ReadHandle, Since};
use mz_persist_client::write::WriteHandle;
use mz_persist_client::{Diagnostics, PersistClient, ShardId};
use mz_persist_types::codec_impls::UnitSchema;
use mz_repr::{Row, Timestamp};
use mz_storage_types::StorageDiff;
use mz_storage_types::sources::SourceData;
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

pub fn to_antichain(upper: Upper) -> Antichain<Timestamp> {
    upper.map(Timestamp::new).into_iter().collect()
}

pub fn from_antichain(upper: &Antichain<Timestamp>) -> Upper {
    upper.as_option().map(|ts| u64::from(*ts))
}

pub fn log(shard: ShardId) -> Collection {
    let desc = mz_ddir_client::log_desc();
    Collection { shard, desc }
}

pub fn state(shard: ShardId) -> Collection {
    let desc = mz_ddir_client::state_desc();
    Collection { shard, desc }
}

fn diagnostics(shard: ShardId) -> Diagnostics {
    Diagnostics {
        shard_name: shard.to_string(),
        handle_purpose: "ddir-host".into(),
    }
}

pub async fn reader(
    client: &PersistClient,
    Collection { shard, desc }: &Collection,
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
pub type Batch = Result<(Vec<(Row, u64, i64)>, Upper), HostError>;

/// Streams a collection from `start`, and only what comes later unless `contents` is set. The
/// contents come at `start`. Fails with [`HostError::TooOld`] if the shard is compacted past it.
pub async fn follow(
    client: &PersistClient,
    collection: &Collection,
    start: u64,
    contents: bool,
) -> Result<BoxStream<'static, Batch>, HostError> {
    let too_old =
        |since: Since<Timestamp>| HostError::TooOld(from_antichain(&since.0).unwrap_or(u64::MAX));
    let mut reader = reader(client, collection).await?;
    let as_of = to_antichain(Some(start));
    let mut first = None;
    if contents {
        let snapshot = reader.snapshot_and_fetch(as_of.clone()).await;
        let rows = snapshot.map_err(too_old)?.into_iter();
        let rows = rows.map(|((data, ()), _, diff)| Ok((row(data)?, start, diff)));
        let rows = rows.collect::<Result<_, HostError>>()?;
        first = Some(Ok((rows, start.checked_add(1))));
    }
    let listen = reader.listen(as_of).await.map_err(too_old)?;
    let later = stream::unfold(Some(listen), async |listen| {
        let mut listen = listen?;
        let batch = next(&mut listen).await;
        let more = matches!(&batch, Ok((_, Some(_))));
        Some((batch, more.then_some(listen)))
    });
    Ok(stream::iter(first).chain(later).boxed())
}

async fn next(listen: &mut Listen<SourceData, (), Timestamp, StorageDiff>) -> Batch {
    let mut rows = vec![];
    loop {
        for event in listen.fetch_next().await {
            match event {
                ListenEvent::Updates(updates) => {
                    for ((data, ()), time, diff) in updates {
                        rows.push((row(data)?, time.into(), diff));
                    }
                }
                ListenEvent::Progress(upper) => return Ok((rows, from_antichain(&upper))),
            }
        }
    }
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

pub async fn appender(
    client: &PersistClient,
    Collection { shard, desc }: &Collection,
) -> Result<Appender, anyhow::Error> {
    let desc = Arc::new(desc.clone());
    let mut writer = client
        .open_writer(*shard, desc, Arc::new(UnitSchema), diagnostics(*shard))
        .await?;
    let upper = from_antichain(writer.fetch_recent_upper().await);
    Ok(Appender { writer, upper })
}

/// The row of an update, or the error that stands in its place.
pub fn row(data: SourceData) -> Result<Row, HostError> {
    data.0.map_err(|e| HostError::Input(e.to_string()))
}

/// The only writer of a shard. A second one makes [`Appender::append`] fail.
#[derive(Debug)]
pub struct Appender {
    writer: WriteHandle<SourceData, (), Timestamp, StorageDiff>,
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
}
