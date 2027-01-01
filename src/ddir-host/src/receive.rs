// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Takes the message of a commit, and works on each frame as soon as it is there.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, ensure};
use futures::future::join_all;
use futures::{Stream, StreamExt};
use mz_ddir_client::wire::{Events, Totals};
use mz_ddir_client::{Bytes, Header, MAX_ID_BYTES, MAX_TIME};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::HostError;
use crate::intake::{Frame, Intake, Interval, all};

/// What the events of one commit may take, and those of all that have not been committed. They are in
/// memory because the dataflow needs them.
const COMMIT_BYTES: usize = 4 << 30;
const ALL_BYTES: usize = 8 << 30;

/// What each frame and each event takes besides its bytes, roughly.
const FRAME_BYTES: usize = 4 << 10;
pub(crate) const EVENT_BYTES: usize = 200;

/// Semaphores can not count as many bytes.
const UNIT: usize = 1 << 10;

/// How long a client may take to send more.
const PATIENCE: Duration = Duration::from_secs(60);

/// The memory for requests.
#[derive(Clone, Debug)]
pub struct Memory(Arc<Semaphore>);

impl Default for Memory {
    fn default() -> Self {
        Memory(Arc::new(Semaphore::new(ALL_BYTES / UNIT)))
    }
}

impl Memory {
    /// Takes some until the permit is dropped. This does not wait, since those who have the memory may
    /// be waiting for the same client.
    pub fn take(&self, bytes: usize) -> Result<OwnedSemaphorePermit, HostError> {
        let units = u32::try_from(bytes.div_ceil(UNIT)).map_err(anyhow::Error::from)?;
        let taken = Arc::clone(&self.0).try_acquire_many_owned(units);
        taken.map_err(|_| HostError::Memory { alone: false })
    }
}

/// A commit that has arrived completely. Whoever does not commit it must call
/// [`Received::discard`].
#[derive(Debug)]
pub struct Received {
    pub header: Header,
    pub events: Arrived,
    /// How much memory the events take, roughly.
    pub bytes: usize,
    /// Returns the memory for the events.
    _memory: Vec<OwnedSemaphorePermit>,
}

#[derive(Debug)]
pub enum Arrived {
    /// For a commit at a time that the client chose.
    Frames(Vec<Frame>, Interval),
    /// For a time that is not known before the commit. These are the messages of the frames.
    Messages(Vec<Bytes>),
}

impl Received {
    pub async fn discard(self) {
        if let Arrived::Frames(frames, _) = self.events {
            join_all(frames.into_iter().map(Frame::discard)).await;
        }
    }
}

/// Reads a commit. This must run to its end, even if nobody wants the result anymore, because it deletes
/// what it stored if something fails.
pub async fn receive(
    intake: &Arc<Intake>,
    memory: &Memory,
    body: impl Stream<Item = Result<Bytes, impl Into<anyhow::Error>>> + Unpin,
) -> Result<Received, HostError> {
    let mut messages = Messages {
        body,
        ready: vec![],
        memory,
        taken: vec![],
        bytes: 0,
    };
    let header = messages.next().await?;
    let header = header.ok_or_else(|| malformed(anyhow!("there is no header")))?;
    let header = Header::from_binary(&header).map_err(malformed)?;
    if header.at > MAX_TIME {
        return Err(malformed(anyhow!("{} is too late", header.at)));
    }
    if header.id.len().max(header.after_id.len()) > MAX_ID_BYTES {
        return Err(malformed(anyhow!(
            "an id has more than {MAX_ID_BYTES} bytes"
        )));
    }

    let Some(after) = header.after else {
        let (mut frames, mut events) = (vec![], 0);
        while let Some((frame, count)) = messages.frame().await? {
            frames.push(frame);
            events += count;
        }
        messages.end(frames.len(), events).await?;
        return Ok(Received {
            header,
            events: Arrived::Messages(frames),
            bytes: messages.bytes,
            _memory: messages.taken,
        });
    };
    let at = header.at;
    if at <= after {
        return Err(malformed(anyhow!(
            "{at} is not after the last commit at {after}"
        )));
    }
    let interval = Interval {
        lower: after + 1,
        at,
    };
    let mut frames = vec![];
    let mut read = async || {
        while let Some((body, _)) = messages.frame().await? {
            let intake = Arc::clone(intake);
            frames.push(mz_ore::task::spawn(|| "ddir-host-frame", async move {
                intake.read(body, at, interval, false).await
            }));
        }
        Ok(())
    };
    let complete = read().await;
    let frames = all(join_all(frames).await).await;
    let (complete, frames) = match (complete, frames) {
        (Ok(()), Ok(frames)) => {
            let events = frames.iter().map(|frame| frame.events).sum();
            (messages.end(frames.len(), events).await, frames)
        }
        (Err(e), Ok(frames)) => (Err(e), frames),
        (_, Err(e)) => return Err(e),
    };
    let received = Received {
        header,
        events: Arrived::Frames(frames, interval),
        bytes: messages.bytes,
        _memory: messages.taken,
    };
    match complete {
        Ok(()) => Ok(received),
        Err(e) => {
            received.discard().await;
            Err(e)
        }
    }
}

fn malformed(e: anyhow::Error) -> HostError {
    HostError::InvalidEvent(format!("{e:#}"))
}

/// Splits a body into its messages.
struct Messages<'a, S> {
    body: S,
    /// What has come but was not read, in reverse.
    ready: Vec<Bytes>,
    memory: &'a Memory,
    taken: Vec<OwnedSemaphorePermit>,
    bytes: usize,
}

impl<S, E> Messages<'_, S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Into<anyhow::Error>,
{
    /// The next part of the body, which is not empty.
    async fn more(&mut self) -> Result<Option<Bytes>, HostError> {
        loop {
            let more = match self.ready.pop() {
                Some(ready) => Some(ready),
                None => {
                    let next = tokio::time::timeout(PATIENCE, self.body.next()).await;
                    let next = next.map_err(|_| HostError::Stalled)?;
                    next.transpose().map_err(|e| malformed(e.into()))?
                }
            };
            if more.as_ref().is_none_or(|more| !more.is_empty()) {
                return Ok(more);
            }
        }
    }

    async fn take(&mut self, len: usize) -> Result<Bytes, HostError> {
        let mut taken = Vec::new();
        while taken.len() < len {
            let Some(mut more) = self.more().await? else {
                return Err(malformed(anyhow!("the events end too early")));
            };
            let missing = len - taken.len();
            if more.len() > missing {
                self.ready.push(more.split_off(missing));
            }
            if more.len() == len {
                return Ok(more);
            }
            taken.reserve_exact(missing);
            taken.extend_from_slice(&more);
        }
        Ok(taken.into())
    }

    /// The next message, or nothing at the end.
    async fn next(&mut self) -> Result<Option<Bytes>, HostError> {
        let len = self.take(4).await?;
        let len = u32::from_le_bytes(len[..].try_into().expect("four bytes"));
        if len == 0 {
            return Ok(None);
        }
        let len = usize::try_from(len).expect("fits");
        self.charge(len)?;
        Ok(Some(self.take(len).await?))
    }

    /// The next frame, with the number of its events.
    async fn frame(&mut self) -> Result<Option<(Bytes, usize)>, HostError> {
        let Some(frame) = self.next().await? else {
            return Ok(None);
        };
        let events = Events::new(&frame, 0).map_err(malformed)?.left();
        self.charge(FRAME_BYTES + events * EVENT_BYTES)?;
        Ok(Some((frame, events)))
    }

    /// Takes memory for the whole time until the events are committed.
    fn charge(&mut self, bytes: usize) -> Result<(), HostError> {
        self.bytes += bytes;
        if self.bytes > COMMIT_BYTES {
            return Err(HostError::Memory { alone: true });
        }
        self.taken.push(self.memory.take(bytes)?);
        Ok(())
    }

    /// Fails unless this is all that the client meant to send.
    async fn end(&mut self, frames: usize, events: usize) -> Result<(), HostError> {
        let totals = self.take(Totals::LEN).await?;
        let totals = Totals::read(totals[..].try_into().expect("as long"));
        let rest = self.more().await?;
        let check = || {
            let expected = (
                usize::try_from(totals.frames)?,
                usize::try_from(totals.events)?,
            );
            ensure!(
                expected == (frames, events),
                "expected {expected:?} frames and events, found {:?}",
                (frames, events)
            );
            ensure!(rest.is_none(), "something follows the events");
            Ok(())
        };
        check().map_err(malformed)
    }
}
