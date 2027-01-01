// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
//! Runs a DDIR program whose inputs, outputs and state live in persist shards.
//!
//! A program reads two kinds of input. A *collection* is a shard that something else writes, such as
//! a Materialize source or materialized view. An *event* input takes rows from this host's client.
//! Events first go to a log shard, and only what the log holds reaches the program.
//!
//! Something else must keep the inputs, log and state readable at the time that a restart needs, see
//! [`Config::start`].
//!
//! The log append is the only commit point. Given the log and the input collections, the program's
//! outputs are determined at every time, so a host that restarts computes the same updates again.
//! Each output shard's upper says which of those it already holds. Appends to several shards need no
//! transaction, since a reader compares them at the same time.
//!
//! For the same reason, nothing waits for those appends. Clients see results as soon as the log
//! determines them, and every shard follows at its own pace.
//!
//! The program must stay the same for as long as its shards are in use.

mod batch;
pub mod changes;
pub mod encoding;
mod engine;
mod index;
pub mod intake;
mod live;
pub mod metrics;
pub mod program;
mod projection;
pub mod receive;
mod save;
pub mod shard;
pub mod value;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;
use std::sync::Arc;
use std::thread;

use anyhow::{Context, anyhow, bail};
use corgi::Shape;
use futures::StreamExt;
use futures::future::join_all;
use mz_ddir_client::wire::{Input, write_uint};
use mz_ddir_client::{
    Bytes, Clock, Collection, Committed, Event, Found, InputColumn, InputDesc, Lookup, MAX_TIME,
    Manifest, Output, Retention,
};
use mz_ore::task::AbortOnDropHandle;
use mz_persist_client::read::ListenEvent;
use mz_persist_client::{PersistClient, ShardId};
use mz_repr::{Datum, Row};
use tokio::sync::{Semaphore, mpsc};

use crate::encoding::{EncodedRow, check_value};
pub use crate::engine::Asker;
use crate::engine::{Changes, Completed, Engine, Feed, Format, Update};
use crate::index::Index;
use crate::intake::{Ends, LogParts};
pub use crate::intake::{Frame, Intake, Interval};
pub use crate::live::Live;
use crate::live::Step;
use crate::metrics::Metrics;
use crate::program::{Replay, Saved};
use crate::receive::EVENT_BYTES;
use crate::save::Saver;
use crate::shard::{Appender, Batch, Batches, Upper, from_antichain, meet, passed, reached, row};
use crate::value::{RowCodec, plain_shapes};

#[derive(Clone, Debug)]
pub struct Config {
    /// The DDIR program text.
    pub program: String,
    /// The shard behind each collection input, by input label. The host leaves those alone that the
    /// program does not declare.
    pub collections: BTreeMap<String, Collection>,
    /// What the program takes from them, as in [`Manifest::inputs`].
    pub columns: BTreeMap<String, Vec<(String, String)>>,
    /// The program's other inputs, and the outputs with [`Retention::Append`], by label.
    pub events: BTreeMap<String, Retention>,
    /// The shard for each output, by name.
    pub outputs: BTreeMap<String, Collection>,
    /// The outputs that [`Host::lookup`] can read.
    pub lookups: BTreeSet<String>,
    /// The outputs that [`Host::query`] can read.
    pub queries: BTreeSet<String>,
    /// Holds committed events as `(input, key, val)`, and possibly a manifest, see [`install`].
    pub log: ShardId,
    /// Holds what the program remembers from earlier times, as `(name, key, val)`.
    pub state: ShardId,
    /// How far the outputs may trail the collections while no events arrive.
    ///
    /// An event's response must wait until the collections pass the event's time. At zero, events
    /// arrive at the very frontier of the collections, so each waits for their next progress, which
    /// takes about a second in Materialize. With slack, events take the times that are left between
    /// the outputs and the collections, and need not wait until those run out.
    ///
    /// Slack makes an event see the collections as they were up to this long ago, and it delays SQL
    /// reads of the outputs at the current time by as much.
    pub slack: u64,
    /// How many threads run the program.
    pub workers: NonZero<usize>,
    pub metrics: Metrics,
    /// Where the results go before they are durable.
    pub live: Live,
    pub clock: Clock,
    /// The time whose input contents the program starts from. Once every output and the state have a
    /// first commit, the program resumes just before the least of their uppers instead.
    pub start: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum HostError {
    /// Another host runs this program. This one has stopped and must not be used again.
    #[error("another writer moved shard {shard} from {expected:?} to {found:?}")]
    Fenced {
        shard: ShardId,
        expected: Upper,
        found: Upper,
    },
    /// An input collection contains an error where a row should be.
    #[error("an input collection contains an error: {0}")]
    Input(String),
    /// The client's events do not fit the program. Nothing was committed.
    #[error("invalid event: {0}")]
    InvalidEvent(String),
    /// A read needs a time that is no longer available.
    #[error("the earliest available time is {0}")]
    TooOld(u64),
    /// A read needs a time that the outputs have not reached.
    #[error("the outputs have not reached that time")]
    TooNew,
    /// A request, or all at the moment, take more memory than there is for them.
    #[error("the request takes too much memory{}", if *.alone { "" } else { " at the moment" })]
    Memory {
        /// Whether there is never enough for this one.
        alone: bool,
    },
    /// The rest of a commit has not come for long.
    #[error("the events have stopped coming")]
    Stalled,
    /// Too many queries wait already.
    #[error("too many queries are waiting")]
    Busy,
    /// A read makes no sense for this program.
    #[error("invalid read: {0}")]
    InvalidRead(String),
    /// Every input has finished and so have the outputs.
    #[error("the program has finished")]
    Finished,
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

/// A running program. After an error from [`Host::commit`], [`Host::step`] or [`Host::changed`]
/// other than [`HostError::InvalidEvent`], drop it and start again.
#[derive(Debug)]
pub struct Host {
    engine: Engine,
    feedback: bool,
    slack: u64,
    clock: Clock,
    metrics: Metrics,
    /// The time that this incarnation resumed from.
    start: u64,
    /// How much memory the events took that the outputs did not have at the start, roughly.
    outstanding: usize,
    /// The engine has completed every time before this.
    frontier: Upper,
    /// The outputs that can be looked up, with the shape of their keys.
    lookups: BTreeMap<String, (Shape, Index)>,
    /// The earliest time that can be looked up.
    floor: u64,
    /// How many threads decode events.
    threads: usize,
    /// Updates and uppers that the engine has not seen.
    pending: BTreeMap<String, Feed>,
    collections: BTreeMap<String, Upper>,
    progress: mpsc::Receiver<Result<(String, Feed), HostError>>,
    /// Whether some collection can still progress.
    listening: bool,
    _listeners: Vec<AbortOnDropHandle<()>>,
    log: Log,
    sinks: Vec<Sink>,
    /// How far each sink has become durable, by its index.
    saves: mpsc::UnboundedReceiver<Result<(usize, Upper), HostError>>,
    live: Live,
    running: Option<Running>,
    /// The results of a step that ran, with its upper.
    completed: Option<(Upper, Results)>,
    /// The sink of each program output. The last one takes the state.
    routes: BTreeMap<String, usize>,
    intake: Arc<Intake>,
    #[cfg(test)]
    crash: Option<Crash>,
}

type Results = Result<Completed, anyhow::Error>;

/// A step that the engine is working on. Clients can commit and look things up meanwhile.
#[derive(Debug)]
struct Running {
    /// What the engine will have completed.
    upper: Upper,
    results: AbortOnDropHandle<Results>,
}

#[derive(Debug)]
struct Log {
    appender: Appender,
    /// What ends the pulses at the time just before the shard's upper. The next append has this. Ending
    /// them at once would take the upper past the next time, and no event could have that time.
    ends: Ends,
    /// Is only in the log if it had an id.
    last: Option<Committed>,
}

impl Log {
    /// Records frames and ends the earlier pulses. Returns everything that the program has to see.
    async fn append(
        &mut self,
        frames: Vec<Frame>,
        upper: Upper,
        last: Option<Committed>,
    ) -> Result<(BTreeMap<String, Vec<Update>>, BTreeMap<String, Changes>), HostError> {
        let lower = self.appender.upper().ok_or(HostError::Finished)?;
        let Ends {
            mut batches,
            mut parts,
            mut updates,
        } = std::mem::take(&mut self.ends);
        let mut ends = Ends::default();
        let mut appended = BTreeMap::<_, Changes>::new();
        for frame in frames {
            batches.extend(frame.batch);
            parts.extend(frame.parts);
            ends.extend(frame.ends);
            for (input, more) in frame.updates {
                updates.entry(input).or_default().extend(more);
            }
            for (output, rows) in frame.appended {
                appended.entry(output).or_default().extend(rows);
            }
        }
        let mut names = LogParts::default();
        if last.is_some() {
            for (committed, diff) in [(&self.last, -1), (&last, 1)] {
                if let Some(committed) = committed
                    && !committed.id.is_empty()
                {
                    let row = commit_row(committed);
                    let time = upper.map_or(lower, |upper| upper - 1);
                    names.push(MANIFEST, &Update { row, time, diff });
                }
            }
        }
        parts.extend(names.finish());
        if let Err(e) = self.appender.append_batches(batches, parts, upper).await {
            // The log has nothing of these, whatever happened to the rest.
            join_all(ends.batches.into_iter().map(Batch::delete)).await;
            return Err(e);
        }
        self.ends = ends;
        if last.is_some() {
            self.last = last;
        }
        Ok((updates, appended))
    }
}

/// How much memory the answer to some lookups can take, roughly. Many of them can find the same rows.
const MAX_FOUND_BYTES: usize = 1 << 30;

/// The row of the log for the last commit, which has the name of the manifest and another key.
fn commit_row(Committed { at, id }: &Committed) -> EncodedRow {
    let mut val = vec![];
    write_uint(&mut val, *at);
    val.extend_from_slice(id.as_bytes());
    EncodedRow {
        key: Bytes::from_static(COMMITTED),
        val: val.into(),
    }
}

fn read_commit_row(row: &EncodedRow) -> Result<Committed, anyhow::Error> {
    let mut val = Input(&row.val);
    let at = val.uint()?;
    let id = std::str::from_utf8(val.0)?.into();
    Ok(Committed { at, id })
}

#[derive(Debug)]
struct Sink {
    saver: Saver,
    /// The shard's upper.
    upper: Upper,
    /// Updates at times that the engine has not completed.
    pending: Changes,
}

/// Where a test makes the host fail.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
enum Crash {
    BeforeLog,
    AfterLog,
    /// While appending outputs, after exactly the sinks in this bit mask.
    Sinks(usize),
    /// Never by itself, but only the sinks in this bit mask save anything.
    Behind(usize),
}

impl Host {
    /// Starts a program, or resumes it where its shards say it stopped.
    pub async fn start(client: &PersistClient, config: Config) -> Result<Self, HostError> {
        let mut prepared = program::prepare(&config.program, None)?;
        check_inputs(
            &config.collections,
            &config.columns,
            &config.events,
            &prepared,
        )?;
        check_outputs(
            config.outputs.keys(),
            config.lookups.iter().chain(&config.queries),
            &config.events,
            &prepared,
        )?;

        let mut lookups = BTreeMap::new();
        for name in &config.lookups {
            let (key, _) = &prepared.outputs[name];
            lookups.insert(name.clone(), (key.clone(), Index::default()));
        }

        let log = shard::log(config.log);
        let state = shard::state(config.state);
        let mut targets = vec![];
        let mut routes = BTreeMap::new();
        let mut formats = BTreeMap::new();
        let mut appends = BTreeMap::new();
        for (name, target) in &config.outputs {
            let shapes = match prepared.outputs.get(name) {
                Some(shapes) => shapes.clone(),
                None => plain_shapes(&target.desc)?,
            };
            let codec = RowCodec::new(&target.desc, &shapes)
                .map_err(|e| e.context(format!("output {name}")))?;
            if prepared.outputs.contains_key(name) {
                formats.insert(name.clone(), Format::Relation(codec));
            } else {
                appends.insert(name.clone(), codec);
            }
            routes.insert(name.clone(), targets.len());
            targets.push(target);
        }
        for Saved { name, .. } in &prepared.saved {
            formats.insert(name.clone(), Format::State(name.clone()));
            routes.insert(name.clone(), targets.len());
        }
        targets.push(&state);

        let (tx, saves) = mpsc::unbounded_channel();
        let mut sinks = vec![];
        for (i, target) in targets.iter().enumerate() {
            let appender = shard::appender(client, target).await?;
            sinks.push(Sink {
                upper: appender.upper(),
                saver: Saver::start(i, appender, tx.clone(), config.metrics.save.clone()),
                pending: vec![],
            });
        }
        let resume = match meet(sinks.iter().map(|sink| sink.upper)) {
            Some(resume) => resume,
            None => return Err(HostError::Finished),
        };

        let resumed = resume > config.start;
        if resume <= config.start {
            let mut key = vec![];
            write_uint(&mut key, config.start);
            let row = EncodedRow {
                key: key.into(),
                val: Bytes::new(),
            };
            let state = sinks.last_mut().expect("the state is always there");
            state
                .pending
                .push((pack_named(ORIGIN, &row), config.start, 1));
        }
        let start = if resumed { resume - 1 } else { config.start };
        let first = if resumed { resume } else { 0 };
        // The program does not repeat what was there at its start.
        config.live.begin(if resumed { resume } else { start });

        let mut pending: BTreeMap<String, Feed> = BTreeMap::new();
        for Saved { name, .. } in &prepared.saved {
            // Finished from the start, but for the contents added below.
            pending.insert(name.clone(), Feed::default());
        }
        let mut begin = start;
        if resumed {
            let lookback = prepared.lookback;
            begin = start.saturating_sub(lookback).max(config.start);
            let times = (begin, start);
            let origin = restore(client, &state, &prepared.saved, times, &mut pending).await?;
            if begin > start.saturating_sub(lookback).max(origin) {
                return Err(anyhow!(
                    "resuming from {start} takes {lookback} earlier times, but the state is only \
                     readable from {begin}"
                )
                .into());
            }
            begin = begin.max(origin);
            let replay = Replay {
                begin,
                as_of: start,
            };
            prepared = program::prepare(&config.program, Some(replay))?;
        }

        let appender = shard::appender(client, &log).await?;
        let (updates, last) = read_log(client, &log, begin, appender.upper()).await?;
        let bytes = |row: &EncodedRow| EVENT_BYTES + row.key.len() + row.val.len();
        let mut outstanding = 0;
        for label in config.events.keys() {
            if !appends.contains_key(label) {
                pending.insert(label.clone(), Feed::default());
            }
        }
        let mut appended: BTreeMap<String, Vec<Update>> = BTreeMap::new();
        // A pulse that has not ended adds up to something.
        let mut pulses = BTreeMap::new();
        for (input, update) in updates {
            let retention = config.events.get(&input);
            if matches!(retention, Some(Retention::Pulse | Retention::Append)) {
                *pulses
                    .entry((input.clone(), update.row.clone()))
                    .or_insert(0) += update.diff;
            }
            if retention == Some(&Retention::Append) {
                appended.entry(input).or_default().push(update);
                continue;
            }
            if update.time > start {
                outstanding += bytes(&update.row);
            }
            pending
                .get_mut(&input)
                .ok_or_else(|| anyhow!("the log has events for unknown input {input}"))?
                .updates
                .push(update);
        }
        let inputs = config
            .events
            .iter()
            .map(|(label, retention)| {
                let shapes = match retention {
                    Retention::Append => plain_shapes(&config.outputs[label].desc)?,
                    Retention::Pulse | Retention::Keep => prepared.inputs[label].clone(),
                };
                Ok((label.clone(), (*retention, shapes)))
            })
            .collect::<Result<BTreeMap<_, _>, anyhow::Error>>()?;
        let threads = config.workers.get();
        for (label, updates) in appended {
            let mut updates = pulsed(updates, appender.upper());
            // Followers of the live results expect everything from `first` on.
            updates.retain(|(_, time, _)| *time >= first);
            // The log can have fewer rows than these, since equal ones cancel.
            outstanding += updates.iter().map(|(row, _, _)| bytes(row)).sum::<usize>();
            let codec = &appends[&label];
            let packed = in_parallel(&updates, threads, |(row, time, diff)| {
                Ok((codec.decode(row)?, *time, *diff))
            });
            let packed =
                packed.map_err(|e| anyhow!("the log has an invalid row for {label}: {e:#}"))?;
            sinks[routes[&label]].pending.extend(packed);
        }
        let mut ends = Ends::default();
        let mut parts = LogParts::default();
        // One that has not ended is from just before the upper.
        let time = appender.upper().unwrap_or(0);
        for ((input, row), diff) in pulses.into_iter().filter(|(_, diff)| *diff != 0) {
            let diff = -diff;
            let update = Update { row, time, diff };
            parts.push(&input, &update);
            if config.events[&input] == Retention::Pulse {
                ends.updates.entry(input).or_default().push(update);
            }
        }
        ends.parts = parts.finish();
        let intake = Arc::new(Intake {
            inputs,
            appends,
            log: Batches::new(client, &log).await?,
            start,
            threads: Semaphore::new(thread::available_parallelism().map_or(1, usize::from)),
        });
        let log = Log {
            appender,
            ends,
            last,
        };

        let (tx, progress) = mpsc::channel(16);
        let mut listeners = vec![];
        let mut collections = config.collections.clone();
        collections.retain(|label, _| prepared.inputs.contains_key(label));
        for (label, source) in collections.clone() {
            let codec = RowCodec::input(
                &source.desc,
                config.columns.get(&label),
                &prepared.inputs[&label],
            )
            .map_err(|e| e.context(format!("input {label}")))?;
            let (client, tx) = (client.clone(), tx.clone());
            let name = format!("ddir-host-listen:{label}");
            let task = mz_ore::task::spawn(|| name, async move {
                let done = listen(client, &label, source, codec, begin, &tx).await;
                if let Err(e) = done {
                    // The host is gone if this fails.
                    let _ = tx.send(Err(e)).await;
                }
            });
            listeners.push(task.abort_on_drop());
        }

        let mut inputs = prepared.inputs;
        for Saved { name, shape, .. } in &prepared.saved {
            inputs.insert(name.clone(), shape.clone());
        }
        let engine = Engine::start(
            prepared.program,
            inputs,
            formats,
            config.lookups,
            config.queries,
            (begin, first),
            config.workers,
        )
        .await?;
        // What the engine has before then can be wrong.
        engine.trim(start);
        tracing::info!(start, begin, resumed, "started ddir program");
        let mut host = Host {
            engine,
            feedback: prepared.saved.iter().any(|saved| saved.momentary),
            slack: config.slack,
            clock: config.clock,
            metrics: config.metrics,
            start,
            frontier: Some(start),
            lookups,
            outstanding,
            floor: start,
            threads,
            pending,
            collections: collections
                .into_keys()
                .map(|label| (label, Some(begin)))
                .collect(),
            progress,
            listening: !listeners.is_empty(),
            _listeners: listeners,
            log,
            sinks,
            saves,
            live: config.live,
            running: None,
            completed: None,
            routes,
            intake,
            #[cfg(test)]
            crash: None,
        };
        if resumed {
            // Until then every lookup is too early.
            host.replay().await?;
        }
        Ok(host)
    }

    /// The time up to which every output is durable.
    pub fn upper(&self) -> Upper {
        meet(self.sinks.iter().map(|sink| sink.upper))
    }

    /// How much memory the events take that were committed before this host started, but after its
    /// outputs, roughly.
    pub fn outstanding(&self) -> usize {
        self.outstanding
    }

    /// The time of the last commit, or one that no commit can have anymore.
    pub fn committed(&self) -> Result<u64, HostError> {
        let upper = self.log.appender.upper().ok_or(HostError::Finished)?;
        Ok(upper.saturating_sub(1))
    }

    /// Durably records events, and returns the time of the commit, which is `at` or later. Events
    /// have that time or, if they ask for an earlier one, the first from then on that is not taken.
    /// The program's response is durable once [`Host::settle`] returns for the time of the commit.
    ///
    /// If this fails with anything but [`HostError::InvalidEvent`], the events may or may not be
    /// recorded. A client that retries must put an id in its events for the program to recognize.
    pub async fn commit(&mut self, events: Vec<Event>, at: u64) -> Result<u64, HostError> {
        let (frames, interval) = self.prepare(events, at).await?;
        self.commit_frames(frames, interval, String::new()).await?;
        Ok(interval.at)
    }

    /// Chooses the time of a commit, and prepares it for [`Host::commit_frames`].
    pub async fn prepare(
        &self,
        mut events: Vec<Event>,
        at: u64,
    ) -> Result<(Vec<Frame>, Interval), HostError> {
        let interval = self.interval(at)?;
        let first = self.intake.first(interval);
        for event in &mut events {
            event.at = event.at.map(|at| at.max(first));
        }
        let share = events.len().div_ceil(self.threads).max(THREAD_ROWS);
        let mut shares = vec![];
        while events.len() > share {
            shares.push(events.split_off(events.len() - share));
        }
        shares.push(events);
        Ok((self.intake.frames(shares, interval).await?, interval))
    }

    /// The same for the frames of a message, whose header says `at`.
    pub async fn prepare_messages(
        &self,
        frames: Vec<Bytes>,
        at: u64,
    ) -> Result<(Vec<Frame>, Interval), HostError> {
        let interval = self.interval(at)?;
        let frames = frames.into_iter();
        let frames = frames.map(|frame| self.intake.read(frame, at, interval, true));
        Ok((intake::all(join_all(frames).await).await?, interval))
    }

    /// The times of a commit at `at` or later.
    fn interval(&self, at: u64) -> Result<Interval, HostError> {
        let lower = self.log.appender.upper().ok_or(HostError::Finished)?;
        let at = at.max(lower).max(self.start);
        if at > MAX_TIME {
            return Err(HostError::InvalidEvent(format!("{at} is too late")));
        }
        Ok(Interval { lower, at })
    }

    /// Durably records frames for an interval that starts at [`Host::committed`] plus one. Nothing of
    /// them is visible before, and all of it is after. The `id` may be empty.
    pub async fn commit_frames(
        &mut self,
        frames: Vec<Frame>,
        interval: Interval,
        id: String,
    ) -> Result<(), HostError> {
        let Interval { lower, at } = interval;
        let others = frames.iter().any(|frame| frame.interval != interval);
        if others || self.log.appender.upper() != Some(lower) {
            join_all(frames.into_iter().map(Frame::discard)).await;
            return Err(anyhow!("the frames are for another time than that of the log").into());
        }
        #[cfg(test)]
        if matches!(self.crash, Some(Crash::BeforeLog)) {
            return Err(anyhow!("crash").into());
        }
        let timer = self.metrics.log.start_timer();
        let last = Some(Committed { at, id });
        let (updates, appended) = self.log.append(frames, Some(at + 1), last).await?;
        timer.observe_duration();
        #[cfg(test)]
        if matches!(self.crash, Some(Crash::AfterLog)) {
            return Err(anyhow!("crash").into());
        }
        self.feed(updates);
        for (output, rows) in appended {
            self.sinks[self.routes[&output]].pending.extend(rows);
        }
        Ok(())
    }

    /// Prepares frames for [`Host::commit_frames`].
    pub fn intake(&self) -> Arc<Intake> {
        Arc::clone(&self.intake)
    }

    /// The time of [`Host::committed`], with the id of the last commit.
    pub fn last(&self) -> Result<Committed, HostError> {
        let id = self.log.last.as_ref().map(|last| last.id.clone());
        Ok(Committed {
            at: self.committed()?,
            id: id.unwrap_or_default(),
        })
    }

    fn feed(&mut self, updates: BTreeMap<String, Vec<Update>>) {
        for (input, updates) in updates {
            let pending = self.pending.entry(input).or_default();
            pending.updates.extend(updates);
        }
    }

    /// Declares that no event will commit before `time`. With [`Clock::Host`], programs with a
    /// collection input do this by themselves, following that input. Others need it for time to pass
    /// without events.
    pub async fn advance(&mut self, time: u64) -> Result<(), HostError> {
        self.close_log(Some(time)).await
    }

    async fn close_log(&mut self, upper: Upper) -> Result<(), HostError> {
        let stored = self.log.appender.upper();
        if stored.is_none() || upper.is_some_and(|upper| passed(stored, upper - 1)) {
            return Ok(());
        }
        let timer = self.metrics.log.start_timer();
        let (updates, _) = self.log.append(vec![], upper, None).await?;
        timer.observe_duration();
        self.feed(updates);
        Ok(())
    }

    /// Whether some input collection can still progress.
    pub fn listening(&self) -> bool {
        self.listening
    }

    /// Waits until some input collection progresses or finishes, the engine completes a step, or some
    /// output becomes durable. This is cancel safe.
    pub async fn changed(&mut self) -> Result<(), HostError> {
        let busy = self.running.is_some();
        let results = async {
            let running = self.running.as_mut().expect("checked");
            (running.upper, (&mut running.results).await)
        };
        tokio::select! {
            completed = results, if busy => {
                self.running = None;
                self.completed = Some(completed);
                Ok(())
            }
            saved = self.saves.recv() => self.note(saved.context("nothing saves the outputs")?),
            progress = self.progress.recv(), if self.listening => match progress {
                Some(progress) => self.absorb(progress),
                None => {
                    self.listening = false;
                    Ok(())
                }
            },
        }
    }

    fn note(&mut self, saved: Result<(usize, Upper), HostError>) -> Result<(), HostError> {
        let (sink, upper) = saved?;
        self.sinks[sink].upper = upper;
        Ok(())
    }

    /// Takes the results that [`Host::changed`] waited for, and has the engine start on what the
    /// inputs allow by now. Returns whether it did either. The outputs become durable later, and this
    /// only waits for that if too much is not durable yet.
    pub async fn step(&mut self) -> Result<bool, HostError> {
        while let Ok(saved) = self.saves.try_recv() {
            self.note(saved)?;
        }
        while let Ok(progress) = self.progress.try_recv() {
            self.absorb(progress)?;
        }
        let collections = meet(self.collections.values().copied());
        if self.clock == Clock::Events {
            // Only the client closes the log.
        } else if let Some(time) = collections {
            let time = time.saturating_sub(self.slack);
            if time > self.start {
                self.advance(time).await?;
            }
        } else if self.intake.inputs.is_empty() && !self.collections.is_empty() {
            self.close_log(None).await?;
        }
        self.process().await
    }

    /// [`Host::step`] for the inputs as they are.
    async fn process(&mut self) -> Result<bool, HostError> {
        let finished = match self.completed.take() {
            Some((upper, results)) => {
                self.finish(upper, results?).await?;
                true
            }
            None => false,
        };
        Ok(self.begin()? || finished)
    }

    /// Hands the engine everything that has arrived, unless it is still busy.
    fn begin(&mut self) -> Result<bool, HostError> {
        if self.running.is_some() || self.completed.is_some() {
            return Ok(false);
        }
        let collections = meet(self.collections.values().copied());
        let log = self.log.appender.upper();
        let frontier = meet([collections, log]);
        if frontier.is_none() && self.feedback {
            // The variables would step through times forever.
            return Err(anyhow!("every input of a program with feedback has finished").into());
        }
        if self.frontier.is_none() || frontier.is_some_and(|f| Some(f) <= self.frontier) {
            return Ok(false);
        }

        let mut feeds = std::mem::take(&mut self.pending);
        let (labels, appends) = (self.intake.inputs.keys(), &self.intake.appends);
        for label in labels.filter(|label| !appends.contains_key(*label)) {
            feeds.entry(label.clone()).or_default().upper = log;
        }
        let results = self.engine.step(feeds);
        let timer = self.metrics.dataflow.start_timer();
        let results = mz_ore::task::spawn(|| "ddir-host-step", async move {
            let results = results.await;
            timer.observe_duration();
            results
        });
        self.running = Some(Running {
            upper: frontier,
            results: results.abort_on_drop(),
        });
        Ok(true)
    }

    /// Makes the results of a step available, and starts to make them durable.
    async fn finish(&mut self, frontier: Upper, results: Completed) -> Result<(), HostError> {
        for (output, entries) in results.lookups {
            let (_, index) = self
                .lookups
                .get_mut(&output)
                .expect("known since the start");
            index.extend(entries);
        }
        for (output, changes) in results.outputs {
            self.sinks[self.routes[&output]].pending.extend(changes);
        }
        self.frontier = frontier;

        let mut ready = vec![];
        for sink in &mut self.sinks {
            let done = |(_, time, _): &mut (Row, u64, i64)| passed(frontier, *time);
            let updates: Changes = sink.pending.extract_if(.., done).collect();
            ready.push(Arc::new(updates));
        }
        let state = self.sinks.len() - 1;
        let relations = self.routes.iter().filter(|(_, sink)| **sink != state);
        let relations = relations.map(|(name, sink)| (name.clone(), Arc::clone(&ready[*sink])));
        self.live.publish(Step {
            upper: frontier,
            updates: relations.collect(),
        });

        let timer = self.metrics.outputs.start_timer();
        for (i, updates) in ready.into_iter().enumerate() {
            #[cfg(test)]
            if let Some(Crash::Sinks(mask) | Crash::Behind(mask)) = self.crash
                && mask & (1 << i) == 0
            {
                continue;
            }
            if !self.sinks[i].saver.save(updates, frontier).await {
                // It says why it stopped.
                while !self.saves.is_empty() {
                    self.changed().await?;
                }
                return Err(anyhow!("nothing saves output {i}").into());
            }
        }
        timer.observe_duration();
        #[cfg(test)]
        if let Some(Crash::Sinks(mask)) = self.crash {
            self.saved(mask).await?;
            return Err(anyhow!("crash").into());
        }
        Ok(())
    }

    /// The rows that each lookup finds. The outputs must have reached their times. Fails with
    /// [`HostError::Memory`] if that is too much for one answer.
    pub fn lookup(&self, lookups: &[Lookup]) -> Result<Vec<Vec<Found>>, HostError> {
        let find = |Lookup { output, key, at }: &Lookup| {
            let (shape, index) = self.lookups.get(output).ok_or_else(|| {
                HostError::InvalidRead(format!(
                    "the program keeps no output {output:?} for lookups"
                ))
            })?;
            check_value(key, shape).map_err(|e| HostError::InvalidRead(format!("{e:#}")))?;
            if !passed(self.frontier, *at) {
                return Err(HostError::TooNew);
            }
            if *at < self.floor {
                return Err(HostError::TooOld(self.floor));
            }
            Ok(index.get(key, *at))
        };
        let mut bytes = 0;
        let found = lookups.iter().map(|lookup| {
            let found = find(lookup)?;
            bytes += found
                .iter()
                .map(|f| EVENT_BYTES + f.val.len())
                .sum::<usize>();
            if bytes > MAX_FOUND_BYTES {
                return Err(HostError::Memory { alone: true });
            }
            Ok(found)
        });
        found.collect()
    }

    pub fn asker(&self) -> Asker {
        self.engine.asker()
    }

    /// The earliest time that [`Host::lookup`] and [`Host::query`] can read.
    pub fn floor(&self) -> u64 {
        self.floor
    }

    /// Gives up reads before `at`. This saves memory.
    pub fn trim(&mut self, at: u64) {
        if at > self.floor {
            let timer = self.metrics.trim.start_timer();
            for (_, index) in self.lookups.values_mut() {
                index.trim(at);
            }
            self.engine.trim(at);
            timer.observe_duration();
            self.floor = at;
        }
    }

    /// Runs until the outputs are durable at `time`.
    pub async fn settle(&mut self, time: u64) -> Result<(), HostError> {
        while !passed(self.upper(), time) {
            // Even a step that does nothing can learn that the outputs are durable.
            if self.step().await? || passed(self.upper(), time) {
                continue;
            }
            let idle = self.running.is_none() && !self.listening;
            if idle && reached(self.upper(), self.frontier) {
                return Err(anyhow!("no input can advance the program past {time}").into());
            }
            self.changed().await?;
        }
        Ok(())
    }

    /// Runs until the engine has completed the time that this incarnation resumed from. The log is
    /// already past it, and must not be closed further before clients had a chance to commit.
    async fn replay(&mut self) -> Result<(), HostError> {
        while !passed(self.frontier, self.start) {
            if self.process().await? {
                continue;
            }
            if self.running.is_none() && !self.listening {
                let start = self.start;
                return Err(anyhow!("the inputs do not reach {start}").into());
            }
            self.changed().await?;
        }
        Ok(())
    }

    /// Runs until the engine has completed `time`, whatever is durable.
    #[cfg(test)]
    async fn complete(&mut self, time: u64) -> Result<(), HostError> {
        while !passed(self.frontier, time) {
            if !self.step().await? {
                self.changed().await?;
            }
        }
        Ok(())
    }

    /// Waits until the sinks in this bit mask have everything that the engine has completed.
    #[cfg(test)]
    async fn saved(&mut self, mask: usize) -> Result<(), HostError> {
        let sinks = (0..self.sinks.len()).filter(|i| mask & (1 << i) != 0);
        for sink in sinks {
            while !reached(self.sinks[sink].upper, self.frontier) {
                self.changed().await?;
            }
        }
        Ok(())
    }

    fn absorb(&mut self, progress: Result<(String, Feed), HostError>) -> Result<(), HostError> {
        let (label, feed) = progress?;
        self.collections.insert(label.clone(), feed.upper);
        let pending = self.pending.entry(label).or_default();
        pending.updates.extend(feed.updates);
        pending.upper = feed.upper;
        Ok(())
    }
}

/// Checks that a program can run with these inputs, and describes its outputs.
pub fn check(
    manifest: &Manifest,
    collections: &BTreeMap<String, Collection>,
) -> Result<BTreeMap<String, Output>, anyhow::Error> {
    let prepared = program::prepare(&manifest.program, None)?;
    if prepared.lookback > MAX_LOOKBACK {
        bail!(
            "{} collections in a row depend on when the one before changed, and the limit is \
             {MAX_LOOKBACK}",
            prepared.lookback
        );
    }
    check_inputs(collections, &manifest.inputs, &manifest.events, &prepared)?;
    if manifest.clock == Clock::Events && manifest.events.is_empty() {
        bail!("a program without event inputs cannot have events for its clock");
    }
    let mut outputs = BTreeMap::new();
    for (schema, tables) in &manifest.outputs {
        for (name, columns) in tables {
            let append = manifest.events.get(name) == Some(&Retention::Append);
            let desc = match prepared.outputs.get(name) {
                Some(shapes) => value::relation_desc(columns, shapes)
                    .and_then(|desc| RowCodec::new(&desc, shapes).map(|_| desc)),
                None if append => {
                    value::append_desc(columns).and_then(|desc| plain_shapes(&desc).map(|_| desc))
                }
                None => bail!("the program has no output {name}"),
            }
            .with_context(|| format!("output {name}"))?;
            let schema = schema.clone();
            let output = Output { schema, desc };
            if outputs.insert(name.clone(), output).is_some() {
                bail!("output {name} is in more than one schema");
            }
        }
    }
    check_outputs(
        outputs.keys(),
        manifest.lookups.iter().chain(&manifest.queries),
        &manifest.events,
        &prepared,
    )?;
    Ok(outputs)
}

/// Describes a collection to whoever writes a program for it.
pub fn describe(collection: &Collection) -> InputDesc {
    let columns = collection.desc.iter().map(|(name, typ)| InputColumn {
        name: name.to_string(),
        typ: value::type_name(&typ.scalar_type),
        nullable: typ.nullable,
    });
    InputDesc {
        columns: columns.collect(),
        keys: collection.desc.typ().keys.clone(),
    }
}

/// Checks that these are the program's outputs and those with [`Retention::Append`].
fn check_outputs<'a>(
    stored: impl Iterator<Item = &'a String>,
    kept: impl Iterator<Item = &'a String>,
    events: &BTreeMap<String, Retention>,
    prepared: &program::Prepared,
) -> Result<(), anyhow::Error> {
    let mut bound: BTreeSet<_> = stored.collect();
    for (label, _) in events.iter().filter(|(_, r)| **r == Retention::Append) {
        // The log has its manifest under one of these names, and the state has its contents under the
        // others.
        if label == MANIFEST || prepared.saved.iter().any(|saved| saved.name == *label) {
            bail!("output {label:?} has a reserved name");
        }
        if prepared.outputs.contains_key(label) {
            bail!("both the program and events write output {label}");
        }
        if !bound.remove(label) {
            bail!("{label} takes rows to append but is not an output");
        }
    }
    bound.extend(kept);
    if !bound.iter().copied().eq(prepared.outputs.keys()) {
        let outputs = prepared.outputs.keys();
        bail!("the program's outputs are {outputs:?} but the manifest has {bound:?}");
    }
    Ok(())
}

fn check_inputs(
    collections: &BTreeMap<String, Collection>,
    columns: &BTreeMap<String, Vec<(String, String)>>,
    events: &BTreeMap<String, Retention>,
    prepared: &program::Prepared,
) -> Result<(), anyhow::Error> {
    if prepared.inputs.is_empty() || prepared.outputs.is_empty() {
        bail!("a program needs an input and an output");
    }
    for (label, shapes) in &prepared.inputs {
        match (collections.get(label), events.contains_key(label)) {
            (Some(collection), false) => {
                RowCodec::input(&collection.desc, columns.get(label), shapes)
                    .with_context(|| format!("input {label}"))?;
            }
            (None, true) => (),
            _ => bail!("input {label} must be bound to either a collection or events"),
        }
    }
    for (label, collection) in collections {
        if !prepared.inputs.contains_key(label) {
            RowCodec::stream(&collection.desc, columns.get(label))
                .with_context(|| format!("input {label}"))?;
        }
    }
    for (label, retention) in events {
        match (prepared.inputs.contains_key(label), retention) {
            (false, Retention::Append) | (true, Retention::Pulse | Retention::Keep) => (),
            (true, Retention::Append) => bail!("input {label} cannot be an output as well"),
            (false, _) => bail!("the program has no input {label}"),
        }
    }
    if let Some(label) = columns
        .keys()
        .find(|label| !collections.contains_key(*label))
    {
        bail!("input {label} has columns but is not a collection");
    }
    Ok(())
}

/// A restart reads this many times before the least upper of the state and the outputs. This must
/// be less than the milliseconds that Materialize's default compaction window keeps readable.
const MAX_LOOKBACK: u64 = 100;

/// How many rows are worth another thread.
const THREAD_ROWS: usize = 1024;

/// The input name of the log's manifest, which no program can use for an input.
const MANIFEST: &str = "";

/// The key of the log's row that has the last [`Committed`]. That of the manifest itself is empty.
const COMMITTED: &[u8] = b"committed";

/// The name of the state's row that has the time the program first started, which no saved
/// collection has.
const ORIGIN: &str = "";

/// Durably records the manifest that belongs to an empty log. Given the same `start`, only one of
/// several concurrent calls succeeds.
pub async fn install(
    client: &PersistClient,
    log: ShardId,
    start: u64,
    manifest: String,
) -> Result<(), HostError> {
    let mut appender = shard::appender(client, &shard::log(log)).await?;
    if appender.upper() != Some(0) {
        return Err(anyhow!("the log is already in use").into());
    }
    let row = EncodedRow {
        key: Bytes::new(),
        val: manifest.into(),
    };
    let row = pack_named(MANIFEST, &row);
    appender
        .append(vec![(row, start, 1)], Some(start + 1))
        .await
}

/// The manifest that [`install`] recorded.
pub async fn installed(client: &PersistClient, log: ShardId) -> Result<Option<String>, HostError> {
    let log = shard::log(log);
    let as_of = match shard::appender(client, &log).await?.upper() {
        Some(0) => return Ok(None),
        Some(upper) => upper - 1,
        None => u64::MAX,
    };
    for (row, _) in shard::snapshot(client, &log, as_of).await? {
        let (input, row) = unpack_named(&row);
        if input == MANIFEST && row.key.is_empty() {
            let manifest = String::from_utf8(row.val.into());
            return Ok(Some(manifest.context("the manifest is not text")?));
        }
    }
    Err(anyhow!("the log has no manifest").into())
}

/// A row of the log or the state.
fn pack_named(name: &str, row: &EncodedRow) -> Row {
    Row::pack_slice(&[
        Datum::String(name),
        Datum::Bytes(&row.key),
        Datum::Bytes(&row.val),
    ])
}

fn unpack_named(row: &Row) -> (String, EncodedRow) {
    let mut data = row.iter();
    let mut next = || data.next().expect("three columns");
    let name = next().unwrap_str().to_string();
    let mut bytes = || Bytes::copy_from_slice(next().unwrap_bytes());
    let (key, val) = (bytes(), bytes());
    (name, EncodedRow { key, val })
}

/// The changes that an output with [`Retention::Append`] gets from the log.
///
/// Equal events at adjacent times cancel in the log, because the end of the first coincides with the
/// second. What the log holds at a time is still exactly what was committed then.
fn pulsed(mut updates: Vec<Update>, upper: Upper) -> Vec<(EncodedRow, u64, i64)> {
    updates.sort_by_key(|update| update.time);
    let mut contents = BTreeMap::<EncodedRow, i64>::new();
    let mut changes = vec![];
    let mut updates = updates.into_iter().peekable();
    while let Some(Update { row, time, diff }) = updates.next() {
        let sum = contents.entry(row.clone()).or_insert(0);
        *sum += diff;
        if *sum == 0 {
            contents.remove(&row);
        }
        let next = updates.peek().map(|update| update.time).or(upper);
        for time in time..next.unwrap_or(time + 1) {
            if contents.is_empty() {
                break;
            }
            changes.extend(
                contents
                    .iter()
                    .map(|(row, diff)| (row.clone(), time, *diff)),
            );
        }
    }
    changes
}

/// Applies `f` to all rows, on several threads if there are many. Returns the results in order, or
/// some error.
fn in_parallel<T: Sync, R: Send>(
    rows: &[T],
    threads: usize,
    f: impl Fn(&T) -> Result<R, anyhow::Error> + Sync,
) -> Result<Vec<R>, anyhow::Error> {
    let share = rows.len().div_ceil(threads).max(THREAD_ROWS);
    if share >= rows.len() {
        return rows.iter().map(f).collect();
    }
    let work = |rows: &[T]| rows.iter().map(&f).collect::<Result<Vec<_>, _>>();
    thread::scope(|scope| {
        let threads = rows.chunks(share);
        let threads: Vec<_> = threads.map(|rows| scope.spawn(|| work(rows))).collect();
        let results = threads.into_iter().map(|t| t.join().expect("no panics"));
        let results = results.collect::<Result<Vec<_>, _>>()?;
        Ok(results.into_iter().flatten().collect())
    })
}

/// Feeds the saved contents from `begin` through `end` to the inputs that take them. Returns when
/// the program first started.
async fn restore(
    client: &PersistClient,
    state: &Collection,
    saved: &[Saved],
    (begin, end): (u64, u64),
    pending: &mut BTreeMap<String, Feed>,
) -> Result<u64, HostError> {
    let momentary: BTreeMap<_, _> = saved
        .iter()
        .map(|saved| (saved.name.as_str(), saved.momentary))
        .collect();
    let mut origin = None;
    for (name, update) in read_named(client, state, begin, end.checked_add(1)).await? {
        if update.time > end {
            continue;
        }
        if name == ORIGIN {
            origin = Input(&update.row.key).uint().ok();
            continue;
        }
        let momentary = momentary
            .get(name.as_str())
            .ok_or_else(|| anyhow!("the state has unknown name {name}"))?;
        let updates = &mut pending.entry(name).or_default().updates;
        if *momentary {
            // From the next time on, the variable follows its own `set`.
            updates.push(Update {
                row: update.row.clone(),
                time: end + 1,
                diff: -update.diff,
            });
        }
        updates.push(update);
    }
    Ok(origin.context(
        "the state does not say when the program started, so an incompatible version wrote it",
    )?)
}

/// Reads the log's events up to its `upper`, moving those before `start` to it, and its last
/// [`Committed`].
async fn read_log(
    client: &PersistClient,
    log: &Collection,
    start: u64,
    upper: Upper,
) -> Result<(Vec<(String, Update)>, Option<Committed>), HostError> {
    // The log is empty if it has not reached `start`, since commits start after it.
    if !passed(upper, start) {
        return Ok((vec![], None));
    }
    let mut events = read_named(client, log, start, upper).await?;
    // A host that is on its way out can have committed since.
    events.retain(|(_, update)| passed(upper, update.time));
    let own = events.extract_if(.., |(input, _)| input == MANIFEST);
    let mut ids = BTreeMap::<EncodedRow, i64>::new();
    for (_, Update { row, diff, .. }) in own.filter(|(_, update)| update.row.key == COMMITTED) {
        *ids.entry(row).or_default() += diff;
    }
    let last = ids.iter().find(|(_, diff)| **diff != 0);
    let last = last.map(|(row, _)| read_commit_row(row)).transpose()?;
    Ok((events, last))
}

/// Reads the named rows of the log or the state up to `upper` or a little later, moving updates
/// before `start` to it.
async fn read_named(
    client: &PersistClient,
    shard: &Collection,
    start: u64,
    upper: Upper,
) -> Result<Vec<(String, Update)>, HostError> {
    let mut events = vec![];
    let mut subscribe = shard::reader(client, shard)
        .await?
        .subscribe(shard::to_antichain(Some(start)))
        .await
        .map_err(|since| anyhow!("{} is compacted to {since:?}, past {start}", shard.shard))?;
    let mut reached = Some(start);
    while reached.is_some() && reached < upper {
        for event in subscribe.fetch_next().await {
            match event {
                ListenEvent::Progress(progress) => reached = from_antichain(&progress),
                ListenEvent::Updates(updates) => {
                    for ((data, ()), time, diff) in updates {
                        let (input, row) = unpack_named(&row(data)?);
                        let time = u64::from(time).max(start);
                        events.push((input, Update { row, time, diff }));
                    }
                }
            }
        }
    }
    Ok(events)
}

/// Forwards a collection, moving updates before `start` to it.
async fn listen(
    client: PersistClient,
    label: &str,
    source: Collection,
    codec: RowCodec,
    start: u64,
    tx: &mpsc::Sender<Result<(String, Feed), HostError>>,
) -> Result<(), HostError> {
    let mut batches = shard::follow(&client, &source, start, true)
        .await
        .map_err(|e| anyhow!("cannot read input {label}: {e}"))?;
    while let Some(batch) = batches.next().await {
        let (rows, upper) = batch?;
        let updates = rows.into_iter().map(|(row, time, diff)| {
            let row = codec.encode(&row)?;
            Ok(Update { row, time, diff })
        });
        let feed = Feed {
            updates: updates.collect::<Result<_, HostError>>()?,
            upper,
        };
        if tx.send(Ok((label.to_string(), feed))).await.is_err() {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
