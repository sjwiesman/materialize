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
//! The program must stay the same for as long as its shards are in use.

pub mod changes;
mod engine;
pub mod program;
mod projection;
pub mod shard;
pub mod value;

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, anyhow, bail};
use corgi::Shape;
use differential_dataflow::consolidation::consolidate_updates;
use futures::StreamExt;
use futures::future::join_all;
use interactive::runtime::feed::FeedDecoder;
use mz_ddir_client::{Clock, Collection, Event, Found, Manifest, Output, Retention};
use mz_ore::task::AbortOnDropHandle;
use mz_persist_client::read::ListenEvent;
use mz_persist_client::{PersistClient, ShardId};
use mz_repr::{Datum, Row};
use tokio::sync::mpsc;

use crate::engine::{Change, Engine, Feed, Update};
use crate::program::Saved;
use crate::shard::{Appender, Upper, from_antichain, meet, passed, row};
use crate::value::{ColumnShapes, RowCodec, TextRow};

#[derive(Clone, Debug)]
pub struct Config {
    /// The DDIR program text.
    pub program: String,
    /// The shard behind each collection input, by input label.
    pub collections: BTreeMap<String, Collection>,
    /// What the program takes from them, as in [`Manifest::inputs`].
    pub columns: BTreeMap<String, Vec<(String, String)>>,
    /// The program's other inputs, by label.
    pub events: BTreeMap<String, Retention>,
    /// The shard for each output, by name.
    pub outputs: BTreeMap<String, Collection>,
    /// The outputs that [`Host::lookup`] can read.
    pub lookups: BTreeSet<String>,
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
    /// The time of the snapshot that this incarnation started from.
    start: u64,
    /// The engine has completed every time before this.
    frontier: Upper,
    /// The outputs that can be looked up, with the shape of their keys.
    lookups: BTreeMap<String, Shape>,
    /// The earliest time that can be looked up.
    floor: u64,
    /// Updates and uppers that the engine has not seen.
    pending: BTreeMap<String, Feed>,
    collections: BTreeMap<String, Upper>,
    progress: mpsc::Receiver<Result<(String, Feed), HostError>>,
    _listeners: Vec<AbortOnDropHandle<()>>,
    log: Log,
    sinks: Vec<Sink>,
    /// Where each program output goes.
    routes: BTreeMap<String, Route>,
    #[cfg(test)]
    crash: Option<Crash>,
}

#[derive(Debug)]
struct Log {
    appender: Appender,
    inputs: BTreeMap<String, (Retention, ColumnShapes)>,
    /// The pulses at the time just before the shard's upper. The next append ends them. Doing that
    /// at once would take the upper past the next time, and no event could have that time.
    pulses: Vec<(String, TextRow, i64)>,
}

impl Log {
    /// Records updates and ends the earlier pulses. Returns everything that this recorded.
    async fn append(
        &mut self,
        mut updates: Vec<(String, Update)>,
        upper: Upper,
    ) -> Result<Vec<(String, Update)>, HostError> {
        let time = self.appender.upper().ok_or(HostError::Finished)?;
        for (input, row, diff) in self.pulses.drain(..) {
            let diff = -diff;
            updates.push((input, Update { row, time, diff }));
        }
        let rows = updates.iter();
        let rows = rows.map(|(input, update)| {
            let row = pack_text(input, &update.row);
            (row, update.time, update.diff)
        });
        self.appender.append(rows.collect(), upper).await?;
        Ok(updates)
    }
}

#[derive(Debug)]
struct Sink {
    appender: Appender,
    /// Updates at or beyond the shard's upper.
    pending: Vec<(Row, u64, i64)>,
}

#[derive(Debug)]
struct Route {
    sink: usize,
    format: Format,
}

#[derive(Debug)]
enum Format {
    Relation(RowCodec),
    /// A row of the state shard, under this name.
    State(String),
}

/// Where a test makes the host fail.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
enum Crash {
    BeforeLog,
    AfterLog,
    /// While appending outputs, after exactly the sinks in this bit mask.
    Sinks(usize),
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
        check_outputs(config.outputs.keys(), &config.lookups, &prepared)?;

        let mut lookups = BTreeMap::new();
        for name in &config.lookups {
            let (key, _) = &prepared.outputs[name];
            lookups.insert(name.clone(), key.clone());
        }

        let log = shard::log(config.log);
        let state = shard::state(config.state);
        let mut targets = vec![];
        let mut routes = BTreeMap::new();
        for (name, target) in &config.outputs {
            let format = Format::Relation(
                RowCodec::new(&target.desc, &prepared.outputs[name])
                    .map_err(|e| e.context(format!("output {name}")))?,
            );
            let sink = targets.len();
            routes.insert(name.clone(), Route { sink, format });
            targets.push(target);
        }
        for Saved { name, .. } in &prepared.saved {
            let sink = targets.len();
            let format = Format::State(name.clone());
            routes.insert(name.clone(), Route { sink, format });
        }
        targets.push(&state);

        let mut sinks = vec![];
        for target in &targets {
            sinks.push(Sink {
                appender: shard::appender(client, target).await?,
                pending: vec![],
            });
        }
        let resume = match meet(sinks.iter().map(|sink| sink.appender.upper())) {
            Some(resume) => resume,
            None => return Err(HostError::Finished),
        };

        let resumed = resume > config.start;
        let start = if resumed { resume - 1 } else { config.start };

        let mut pending: BTreeMap<String, Feed> = BTreeMap::new();
        for Saved { name, .. } in &prepared.saved {
            // Finished from the start, but for the contents added below.
            pending.insert(name.clone(), Feed::default());
        }
        if resumed {
            prepared = program::prepare(&config.program, Some(start))?;
            restore(client, &state, &prepared.saved, start, &mut pending).await?;
        }

        let appender = shard::appender(client, &log).await?;
        let updates = read_log(client, &log, start, appender.upper()).await?;
        for label in config.events.keys() {
            pending.insert(label.clone(), Feed::default());
        }
        // A pulse that has not ended adds up to something.
        let mut pulses = BTreeMap::new();
        for (input, update) in updates {
            if config.events.get(&input) == Some(&Retention::Pulse) {
                *pulses
                    .entry((input.clone(), update.row.clone()))
                    .or_insert(0) += update.diff;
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
                let shapes = prepared.inputs[label].clone();
                (label.clone(), (*retention, shapes))
            })
            .collect();
        let pulses = pulses.into_iter().filter(|(_, diff)| *diff != 0);
        let log = Log {
            appender,
            inputs,
            pulses: pulses
                .map(|((input, row), diff)| (input, row, diff))
                .collect(),
        };

        let (tx, progress) = mpsc::channel(16);
        let mut listeners = vec![];
        for (label, source) in config.collections.clone() {
            let codec = RowCodec::input(
                &source.desc,
                config.columns.get(&label),
                &prepared.inputs[&label],
            )
            .map_err(|e| e.context(format!("input {label}")))?;
            let (client, tx) = (client.clone(), tx.clone());
            let name = format!("ddir-host-listen:{label}");
            let task = mz_ore::task::spawn(|| name, async move {
                let done = listen(client, &label, source, codec, start, &tx).await;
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
        let outputs = routes.keys().cloned().collect();
        let engine =
            Engine::start(prepared.program, inputs, outputs, config.lookups, start).await?;
        tracing::info!(start, resumed, "started ddir program");
        Ok(Host {
            engine,
            feedback: prepared.saved.iter().any(|saved| saved.momentary),
            slack: config.slack,
            clock: config.clock,
            start,
            frontier: Some(start),
            lookups,
            floor: start,
            pending,
            collections: config
                .collections
                .into_keys()
                .map(|label| (label, Some(start)))
                .collect(),
            progress,
            _listeners: listeners,
            log,
            sinks,
            routes,
            #[cfg(test)]
            crash: None,
        })
    }

    /// The time up to which every output is durable.
    pub fn upper(&self) -> Upper {
        meet(self.sinks.iter().map(|sink| sink.appender.upper()))
    }

    /// The time of the last commit, or one that no commit can have anymore.
    pub fn committed(&self) -> Result<u64, HostError> {
        let upper = self.log.appender.upper().ok_or(HostError::Finished)?;
        Ok(upper.saturating_sub(1))
    }

    /// Durably records events, all at the one time returned. That time is `at` or later. The
    /// program's response is durable once [`Host::settle`] returns for the same time.
    ///
    /// If this fails with anything but [`HostError::InvalidEvent`], the events may or may not be
    /// recorded. A client that retries must put an id in its events for the program to recognize.
    pub async fn commit(&mut self, events: Vec<Event>, at: u64) -> Result<u64, HostError> {
        let invalid = |e: String| HostError::InvalidEvent(e);
        let log = &mut self.log;
        let upper = log.appender.upper().ok_or(HostError::Finished)?;
        let time = at.max(upper).max(self.start);

        // The log is replayed at each restart, so a row that the program cannot read must stay out.
        let mut updates = vec![];
        let mut pulses = vec![];
        for Event {
            input,
            key,
            val,
            diff,
        } in events
        {
            let row = TextRow { key, val };
            let (retention, (key_shape, val_shape)) = log
                .inputs
                .get(&input)
                .ok_or_else(|| invalid(format!("no event input {input:?}")))?;
            FeedDecoder::new(key_shape, val_shape)
                .push(&row.key, Some(&row.val), diff)
                .map_err(invalid)?;
            if *retention == Retention::Pulse {
                pulses.push((input.clone(), row.clone(), diff));
            }
            updates.push((input, Update { row, time, diff }));
        }
        #[cfg(test)]
        if matches!(self.crash, Some(Crash::BeforeLog)) {
            return Err(anyhow!("crash").into());
        }
        let updates = log.append(updates, Some(time + 1)).await?;
        log.pulses = pulses;
        #[cfg(test)]
        if matches!(self.crash, Some(Crash::AfterLog)) {
            return Err(anyhow!("crash").into());
        }
        self.feed(updates);
        Ok(time)
    }

    fn feed(&mut self, updates: Vec<(String, Update)>) {
        for (input, update) in updates {
            self.pending.entry(input).or_default().updates.push(update);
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
        let updates = self.log.append(vec![], upper).await?;
        self.feed(updates);
        Ok(())
    }

    /// Waits until some input collection progresses. Returns false once none ever will. This is
    /// cancel safe.
    pub async fn changed(&mut self) -> Result<bool, HostError> {
        match self.progress.recv().await {
            Some(progress) => self.absorb(progress).map(|()| true),
            None => Ok(false),
        }
    }

    /// Processes what the inputs allow and makes the results durable. Returns whether that advanced
    /// the outputs.
    pub async fn step(&mut self) -> Result<bool, HostError> {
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
        } else if self.log.inputs.is_empty() && !self.collections.is_empty() {
            self.close_log(None).await?;
        }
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
        for label in self.log.inputs.keys() {
            feeds.entry(label.clone()).or_default().upper = log;
        }
        for (output, changes) in self.engine.step(feeds).await? {
            let route = &self.routes[&output];
            let sink = &mut self.sinks[route.sink];
            for Change {
                key,
                val,
                time,
                diff,
            } in changes
            {
                // Already stored by an earlier incarnation.
                if !passed(sink.appender.upper(), time) {
                    let row = match &route.format {
                        Format::Relation(codec) => codec
                            .decode(key, val)
                            .map_err(|e| e.context(format!("output {output}")))?,
                        Format::State(variable) => {
                            let (key, val) = (key.to_string(), val.to_string());
                            pack_text(variable, &TextRow { key, val })
                        }
                    };
                    sink.pending.push((row, time, diff));
                }
            }
        }

        // Finish the other appends before reporting an error, as a crash would not prevent them.
        #[cfg(test)]
        let crash = self.crash;
        let appends = self
            .sinks
            .iter_mut()
            .enumerate()
            .map(|(_i, sink)| async move {
                #[cfg(test)]
                if matches!(crash, Some(Crash::Sinks(mask)) if mask & (1 << _i) == 0) {
                    return Err(anyhow!("crash").into());
                }
                sink.append(frontier).await
            });
        join_all(appends)
            .await
            .into_iter()
            .collect::<Result<(), _>>()?;
        #[cfg(test)]
        if crash.is_some() {
            return Err(anyhow!("crash").into());
        }
        self.frontier = frontier;
        Ok(true)
    }

    /// The rows of an output that have `key`, as of a time that is durable.
    pub async fn lookup(
        &self,
        output: String,
        key: String,
        at: u64,
    ) -> Result<Vec<Found>, HostError> {
        let shape = self.lookups.get(&output).ok_or_else(|| {
            HostError::InvalidRead(format!(
                "the program keeps no output {output:?} for lookups"
            ))
        })?;
        FeedDecoder::new(shape, &Shape::Unit)
            .push(&key, None, 1)
            .map_err(HostError::InvalidRead)?;
        if !passed(self.upper(), at) {
            return Err(HostError::TooNew);
        }
        if at < self.floor {
            return Err(HostError::TooOld(self.floor));
        }
        let found = self.engine.lookup(output, key, at).await?;
        let found = found.into_iter().map(|(val, diff)| Found {
            val: val.to_string(),
            diff,
        });
        Ok(found.collect())
    }

    /// The earliest time that [`Host::lookup`] can read.
    pub fn floor(&self) -> u64 {
        self.floor
    }

    /// Gives up lookups before `at`. This saves memory.
    pub async fn trim(&mut self, at: u64) -> Result<(), HostError> {
        if at > self.floor {
            self.engine.trim(at).await?;
            self.floor = at;
        }
        Ok(())
    }

    /// Runs until the outputs are durable at `time`.
    pub async fn settle(&mut self, time: u64) -> Result<(), HostError> {
        while !passed(self.upper(), time) {
            if !self.step().await? && !self.changed().await? {
                return Err(anyhow!("no input can advance the program past {time}").into());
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

impl Sink {
    /// Stores the pending updates before `upper`, unless the shard is already there.
    async fn append(&mut self, upper: Upper) -> Result<(), HostError> {
        let stored = self.appender.upper();
        self.pending.retain(|(_, time, _)| !passed(stored, *time));
        if stored.is_none() || upper.is_some_and(|upper| passed(stored, upper - 1)) {
            return Ok(());
        }
        let pending = std::mem::take(&mut self.pending);
        let (mut ready, pending): (Vec<_>, Vec<_>) = pending
            .into_iter()
            .partition(|(_, time, _)| passed(upper, *time));
        self.pending = pending;
        consolidate_updates(&mut ready);
        self.appender.append(ready, upper).await
    }
}

/// Checks that a program can run with these inputs, and describes its outputs.
pub fn check(
    manifest: &Manifest,
    collections: &BTreeMap<String, Collection>,
) -> Result<BTreeMap<String, Output>, anyhow::Error> {
    let prepared = program::prepare(&manifest.program, None)?;
    check_inputs(collections, &manifest.inputs, &manifest.events, &prepared)?;
    if manifest.clock == Clock::Events && manifest.events.is_empty() {
        bail!("a program without event inputs cannot have events for its clock");
    }
    let mut outputs = BTreeMap::new();
    for (schema, tables) in &manifest.outputs {
        for (name, columns) in tables {
            let shapes = prepared
                .outputs
                .get(name)
                .ok_or_else(|| anyhow!("the program has no output {name}"))?;
            let desc = value::relation_desc(columns, shapes)
                .and_then(|desc| RowCodec::new(&desc, shapes).map(|_| desc))
                .with_context(|| format!("output {name}"))?;
            let schema = schema.clone();
            let output = Output { schema, desc };
            if outputs.insert(name.clone(), output).is_some() {
                bail!("output {name} is in more than one schema");
            }
        }
    }
    check_outputs(outputs.keys(), &manifest.lookups, &prepared)?;
    Ok(outputs)
}

/// Checks that the program has these outputs and no others.
fn check_outputs<'a>(
    stored: impl Iterator<Item = &'a String>,
    lookups: &'a BTreeSet<String>,
    prepared: &program::Prepared,
) -> Result<(), anyhow::Error> {
    let bound: BTreeSet<_> = stored.chain(lookups).collect();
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
    let mut labels = collections.keys().chain(events.keys());
    if let Some(label) = labels.find(|label| !prepared.inputs.contains_key(*label)) {
        bail!("the program has no input {label}");
    }
    if let Some(label) = columns
        .keys()
        .find(|label| !collections.contains_key(*label))
    {
        bail!("input {label} has columns but is not a collection");
    }
    Ok(())
}

/// The input name of the log's manifest, which no program can use for an input.
const MANIFEST: &str = "";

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
    let row = TextRow {
        key: String::new(),
        val: manifest,
    };
    let row = pack_text(MANIFEST, &row);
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
        let (input, row) = unpack_text(&row);
        if input == MANIFEST {
            return Ok(Some(row.val));
        }
    }
    Err(anyhow!("the log has no manifest").into())
}

fn pack_text(name: &str, row: &TextRow) -> Row {
    Row::pack_slice(&[
        Datum::String(name),
        Datum::String(&row.key),
        Datum::String(&row.val),
    ])
}

fn unpack_text(row: &Row) -> (String, TextRow) {
    let mut text = row.iter().map(|datum| datum.unwrap_str().to_string());
    let mut next = || text.next().expect("three columns");
    let name = next();
    let (key, val) = (next(), next());
    (name, TextRow { key, val })
}

/// Feeds the saved contents at `start` to the inputs that take them.
async fn restore(
    client: &PersistClient,
    state: &Collection,
    saved: &[Saved],
    start: u64,
    pending: &mut BTreeMap<String, Feed>,
) -> Result<(), HostError> {
    if saved.is_empty() {
        return Ok(());
    }
    let momentary: BTreeMap<_, _> = saved
        .iter()
        .map(|saved| (saved.name.as_str(), saved.momentary))
        .collect();
    for (row, diff) in shard::snapshot(client, state, start).await? {
        let (name, row) = unpack_text(&row);
        let momentary = momentary
            .get(name.as_str())
            .ok_or_else(|| anyhow!("the state has unknown name {name}"))?;
        let updates = &mut pending.entry(name).or_default().updates;
        if *momentary {
            // From the next time on, the variable follows its own `set`.
            updates.push(Update {
                row: row.clone(),
                time: start + 1,
                diff: -diff,
            });
        }
        let time = start;
        updates.push(Update { row, time, diff });
    }
    Ok(())
}

/// Reads the log's events up to its `upper`, moving those before `start` to it.
async fn read_log(
    client: &PersistClient,
    log: &Collection,
    start: u64,
    upper: Upper,
) -> Result<Vec<(String, Update)>, HostError> {
    let mut events = vec![];
    // The log is empty if it has not reached `start`, since commits start after it.
    if !passed(upper, start) {
        return Ok(events);
    }
    let mut subscribe = shard::reader(client, log)
        .await?
        .subscribe(shard::to_antichain(Some(start)))
        .await
        .map_err(|since| anyhow!("the log is compacted to {since:?}, past {start}"))?;
    let mut reached = Some(start);
    while reached.is_some() && reached < upper {
        for event in subscribe.fetch_next().await {
            match event {
                ListenEvent::Progress(progress) => reached = from_antichain(&progress),
                ListenEvent::Updates(updates) => {
                    for ((data, ()), time, diff) in updates {
                        let (input, text) = unpack_text(&row(data)?);
                        if input == MANIFEST {
                            continue;
                        }
                        let time = u64::from(time).max(start);
                        let row = text;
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
