// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The thread that runs a program's dataflow.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, mpsc};

use anyhow::anyhow;
use interactive::runtime::feed::FeedDecoder;
use interactive::scope_ir::{InputId, Program};
use interactive::server::{Server, host_point, output_name};
use itertools::Itertools;
use timely::progress::Antichain;
use tokio::sync::oneshot;

use crate::value::{ColumnShapes, TextRow, Value, values};

const PROGRAM: &str = "program";

/// A signed change to an input.
#[derive(Clone, Debug)]
pub struct Update {
    pub row: TextRow,
    pub time: u64,
    pub diff: i64,
}

/// A signed change to an output.
#[derive(Clone, Debug)]
pub struct Change {
    pub key: Value,
    pub val: Value,
    pub time: u64,
    pub diff: i64,
}

/// New rows and progress for one input.
#[derive(Clone, Debug, Default)]
pub struct Feed {
    pub updates: Vec<Update>,
    /// No later update precedes this time. `None` finishes the input.
    pub upper: Option<u64>,
}

type Reply<T> = oneshot::Sender<Result<T, String>>;

enum Command {
    Step(BTreeMap<String, Feed>, Reply<BTreeMap<String, Vec<Change>>>),
    Lookup {
        output: String,
        key: String,
        at: u64,
        reply: Reply<Vec<(Value, i64)>>,
    },
    Trim(u64, Reply<()>),
}

/// A handle to a running dataflow. Dropping it stops the dataflow.
#[derive(Debug)]
pub struct Engine {
    commands: mpsc::Sender<Command>,
}

impl Engine {
    /// Installs `program` with every input open at `start`. Only `lookups` can be looked up.
    pub async fn start(
        program: Program,
        inputs: BTreeMap<String, ColumnShapes>,
        outputs: Vec<String>,
        lookups: BTreeSet<String>,
        start: u64,
    ) -> Result<Self, anyhow::Error> {
        let (commands, rx) = mpsc::channel();
        let (ready, installed) = oneshot::channel();
        std::thread::Builder::new()
            .name("ddir-engine".into())
            .spawn(move || run(program, inputs, outputs, lookups, start, ready, rx))?;
        installed
            .await
            .map_err(|_| anyhow!("the dataflow stopped during installation"))?
            .map_err(|e| anyhow!(e))?;
        Ok(Engine { commands })
    }

    /// Feeds inputs and returns every output change this completes. On return the outputs are
    /// complete up to the least upper of any input.
    pub async fn step(
        &self,
        feeds: BTreeMap<String, Feed>,
    ) -> Result<BTreeMap<String, Vec<Change>>, anyhow::Error> {
        self.send(|reply| Command::Step(feeds, reply)).await
    }

    /// The values that `output` has for a key, at a time that the inputs have passed and that is
    /// not trimmed.
    pub async fn lookup(
        &self,
        output: String,
        key: String,
        at: u64,
    ) -> Result<Vec<(Value, i64)>, anyhow::Error> {
        self.send(|reply| Command::Lookup {
            output,
            key,
            at,
            reply,
        })
        .await
    }

    /// Lets go of what only a lookup before `at` needs. This must not go back in time.
    pub async fn trim(&self, at: u64) -> Result<(), anyhow::Error> {
        self.send(|reply| Command::Trim(at, reply)).await
    }

    async fn send<T>(&self, command: impl FnOnce(Reply<T>) -> Command) -> Result<T, anyhow::Error> {
        let (reply, result) = oneshot::channel();
        let stopped = || anyhow!("the dataflow stopped");
        let sent = self.commands.send(command(reply));
        sent.map_err(|_| stopped())?;
        result.await.map_err(|_| stopped())?.map_err(|e| anyhow!(e))
    }
}

fn run(
    program: Program,
    inputs: BTreeMap<String, ColumnShapes>,
    outputs: Vec<String>,
    lookups: BTreeSet<String>,
    start: u64,
    ready: oneshot::Sender<Result<(), String>>,
    commands: mpsc::Receiver<Command>,
) {
    // Timely wants a `Sync` closure, which a receiver alone is not.
    let commands = Mutex::new(commands);
    timely::execute_directly(move |worker| {
        let commands = commands.into_inner().expect("not poisoned");
        let mut server = Server::new();
        server.set_export_taps(true);
        let installed = host_point([start])
            .and_then(|start| server.install_at(worker, PROGRAM, &program, start));
        let failed = installed.is_err();
        if !failed {
            for output in outputs.iter().filter(|output| !lookups.contains(*output)) {
                // Only its changes are read and never its contents, so the index need not stay in
                // memory.
                server
                    .trim(&output_name(PROGRAM, output), None)
                    .expect("just installed");
            }
        }
        if ready.send(installed).is_err() || failed {
            return;
        }
        while let Ok(command) = commands.recv() {
            // A reply fails if nobody waits for it any more.
            match command {
                Command::Step(feeds, reply) => {
                    let result = apply(worker, &mut server, &inputs, &outputs, feeds);
                    let _ = reply.send(result);
                }
                Command::Lookup {
                    output,
                    key,
                    at,
                    reply,
                } => {
                    let _ = reply.send(lookup(worker, &mut server, &output, &key, at));
                }
                Command::Trim(at, reply) => {
                    let trim = |output| {
                        let at = host_point([at])?;
                        server.trim(&output_name(PROGRAM, output), Some(&at))
                    };
                    let _ = reply.send(lookups.iter().map(String::as_str).try_for_each(trim));
                }
            }
        }
        // A program that feeds back on itself need not finish when its inputs do.
        server
            .drop_program(worker, PROGRAM)
            .expect("installed without importers");
    })
}

fn lookup(
    worker: &mut timely::worker::Worker,
    server: &mut Server,
    output: &str,
    key: &str,
    at: u64,
) -> Result<Vec<(Value, i64)>, String> {
    let output = output_name(PROGRAM, output);
    let found = server.peek_as_of(worker, &output, Some(key), &host_point([at])?)?;
    let diffs = found.diffs.ints();
    let vals = values(found.vals.root());
    Ok(vals.into_iter().zip_eq(diffs.iter().copied()).collect())
}

fn apply(
    worker: &mut timely::worker::Worker,
    server: &mut Server,
    inputs: &BTreeMap<String, ColumnShapes>,
    outputs: &[String],
    feeds: BTreeMap<String, Feed>,
) -> Result<BTreeMap<String, Vec<Change>>, String> {
    for (input, feed) in feeds {
        let id = InputId::parse(&input);
        if !feed.updates.is_empty() {
            let (key, val) = &inputs[&input];
            let mut rows = FeedDecoder::new(key, val);
            let mut times = Vec::with_capacity(feed.updates.len());
            for Update { row, time, diff } in feed.updates {
                rows.push(&row.key, Some(&row.val), diff)?;
                times.push(time);
            }
            server.feed_timed(PROGRAM, &id, rows.finish(), times)?;
        }
        let upper = match feed.upper {
            Some(upper) => Antichain::from_elem(host_point([upper])?),
            None => Antichain::new(),
        };
        server.seal(PROGRAM, &id, &upper)?;
    }
    server.spin(worker);

    let mut changes = BTreeMap::new();
    for output in outputs {
        let trace = output_name(PROGRAM, output);
        let mut rows = vec![];
        for batch in server.take_changes(&trace) {
            // A zero time has no lanes.
            let times = batch.times.to_lanes().into_iter().next();
            let times = times.unwrap_or_else(|| vec![0; batch.diffs.len()]);
            let keys = values(batch.keys.root());
            let vals = values(batch.vals.root());
            let diffs = batch.diffs.ints();
            for (((key, val), time), diff) in
                keys.into_iter().zip_eq(vals).zip_eq(times).zip_eq(&*diffs)
            {
                rows.push(Change {
                    key,
                    val,
                    time,
                    diff: *diff,
                });
            }
        }
        changes.insert(output.clone(), rows);
    }
    Ok(changes)
}
