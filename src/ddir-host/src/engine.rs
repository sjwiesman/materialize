// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The threads that run a program's dataflow.
//!
//! Every worker gets every command, in the same order, because most of them only complete once all
//! workers take part. Each feeds its share of the rows and returns its share of the results.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;
use std::sync::{Arc, Mutex, mpsc};

use anyhow::anyhow;
use differential_dataflow::consolidation::consolidate_updates;
use futures::future::try_join_all;
use interactive::runtime::feed::FeedDecoder;
use interactive::scope_ir::{InputId, Program};
use interactive::server::{Server, host_point, output_name};
use itertools::Itertools;
use mz_repr::Row;
use timely::progress::Antichain;
use tokio::sync::oneshot;

use crate::index::Entry;
use crate::pack_text;
use crate::value::{ColumnShapes, RowCodec, TextRow, Value, values};

const PROGRAM: &str = "program";

/// A signed change to an input.
#[derive(Clone, Debug)]
pub struct Update {
    pub row: TextRow,
    pub time: u64,
    pub diff: i64,
}

/// Signed changes to an output, each with its time.
pub type Changes = Vec<(Row, u64, i64)>;

/// How an output becomes rows.
#[derive(Debug)]
pub enum Format {
    Relation(RowCodec),
    /// Rows of the state shard, under this name.
    State(String),
}

impl Format {
    fn pack(&self, key: Value, val: Value) -> Result<Row, anyhow::Error> {
        match self {
            Format::Relation(codec) => codec.decode(key, val),
            Format::State(name) => {
                let (key, val) = (key.to_string(), val.to_string());
                Ok(pack_text(name, &TextRow { key, val }))
            }
        }
    }
}

/// New rows and progress for one input.
#[derive(Clone, Debug, Default)]
pub struct Feed {
    pub updates: Vec<Update>,
    /// No later update precedes this time. `None` finishes the input.
    pub upper: Option<u64>,
}

/// What a step has changed.
#[derive(Debug, Default)]
pub struct Completed {
    pub outputs: BTreeMap<String, Changes>,
    /// The same as text, for the outputs that can be looked up. This has every change since the start
    /// of the dataflow, because only all of them add up to the contents.
    pub lookups: BTreeMap<String, Vec<Entry>>,
}

type Reply<T> = oneshot::Sender<Result<T, String>>;
type Replies<T> = Vec<oneshot::Receiver<Result<T, String>>>;

enum Command {
    Step(BTreeMap<String, Feed>, Reply<Completed>),
}

/// A handle to a running dataflow. Dropping it stops the dataflow.
///
/// The dataflow carries out commands in the order of the calls, whether or not somebody awaits the
/// results.
#[derive(Debug)]
pub struct Engine {
    /// One for each worker. The lock covers all sends of a command, so that concurrent commands
    /// reach every worker in the same order. Otherwise workers would wait for each other forever.
    workers: Mutex<Vec<mpsc::Sender<Command>>>,
}

/// What each worker needs to run the program.
struct Dataflow {
    program: Program,
    inputs: BTreeMap<String, ColumnShapes>,
    outputs: BTreeMap<String, Format>,
    lookups: BTreeSet<String>,
    start: u64,
    first: u64,
}

impl Engine {
    /// Installs `program` with every input open at `start`. Steps leave out changes of outputs
    /// before `first`, which can be wrong and need not fit the outputs' columns.
    pub async fn start(
        program: Program,
        inputs: BTreeMap<String, ColumnShapes>,
        outputs: BTreeMap<String, Format>,
        lookups: BTreeSet<String>,
        (start, first): (u64, u64),
        workers: NonZero<usize>,
    ) -> Result<Self, anyhow::Error> {
        let dataflow = Dataflow {
            program,
            inputs,
            outputs,
            lookups,
            start,
            first,
        };
        let (mut senders, mut seats, mut installed) = (vec![], vec![], vec![]);
        for _ in 0..workers.get() {
            let (commands, rx) = mpsc::channel();
            let (ready, done) = oneshot::channel();
            senders.push(commands);
            seats.push(Some((ready, rx)));
            installed.push(done);
        }
        let seats = Arc::new(Mutex::new(seats));
        std::thread::Builder::new()
            .name("ddir-engine".into())
            .spawn(move || {
                let guards =
                    timely::execute(timely::Config::process(workers.get()), move |worker| {
                        let seat = seats.lock().expect("not poisoned")[worker.index()].take();
                        let (ready, commands) = seat.expect("each worker starts once");
                        run(worker, &dataflow, ready, commands);
                    });
                // Dropping the guards waits for the workers. Without workers, `installed` reports
                // that nothing started.
                drop(guards);
            })?;
        let stopped = || anyhow!("the dataflow stopped during installation");
        try_join_all(
            installed.into_iter().map(|done| async move {
                done.await.map_err(|_| stopped())?.map_err(|e| anyhow!(e))
            }),
        )
        .await?;
        Ok(Engine {
            workers: Mutex::new(senders),
        })
    }

    /// Feeds inputs and returns every output change this completes. On return the outputs are
    /// complete up to the least upper of any input.
    pub fn step(
        &self,
        feeds: BTreeMap<String, Feed>,
    ) -> impl Future<Output = Result<Completed, anyhow::Error>> + Send + use<> {
        let peers = self.workers.lock().expect("not poisoned").len();
        let mut shares = vec![BTreeMap::<String, Feed>::new(); peers];
        for (input, Feed { updates, upper }) in feeds {
            let mut updates = updates.into_iter();
            let size = updates.len().div_ceil(peers);
            for share in &mut shares {
                let updates = updates.by_ref().take(size).collect();
                share.insert(input.clone(), Feed { updates, upper });
            }
        }
        let mut shares = shares.into_iter();
        let replies =
            self.send(|reply| Command::Step(shares.next().expect("one for each worker"), reply));
        async {
            let results = gather(replies).await?;
            // An output is distributed by its key, so no two workers have changes to the same row.
            let mut all = Completed::default();
            for Completed { outputs, lookups } in results {
                for (output, rows) in outputs {
                    all.outputs.entry(output).or_default().extend(rows);
                }
                for (output, rows) in lookups {
                    all.lookups.entry(output).or_default().extend(rows);
                }
            }
            Ok(all)
        }
    }

    /// Sends a command to every worker, and returns where their results will come.
    fn send<T>(&self, mut command: impl FnMut(Reply<T>) -> Command) -> Replies<T> {
        let workers = self.workers.lock().expect("not poisoned");
        let send = |worker: &mpsc::Sender<Command>| {
            let (reply, result) = oneshot::channel();
            // If the worker has stopped, this drops the reply, and the result says so.
            let _ = worker.send(command(reply));
            result
        };
        workers.iter().map(send).collect()
    }
}

/// The results of all workers, in order.
///
/// The first error returns at once, because the other workers may wait for the one that failed
/// and never reply. After a failed step the dataflow is unusable.
async fn gather<T>(replies: Replies<T>) -> Result<Vec<T>, anyhow::Error> {
    let stopped = || anyhow!("the dataflow stopped");
    try_join_all(
        replies.into_iter().map(|result| async move {
            result.await.map_err(|_| stopped())?.map_err(|e| anyhow!(e))
        }),
    )
    .await
}

fn run(
    worker: &mut timely::worker::Worker,
    dataflow: &Dataflow,
    ready: oneshot::Sender<Result<(), String>>,
    commands: mpsc::Receiver<Command>,
) {
    let Dataflow {
        program,
        outputs,
        lookups,
        start,
        ..
    } = dataflow;
    let mut server = Server::new();
    server.set_export_taps(true);
    let installed =
        host_point([*start]).and_then(|start| server.install_at(worker, PROGRAM, program, start));
    let failed = installed.is_err();
    if !failed {
        for output in outputs.keys().chain(lookups) {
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
                let result = apply(worker, &mut server, dataflow, feeds);
                let _ = reply.send(result);
            }
        }
    }
    // A program that feeds back on itself need not finish when its inputs do.
    server
        .drop_program(worker, PROGRAM)
        .expect("installed without importers");
}

fn apply(
    worker: &mut timely::worker::Worker,
    server: &mut Server,
    Dataflow {
        inputs,
        outputs,
        lookups,
        first,
        ..
    }: &Dataflow,
    feeds: BTreeMap<String, Feed>,
) -> Result<Completed, String> {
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

    let mut results = Completed::default();
    let names: BTreeSet<_> = outputs.keys().chain(lookups).collect();
    for output in names {
        let changes = take(server, &output_name(PROGRAM, output));
        if lookups.contains(output) {
            let entries = changes.iter().map(|((key, val), time, diff)| Entry {
                key: key.to_string().into(),
                val: val.to_string(),
                time: *time,
                diff: *diff,
            });
            results.lookups.insert(output.clone(), entries.collect());
        }
        let Some(format) = outputs.get(output) else {
            continue;
        };
        let changes = changes.into_iter();
        let changes = changes.filter(|(_, time, _)| time >= first);
        let changes = changes.map(|((key, val), time, diff)| {
            let row = format.pack(key, val);
            let row = row.map_err(|e| format!("output {output}: {e:#}"))?;
            Ok((row, time, diff))
        });
        let mut changes = changes.collect::<Result<_, String>>()?;
        consolidate_updates(&mut changes);
        results.outputs.insert(output.clone(), changes);
    }
    Ok(results)
}

/// This worker's share of the changes to a trace since the last call.
fn take(server: &mut Server, trace: &str) -> Vec<((Value, Value), u64, i64)> {
    let mut rows = vec![];
    for batch in server.take_changes(trace) {
        // A zero time has no lanes.
        let times = batch.times.to_lanes().into_iter().next();
        let times = times.unwrap_or_else(|| vec![0; batch.diffs.len()]);
        let keys = values(batch.keys.root());
        let vals = values(batch.vals.root());
        let diffs = batch.diffs.ints();
        for (((key, val), time), diff) in
            keys.into_iter().zip_eq(vals).zip_eq(times).zip_eq(&*diffs)
        {
            rows.push(((key, val), time, *diff));
        }
    }
    rows
}
