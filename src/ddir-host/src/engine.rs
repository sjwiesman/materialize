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

use std::collections::BTreeMap;
use std::num::NonZero;
use std::sync::{Arc, Mutex, mpsc};

use anyhow::anyhow;
use corgi::Shape;
use differential_dataflow::consolidation::consolidate_updates;
use futures::future::try_join_all;
use interactive::lower::lower_tree_at_width;
use interactive::parse::pipe;
use interactive::runtime::feed::FeedDecoder;
use interactive::scope_ir::{InputId, Program, Source};
use interactive::server::{Server, host_point, output_name};
use itertools::Itertools;
use mz_ddir_client::Lookup;
use mz_repr::Row;
use timely::progress::Antichain;
use tokio::sync::oneshot;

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

type Reply<T> = oneshot::Sender<Result<T, String>>;

enum Command {
    Step(BTreeMap<String, Feed>, Reply<BTreeMap<String, Changes>>),
    Lookup(Arc<[Lookup]>, Reply<Vec<Vec<(Value, i64)>>>),
    Trim(u64, Reply<()>),
}

/// A handle to a running dataflow. Dropping it stops the dataflow.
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
    /// The shape of the key of each output that can be looked up.
    lookups: BTreeMap<String, Shape>,
    start: u64,
    first: u64,
}

impl Engine {
    /// Installs `program` with every input open at `start`. Only `lookups` can be looked up. Steps
    /// leave out changes before `first`, which can be wrong and need not fit the outputs' columns.
    pub async fn start(
        program: Program,
        inputs: BTreeMap<String, ColumnShapes>,
        outputs: BTreeMap<String, Format>,
        lookups: BTreeMap<String, Shape>,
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
    pub async fn step(
        &self,
        feeds: BTreeMap<String, Feed>,
    ) -> Result<BTreeMap<String, Changes>, anyhow::Error> {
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
        let results = self
            .send(|reply| Command::Step(shares.next().expect("one for each worker"), reply))
            .await?;
        // An output is distributed by its key, so no two workers have changes to the same row.
        let mut changes = BTreeMap::<String, Changes>::new();
        for (output, rows) in results.into_iter().flatten() {
            changes.entry(output).or_default().extend(rows);
        }
        Ok(changes)
    }

    /// Changes that add up to the rows that each lookup finds. The caller has checked the lookups.
    pub async fn lookup(
        &self,
        lookups: Vec<Lookup>,
    ) -> Result<Vec<Vec<(Value, i64)>>, anyhow::Error> {
        let mut found = vec![vec![]; lookups.len()];
        let lookups: Arc<[Lookup]> = lookups.into();
        let shares = self.send(|reply| Command::Lookup(Arc::clone(&lookups), reply));
        for share in shares.await? {
            for (found, rows) in found.iter_mut().zip_eq(share) {
                found.extend(rows);
            }
        }
        Ok(found)
    }

    /// Lets go of what only a lookup before `at` needs. This must not go back in time.
    pub async fn trim(&self, at: u64) -> Result<(), anyhow::Error> {
        self.send(|reply| Command::Trim(at, reply)).await?;
        Ok(())
    }

    /// Sends a command to every worker and returns their results in order.
    ///
    /// The first error returns at once, because the other workers may wait for the one that failed
    /// and never reply. After a failed step the dataflow is unusable.
    async fn send<T>(
        &self,
        mut command: impl FnMut(Reply<T>) -> Command,
    ) -> Result<Vec<T>, anyhow::Error> {
        let stopped = || anyhow!("the dataflow stopped");
        let mut results = vec![];
        {
            let workers = self.workers.lock().expect("not poisoned");
            for worker in &*workers {
                let (reply, result) = oneshot::channel();
                worker.send(command(reply)).map_err(|_| stopped())?;
                results.push(result);
            }
        }
        try_join_all(results.into_iter().map(|result| async move {
            result.await.map_err(|_| stopped())?.map_err(|e| anyhow!(e))
        }))
        .await
    }
}

fn run(
    worker: &mut timely::worker::Worker,
    dataflow: &Dataflow,
    ready: oneshot::Sender<Result<(), String>>,
    commands: mpsc::Receiver<Command>,
) {
    let Dataflow {
        program,
        inputs,
        outputs,
        lookups,
        start,
        first,
    } = dataflow;
    let mut server = Server::new();
    server.set_export_taps(true);
    let installed =
        host_point([*start]).and_then(|start| server.install_at(worker, PROGRAM, program, start));
    let failed = installed.is_err();
    if !failed {
        for output in outputs
            .keys()
            .filter(|output| !lookups.contains_key(*output))
        {
            // Only its changes are read and never its contents, so the index need not stay in
            // memory.
            server
                .trim(&output_name(PROGRAM, output), None)
                .expect("just installed");
        }
    }
    let program = |(output, key): (&String, &Shape)| {
        let program = lookup_program(output, key)?;
        Ok((output.clone(), (key.clone(), program)))
    };
    let programs: Result<BTreeMap<_, _>, String> = lookups.iter().map(program).collect();
    let programs = programs.expect("only names and shapes vary");
    if ready.send(installed).is_err() || failed {
        return;
    }
    while let Ok(command) = commands.recv() {
        // A reply fails if nobody waits for it any more.
        match command {
            Command::Step(feeds, reply) => {
                let result = apply(worker, &mut server, inputs, outputs, *first, feeds);
                let _ = reply.send(result);
            }
            Command::Lookup(lookups, reply) => {
                let _ = reply.send(lookup(worker, &mut server, &programs, &lookups));
            }
            Command::Trim(at, reply) => {
                let trim = |output| {
                    let at = host_point([at])?;
                    server.trim(&output_name(PROGRAM, output), Some(&at))
                };
                let _ = reply.send(lookups.keys().map(String::as_str).try_for_each(trim));
            }
        }
    }
    // A program that feeds back on itself need not finish when its inputs do.
    server
        .drop_program(worker, PROGRAM)
        .expect("installed without importers");
}

/// Finds the rows of many keys in one dataflow. DDIR's own keyed read builds a dataflow for each key.
///
/// `asked` maps a key to the place of its lookup. [`lookup_program`] replaces the shapes, which the
/// syntax requires.
const LOOKUP: &str = "
input stored : (int, int);
input asked : (int, int);
output found = asked | join(stored, (_, (place, val)) -> (place, val));
";

fn lookup_program(output: &str, key: &Shape) -> Result<Program, String> {
    let stored = output_name(PROGRAM, output);
    let mut program = lower_tree_at_width(pipe::parse(LOOKUP), [("stored", &*stored)], 1)?;
    for import in &mut program.root.imports {
        import.shape = match import.from {
            Source::Input(_) => Some(Shape::Prod(vec![key.clone(), Shape::Int])),
            _ => None,
        };
    }
    Ok(program)
}

fn lookup(
    worker: &mut timely::worker::Worker,
    server: &mut Server,
    programs: &BTreeMap<String, (Shape, Program)>,
    lookups: &[Lookup],
) -> Result<Vec<Vec<(Value, i64)>>, String> {
    const NAME: &str = "lookup";
    let asked = InputId::parse("asked");
    let trace = output_name(NAME, "found");
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for (place, Lookup { output, key, at }) in lookups.iter().enumerate() {
        groups.entry((output, *at)).or_default().push((place, key));
    }
    let mut found = vec![vec![]; lookups.len()];
    for ((output, at), keys) in groups {
        let (shape, program) = &programs[output];
        server.install_at(worker, NAME, program, host_point([at])?)?;
        if worker.index() == 0 {
            let mut rows = FeedDecoder::new(shape, &Shape::Int);
            for (place, key) in keys {
                rows.push(key, Some(&place.to_string()), 1)?;
            }
            server.feed_columns(NAME, &asked, rows.finish(), at)?;
        }
        server.seal(NAME, &asked, &Antichain::new())?;
        // The output is complete at a time once it has reached the next one.
        server.wait_for(worker, &trace, &host_point([at + 1])?)?;
        for ((place, val), time, diff) in take(server, &trace) {
            let Value::Int(place) = place else {
                unreachable!("places are integers");
            };
            // The stored rows can have changed since.
            if time <= at {
                let place = usize::try_from(place).expect("a place in a list");
                found[place].push((val, diff));
            }
        }
        server.drop_program(worker, NAME)?;
    }
    Ok(found)
}

fn apply(
    worker: &mut timely::worker::Worker,
    server: &mut Server,
    inputs: &BTreeMap<String, ColumnShapes>,
    outputs: &BTreeMap<String, Format>,
    first: u64,
    feeds: BTreeMap<String, Feed>,
) -> Result<BTreeMap<String, Changes>, String> {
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

    let mut results = BTreeMap::new();
    for (output, format) in outputs {
        let changes = take(server, &output_name(PROGRAM, output)).into_iter();
        let changes = changes.filter(|(_, time, _)| *time >= first);
        let changes = changes.map(|((key, val), time, diff)| {
            let row = format.pack(key, val);
            let row = row.map_err(|e| format!("output {output}: {e:#}"))?;
            Ok((row, time, diff))
        });
        let mut changes = changes.collect::<Result<_, String>>()?;
        consolidate_updates(&mut changes);
        results.insert(output.clone(), changes);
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
