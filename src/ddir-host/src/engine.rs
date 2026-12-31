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
use corgi::Shape;
use differential_dataflow::consolidation::{consolidate, consolidate_updates};
use futures::future::try_join_all;
use interactive::runtime::container::Updates;
use interactive::runtime::feed::FeedDecoder;
use interactive::scope_ir::{InputId, Item, Program, Scope, Source};
use interactive::server::{HostTime, Server, host_point, output_name};
use interactive::shapes;
use itertools::Itertools;
use mz_ddir_client::{Answer, Query};
use mz_ore::task::AbortOnDropHandle;
use mz_repr::Row;
use timely::progress::Antichain;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc as async_mpsc, oneshot};

use crate::batch::{self, Merged, untag};
use crate::index::Entry;
use crate::value::{ColumnShapes, RowCodec, TextRow, Value, values};
use crate::{HostError, pack_text};

const PROGRAM: &str = "program";

/// How many queries can run together. This bounds how long a step waits for them.
const MAX_BATCH: usize = 64;

/// How many queries can wait. Each has its program and rows in memory.
const MAX_WAITING: usize = 1024;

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
    /// Keeps the indexes for queries readable from this time on only.
    Trim(u64),
    /// The answers are in the order of the runs and of the queries of each.
    Query(Arc<Vec<Run>>, Reply<Vec<Answered>>),
}

/// A query whose program is known to be well formed by itself.
#[derive(Debug)]
struct Prepared {
    /// Reads the inputs by their labels.
    parsed: Program,
    /// Reads the outputs that the inputs stand for.
    program: Program,
    /// The shape of every input that takes rows of the query.
    params: BTreeMap<String, ColumnShapes>,
    query: Query,
}

/// What answers one or more queries.
#[derive(Debug)]
struct Run {
    prepared: Prepared,
    queries: usize,
    /// See [`Merged::tagged`].
    tagged: BTreeSet<String>,
}

/// A worker's share of an answer.
type Answered = Result<Answer, Refused>;

/// Why a query has no answer.
#[derive(Clone, Debug)]
enum Refused {
    Invalid(String),
    TooOld(u64),
    TooNew,
}

impl From<Refused> for HostError {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Invalid(e) => HostError::InvalidRead(e),
            Refused::TooOld(since) => HostError::TooOld(since),
            Refused::TooNew => HostError::TooNew,
        }
    }
}

type Question = (Prepared, oneshot::Sender<Result<Answer, HostError>>);

/// A handle to a running dataflow. Dropping it stops the dataflow.
///
/// The dataflow carries out commands in the order of the calls, whether or not somebody awaits the
/// results.
#[derive(Debug)]
pub struct Engine {
    /// One for each worker. The lock covers all sends of a command, so that concurrent commands
    /// reach every worker in the same order. Otherwise workers would wait for each other forever.
    workers: Arc<Workers>,
    questions: async_mpsc::Sender<Question>,
    _asking: AbortOnDropHandle<()>,
}

/// Runs programs over the outputs that the engine keeps for that. It does not wait for commits.
#[derive(Clone, Debug)]
pub struct Asker(async_mpsc::Sender<Question>);

impl Asker {
    /// Runs a program once, after the steps that were asked for before this call.
    pub fn query(
        &self,
        query: Query,
    ) -> impl Future<Output = Result<Answer, HostError>> + Send + use<> {
        let questions = self.0.clone();
        async move {
            // Parsing here keeps it off the threads that everything waits for.
            let prepared = prepare(query).map_err(HostError::InvalidRead)?;
            let stopped = || HostError::Other(anyhow!("the dataflow stopped"));
            let (reply, answer) = oneshot::channel();
            questions.try_send((prepared, reply)).map_err(|e| match e {
                TrySendError::Full(_) => HostError::Busy,
                TrySendError::Closed(_) => stopped(),
            })?;
            answer.await.map_err(|_| stopped())?
        }
    }
}

#[derive(Debug)]
struct Workers(Mutex<Vec<mpsc::Sender<Command>>>);

/// What each worker needs to run the program.
struct Dataflow {
    program: Program,
    inputs: BTreeMap<String, ColumnShapes>,
    outputs: BTreeMap<String, Format>,
    lookups: BTreeSet<String>,
    queries: BTreeSet<String>,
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
        queries: BTreeSet<String>,
        (start, first): (u64, u64),
        workers: NonZero<usize>,
    ) -> Result<Self, anyhow::Error> {
        let dataflow = Dataflow {
            program,
            inputs,
            outputs,
            lookups,
            queries,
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
        let workers = Arc::new(Workers(Mutex::new(senders)));
        let (questions, rx) = async_mpsc::channel(MAX_WAITING);
        let asking = mz_ore::task::spawn(|| "ddir-engine-queries", ask(Arc::clone(&workers), rx));
        Ok(Engine {
            workers,
            questions,
            _asking: asking.abort_on_drop(),
        })
    }

    /// Gives up reads before `at` by later queries.
    pub fn trim(&self, at: u64) {
        self.workers.tell(|| Command::Trim(at));
    }

    pub fn asker(&self) -> Asker {
        Asker(self.questions.clone())
    }

    /// Feeds inputs and returns every output change this completes. On return the outputs are
    /// complete up to the least upper of any input.
    pub fn step(
        &self,
        feeds: BTreeMap<String, Feed>,
    ) -> impl Future<Output = Result<Completed, anyhow::Error>> + Send + use<> {
        let peers = self.workers.0.lock().expect("not poisoned").len();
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
        let mut share = || shares.next().expect("one for each worker");
        let replies = self.workers.send(|reply| Command::Step(share(), reply));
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
}

impl Workers {
    /// Sends a command without a result to every worker.
    fn tell(&self, command: impl Fn() -> Command) {
        for worker in &*self.0.lock().expect("not poisoned") {
            // The next command with a result reports a worker that has stopped.
            let _ = worker.send(command());
        }
    }

    /// Sends a command to every worker, and returns where their results will come.
    fn send<T>(&self, mut command: impl FnMut(Reply<T>) -> Command) -> Replies<T> {
        let workers = self.0.lock().expect("not poisoned");
        let send = |worker: &mpsc::Sender<Command>| {
            let (reply, result) = oneshot::channel();
            // If the worker has stopped, this drops the reply, and the result says so.
            let _ = worker.send(command(reply));
            result
        };
        workers.iter().map(send).collect()
    }
}

/// Queries that are the same, with everybody who asked.
type Asked = (Prepared, Vec<oneshot::Sender<Result<Answer, HostError>>>);

/// Runs all queries that have come while the previous ones ran together.
async fn ask(workers: Arc<Workers>, mut questions: async_mpsc::Receiver<Question>) {
    let mut batch = vec![];
    while questions.recv_many(&mut batch, MAX_BATCH).await > 0 {
        // Whoever asked may have given up.
        batch.retain(|(_, reply)| !reply.is_closed());
        let mut distinct: BTreeMap<_, Asked> = BTreeMap::new();
        for (prepared, reply) in batch.drain(..) {
            let Query {
                program,
                inputs,
                params,
                at,
            } = prepared.query.clone();
            let same = distinct.entry((program, inputs, params, at));
            let (_, replies) = same.or_insert_with(|| (prepared, vec![]));
            replies.push(reply);
        }
        let mut alike: BTreeMap<_, Vec<Asked>> = BTreeMap::new();
        for ((program, inputs, _, at), asked) in distinct {
            let (template, _) = batch::split(&program);
            alike.entry((template, inputs, at)).or_default().push(asked);
        }
        let (mut together, mut alone) = (vec![], vec![]);
        for asked in alike.into_values() {
            if let Some(run) = merged(&asked) {
                together.push((run, asked));
                continue;
            }
            // Some literals cannot differ.
            let mut same: BTreeMap<_, Vec<Asked>> = BTreeMap::new();
            for asked in asked {
                let program = asked.0.query.program.clone();
                same.entry(program).or_default().push(asked);
            }
            for asked in same.into_values() {
                match merged(&asked) {
                    Some(run) => together.push((run, asked)),
                    None => alone.extend(asked),
                }
            }
        }
        // The dropped replies say that the dataflow has stopped if either of these fails.
        let Ok(refused) = run_together(&workers, together).await else {
            return;
        };
        // A query that fails by itself must not fail others.
        alone.extend(refused);
        let single = |(prepared, replies): Asked| {
            let run = Run {
                prepared,
                queries: 1,
                tagged: BTreeSet::new(),
            };
            (run, replies)
        };
        let (runs, replies): (Vec<_>, Vec<_>) = alone.into_iter().map(single).unzip();
        let Ok(answers) = answers(&workers, runs).await else {
            return;
        };
        for (replies, answer) in replies.into_iter().zip_eq(answers) {
            reply_to(replies, answer);
        }
    }
}

fn reply_to(replies: Vec<oneshot::Sender<Result<Answer, HostError>>>, answer: Answered) {
    let answers = std::iter::repeat_n(answer, replies.len());
    for (reply, answer) in replies.into_iter().zip_eq(answers) {
        // Nobody waits any more if this fails.
        let _ = reply.send(answer.map_err(HostError::from));
    }
}

/// One run for all of these, which have the same inputs and time.
fn merged(asked: &[Asked]) -> Option<Run> {
    if asked.len() < 2 {
        return None;
    }
    // The others are alike if they merge, and literals make no difference to this.
    interactive::validate::validate(&asked[0].0.parsed, &|_| None).ok()?;
    let queries = asked
        .iter()
        .map(|(prepared, _)| (&prepared.parsed, &prepared.query));
    let queries: Vec<_> = queries.collect();
    let Merged { query, tagged } = batch::merge(&queries)?;
    let prepared = prepare(query).ok()?;
    interactive::validate::validate(&prepared.parsed, &|_| None).ok()?;
    Some(Run {
        prepared,
        queries: queries.len(),
        tagged,
    })
}

/// Answers the queries of merged runs. Returns those of a run that is not valid.
async fn run_together(
    workers: &Workers,
    runs: Vec<(Run, Vec<Asked>)>,
) -> Result<Vec<Asked>, anyhow::Error> {
    let (runs, asked): (Vec<_>, Vec<_>) = runs.into_iter().unzip();
    let answers = answers(workers, runs).await?;
    let mut refused = vec![];
    for (asked, answer) in asked.into_iter().flatten().zip_eq(answers) {
        match answer {
            Err(Refused::Invalid(e)) => {
                tracing::warn!("cannot run queries together: {e}");
                refused.push(asked);
            }
            answer => reply_to(asked.1, answer),
        }
    }
    Ok(refused)
}

/// The answers to the queries of all runs, in order.
async fn answers(workers: &Workers, runs: Vec<Run>) -> Result<Vec<Answered>, anyhow::Error> {
    if runs.is_empty() {
        return Ok(vec![]);
    }
    let queries = runs.iter().map(|run| run.queries).sum();
    let runs = Arc::new(runs);
    let shares = gather(workers.send(|reply| Command::Query(Arc::clone(&runs), reply))).await?;
    let mut shares: Vec<_> = shares.into_iter().map(Vec::into_iter).collect();
    let answer = |_| {
        // Every worker has a share of this answer, also after one with an error.
        let shares = shares
            .iter_mut()
            .map(|s| s.next().expect("one for each query"));
        combine(shares.collect())
    };
    Ok((0..queries).map(answer).collect())
}

/// Puts the workers' shares of an answer together. Every worker refuses the same queries.
fn combine(shares: Vec<Answered>) -> Answered {
    let mut all = Answer::default();
    for share in shares {
        let Answer { at, outputs } = share?;
        all.at = at;
        for (output, rows) in outputs {
            all.outputs.entry(output).or_default().extend(rows);
        }
    }
    Ok(all)
}

fn prepare(query: Query) -> Result<Prepared, String> {
    let parsed = crate::program::parse(&query.program).map_err(|e| format!("{e:#}"))?;
    let mut program = parsed.clone();
    if repeats(&program.root) {
        return Err("a query cannot have variables, since it might never finish".into());
    }
    let bound = query.inputs.iter();
    let bound = bound.map(|(label, output)| (label, output_name(PROGRAM, output)));
    let bound: Vec<_> = bound.collect();
    program.bind(
        bound
            .iter()
            .map(|(label, trace)| (label.as_str(), trace.as_str())),
    )?;
    let mut params = BTreeMap::new();
    for import in &program.root.imports {
        if let (Source::Input(id), Some(shape)) = (&import.from, &import.shape) {
            params.insert(id.label(), shapes::columns(shape));
        }
    }
    for (label, rows) in &query.params {
        let shape = params.get(label);
        let (key, val) = shape.ok_or_else(|| format!("the query has no input {label}"))?;
        decode(rows, key, val)?;
    }
    Ok(Prepared {
        parsed,
        program,
        params,
        query,
    })
}

/// Whether anything in a program depends on itself.
fn repeats(scope: &Scope) -> bool {
    let inner = |item: &Item| matches!(item, Item::Sub(scope) if repeats(scope));
    !scope.vars.is_empty() || scope.items.iter().any(inner)
}

fn decode(rows: &[(String, String)], key: &Shape, val: &Shape) -> Result<Updates, String> {
    let mut decoder = FeedDecoder::new(key, val);
    for (key, val) in rows {
        decoder.push(key, Some(val), 1)?;
    }
    Ok(decoder.finish())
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
        queries,
        start,
        ..
    } = dataflow;
    let mut server = Server::new();
    server.set_export_taps(true);
    let installed =
        host_point([*start]).and_then(|start| server.install_at(worker, PROGRAM, program, start));
    let failed = installed.is_err();
    if !failed {
        let changes = outputs.keys().chain(lookups);
        for output in changes.filter(|output| !queries.contains(*output)) {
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
            Command::Trim(at) => {
                for output in queries {
                    let at = host_point([at]).expect("reached before");
                    server
                        .trim(&output_name(PROGRAM, output), Some(&at))
                        .expect("floors ascend");
                }
            }
            Command::Query(queries, reply) => {
                let _ = reply.send(Ok(answer(worker, &mut server, &queries)));
            }
        }
    }
    // A program that feeds back on itself need not finish when its inputs do.
    server
        .drop_program(worker, PROGRAM)
        .expect("installed without importers");
}

/// This worker's share of the answers.
///
/// Workers must agree on which queries to run, or some would wait for others forever. They do, since
/// that only depends on the commands before this one.
fn answer(worker: &mut timely::worker::Worker, server: &mut Server, runs: &[Run]) -> Vec<Answered> {
    let name = |i: usize| format!("query{i}");
    let started: Vec<_> = runs
        .iter()
        .enumerate()
        .map(|(i, run)| start(worker, server, &name(i), &run.prepared))
        .collect();
    server.spin(worker);
    let mut answers = vec![];
    for (i, (run, started)) in runs.iter().zip_eq(started).enumerate() {
        let (at, outputs) = match started {
            Ok(started) => started,
            Err(refused) => {
                answers.extend(std::iter::repeat_n(Err(refused), run.queries));
                continue;
            }
        };
        let empty = Answer {
            at,
            outputs: outputs
                .iter()
                .map(|output| (output.clone(), vec![]))
                .collect(),
        };
        let mut own = vec![empty; run.queries];
        for output in outputs {
            let changes = take(server, &output_name(&name(i), &output));
            let changes = changes.into_iter().filter(|(_, time, _)| *time <= at);
            let tagged = run.tagged.contains(&output);
            let mut rows: Vec<_> = changes
                .map(|((key, val), _, diff)| {
                    let (query, key) = match tagged {
                        true => untag(key).expect("the merged program made it"),
                        false => (0, key),
                    };
                    ((query, key.to_string(), val.to_string()), diff)
                })
                .collect();
            consolidate(&mut rows);
            if !tagged {
                let rows = rows
                    .into_iter()
                    .map(|((_, key, val), diff)| (key, val, diff));
                let rows: Vec<_> = rows.collect();
                for answer in &mut own {
                    answer.outputs.insert(output.clone(), rows.clone());
                }
                continue;
            }
            for ((query, key, val), diff) in rows {
                let rows = own[query].outputs.get_mut(&output).expect("inserted above");
                rows.push((key, val, diff));
            }
        }
        server
            .drop_program(worker, &name(i))
            .expect("installed without importers");
        answers.extend(own.into_iter().map(Ok));
    }
    answers
}

/// Installs a query with all of its rows. Returns the time to read at and the names of the outputs.
fn start(
    worker: &mut timely::worker::Worker,
    server: &mut Server,
    name: &str,
    Prepared {
        program,
        params,
        query,
        ..
    }: &Prepared,
) -> Result<(u64, Vec<String>), Refused> {
    let mut at = query.at;
    for output in query.inputs.values() {
        let trace = output_name(PROGRAM, output);
        let since = server.published(&trace).and(server.trace_since(&trace));
        let since = since.ok_or_else(|| {
            Refused::Invalid(format!(
                "the program keeps no output {output:?} for queries"
            ))
        })?;
        let since = scalar(since);
        // All outputs of a program are complete through the same time.
        let latest = server.latest_readable(&trace).map_err(Refused::Invalid)?;
        let latest = latest.ok_or(Refused::TooNew)?;
        let at = *at.get_or_insert(scalar(&latest));
        if at > scalar(&latest) {
            return Err(Refused::TooNew);
        }
        if at < since {
            return Err(Refused::TooOld(since));
        }
    }
    let at = at.ok_or_else(|| Refused::Invalid("the query reads no output".into()))?;
    let point = host_point([at]).map_err(Refused::Invalid)?;
    let installed = server.install_at(worker, name, program, point);
    installed.map_err(Refused::Invalid)?;
    for (label, (key, val)) in params {
        let id = InputId::parse(label);
        // One worker is enough, since operators distribute the rows.
        if worker.index() == 0
            && let Some(rows) = query.params.get(label)
        {
            let rows = decode(rows, key, val).expect("checked before");
            let fed = server.feed_columns(name, &id, rows, at);
            fed.expect("the input starts at this time");
        }
        server
            .seal(name, &id, &Antichain::new())
            .expect("just installed");
    }
    let outputs = program.root.exports.iter();
    Ok((at, outputs.map(|export| export.name.clone()).collect()))
}

fn scalar(point: &HostTime) -> u64 {
    point.first().map_or(0, |time| u64::from(*time))
}

fn apply(
    worker: &mut timely::worker::Worker,
    server: &mut Server,
    Dataflow {
        inputs,
        outputs,
        lookups,
        queries,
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
    for output in queries {
        if !outputs.contains_key(output) && !lookups.contains(output) {
            // The server collects the changes of every output, and would keep them forever.
            drop(server.take_changes(&output_name(PROGRAM, output)));
        }
    }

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
