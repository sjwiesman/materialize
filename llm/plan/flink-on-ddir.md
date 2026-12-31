# Durable Flink DataStream jobs on ddir-host: prototype

Flink's own operators run in a Java worker (`misc/ddir-flink`). A DDIR runtime replaces everything
under them: state backend, checkpoints, job manager, sources and sinks. The worker reads keyed state
from the runtime's arrangements when it needs it, and only caches it. It holds nothing that the
runtime's log does not. Killing either process at any point must not change the output.

Pinned to Flink 2.4.0. State fits in the memory of the runtime, but need not fit in the worker's.
A step costs what it touches, however much state there is. New jobs start from the rows that exist, unless told otherwise.

## Host changes (`src/ddir-host`)

1. **Streams.** An input of the runtime that the program does not declare is a stream. The host does
   not read it. `GET /changes?inputs=` serves it from a given time without fetching what is older.
   The shape of its rows follows from its columns, or from `inputs` in the manifest: the key is a
   tuple of all columns and the value is `tuple()`. A nullable column is an `Option`.
2. **Append.** `"events": {"words": "append"}` with `"outputs": {"s": {"words": [["w","text"]]}}`
   declares an output that the program does not. Each event is a row that the table keeps. The log
   forgets it after its commit. Key: a tuple of all columns, each an `Option`. Value: `tuple()`.
3. A restart must not fetch the contents of a stream that is a table.

## Protocol

The manifest that the worker installs with `PUT /program` (409 means that other sinks are installed):

```
input state : ((List(int), List(int), List(int)), (List(int), List(int)));
input meta : ((List(int), List(int), List(int)), (List(int), List(int)));
input timer : ((List(int), List(int), List(int)), (List(int), List(int)));
output flink_state = state + meta + timer;
output flink_timer = timer | map(((o, n, _), (s, b)) -> ((o, n, b), s));
output flink_entry = state + timer | map(((o, n, k), (s, v)) -> ((o, n, k, s), v));
output flink_meta = meta;
```

`events: {state: keep, meta: keep, timer: keep, <sink>: append...}`, `clock: events`,
`queries: [flink_state, flink_entry, flink_timer, flink_meta]` and
`outputs: {<schema>: {flink_state: [[operator,text],[name,text],[key,bytea],[subkey,bytea],[value,bytea]], <sink>: [...]}}`.
The state table lets SQL look at a job's state. The queries only keep arrangements in memory.

A row of `state` is a value of keyed state. The key is the serialized Flink key. The subkey is the
serialized namespace, followed by the serialized user key for a `MapState`, so each map entry has its
own row. `meta` has all else: the job's position, serializers, watermarks, generators, operator and
broadcast state. A row of `timer` has the key it fires for, the timer and the second it is due. Timers
have no order, since Flink promises none between equal deadlines.

Start of the worker:
1. `PUT /program`, then poll `GET /status` until it is `running` with an `upper` U. The last commit is
   L = U-1. If that is out of date, the first commit fails and the worker starts again.
2. `POST /query` reads `flink_meta` at L, and `flink_timer` for the seconds that have
   timers. This and nothing else is loaded at the start.
3. If it has a row for the job, resume with `GET /changes?inputs=a,b&from=L+1`. Otherwise this
   job is new: follow with `parts=true`, which has the contents first. A 410 on resuming is fatal. It
   must never lead to a fresh start.

Step, for each line `{upper, changes}`: run the operators, then `POST /events` with
`{at: upper-1, after: L, events: [...]}`. The events are the changed state rows (`diff` -1 for the old
value and 1 for the new one), timers, watermarks, the job row and the sinks' rows. The commit is
atomic, and L becomes `upper-1`.

**A commit's time is the input position,** except in the chunks of a first snapshot, see below. Materialize keeps the inputs readable from just before the
least upper of the runtime's outputs. A commit that is later than the input it reflects would let that
input be compacted away before the worker has read it. So there is no commit that only fences, and a
line whose `upper-1` is not later than L (possible for a new job only) waits for the next line. The
worker fails if the returned time is not `upper-1`.

A second worker is harmless: whichever commits second gets a 409, because `after` no longer matches.
After any failure, including a commit whose response is lost, the worker drops all it has in memory and
starts over. It never sends a payload again.

**Reads.** All reads during a step are at L, which only this worker moves. A 425 means that the runtime
still works on L, so the worker asks again after a few milliseconds. A 410 or 429 on a read makes the
worker start over.

```
input index : ((List(int), List(int), List(int)), (List(int), List(int)));
input wanted : ((List(int), List(int), List(int)), ());
output found = wanted | join(index, (k, (_, v)) -> (k, v)) | reduce(limit 257, (_, vals) -> vals);
```

* *Prefetch*, of every row under a key, at most 256. Operators run one after another in topological
  order, each on all of its input for the step, so the keys that it will touch are known before it runs:
  those of its records, and those of timers that its watermarks or the clock can fire. One query gets
  all of them. A key with 257 rows is *large*: the worker keeps what it got, remembers that there is
  more, and does not prefetch that key again.
* *Entry*, by key and subkey from `flink_entry`, for a miss under a large key.
* *All of a key*, for iterating over a map under a large key.
* *All of a state*, for `applyToKeyedState` and `getKeys`, which are full scans in Flink as well.

**Writes.** Flink's operators change values in place, so whatever a step has read or put is compared
with its bytes from L when the step commits. Only the differences are written. Nothing else is looked at.
A deletion needs the old value, which the cache has. The cache keeps entries between steps up to a
limit, and never drops one that the current step has touched.

Every line commits, even an empty one, because the outputs are only readable as far as the clock.
Several lines that wait can share a commit.

Text of values: `7`, `1.5`, `list(104,105)` for text and bytes, `tuple(a,b)`, `inject(0,tuple())` for
NULL and `inject(1,x)` for a value of a nullable column. A boolean is 0 or 1.

## Large snapshots, timers and grouped commits

- **The first snapshot is split.** The worker reads it in parts, sorts it on local disk and commits at
  most 64 chunks, the first at the snapshot's time T and each next one a millisecond later. The order
  is the same each time T is read, so the job row only has to say how many rows are done. T stays
  readable because the job's commits stay within 100 ms of it. Watermarks, timers and the clock wait
  for the last chunk, or rows would be late that are not late in one step. Readers can see the outputs
  fill up while this runs.
- **A later change is not split,** however large. What it covers can start longer ago than the
  runtime keeps readable once a part of it is committed.
- **Timers are in the runtime,** indexed by the second they are due. The worker knows which seconds
  have timers and loads those that are due. Setting a timer again asks the runtime whether it exists,
  unless the worker still knows.
- **Broadcast and operator state** stay in the worker's memory, as in Flink. A step writes only the
  entries that changed.
- **Changes that wait are committed together,** up to 64 steps. Each step keeps its own time, clock and
  timers, and reads go through what the earlier ones changed.
- **A filter answers for keys that a new job has never stored.** It only holds for state that this
  process has written from the start, so a restarted worker asks the runtime.

## Performance

Time of a step of `WindowSums`, 4 host workers, local disk and Postgres, on a shared machine:

| Step | Cache of 256 MiB | No cache |
|---|---|---|
| 1 new id | 5.6 ms | 7.1 ms |
| 500 new ids | 26 ms | 34 ms |
| 200,000 new ids | 1.9 to 2.0 s, 0.9 s of it the commit | |

The first snapshot, in a runtime of its own:

| Rows | Time | Worker's peak memory | Host's peak memory |
|---|---|---|---|
| 600,000, in one step | 11 s | 2.6 GiB | 2.4 GiB |
| 600,000, in chunks | 12 s | 0.8 GiB | 1.4 GiB |
| 3,650,000, in chunks | 58 s | 1.1 GiB | 2.4 GiB |

The host's memory grows with the state, which it indexes. The commit is what is left to improve: JSON
in both directions, and one DDIR integer for each byte.

## Parallelism above one (not built)

**One process, many subtasks, one position, one commit per step.** Each subtask is a thread's own
operator instance with its timers and its part of the cache. A coordinator owns the input stream, the
time of the step, the queries and the commit. A step still commits as a whole or not at all, so
recovery stays as it is. Only the coordinator would change if subtasks moved to other processes later.

- Stages run in topological order, as now, with the subtasks of a stage at the same time. Between
  stages, records go through queues in memory, one for each channel. The order in which a subtask takes
  its channels is fixed, so that it does not depend on threads.
- `keyBy` and state ownership use Flink's key groups. A watermark goes to every channel, also to those
  without records.
- Keyed state and timers are addressed by key, so a new parallelism needs no migration. Watermarks for
  each channel, generators and list state do need a rule. Reject a change that has none.
- `maxParallelism` becomes a part of the job that cannot change.

Threads speed up user code and serialization only. With `WindowSums` and steps of 200,000 rows, the
commit takes 60% of the time (1.8 s of 3.0 s), nearly all of it for text, JSON and the host. Threads
alone can make that job at most 1.7 times as fast. So, in this order:

1. Read and decode the next input while a step runs, and measure where the time goes.
2. Subtasks in one process. Compare 1, 2, 4 and 8 with a MiniCluster, and repeat the kill test.
3. A binary form of rows for `/changes`, `/query` and `/events`, which helps all clients of the host.
4. Compute the next step while a commit is in flight. It reads at the time before, overlaid with the
   changes that are in flight, and commits only after the other one has.
5. Changing the parallelism, then several processes, if one is not enough.

A log for each partition would remove the single commit. It would also lose the consistent position of
the job as soon as there is a second `keyBy`, so it is not a general answer.

## Left to do

- One very large change, or very many timers due at once, still has to fit in the worker's memory.
- A new layout of the state needs a new runtime.
- A resumed read can fetch old rows that persist filters out, if compaction has merged everything up
  to the read's start into one batch. It did not happen with 2M rows of history.
- A byte takes one DDIR integer, and events are JSON text.
- Idle channels, watermark alignment, async I/O, bounded inputs and custom
  operators are rejected when the job starts.
- The worker reaches into private fields of Flink 2.4.0, so an upgrade needs its tests.
- An mzcompose test that kills the host and the worker and compares the outputs with SQL.
- Older problems next to this change: following an input that has finished panics in `shard::follow`,
  and an output whose name has a comma cannot be followed by itself.
