# Durable Flink DataStream jobs on ddir-host: prototype

Flink's own operators run in a Java worker (`misc/ddir-flink`). A DDIR runtime replaces everything
under them: state backend, checkpoints, job manager, sources and sinks. The worker reads keyed state
from the runtime's arrangements when it needs it, and only caches it. It holds nothing that the
runtime's log does not. Killing either process at any point must not change the output.

Pinned to Flink 2.4.0. State fits in the memory of the runtime, but need not fit in the worker's.
A step costs what it touches, however much state there is. New jobs start from the rows that exist,
unless told otherwise.

## Host changes (`src/ddir-host`)

1. **Streams.** An input of the runtime that the program does not declare is a stream. The host does
   not read it. `GET /changes?inputs=` serves it from a given time without fetching what is older.
   The shape of its rows follows from its columns, or from `inputs` in the manifest: the key is a
   tuple of all columns and the value is `()`. A nullable column is an `Option`.
2. **Append.** `"events": {"words": "append"}` with `"outputs": {"s": {"words": [["w","text"]]}}`
   declares an output that the program does not. Each event is a row that the table keeps. The log
   forgets it after its commit. Key: a tuple of all columns, each an `Option`. Value: `()`.
3. A restart must not fetch the contents of a stream that is a table.

## Protocol

The manifest that the worker installs with `PUT /program` (409 means that other sinks are installed):

```
input state : ((int, List(int)), List(int));
input entry : ((int, List(int)), (List(int), List(int)));
input meta : ((List(int), List(int), List(int)), (List(int), List(int)));
input timer : ((int, List(int)), (List(int), List(int)));
output flink_state = (state | map((k, v) -> (k, ([0], v)))) + entry + timer;
output flink_timer = timer | map(((i, _), (s, b)) -> ((i, b), s));
output flink_entry = entry + timer | map(((i, k), (s, v)) -> ((i, k, s), v));
output flink_meta = meta;
```

`events: {state: keep, entry: keep, meta: keep, timer: keep, <sink>: append...}`, `clock: events`,
`queries: [flink_state, flink_entry, flink_timer, flink_meta]` and `outputs: {<schema>: {<sink>: [...]}}`.
The queries only keep arrangements in memory. State is not a table in SQL.

The first column is the number of a state. `meta` assigns it to a state of an operator in the commit
that first uses it, and never gives it to another. The key is the serialized Flink key. A row of
`state` is a value of keyed state without a namespace. A row of `entry` has a subkey as well: the
serialized namespace, followed by the serialized user key for a `MapState`, so each map entry has its
own row. `meta` has all else: the job's position, serializers, watermarks, generators, operator and
broadcast state. A row of `timer` has the key it fires for, the timer and the second it is due. Timers
have no order, since Flink promises none between equal deadlines.

Keys, values and the messages that have them are binary. `src/ddir-client/src/wire.rs` defines the
form, and both the host and the worker test the same bytes. Each value has only one form. So the host
compares and stores rows in the log, the state and its indexes without decoding them. The log is
`(text, bytea, bytea)` in SQL and not readable there. Manifests, statuses and holds are JSON.

Start of the worker:
1. `PUT /program`, then poll `GET /status` until it is `running` with an `upper` U. The last commit is
   L = U-1. If that is out of date, the first commit fails and the worker starts again.
2. `POST /query` reads `flink_meta` at L, and `flink_timer` for the seconds that have
   timers. This and nothing else is loaded at the start.
3. If it has a row for the job, resume with `GET /changes?inputs=a,b&from=L+1`. Otherwise this
   job is new: follow with `parts=true`, which has the contents first. A 410 on resuming is fatal. It
   must never lead to a fresh start.

Step, for each cut `{upper, changes}`: run the operators, then `POST /events` with
`{at: upper-1, after: L, events: [...]}`. The events are the changed state rows (`diff` -1 for the old
value and 1 for the new one), timers, watermarks, the job row and the sinks' rows. The commit is
atomic, and L becomes `upper-1`.

**A commit's time is the input position,** except in the chunks of a first snapshot, see below.
Materialize keeps the inputs readable from just before the least upper of the runtime's outputs. A commit that is later than the input it reflects would let that
input be compacted away before the worker has read it. So there is no commit that only fences, and a
cut whose `upper-1` is not later than L (possible for a new job only) waits for the next one. The
worker fails if the returned time is not `upper-1`.

A second worker is harmless: whichever commits second gets a 409, because `after` no longer matches.
After any failure, including a commit whose response is lost, the worker drops all it has in memory and
starts over. It never sends a payload again.

**Reads.** All reads during a step are at L, which only this worker moves. A 425 means that the runtime
still works on L, so the worker asks again after a few milliseconds. A 410 or 429 on a read makes the
worker start over.

```
input index : ((int, List(int)), (List(int), List(int)));
input wanted : ((int, List(int)), ());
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

Every cut commits, even an empty one, because the outputs are only readable as far as the clock.
Several cuts that wait can share a commit.

## Large snapshots, timers and grouped commits

- **The first snapshot is split.** The worker reads it in parts, sorts it on local disk and commits at
  most 64 chunks, the first at the snapshot's time T and each next one a millisecond later. The order
  is the same each time T is read, so the job row only has to say how many rows are done. T stays
  readable because the job's commits stay within 100 ms of it. Watermarks, timers and the clock wait
  for the last chunk, or rows would be late that are not late in one step. Readers can see the outputs
  fill up while this runs.
- **A later change is split only between input times.** The host joins changes that waited, and the
  worker takes them apart again at 50,000 rows or more. The rows of one time stay together, however
  many: a commit that covers some of them has no input position to resume from.
- **Timers are in the runtime,** indexed by the second they are due. The worker knows which seconds
  have timers and loads those that are due. Setting a timer again asks the runtime whether it exists,
  unless the worker still knows.
- **Broadcast and operator state** stay in the worker's memory, as in Flink. A step writes only the
  entries that changed.
- **Changes that wait are committed together,** up to 64 steps. Each step keeps its own time, clock and
  timers, and reads go through what the earlier ones changed.
- **Commits overlap with the next step.** One commit is in flight while the worker computes the next
  group. Reads stay at the last acknowledged time L, under the changes of both groups. Each commit asks
  the host to hold L. L only moves between steps, when no read is under way. If a commit fails, both
  groups are dropped and the worker starts over.
- **State is read ahead of the records that need it,** by up to six queries at once.
- **A filter answers for keys that a new job has never stored.** It only holds for state that this
  process has written from the start, so a restarted worker asks the runtime.

## Performance

`WindowSums` at parallelism 1, next to the same job on Flink 2.4.0 with exactly-once checkpoints on
local disk. The same shared machine with 16 cores, alternating runs. The runtime has 4 workers, local
disk and Postgres.

| | This runtime | Flink, RocksDB | Flink, state in memory |
|---|---|---|---|
| Backlog of new ids | 235,000 to 289,000 rows/s | 185,000 to 190,000 rows/s | about 1,000,000 rows/s |
| CPU time for 1M rows | 21 to 31 s | 13 s | |
| 1,000 rows/s, input to durable output, p50 | 35 to 37 ms | 173 ms | 14 ms |
| the same, p99 | 89 to 108 ms | 298 ms | 56 ms |

* Four runs here of 2M rows, and three with RocksDB of 6M. Here the worker had restarted on 4M to 14M
  ids of state, while Flink started from none.
* Flink's output is durable once a checkpoint completes. Latency is with checkpoints every 100 ms on
  RocksDB and every 10 ms in memory. With one every second, RocksDB takes 572 ms at p50. Throughput is
  with one every second.
* About 14 ms of the latency here is the write of the input table by Materialize.
* The numbers for state in memory and the CPU time of RocksDB are from an earlier session on the same
  machine.
* The host held 16M ids of state in 1.5 GiB of resident memory.

A first snapshot of 4M rows took 29 s. The worker used 1.0 GiB at most and the host 2.0 GiB.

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

Threads speed up user code and serialization only. With `WindowSums`, a commit of 200,000 rows takes
about 0.45 s and overlaps with the next step, so it limits the job to about 440,000 rows/s whatever the
number of threads. So, in this order:

1. Subtasks in one process. Compare 1, 2, 4 and 8 with a MiniCluster, and repeat the kill test.
2. Changing the parallelism, then several processes, if one is not enough.

A log for each partition would remove the single commit. It would also lose the consistent position of
the job as soon as there is a second `keyBy`, so it is not a general answer.

## Left to do

- One very large change, or very many timers due at once, still has to fit in the worker's memory.
- A new layout of the state needs a new runtime.
- A resumed read can fetch old rows that persist filters out, if compaction has merged everything up
  to the read's start into one batch. It did not happen with 2M rows of history.
- Idle channels, watermark alignment, async I/O, bounded inputs and custom
  operators are rejected when the job starts.
- The worker reaches into private fields of Flink 2.4.0, so an upgrade needs its tests.
- An mzcompose test that kills the host and the worker and compares the outputs with SQL.
- Older problems next to this change: following an input that has finished panics in `shard::follow`,
  and an output whose name has a comma cannot be followed by itself.
