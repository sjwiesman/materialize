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
output flink_state = state + meta;
output flink_entry = state | map(((o, n, k), (s, v)) -> ((o, n, k, s), v));
output flink_meta = meta;
```

`events: {state: keep, meta: keep, <sink>: append...}`, `clock: events`,
`queries: [flink_state, flink_entry, flink_meta]` and
`outputs: {<schema>: {flink_state: [[operator,text],[name,text],[key,bytea],[subkey,bytea],[value,bytea]], <sink>: [...]}}`.
The state table lets SQL look at a job's state. The queries only keep arrangements in memory.

A row of `state` is a value of keyed state. The key is the serialized Flink key. The subkey is the
serialized namespace, followed by the serialized user key for a `MapState`, so each map entry has its
own row. `meta` has all else: the job's position, serializers, watermarks, generators, timers, operator
and broadcast state. Timers have the key they fire for in their rows and no order: Flink promises none
between equal deadlines.

Start of the worker:
1. `PUT /program`, then poll `GET /status` until it is `running` with an `upper` U. The last commit is
   L = U-1. If that is out of date, the first commit fails and the worker starts again.
2. `POST /query` reads `flink_meta` at L. This and nothing else is loaded at the start.
3. If it has a row for the job, resume with `GET /changes?inputs=a,b&from=L+1`. Otherwise this
   job is new: follow without `from`, whose first line has the contents. A 410 on resuming is fatal. It
   must never lead to a fresh start.

Step, for each line `{upper, changes}`: run the operators, then `POST /events` with
`{at: upper-1, after: L, events: [...]}`. The events are the changed state rows (`diff` -1 for the old
value and 1 for the new one), timers, watermarks, the job row and the sinks' rows. The commit is
atomic, and L becomes `upper-1`.

**A commit's time is the input position.** Materialize keeps the inputs readable from just before the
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

## Performance

Time of a step of `WindowSums`, cache of 256 MiB (and none), 4 host workers, local disk and Postgres:

| Step | 30,000 ids of state | 1,061,000 ids |
|---|---|---|
| 1 new id | 4.5 ms (8.0) | 4.5 ms (8.0) |
| 500 new ids | 28 ms (33) | 29 ms (34) |

A restarted worker reads 58 rows in either case. A step of 200,000 new rows takes 3.0 s, 1.8 s of which
is the commit.

What to do next, by what it saves. Where a number is measured, it comes from the codecs alone:

1. Decode events in batches in `Host::commit`. A decoder for each row takes 985 ms for 200,000 appended
   rows, and one for 512 rows takes 107 ms, with the same result. This helps every client of the host.
2. Encode the operator and state name of a row once, and build the text without a string for each byte.
   This saves about 60 ms and 400 MB of garbage for the same step.
3. Commit input lines that wait together in one request. Each keeps its own step, clock and timers, with
   `Event.at` for its time. Prefetch for all stages whose keys are known in one query.
4. Remember which keys of a new state do not exist, with a Bloom filter once the cache has evicted some.
   A deduplication mostly asks for keys that are not there.
5. A smaller cache entry. An id with one boolean takes 373 bytes, for hex text and a tree map each.

The first snapshot is one step, however large, and is in memory on both sides. Splitting it needs a way
to append parts to the log that only count once the last one is there.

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

- Timers are all in the worker's memory, and loaded at the start. Operator and broadcast state are too,
  and are rewritten as a whole by a step that uses them.
- A resumed read can fetch old rows that persist filters out, if compaction has merged everything up
  to the read's start into one batch. It did not happen with 2M rows of history.
- A byte takes one DDIR integer, and events are JSON text.
- Idle channels, watermark alignment, async I/O, bounded inputs and custom
  operators are rejected when the job starts.
- The worker reaches into private fields of Flink 2.4.0, so an upgrade needs its tests.
- An mzcompose test that kills the host and the worker and compares the outputs with SQL.
- Older problems next to this change: following an input that has finished panics in `shard::follow`,
  and an output whose name has a comma cannot be followed by itself.
