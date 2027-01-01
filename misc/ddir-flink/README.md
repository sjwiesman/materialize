# Flink DataStream on ddir-host

This prototype runs one streaming job per DDIR runtime in a single JVM.
It targets Java 17 and uses Flink 2.4.0 internals, including reflective access
to heap state registries. Keep the Flink version pinned.

## Run the example

Give the runtime a table input named `events(id bigint, k text, v bigint, ts bigint)`.
Use non-null values and millisecond timestamps. Set `MZ_DDIR_RUNTIME_URL` to the
host's HTTP base URL and `MZ_DDIR_RUNTIME_TOKEN` to its bearer token.

```sh
mvn package -o
java -cp 'target/ddir-flink.jar:target/dependency/*' com.materialize.flink.Runner \
  --schema public --job job com.materialize.flink.WindowSums 4
```

The example takes the parallelism as its optional argument, defaulting to one.
Offline Maven requires the dependencies in the local repository.
The local MiniCluster and HTTP tests need loopback sockets.
After packaging, `docker build -t ddir-flink .` builds the same example.
Pass both environment variables to the container. Mount extra job jars in
`/app/jobs` and replace the default command with the runner options and main class.

[WindowSums](src/main/java/com/materialize/flink/WindowSums.java) drops repeated
IDs and writes each key's running count to `running(k, id, n)`. Five-second
event-time windows write `window_sums(k, window_end, total)`. Each source subtask
needs an event at least one second beyond the window end to advance the
watermark. An idle subtask can hold the window open.

### Idle windows

[IdleWindows](src/main/java/com/materialize/flink/IdleWindows.java) reads
`events` and `quiet` with the same schema on a fresh runtime. It takes the
window parallelism and the idle timeout in milliseconds. Each input has one
timestamp subtask. Use append-only rows with increasing event times on each
input. The job sums every row, including repeated IDs.

```sh
java -cp 'target/ddir-flink.jar:target/dependency/*' com.materialize.flink.Runner \
  com.materialize.flink.IdleWindows 4 3000
```

For a restart test, run the following in stages. Start with both rows present,
then insert the third row while the job is running.

```sql
INSERT INTO events VALUES (1, 'a', 2, 1000);
INSERT INTO quiet VALUES (2, 'a', 3, 2000);

INSERT INTO events VALUES (3, 'a', 7, 6000);
```

Wait until `window_sums` contains `('a', 5000, 5)`. Kill and restart the
worker at any point, optionally changing window parallelism. After the first
result is visible, resume the quiet input and let the other one go idle.

```sql
INSERT INTO quiet VALUES (4, 'a', 100, 3000), (5, 'a', 11, 7000);
INSERT INTO quiet VALUES (6, 'a', 0, 11000);
SELECT * FROM window_sums ORDER BY window_end;
```

Expect exactly `('a', 5000, 5)` and `('a', 10000, 18)` once the second window
closes. The returning row at 3000 belongs to a closed window and is dropped.
The row at 7000 still counts. The zero leaves the third window open.

### Async lookups

[AsyncLookups](src/main/java/com/materialize/flink/AsyncLookups.java) uses the
same input schema on a fresh runtime. Run it with parallelism, `ordered` or
`unordered`, median and maximum simulated delay in milliseconds, and the
fraction of calls that fail once (0 to 1). A failed call retries after 10 ms.

```sh
java -cp 'target/ddir-flink.jar:target/dependency/*' com.materialize.flink.Runner \
  com.materialize.flink.AsyncLookups 4 unordered 20 500 0.1
```

For append-only input with unique IDs, `enriched(id, k, answer)` should
eventually have one row per event with `answer = 2 * v`. The downstream
keyed operator writes `counted(k, id, n)` with consecutive counts starting
at one per key. Counts follow result arrival order.

### Async totals

[AsyncTotals](src/main/java/com/materialize/flink/AsyncTotals.java) uses
state v2 in a keyed flat map and a five-second window reduction. The argument
sets the parallelism of both keyed operators. Restart at another width to
move open windows, timers and per-ID counts.

```sh
java -cp 'target/ddir-flink.jar:target/dependency/*' com.materialize.flink.Runner \
  com.materialize.flink.AsyncTotals 4
```

Use append-only events, including duplicates. The source and timestamp
operator run at width one. Keep each timestamp no more than 1,000 ms behind
the largest sent so far across all keys. Finish with a zero-valued event on
a fresh key at least 1,000 ms beyond the last window end. Wait for the next
periodic watermark. These checks should return no rows. The final event
counts as an occurrence and its window stays open.

```sql
WITH counts AS (
  SELECT k, id, count(*) AS copies FROM events GROUP BY k, id
), expected AS (
  SELECT k, id, n FROM counts CROSS JOIN LATERAL generate_series(1, copies) AS g(n)
)
(SELECT * FROM expected EXCEPT ALL SELECT k, id, n FROM occurrences)
UNION ALL
(SELECT k, id, n FROM occurrences EXCEPT ALL SELECT * FROM expected);

WITH sums AS (
  SELECT k, (floor(ts / 5000.0)::bigint + 1) * 5000 AS window_end, sum(v) AS total
  FROM events GROUP BY 1, 2
), expected AS (
  SELECT * FROM sums WHERE window_end <= (SELECT max(ts) - 1000 FROM events)
)
(SELECT * FROM expected EXCEPT ALL SELECT k, window_end, total FROM window_sums)
UNION ALL
(SELECT k, window_end, total FROM window_sums EXCEPT ALL SELECT * FROM expected);
```

### CEP pairs

[CepPairs](src/main/java/com/materialize/flink/CepPairs.java) takes the keyed
operator parallelism. The source and timestamp operator each run at width one
so the disorder bound applies to the whole input. Restart with a different
parallelism to move partial matches and buffered events between subtasks.

```sh
java -cp 'target/ddir-flink.jar:target/dependency/*' com.materialize.flink.Runner \
  com.materialize.flink.CepPairs 4
```

Use append-only `events(id, k, v, ts)` with millisecond timestamps. Each
`v = 1` starts a match with every subsequent `v = 2` on the same key less
than five seconds later. The comparator sorts equal timestamps by `v`, then
`id`, so a start and end at the same timestamp match. Duplicates multiply.

For a kill test keep every timestamp within 1,000 ms of the largest timestamp
already sent, including on other keys. After the data, append one row with
`v = 0` and `ts` at least 1,001 ms past the maximum. Wait for the worker to
process that row and the next periodic watermark. This query should return
no rows. Both `EXCEPT ALL` operations preserve multiplicities.

```sql
WITH expected AS (
  SELECT a.k, a.id AS start_id, b.id AS end_id
  FROM events a JOIN events b ON a.k = b.k
  WHERE a.v = 1 AND b.v = 2
    AND b.ts >= a.ts AND b.ts < a.ts + 5000
)
(SELECT * FROM expected EXCEPT ALL SELECT k, start_id, end_id FROM pairs)
UNION ALL
(SELECT k, start_id, end_id FROM pairs EXCEPT ALL SELECT * FROM expected);
```

## Write a job

Use `StreamExecutionEnvironment.getExecutionEnvironment()` and end with
`env.execute()`. Arguments after the main class go to the job. Use
`new MzSource("events", new Column("id", "bigint")).stream(env)` and
`stream.sinkTo(new MzSink("ids", new Column("id", "bigint")))`.
Fields follow column order. Supported types are `text`, `bigint`, `integer`,
`boolean`, `double precision` and `bytea`. SQL NULL becomes Java null.

Set `env.setParallelism(P)` or set parallelism on individual operators.
The worker uses Flink's JobGraph widths. Subtasks at the same index reuse
one thread across stages. Each stage runs in parallel and exchanges records
in memory using Flink's partitioners. A union keeps the channels of each
input. Watermarks reach every connected channel, including empty ones.

The number of input frames is the largest source parallelism. Frame i
goes to source subtask i modulo its parallelism. By default the host hashes
the whole encoded row, which works without assuming any particular key.
Use `.by(F)` on MzSource to hash just the first F projected columns when
updates for one entity must stay in time order. WindowSums uses `.by(1)`
for the ID. Each source chooses its own F. Sources without a prefix use all
projected columns.

As in parallel Flink, records on different channels can interleave. A
downstream `keyBy` routes a key to one owner but cannot reconstruct a
total order across its inputs. Within one source subtask and timestamp
the worker orders by input name, optional source
`.orderBy("column")` with nulls first, then unsigned byte order of the
encoded key. Multiplicities produce repeated records. Retractions fail unless
the source opts into `.withDeletes()`. Sinks retract DELETE and UPDATE_BEFORE rows.

Assign stable UIDs to keyed, stateful, timestamp, process and multi-input
operators, including the consumer of a union. Keep channel order stable across
upgrades. Keep all mutable application state in Flink managed state. Use
stateless timestamp assigners and built-in or serializable watermark
generators. Key selectors must be pure because prefetch also calls them.

## Idle inputs

Use `WatermarkStrategy.withIdleness(timeout)` on
`assignTimestampsAndWatermarks` with a positive automatic watermark interval.
Give every downstream operator that receives statuses a stable UID, including
stateless maps. Without idleness an empty channel can block event time forever.

The worker runs stages in topological order. A timestamp operator with
idleness processes a step's records before its periodic check. Flink measures
inactivity in input-position time. The first check that sees no new activity
starts the timeout. A later check must exceed it. Idle tables normally tick
about once a second. Split snapshots hold statuses and watermarks until
the final chunk.

Each input port processes records, watermarks and statuses in channel order.
Flink takes the minimum over active, aligned channels. When all go idle,
the port flushes its highest watermark and goes idle. A channel returning
behind that watermark stays excluded until it catches up. Event time never
rewinds for late rows. An async wait stays active until queued calls and
buffered results have drained.

Restarts restore inactivity counters, deadlines, channel statuses and
watermarks. A timestamp stage that changes width starts active with a fresh
idle timeout. Repartitioned inputs start at the minimum saved port watermark
and receive the producers' current statuses before new data.

## Complex event processing

Use Flink's DataStream `CEP.pattern` and give the resulting operator a stable
UID. The worker includes `flink-cep` at the same version as Flink. Keyed
patterns rescale. Flink runs a pattern without `keyBy` on one subtask with
one shared history. The operator supports overlapping and negative patterns,
after-match skip strategies, `within`, timeout handlers and late side outputs.
Keep the pattern, stage names, key selector and serializers stable across
restarts. A compatible serializer cannot detect a changed pattern. There is
no migration from Flink savepoints or support for custom operators.

Event time is the default. Assign timestamps and watermarks upstream. CEP
buffers records until their timestamp is at or below the watermark. Records
arriving at or below that watermark go to `sideOutputLateData` if configured
and are otherwise dropped. Supply an `EventComparator` for deterministic ties
across channels. The default `within` interval excludes its upper boundary.
A timeout or a negative match can need a later watermark even on idle inputs.
Processing time uses the step clock. With a comparator, processing-time
events wait for the clock to advance so Flink can order the ties.

Partial matches, queued input, shared events and timers use the existing
keyed state and timer rows. Large overlaps can grow the number of matches
combinatorially. Bound the pattern and use a skip strategy where appropriate.
The automaton state for a key is one value. Each change retracts the old
value and inserts the new one. Flink also sorts the queued timestamps for
that key on a timer callback. Many distinct pending timestamps can make
these scans expensive.

Flink's shared buffer caches flush when each accessor closes. Set
`pipeline.cep.sharedbuffer.cache.event-slots` and
`pipeline.cep.sharedbuffer.cache.entry-slots` in the job configuration.
Zero forces immediate eviction. These limits are separate from `--cache-mb`.
The worker disables periodic cache statistics and fails the step on a
shared buffer write error. After a successful point read beyond the initial
prefetch, the worker fetches up to 4,097 rows once per cached shared buffer
map and key. This can reread the first 257 rows. Larger maps still use
point reads for missing entries.

## Async state

Use `enableAsyncState()` on keyed streams, connected keyed streams or interval
joins. Supported Flink operators include keyed flat map, reduce, process and
co-process (including declared functions), interval join and non-merging
windows with or without eviction. Event-time and processing-time timers
participate in the same step as their callbacks. Flink rejects merging
async windows, including session windows.

The worker runs Flink's synchronous adapter for keyed v2 value, list, map,
reducing and aggregating state. Both synchronous methods and state futures
work. Calls and callbacks run on the subtask thread and finish before the
step commits. A callback failure aborts the step. A cache miss can block
that thread, including a dependent lookup outside the prefetched part of a
map. `--async-drain` affects external I/O only.

Write portable jobs assuming per-key record order. A true async backend
can interleave different keys and defer callbacks. Express dependencies
with future chains and combinations. Avoid relying on immediate completion
or the order of independent callbacks.

You can switch async state on or off at restart. Match the function's state
API to the operator and keep the UID, key selection, descriptor names, state
kinds, namespaces and compatible serializers. The adapter uses the same
keyed rows and timer queues as classic state. The worker rejects v2 descriptors
with TTL because Flink 2.4 drops expiry during conversion.

The worker binds the async evictor's list to Flink's declared window
namespace. An unbound list shared across windows cannot be split back into
its original windows. Rebuild any job that used an unbound async evictor
from input. For standard sliding and tumbling windows wider than 1 ms,
the worker rejects a shared default namespace when it reads the affected
key. For 1 ms or custom windows it may be a valid namespace.

## Async I/O

Use `AsyncDataStream.orderedWait`, `unorderedWait` or their `WithRetry`
variants. Give each operator a stable UID and a positive timeout in
milliseconds. Use nonblocking functions, leave inputs and returned results
unchanged, and cancel outstanding requests and release resources in
`close()`. The worker does not wait for outstanding calls on shutdown.
Timeouts and retry delays use wall time. The lane runs their callbacks.
An unhandled timeout or terminal exception fails the worker.

A step commits without waiting for its calls. A result appears in the first
step after its call completes, so it takes the time of the call and up to one
tick, which is about a second with idle inputs. A read at T can miss results
for inputs through T. With `--async-drain` every live step waits for its calls,
so the outputs at T include the effects of all lookups through T, and one slow
call delays the whole job.

Capacity applies per subtask and includes queued watermarks. A full queue
blocks admission, which can stall the whole step in either mode.
Ordered mode also holds completed results behind earlier calls. Unordered
mode permits reordering between watermarks. Results keep their Flink event
timestamps. Split snapshots still become visible one chunk at a time.

Each commit saves un-emitted inputs and queued watermarks. Removing an
input and committing its downstream effects are atomic. DDIR effects are
exactly once. **External calls happen at least once** and may return
different answers on replay. Retry counts and timeout clocks restart on
recovery. Use idempotent services for external writes.

When an async I/O operator changes parallelism, the worker divides pending
records into contiguous ranges and queues each new subtask's restored
input watermark behind its range. This can delay watermarks. Even in
ordered mode, a newer record for a key can overtake a pending one after
rescaling.

## Program and recovery

Use a fresh runtime. The permanent manifest requires four Keep inputs.
Older manifests and job rows cannot be upgraded in place.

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

The event log holds durable state. The runtime indexes these four outputs
for queries. Only job sinks (Append) get SQL tables.

Each keyed state and timer queue has a positive integer ID. The worker
records the assignment under the operator UID and state name in `meta`
in the first commit that needs it. Assignments survive operator removal.
Progress, serializers, watermarks and operator state also live in `meta`.

The worker sends binary events and queries. One reader takes length-prefixed
frames from the change stream. Source threads decode the frames in parallel.
The coordinator checks the common upper and waits for every frame and subtask
through each step before committing. The worker gets column nullability
from `GET /inputs` because only nullable columns carry a sum lane.
Each serialized byte array is a DDIR `List(int)`. Nonempty arrays use
the raw byte form. See the [wire format](../../src/ddir-client/src/wire.rs).

Scalar state in the void namespace uses `state`. The program supplies
the serialized void namespace `[0]` in the shared index. Maps and
namespaced state use `entry`, with one row per subkey. Timer rows store
the serialized timer as the subkey and its one-second bucket as the value.
Keyed rows and timer buckets prefix the serialized key or bucket with a
two-byte Flink key group. A restart can change parallelism up to the saved
`maxParallelism`. Key groups move between owners without rewriting their rows.

On rescale, ordinary operator list entries are distributed round-robin.
On every restore, each subtask gets the concatenation of all union list
partitions. Snapshot only the contributions each subtask owns. Otherwise
the next restore includes repeated entries. Broadcast updates must produce
the same map on every subtask regardless of arrival order. The worker saves
one copy from subtask zero and restores it everywhere.

Each channel retains its watermark. When producers change width, their
successors start at the minimum on that edge. Built-in generators restart
from the minimum saved maximum timestamp on rescale. Custom serializable
generators can change width only if their saved bytes agree across subtasks.

Each live step runs with its own clock, timers and watermarks.
Processing time and v1 TTL use the step's input position. This is
`upper - 1` for the final part of a cut and the last row's time for
earlier parts. Waiting steps can share one atomic commit. Events
retain each step's time.

One background writer commits a group while the worker executes the next.
Each subtask thread encodes its own events. The writer streams a header,
one or more frames per thread and a trailer with the frame and event counts.
A thread starts a new frame before exceeding 4,096 input names. The writer
can send the header while encoders are running. Each commit names the previous
acknowledged position L and its ID and holds L under a worker-specific ID.
The worker reads at L and overlays both groups' changes, including deletions.
It advances L between steps and waits for success before sending another
commit. If input is idle it processes the reply immediately. Snapshot
chunks wait for acknowledgement individually.

Every attempt gets a fresh random ID. After a conflict or lost reply, the
worker checks `/status` once with a ten-second timeout. It accepts success
only for the same time and ID. Otherwise it restarts from durable progress.
The worker renews its hold every 20 seconds. Expired reads and holds
restart the worker. State queries retry
425 for up to two minutes. A 429 triggers recovery. A 410 on the input
stream, invalid events (422) and oversized bodies (413) are fatal.

Keep `--job` and the installed manifest stable. Incompatible serializers
and migrations fail recovery. `--allow-removed` leaves missing operators'
state and metadata in the host. Reusing their UIDs restores that state.

## Initial snapshot and disk use

By default the worker reads existing rows with `parts=true`. It sorts
50,000-row runs per frame under `java.io.tmpdir`, merges them and consolidates equal
rows before counting multiplicities. Allow roughly twice the snapshot's
encoded key and input-name size plus record framing on local disk. Files
are disposable and opened with delete-on-close. Recovery rebuilds them.
`--new-only` requires the host's timestamp oracle. Before reading inputs,
the worker commits an empty step at the later of `GET /now` and the tick
after the last commit. It follows inputs from the next tick, including
when it restarts before processing any rows.

A snapshot at T commits in chunks of `max(50000, ceil(rows / 64))` records.
Chunks become visible separately at T, T+1 and so on. Processing time
stays frozen and watermarks and timers wait until the last chunk of a
split snapshot. The job row records T, the commit time, records consumed,
chunk size, total, clock, per-source prefix lengths and a count for each frame.
After a crash the worker requests the same T, frame count and prefix
lengths, checks the total and skips each frame's committed prefix. If any
source subtask receives several frames, the worker merges the remaining
sorted runs before cutting chunks. Otherwise it reads the frames in parallel.
Changing parallelism cannot impose an order on rows already committed by
separate subtasks. When the snapshot ends the worker switches to the current
source layout at T+1. Keep the input ordering and job code fixed throughout
bootstrap. Before the first commit a retry can choose a newer snapshot.

The host must keep T readable through the last chunk, at most T+63.
The worker checks a 100 ms retention margin. Live input resumes at T+1
and accumulates until its cut can advance beyond the last commit.

## Limits

* A live cut that joined several input times runs as one step for each
  50,000 or more records, plus any remainder. It splits only between
  times. The rows of one time stay whole because a partial commit has
  no input position to resume from. Each frame must fit in a Java byte
  array (under 2 GiB). The current host accepts up to 1,024 input frames.
* Groups flush at 64 steps, 50,000 input records or about 8 MiB of event
  data, checked between steps. Allow space for a whole step, its queues,
  the pending commit and changed state from both groups. Snapshot chunk
  size grows above 3.2 million rows.
* `--cache-mb` sets an approximate keyed-state budget in MiB
  (default 256), divided evenly among subtask threads. Eviction follows successful commits. Zero evicts every
  bucket once its last use is acknowledged. A separate 2 MiB Bloom filter
  can reject misses after eviction for states created in this execution.
  Recovered states always consult the host on a miss.
* Stages read ahead one slice of 32,768 queued records while processing
  the current slice. A large first slice can start reading while upstream
  operators are still producing records. Reads finish within the step.
  Slices do not advance clocks or split commits.
  Each subtask thread runs up to six concurrent prefetches, with up to 8,192 keys each
  (1,024 if the batch includes maps or namespaced state). The worker splits
  batches to fit the host's 64 MiB query body limit. One encoded key and
  its query must fit in a single request.
  Initial prefetch stops at 257 rows per state and key. Larger groups use point
  reads for missing entries. Iteration, clear and checking an uncertain
  empty map can load a whole group. `applyToKeyedState` and `getKeys` scan
  the requested state. V1 TTL expires on access. Incremental cleanup is disabled.
* Recovery reads metadata and the distinct timer buckets. Operator lists
  and broadcast maps stay in memory. Due queues read concurrently and
  update their heaps on the worker thread. Each heap loads buckets through
  the current processing time or input watermark, including the rest of
  that second. A dense bucket or a large time jump can load many timers.
  An emptied future bucket may stay in the directory until due or restart.
* Use deterministic functions and keep mutable state in Flink. Split
  snapshots can differ from a single step for processing time, per-event
  watermarks and interleaving between input branches. Live cut boundaries
  can change on replay. Only DDIR writes participate in the commit.
  Checkpoint listeners are rejected because a lost commit reply can
  prevent notification. External effects, source throttling,
  bounded inputs and custom operators are outside the prototype.
  See [Plan](src/main/java/com/materialize/flink/Plan.java) for supported operators.
