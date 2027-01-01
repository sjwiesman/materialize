# Flink DataStream on ddir-host

This prototype runs one streaming job at parallelism one per DDIR runtime.
It targets Java 17 and uses Flink 2.4.0 internals, including reflective access
to heap state registries. Keep the Flink version pinned.

## Run the example

Give the runtime a table input named `events(id bigint, k text, v bigint, ts bigint)`.
Use non-null values and millisecond timestamps. Set `MZ_DDIR_RUNTIME_URL` to the
host's HTTP base URL and `MZ_DDIR_RUNTIME_TOKEN` to its bearer token.

```sh
mvn package
java -cp 'target/ddir-flink.jar:target/dependency/*' com.materialize.flink.Runner \
  --schema public --job job com.materialize.flink.WindowSums
```

The Maven tests include a local MiniCluster that needs loopback sockets.
After packaging, `docker build -t ddir-flink .` builds the same example.
Pass both environment variables to the container. Mount extra job jars in
`/app/jobs` and replace the default command with the runner options and main class.

[WindowSums](src/main/java/com/materialize/flink/WindowSums.java) drops repeated
IDs and writes each key's running count to `running(k, id, n)`. Five-second
event-time windows write `window_sums(k, window_end, total)`. Send a later
event at least one second beyond the window end to advance the watermark.
An idle source does not finish the last window.

## Write a job

Use `StreamExecutionEnvironment.getExecutionEnvironment()` and end with
`env.execute()`. Arguments after the main class go to the job. Use
`new MzSource("events", new Column("id", "bigint")).stream(env)` and
`stream.sinkTo(new MzSink("ids", new Column("id", "bigint")))`.
Fields follow column order. Supported types are `text`, `bigint`, `integer`,
`boolean`, `double precision` and `bytea`. SQL NULL becomes Java null.

Within a timestamp the worker orders by input name, optional source
`.orderBy("column")` with nulls first, then unsigned byte order of the
encoded key. Multiplicities produce repeated records. Retractions fail unless
the source opts into `.withDeletes()`. Sinks retract DELETE and UPDATE_BEFORE rows.

Assign stable UIDs to keyed, stateful, timestamp, process and multi-input
operators, including the consumer of a union. Keep channel order stable across
upgrades. Keep all mutable application state in Flink managed state. Use
stateless timestamp assigners and bounded, monotonic or serializable watermark
generators. Async state uses Flink's synchronous adapter. The worker runs
stages in topological order. Each stage consumes records and watermarks
in arrival order and takes the minimum watermark across its input channels.
Key selectors must be pure because prefetch also calls them.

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

The worker sends binary events and queries and reads length-prefixed
binary change frames. The reader decodes the next frame into Flink rows
while the worker processes the current one. It gets column nullability
from `GET /inputs` because only nullable columns carry a sum lane.
Each serialized byte array is a DDIR `List(int)`. Nonempty arrays use
the raw byte form. See the [wire format](../../src/ddir-client/src/wire.rs).

Scalar state in the void namespace uses `state`. The program supplies
the serialized void namespace `[0]` in the shared index. Maps and
namespaced state use `entry`, with one row per subkey. Timer rows store
the serialized timer as the subkey and its one-second bucket as the value.

Each live step runs with its own clock, timers and watermarks.
Processing time and TTL use the step's input position. This is
`upper - 1` for the final part of a cut and the last row's time for
earlier parts. Waiting steps can share one atomic commit. Events
retain each step's time.

One background writer commits a group while the worker executes the next.
Each commit sets `after` and `hold` to the previous acknowledged time L.
The worker reads at L and overlays both groups' changes, including deletions.
It advances L between steps and waits for success before sending another
commit. If input is idle it processes the reply immediately. Snapshot
chunks wait for acknowledgement individually.

A lost reply or competing commit discards both groups in memory. Recovery
starts at durable progress. The host holds L for 60 seconds or until the
next hold. Expired reads and holds restart the worker. State queries retry
425 for up to two minutes and restart on 429. A 410 on the input stream
is fatal.

Keep `--job` and the installed manifest stable. Incompatible serializers
and migrations fail recovery. `--allow-removed` leaves missing operators'
state and metadata in the host. Reusing their UIDs restores that state.

## Initial snapshot and disk use

By default the worker reads existing rows with `parts=true`. It sorts
50,000-row runs under `java.io.tmpdir`, merges them and consolidates equal
rows before counting multiplicities. Allow roughly twice the snapshot's
encoded key and input-name size plus record framing on local disk. Files
are disposable and opened with delete-on-close. Recovery rebuilds them.
`--new-only` requires the host's timestamp oracle and starts after
`GET /now` without fetching existing rows.

A snapshot at T commits in chunks of `max(50000, ceil(rows / 64))` records.
Chunks become visible separately at T, T+1 and so on. Processing time
stays frozen and watermarks and timers wait until the last chunk of a
split snapshot. The job row records T, the commit time, records consumed,
chunk size, total and clock. After a crash the worker requests the same T,
checks the total and skips the committed prefix. Keep the input ordering
and job code fixed throughout bootstrap. Before the first commit a retry
can choose a newer snapshot.

The host must keep T readable through the last chunk, at most T+63.
The worker checks a 100 ms retention margin. Live input resumes at T+1
and accumulates until its cut can advance beyond the last commit.

## Limits

* A live cut that joined several input times runs as one step for each
  50,000 or more records, plus any remainder. It splits only between
  times. The rows of one time stay whole because a partial commit has
  no input position to resume from. Each frame must fit in a Java byte
  array (under 2 GiB).
* Groups flush at 64 steps, 50,000 input records or about 8 MiB of event
  data, checked between steps. Allow space for a whole step, its queues,
  the pending commit and changed state from both groups. Snapshot chunk
  size grows above 3.2 million rows.
* `--cache-mb` sets an approximate shared keyed-state budget in MiB
  (default 256). Eviction follows successful commits. Zero evicts every
  bucket once its last use is acknowledged. A separate 2 MiB Bloom filter
  can reject misses after eviction for states created in this execution.
  Recovered states always consult the host on a miss.
* Stages read ahead one slice of 32,768 queued records while processing
  the current slice. A large first slice can start reading while upstream
  operators are still producing records. Reads finish within the step.
  Slices do not advance clocks or split commits.
  Up to six prefetches run concurrently, with up to 8,192 keys each
  (1,024 if the batch includes maps or namespaced state).
  Prefetch stops at 257 rows per state and key. Larger groups use point
  reads for missing entries. Iteration, clear and checking an uncertain
  empty map can load a whole group. `applyToKeyedState` and `getKeys` scan
  the requested state. TTL expires on access. Incremental cleanup is disabled.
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
  prevent notification. External effects, idle channels, source throttling,
  bounded inputs, async I/O and custom operators are outside the prototype.
  See [Plan](src/main/java/com/materialize/flink/Plan.java) for supported operators.
