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
`.orderBy("column")` with nulls first, then encoded key. Multiplicities
produce repeated records. Retractions fail unless the source opts into
`.withDeletes()`. Sinks retract DELETE and UPDATE_BEFORE rows.

Assign stable UIDs to keyed, stateful, timestamp, process and multi-input
operators, including the consumer of a union. Keep channel order stable across
upgrades. Keep all mutable application state in Flink managed state. Use
stateless timestamp assigners and bounded, monotonic or serializable watermark
generators. Async state uses Flink's synchronous adapter. The worker runs
stages in topological order. Each stage consumes copied records and watermarks
in arrival order and takes the minimum watermark across its input channels.
Key selectors must be pure because prefetch also calls them.

## Recovery and limits

The default first read includes existing rows. `--new-only` skips that snapshot.
Each advancing input cut sets processing time and TTL time to `upper - 1`.
Each commit includes the job position, state changes, timers, watermarks and
sink writes. A lost reply or competing commit causes a fresh start from the
host's durable position. Before the first commit a restart can select a newer
snapshot. A 410 on the input stream is fatal.

Recovery reads only `flink_meta` at the last durable time. This includes
serializers, timers, operator and broadcast state, and watermark progress.
The worker prefetches keyed rows for records and due timers at that same
position until the next commit. It compares touched values with their original
bytes to catch in-place changes. A query returning 425 waits up to two minutes.
A 410 or 429 on a query restarts the worker.

Inspect state in `flink_state(operator, name, key, subkey, value)`. Each map
entry has its own row. Prefetch stops at 257 rows per state and key. Larger
groups use point reads for missing entries. Iteration, clear and checking an
uncertain empty map can load the whole group. `applyToKeyedState` and
`getKeys` scan the requested state. TTL expires on access. Incremental
background cleanup is disabled.

`--cache-mb` sets an approximate shared keyed-state budget in MiB (default
256). Least recently used groups are evicted after each successful commit.
Zero evicts them all. Allow memory for the current step, queued records, timers
and other metadata in addition to this budget.

Keep `--job` and the installed manifest stable. Use a fresh runtime for a
different state layout. Incompatible serializers and migrations fail recovery.
`--allow-removed` leaves missing operators' state and metadata in the host.
Reusing their UIDs will restore that state.

Use deterministic functions. A replay with different cut boundaries may change
processing-time and periodic watermark behavior. Only DDIR sink writes participate
in the commit. External effects, arbitrary user fields, idle channels, source
throttling, bounded inputs, asynchronous I/O and custom operators are outside
the prototype. See [Plan](src/main/java/com/materialize/flink/Plan.java) for
accepted operators.
