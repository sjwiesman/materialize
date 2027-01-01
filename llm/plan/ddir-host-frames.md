# Parallel communication between a container and its DDIR host

A container talks to its host over one input stream, one commit at a time. Both ends handle each of
these on one thread. This plan makes all work that is proportional to rows parallel, and leaves one small
step that is not: the append that makes a commit durable. The protocol is for any container. Flink
(`misc/ddir-flink`) is one client of it, and the host knows nothing about key groups, subtasks or
operators. Breaking changes are fine. State stays in DDIR arrangements and persist.

## What limits us

Measured on 16 cores over loopback, with optimized builds.

| | |
|---|---|
| Transport | 2 GB/s on one connection, 4 to 6.5 GB/s on 2 to 8. A commit of 200,000 rows is 8 MB, or about 4 ms of its 450 ms. |
| Input stream | At 223,000 rows/s its connection keeps 65% of a thread busy, so it ends near 350,000 rows/s. Encoding, sorting and consolidating are most of that, fetching and decoding about 14%. |
| Commit of 400,000 events | Parsing 30 ms, checks and log 255 to 310 ms, dataflow 35 to 40 ms. More timely workers hardly change any of these. |
| Log batches of 1.6M events | 640, 340, 210 and 150 ms with 1, 2, 4 and 8 builders. One append of all the batches took 0.2 ms with consensus in memory. Postgres adds about 0.7 ms. |
| State reads by `/query` | 0.9M, 1.4M, 2.0M and 2.5M keys/s with 1, 2, 4 and 8 timely workers. |
| Host CPU | 12 to 14 s for 1M rows. Compaction by persist is 25% of it. |
| Worker CPU | About 10 s for 1M rows. |

So bytes are not the bottleneck. A row costs about 100 bytes in both directions together, so one connection
could carry 20M rows/s over loopback, and a network of 10 Gbit/s about 12M. The serial work at its ends is the
limit, and after that CPU: at today's cost of a row, both processes together use up 16 cores near 700,000
rows/s.

## Design: frames

Messages stay on one connection, and consist of frames. A frame can be encoded and decoded without the others,
so each end uses as many threads as it likes. A small message is one frame.

### Input

`GET /changes?inputs=..&from=..&frames=N&by=F`

- A cut is N frames and its `upper`. The client chooses N at each start. Without it there is one frame, as today.
- A row's frame follows from a hash of its canonical bytes: the whole key, or the first F fields that the client
  names. Each value has one encoding, so equal rows always meet in one frame. `wire.rs` defines the hash and test vectors.
- The host fetches and decodes each part once. It projects, encodes and routes the rows in parallel chunks, and
  each frame is then consolidated and sorted by itself.
- **Order.** Rows are in order of time, input, key and value within a frame, and have none between frames. Two rows
  that must be seen in order of time have to share a frame, so a client names the fields that identify a
  thing. A client that needs one order over everything merges the frames, which are sorted.
- A client commits a time only once every frame is processed through it. A fast frame must not take the
  commit past rows that another frame still has, because a restart would skip them.

### Commit

`POST /events` has a streamed body: a header, frames, and an end.

```
header = id, after, after_id, at, hold, wait
end    = the number of frames and of events
```

1. The header fixes the interval `[after+1, at+1)`. The host handles each frame when it arrives, in
   parallel: it checks the rows, and builds a persist batch of the log and the dataflow's columns. A client can
   start to send while it still computes. All of this is private to the request.
2. At the end, one commit at a time, the host checks the counts, and that the last commit is the one at `after` with the id
   `after_id`. It adds a batch of its own, which ends the previous commit's pulses. One
   `compare_and_append_batch` with the expected upper `after+1` appends everything.
3. Only after that succeeds does it replace the outstanding pulses, feed the dataflow and answer.

A body that stops before its end is not a commit. The host deletes its batches. There are no tickets, sessions
or parts that could be missing, late or counted twice.

- **Pipelining.** The next commit can stream on a second connection while the first is in flight, and names its
  id in `after_id`. If it ends first, it waits for the other outside of step 2. If another client took that
  position, the ids differ and the second one fails as well.
- **An id is random and new for each attempt,** also when a step is computed again after a failure. An id that
  follows from the position would let a commit follow one whose contents it never saw.
- **Time of events.** An event can have a time within the interval. Outside it is an error. A pulse ends one after its
  own time. Only pulses at `at` are left for the next commit to end.
- **Host clock.** Without `after` the host chooses the time, and its ticks can move the log while a body
  arrives. Such a commit is built at its end, as today. It is as atomic, and not as parallel.
- **The last id** is stored in the log with the last commit, and `/status` shows the last one with its time. That answers
  whether a commit with a lost response happened, unless somebody has committed since. Then the client has lost
  its position anyway and starts over from its state.

### Failures

| What dies, and when | What happens |
|---|---|
| The client before the end of a body | The request fails and the host deletes its batches. Nothing is visible. |
| The host before the append | The client starts over from the last commit. Batches stay behind as unused blobs. |
| The host between the append and the answer | The log has everything and the next host replays it. The client finds its id. |
| The host before the dataflow or outputs have it | The same, as today. |
| Another client or host at the same position | Whichever appends first wins. The other fails, and with it all that depends on it. |

Once a body has ended, its commit runs to completion even if the client goes away. A host whose append finds
another upper than expected stops, as today, and takes no further commit. A restart replays the log only up to
the upper that it found at its start.

A host deletes a batch only if it knows that its append did not happen and will not. It never deletes one
of another process. Taking over needs no step of its own: the next real commit decides. An empty commit to
fence others would pass over input that has not been read.

What a killed host leaves behind is bounded by the bodies in flight. We count it before we decide on a sweep.

### Limits

Until its end, a body holds columns, pulses and appended rows in memory. So there is a limit in bytes for each
body and for all of them, and a deadline. At the limit the host refuses the body, and the client tries again. An
error tells it if the body alone is too large. So a commit never waits for memory that its own successor holds.

### Repeatable results

A failed step leaves nothing durable. Its replay can see other cuts and another order between frames, and can so
reach another result that is as valid. Nobody has seen the first. This already holds for cuts today, where the
processing time of a Flink job is the `upper` of its cut. A client that commits a cut in pieces, as the first
snapshot of Flink does, must record its progress by frame and keep N and F until it is done. Parts come
in any order, so the client sorts all of a snapshot before it counts rows. A count then means the same after a
restart.

### Holds

A hold gets a name and an expiry, and the host keeps what the least of them needs. Today there is a single
one, so one client can give up what another still reads. A client takes a hold before it reads ahead, and renews
it while it uploads. A request for less than what is left fails. Holds only
cover the arrangements. Input history stays as long as outputs need it, as now.

### Who can commit

One client at a time decides the position of a runtime. Its containers can share the work, but one of them
commits. Independent programs with positions of their own need a runtime each, or use the host's clock,
as `test/ddir-container/app.py` does with unconditional pulses.

## Steps

Each is useful by itself. For each, the median latency of small steps, next to the commit before in alternating
runs, must not rise by more than 10%. The kill tests must pass, and must fail instead of skipping when their
database is missing. They cover a next commit that is prepared before the one before it is known, a
body that breaks off at each point, and a host that dies around its append. Each throughput test also
reports memory, compaction that is behind, and results for skewed keys and wide rows.

1. **Measure without a new protocol.** A synthetic client follows an input and commits kept and appended events in the
   mix of `WindowSums`, without other work. Inside the host, split the encoding of the input into chunks and the log into
   several batches, with the protocol as it is. This shows the gain before anything depends on it, how many parts
   a large change has, and how long fetching and decoding take.
   *Stop if* the log does not take less than half the time with four builders.
2. **Input frames.** Pass: 800,000 rows/s with 4 frames for a client that only decodes. By the figures above the
   limit is about 1M without overlap between fetching and encoding. If one part's decoding turns out to be the
   limit, split it by row group first.
3. **Commit frames.** Pass: 700,000 rows/s from input to durable log with the synthetic mix, for 60 s with a backlog
   that does not grow. Today's limit for the host alone is about 350,000.
4. **Flink in parallel.** Subtasks as threads of one process, one coordinator for the commit. Each subtask encodes its
   own frames. Pass: 450,000 rows/s with `WindowSums` at parallelism 4, which needs 10 to 11 of the 16 cores at today's
   cost, and correct outputs under kills while the parallelism changes from 1 to 4 to 2.
5. **Less CPU for appended rows.** Today such a row is in the log twice, as a pulse and its end, and then in its
   own shard. The log could refer to a batch of the output's shard instead, as `txn-wal` does. Pass: a fifth less host
   CPU with the mix. This needs a design of its own first: all batches of an interval have to be applied in one
   append, a committed batch belongs to the log and is never deleted by a process that lost a race, retractions
   go along with the next real commit, and followers of the output need a handoff without gaps.
   **Not built.** We measured the host without any log writes for appended rows, which is the most this can save:
   4.34 to 3.50 us of CPU per input row with 4 frames (19%), and 5.89 to 4.97 with 8 (16%). References,
   recovery and retractions would take some of that back.
6. **Only if measured as the limit:** direct reads at the timely worker that owns a key (`/query` ends near 2M keys/s),
   and several host processes.

### When one connection is not enough

That is with several containers that each commit a part, or beyond the bandwidth above. Then frames of one commit come over
several connections. This needs what one body gives for free: an identity for the attempt, a list of expected parts
including empty ones, and an expiry. We do not build it until something needs it.

The assumption most likely to be wrong: that what follows the decoding of a part is most of the input's cost
with real rows. Wide rows or JSON could shift that.

## Results

On a laptop with 16 cores, a host with 4 workers, and steps of 200,000 rows. Medians.

| What | Parallelism 1 | 2 | 4 |
|---|---|---|---|
| `WindowSums`, rows/s, new job | 341,000 | 416,000 | 466,000 |
| `WindowSums`, ms from input to durable output at 1,000 rows/s | 34 | | 32 |
| Synthetic client, rows/s from input to outputs | 490,000 | | 1,160,000 |

`WindowSums` gains little from 4 to 8. Its steps wait for the slowest subtask at each operator, for the host's
input and for the commit before. A restarted job does not know which keys are new and has to ask the host,
which was slower in the one run we made.

## Not now

Staging with tickets, shared memory, persist inside the container, complete state in the client, routing by a framework's
own hash, independent commits for parts of a job, and a fence inside persist.
