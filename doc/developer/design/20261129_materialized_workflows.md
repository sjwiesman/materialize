# Materialized workflows

- Associated:
  - Prototype: the `mz-agents` repository. Its execution model is
    `formal/MODEL.md`, its paper is `docs/papers/mz-agents.md`, and its wire
    protocols are `docs/protocol.md` (version 1, implemented) and
    `docs/protocol-v2.md` (version 2, draft).
  - Related designs:
    [Materialize SDK](20260706_materialize_sdk.md),
    [Unified cluster](20260915_unified_cluster.md),
    [Persist contract](20261016_persist_contract.md),
    [Prometheus sinks](20260708_prometheus_cluster_metrics.md),
    [Zero-downtime upgrades, milestone 1](20240531_zero_downtime_upgrades_milestone1.md).

## Summary

A materialized workflow is to actions what a materialized view is to query
results. A user writes an ordinary function that reads live data from
Materialize and declares the actions its decision calls for: issue a refund,
open a ticket, ask a model, ask a person. When the data it read changes, the
function decides again, and the system brings the actions in line with the new
decision. It places them, updates them, and undoes the ones whose reason went
away.

A prototype of this exists outside the database. It keeps its state in tables,
computes every decision in SQL views, and runs a separate process that
subscribes to those views, inserts rows, and calls user code over HTTP. This
document proposes making it part of Materialize:

1. The runtime becomes a catalog object, `WORKFLOW RUNTIME`, that runs in a
   cluster.
2. The decision logic stays SQL. The views the prototype generates are planned
   and rendered as one ordinary compute dataflow.
3. The runtime's state moves into one persist shard that only the runtime
   writes, with `compare_and_append` as its fence.
4. User code stays outside Materialize. Worker processes that the customer
   runs dial in, through balancerd, directly to the replica that hosts the
   runtime.

## The Problem

Customers use Materialize to keep a correct, current view of their business.
The next thing they want is to act on it: hold a payment when a delivery falls
short, page whoever is on call now, revoke access when a subscription lapses.
Today they build this themselves on `SUBSCRIBE`, and it is hard to get right.
Three requirements pull against each other.

- **Durability.** The process must survive restarts without losing progress.
- **Reactivity.** A decision made on facts that later change should be
  revisited, before it is acted on and, where it still matters, after.
- **Effects done once.** External writes are not transactional with the
  database. Each must happen at most once per intended write, and the system
  must know whether it happened.

The [Materialize SDK](20260706_materialize_sdk.md) design addresses correct
`SUBSCRIBE` consumption and custom sinks, and it puts exactly-once side effects
and coordination of parallel workers out of scope. This design is the
complement: a managed engine for the side effects.

The prototype shows the execution model works, and it also shows what an
external runtime cannot do well.

- **No fencing.** The model assumes one runtime at a time. Nothing enforces it.
  There is no standby and no failover, so nothing runs while the process is
  down.
- **SQL is the wrong interface for the runtime's own reads and writes.** Reads
  and writes cannot share a transaction, `mz_now()` is not allowed in a write,
  and a session cannot learn the timestamp its write committed at. The
  prototype works around each of these with reservation rows and with stamps
  that it reads before writing. Each workaround costs a round trip and a row.
- **Latency.** Each step costs two SQL commits (35 to 70 ms each in the
  prototype's measurements), a fresh read after a write (50 to 110 ms), and a
  subscription tick. Measured end to end it is roughly 0.3 to 0.5 s per step on
  the emulator.
- **Operations.** The customer runs and supervises one more stateful process,
  redeploys kill its subscriptions, and privileges are whatever its database
  role happens to have.
- **Networking.** The runtime calls user code over HTTP, so the user's code
  must be reachable from wherever the runtime runs.

## Success Criteria

- A user can create a workflow runtime with SQL, deploy a version of their code
  to workers they run, and see cases execute, with no process of ours for them
  to operate.
- At most one writer acts for a runtime at any time, enforced by the system.
  A replica failure or a zero-downtime upgrade neither loses a decision nor
  sends an effect twice outside the bounds the execution model already states.
- The execution model is unchanged. Every rule of `formal/MODEL.md` holds, the
  TLA+ specification still describes the system, and the prototype's engine
  tests pass against the native runtime.
- No user code and no user credentials for external systems run or live inside
  `environmentd` or `clusterd`.
- Workers need outbound network access to Materialize only.
- Which role may deploy, serve and operate a runtime is governed by RBAC.
- A step costs less than it does in the prototype. We set the target after
  measuring the first native build, and the prototype's 0.3 to 0.5 s is the
  baseline to beat.
- A customer can autoscale workers from a relation Materialize maintains.

## Out of Scope

- **Running user code in Materialize.** Not in `clusterd`, not as a sidecar,
  not as managed pods. See [Alternatives](#alternatives).
- **Changes to the execution model.** This document moves the runtime. It does
  not redesign what a run, an acceptance or the gate mean. Two simplifications
  the move enables are noted and deferred.
- **Conversational and low-latency agents.** The target stays back-office
  processes that run for minutes to days. Each awaited answer still costs a
  durable write and a pass through a dataflow.
- **Push transport to serverless targets** (Lambda, scale-to-zero services).
  The protocol allows for it. It is a follow-up.
- **Pricing and metering.**
- **SDKs in languages other than Python.** The protocol is language neutral and
  has conformance vectors, and other SDKs can follow.
- **A Console experience.** The relations it would need are in scope.

## Background: the execution model

Reviewers do not need the whole model to judge this design. They need this
much.

**Cases and runs.** A *workflow* is one function body. A *case* is one instance
of it, for example one support ticket. Cases usually come from the rows of a
relation: a row entering `open_tickets` starts a case, and the row leaving ends
it. A *run* is one execution of the body for one case, from its first line,
against one snapshot at one timestamp.

**Everything is a read of a key.** A row, a model's answer, a person's
approval, a timer and the outcome of an effect are all values of named keys. A
key with no value yet is read as absent, and the run stops there as `pending`.
The system records each run with the keys it read and the values it saw.

**Validation never stops.** A run stays valid while its recorded reads match
current values. When one stops matching, because data changed or an awaited
answer arrived, the body runs again from the top. Answers already recorded are
read back by key, so no model is called twice and no reviewer is asked twice.

**Declarations.** A run declares what its case wants: *effects* (external
writes), *children* (other cases) and *requests* (questions for a tool, a model
or a person). Nothing happens at the point of declaration. Views over the
recorded rows decide what is asked, started and sent.

**Acceptance and the gate.** A run is *accepted* when a later check finds it
still valid. Only an accepted run withdraws what it no longer declares. Effects
pass a *gate* one at a time per business key, with an `attempting` row written
before each send. A confirmed effect that no case owns any longer is undone by
the undo its author declared.

**Where the logic lives.** Which cases are due, which runs are stale, which
effects are admissible and which runs can be accepted are each a SQL view over
insert-only tables. "Which runs read a value that has since changed" is a join
between recorded reads and current values, and an incrementally maintained
view is exactly the index that join needs. Timers are `mz_now()` predicates in
those views, so a deadline is a row that appears at its instant.

**What the runtime does.** It makes no decisions. It watches six views and
moves rows.

| View | Runtime loop | Action |
|---|---|---|
| `due` | Invoker | Run a case's body on a worker, record the run |
| `open_calls` | Caller | Have a worker answer a tool or model call, record the result |
| `eligible` | Gate | Write `attempting`, have a worker perform the effect, record the outcome |
| `sealing` | Sealer | Recheck a run's scope, record the acceptance |
| `stay_changes` | Stays | Record that a case's row arrived, left or came back |
| `commit_due` | Gate | Send a commit obligation whose time has come |

The prototype has about 20 tables and about 95 views, of which 20 are
indexed. Five views use `WITH MUTUALLY RECURSIVE` and twelve use `mz_now()`.

## Solution Proposal

### Overview

```mermaid
flowchart TB
    subgraph customer[Customer environment]
        W1[Worker pool: invoke]
        W2[Worker pool: observe, act]
        APP[Application and operators]
    end
    subgraph mz[Materialize]
        BAL[balancerd]
        ENV[environmentd]
        subgraph replica[Active replica of the runtime's cluster]
            DF[Engine dataflow: generated SQL views]
            DRV[Driver]
            DF -->|agenda updates, peeks| DRV
        end
        J[(Journal shard)]
        IN[(Input tables)]
        UR[(User relations)]
    end
    W1 -->|stream| BAL
    W2 -->|stream| BAL
    BAL -->|relay| DRV
    W1 -.->|ticket| ENV
    APP -->|SQL: INSERT, SELECT| ENV
    ENV --> IN
    DRV -->|compare_and_append| J
    J --> DF
    IN --> DF
    UR --> DF
```

There are four parts.

1. **The catalog object.** `CREATE WORKFLOW RUNTIME` names a runtime, places it
   in a cluster, and owns everything below.
2. **The engine dataflow.** The runtime's views are generated from the deployed
   manifests, planned by the ordinary SQL pipeline, and rendered as one compute
   dataflow on every replica of the cluster.
3. **The driver.** A new component in `clusterd` that plays the prototype
   runtime's role. It consumes the agenda views in process, reads values from
   the dataflow's arrangements, appends to the journal, and serves workers. It
   is active on one replica at a time.
4. **Workers.** Customer-run processes that host user code, connect in, and
   receive tasks.

The sections below take them in turn, then cover failure, upgrades, security
and operations.

### SQL surface

```sql
CREATE WORKFLOW RUNTIME support IN CLUSTER workflows;

-- Deploy a code version. The manifest is JSON that the SDK generates from the
-- user's declarations: workflows, the relations and columns they read,
-- actions, observables.
ALTER WORKFLOW RUNTIME support ADD VERSION '42' (MANIFEST = '<json>');

-- Move cases to it.
ALTER WORKFLOW RUNTIME support SET ROLLOUT FOR order_exception
    (LIVE = '42', CANARY = '43', CANARY PERCENT = 5, DRAIN = true);

ALTER WORKFLOW RUNTIME support DROP VERSION '41';

GRANT USAGE ON WORKFLOW RUNTIME support TO support_workers;

DROP WORKFLOW RUNTIME support;
```

`SHOW WORKFLOW RUNTIMES` and `SHOW CREATE WORKFLOW RUNTIME` follow the usual
patterns.

**One new object type.** Workflows, actions and observables are not catalog
objects. They are declarations inside a version's manifest, because their
identity and schema come from user code and change with it. The runtime is the
unit that has a cluster, a gate and an owner. An action's business key is
admitted once across every workflow of a runtime, so the runtime is also the
unit of mutual exclusion.

**Relations.** Creating a runtime creates a schema of the same name, owned by
the runtime and dropped with it, holding three kinds of relation.

| Kind | Examples | Written by | How |
|---|---|---|---|
| Input tables | `facts` (start, event, stop), `approval_responses`, `pauses`, `conflict_resolutions`, `decisions` | Applications and operators | Ordinary `INSERT`, governed by table privileges |
| State views | `runs`, `intents`, `accepted`, `requests`, `results`, `outbox`, `seals`, `logs` | The driver | Views over the journal. Read only |
| Operational views | `cases`, `approvals`, `held`, `conflicts`, `stuck_effects`, `case_results` | Nobody | The generated views that users and operators read |

Starting a case, sending it an event, answering an approval and resolving a
conflict stay what they are in the prototype: an insert into an input table.
No new statements are needed, and the privilege that governs each is `INSERT`
on that table. The prototype keeps its engine in one schema for the same
reason of scoping, so this carries over directly.

**Dependencies.** A version's manifest names the relations its code reads. The
runtime depends on them like a materialized view depends on its inputs, with
the usual `DROP ... CASCADE` behavior. The runtime reads them with its owner's
privileges.

**Feature flag.** The statements are gated by a system parameter,
`enable_workflow_runtimes`. Its production default is a product decision.

### The engine dataflow

The prototype's main idea is that the engine is SQL, and its formal work (a
TLA+ specification and Lean proofs) is about that SQL. We keep it.

- The view templates and the generator that fills them from manifests move
  into a new crate, `mz-workflow`. Today the generator is Python
  (`mz_agents/runtime/schema.py`) and the templates are SQL files with markers.
  The templates move as they are.
- When a version is added or dropped, the coordinator regenerates the SQL from
  the manifests of every live version, plans and optimizes it as it would a
  user's views and indexes, and ships one dataflow description to the cluster.
  The views are catalog items in the runtime's schema, marked as system
  managed, so `EXPLAIN` and introspection work on them.
- The dataflow's inputs are the journal shard, the input tables and the user
  relations the manifests name. All are on the `EpochMilliseconds` timeline.
- The dataflow runs on every replica, like any index. A standby replica is
  therefore hydrated and ready to take over.

**Reading user relations.** The prototype turns every cell a live run reads
into a key and a `jsonb` value (`row:<relation>/<key>/<column>`), with one
`UNION ALL` arm per relation and column, semi-joined to the keys live runs
actually read. That keeps arranged state proportional to live reads, not to
the size of the user's tables. The same SQL is generated natively. The user
relations are imported like any dataflow input: through an index on the
runtime's cluster where one exists, otherwise from persist.

**Cost.** In the prototype a schema of 55 views hydrated in about 3 s on the
emulator, and resident state grows with live cases, not with history. The
dataflow is maintained even when no case is running. One stalled input holds
back the frontier of every view that joins it, which delays every decision
that depends on that view. That is inherent in deciding at a consistent
timestamp, and it is the same behavior the prototype has under strict
serializability.

**Changing versions.** Adding a version that reads a new relation or column
changes the generated SQL, so the dataflow is replaced. In the first
implementation the driver pauses, the new dataflow hydrates, and the driver
resumes. No state is lost, because all state is in persist. Hydrating the
replacement beside the running dataflow and cutting over is a follow-up.

### The journal

**One shard, one writer.** Every row the driver writes goes into a single
persist shard per runtime, the *journal*. Each of the prototype's
runtime-written tables (`runs`, `intents`, `accepted`, `declared`, `requests`,
`results`, `outbox`, `seals`, `stays`, `commitments`, `logs`) becomes a view
that selects its rows from the journal by a tag column.

The reason is atomicity. Recording a run writes rows to five tables that must
become visible together. Persist's unit of atomicity is the shard. Atomic
writes across shards are txn-wal's job, and only `environmentd` drives txn-wal
today. Writing a registered table shard from `clusterd` is undefined behavior
by txn-wal's own warning. A single shard gives the driver an atomic multi-table
write with one `compare_and_append` and no new machinery.

**The append is the fence.** `compare_and_append` succeeds only when the
caller's expected upper is the shard's upper, and it linearizes all writers. So
a driver that appends successfully has seen every row written before its own.
On activation a driver appends a `leader` row carrying a new epoch. Any driver
whose append fails with an upper mismatch reads forward, finds a higher epoch,
and stops. A deposed driver can therefore never record anything after its
successor's first write, whatever answers it still receives from workers. This
is the fence the prototype lacks.

**Stamps are write timestamps.** Each append happens at one timestamp `t`,
chosen as the larger of the shard's upper and the current wall clock, and moves
the upper to `t + 1`. Every row in the append carries `t` as its `at` stamp.
Three properties the prototype has to assume or work around then hold by
construction.

- Stamps are in commit order (the model's assumption H6), because one fenced
  writer assigns them from the shard's own upper.
- Two appends never share a stamp. The prototype tie-breaks rows written in the
  same millisecond.
- The driver knows the timestamp of its own write, so "recheck strictly after
  the record" means waiting for the dataflow's frontier to pass `t`.

**Group commit.** The driver batches the writes of all handlers that are ready
into one append. Within one append, no rule may need an order between two
rows. The prototype already serializes the handlers where order matters, one
per case for acceptance and one per business key at the gate, and each waits
for its write to be durable before its next step. The implementation must keep
that property, and the specification work below must confirm it.

**Keeping time moving.** The engine's views contain temporal filters and join
the journal with the input tables. If the journal's upper stood still, the
dataflow's frontier would too, and no timer would fire. The active driver
therefore advances the journal's upper at least once per tick (one second by
default, as sources do) with an empty append.

**Deletion and archiving.** The prototype's maintenance deletes rows no view
reads and moves the rows of finished cases to archive tables. Natively the
driver retracts those rows from the journal, so persist compaction reclaims
them and rehydration cost stays proportional to live state. Rows of archived
cases are first appended to a second shard, the *archive*, which no engine
view reads and which users can query. A crash between the two writes can leave
a row in both. The archive is keyed, so a reader can deduplicate.

**Input tables stay tables.** Applications write them with `INSERT`, through
the coordinator's group commit like any table. Their rows are stamped by the
writer as in the prototype. See [Open questions](#open-questions) for a
stricter alternative.

### The driver

The driver is the prototype's runtime, moved into `clusterd` and rewritten in
Rust. It lives in the `mz-workflow` crate and is hosted by the compute worker
loop. Its structure follows the prototype: six loops, each fed by one view,
each with bounded concurrency and one handler in flight per key.

**How it reads.** The prototype uses `SUBSCRIBE` for liveness and separate
point reads for every decision. The driver uses the in-process equivalents of
both, which compute already has.

- *Agenda updates.* A sink operator on each of the six agenda views delivers
  updates and frontier progress to the driver, as a subscribe sink would, with
  no SQL session in between. The sink routes all rows to one worker, as the
  [Prometheus sink](20260708_prometheus_cluster_metrics.md) does.
- *Point reads.* The driver looks keys up in the dataflow's index arrangements
  (`current`, `sealable`, `eligible`, `key_holders` and the others the
  prototype point-reads) at a timestamp it chooses, the way a peek does.

**An invocation.** For a due case the driver picks `read_at`, the newest
timestamp the `current` index is complete for, and holds back logical
compaction of the arrangements it reads at `read_at`. It sends a worker the
case's snapshot, answers the worker's requests for further keys at the same
`read_at`, and releases the hold when the worker answers. It verifies the
response, then records the run in the next journal append. If an input changed
in between, the recorded run is already stale when it lands, and the case is
due again. This is the prototype's behavior, minus two SQL transactions.

The hold is on arrangements in the replica's memory, and it is bounded: after
`max_hold` (5 s in the prototype) the driver abandons the invocation and
starts again at a fresh `read_at` with the keys learned so far. A slow worker
therefore cannot hold compaction back indefinitely.

**What does not change.** The Sealer's reserve, recheck and seal sequence, the
gate's `admitted`, recheck and `attempting` sequence, the retry and idempotency
rules, the periodic sweep for effects stuck in `attempting`, and maintenance
all move as they are. The first version is a port, so that the specification
and the prototype's tests keep describing it.

**Simplifications this enables, deferred.**

- *Reservations.* The prototype writes a reservation row, rechecks, then writes
  the real row, because two SQL writers could otherwise both pass a check.
  With one fenced writer, a driver that reads a view at a frontier covering the
  journal's upper `u` and then appends with expected upper `u` knows no journal
  write intervened. That is the critical section optimistic concurrency
  control asks for. It would remove a write and a pass through the dataflow
  from every acceptance and every admission. It changes the model, so it needs
  the specification updated and rechecked first.
- *Owners.* The prototype stamps rows with a per-process owner so several
  runtimes can coexist. The epoch replaces it.

### Workers and the protocol

User code runs in *workers*: processes the customer runs, built with the SDK,
that hold a long-lived connection to the driver and receive tasks. This is how
Temporal, LittleHorse, Zeebe and Inngest Connect work, and it removes the need
for any inbound networking into the customer's environment. The full
specification is `docs/protocol-v2.md` in the prototype repository, which moves
into this repository with the implementation. In outline:

- **Register.** A worker presents a ticket (below), the runtime version it was
  built for, a digest of that version's manifest, and which kinds of work it
  takes: `invoke`, `observe`, `act`. The driver refuses a digest that does not
  match the deployed version. A worker cannot change declarations by
  connecting.
- **Credits.** The worker grants credits per kind. The driver never has more
  tasks outstanding on a connection than credits granted. This is the worker's
  statement of capacity and the only flow control.
- **Tasks.** Each task has a lease, renewed by heartbeats, so a model call that
  takes minutes stays alive and one that hangs is reclaimed.
- **Invocation as a conversation.** When a body reads a key its snapshot lacks,
  the worker asks for it on the connection and the body waits. The prototype
  reruns the body from the top with a larger snapshot. The body still sees only
  values at one `read_at`, so the model is unaffected.
- **Loss.** A lost connection loses no decision. An invocation recorded
  nothing, so the case is still due. An observation is safe to repeat. An
  effect in flight follows the model's rule for a lost response: retry with the
  same idempotency key inside the action's window when the action is
  idempotent, otherwise mark it `unknown` for an operator. A worker that
  finished an effect but lost its connection may deliver the result when it
  reconnects within a grace period.
- **Payloads.** Requests and responses keep the version 1 JSON encoding
  exactly, including exact decimal text and the canonical hashing of
  identities. The driver recomputes every identity a worker reports and
  rejects a mismatch. The conformance vectors carry over, and the driver's Rust
  implementation of the hashing must pass them.

**Routing work.** A case's invocations go to workers registered for the version
its rollout assigns. Observations and effects go to any worker whose version
declares that name. Work with no eligible worker waits in its view. It is not
an error, and it is what the backlog relation counts.

### Networking: through balancerd, directly to the replica

Workers connect to the active replica. `environmentd` is not on the data path.
Its only role is to authenticate the worker and hand it a ticket.

```mermaid
sequenceDiagram
    participant W as Worker
    participant E as environmentd
    participant B as balancerd
    participant C as clusterd (active replica)
    W->>E: POST /api/workflows/tickets (authenticated as a role)
    E-->>W: ticket, hostname, expiry
    W->>B: TLS, SNI = runtime hostname
    B->>C: relay to the runtime's worker port
    W->>C: Register(ticket, version, digest, kinds)
    C-->>W: Registered
    loop
        W->>C: Credit
        C->>W: Task
        W->>C: Result
    end
```

This is new ground. Today balancerd routes only to `environmentd`, `clusterd`
has no externally reachable listener, no TLS and no authentication, and
`environmentd` validates tokens but issues none. The pieces we need:

1. **A worker listener in `clusterd`.** One new port per replica process,
   served only while a driver on that process is active.
2. **A stable address per runtime.** Replica service names include the replica
   and the deploy generation, so they change on failover and on upgrade. The
   controller maintains one service per runtime that points at the active
   replica's worker port and repoints it when the active replica changes. The
   orchestrator interface gains the call to do so.
3. **A route in balancerd.** Balancerd's HTTPS path already resolves a target
   from the SNI name, terminates TLS, optionally re-encrypts to the backend,
   and relays bytes without parsing them. We add a route class for runtime
   hostnames that resolves to the runtime's service. Its tenant extraction,
   which today assumes the target is `environmentd`, is extended for the new
   name.
4. **Tickets.** `environmentd` gains an endpoint that issues a short-lived
   signed ticket to an authenticated role that holds the privileges below. The
   ticket names the role, the runtime, the version and an expiry. The signing
   key is generated per runtime and stored as an internal secret, which
   `clusterd` reads through the secrets reader it already has for connections.
   The driver verifies the ticket at registration and again on renewal.
5. **Transport.** The protocol's messages are protobuf and frame over any
   ordered byte stream. Balancerd's relay does no HTTP/2 negotiation today, so
   gRPC would need ALPN support added on both hops. A WebSocket over HTTP/1.1
   passes through the existing relay unchanged and is also what survives
   corporate proxies. We propose WebSocket with binary protobuf frames for the
   first version. See [Open questions](#open-questions).

In the emulator and in self-managed deployments without balancerd, a worker
connects to the replica's worker port directly, with the same ticket.

### Single writer, failover and upgrades

**One active driver.** Every replica renders the engine dataflow, and one
replica's driver is active. The compute controller chooses it the way the
storage controller already schedules sinks and single-replica sources: the
replica with the lowest ID, moving only when that replica goes away. The
controller's choice provides liveness and stability. The journal's epoch
provides safety. If the controller is wrong, or two controllers disagree, the
epoch still admits one writer.

**Activation.** A newly active driver waits for its dataflow to reflect the
journal up to its upper, appends its `leader` row, and starts its loops. There
is no separate recovery path, as in the prototype: the views say what is due,
open, eligible and sealable. An effect whose `attempting` row has no outcome
is uncertain and follows the model's rule for one. Workers that were connected
to the old replica are disconnected, fetch nothing new, and reconnect to the
same hostname.

**Read-only mode.** During a zero-downtime upgrade the new generation's
replicas start read-only and hydrate. A driver is a writer and an actor on
external systems, so it does nothing while read-only: no appends, no listener,
no tasks. The compute protocol's per-collection `AllowWrites` for the journal
is what lets a driver activate. The old generation keeps serving until cutover.
At cutover the new driver's first append fences the old one. Effects the old
driver had in flight are resolved by the new one as after any failover.

**Effects across a failover.** The guarantee is the model's, unchanged: an
effect is sent again only with the same idempotency key and only inside the
window its action declares, and otherwise it becomes `unknown`. Failover does
not add a way to send twice. It does make the existing uncertain case more
frequent than "the one runtime crashed" did, which is why delivering a
finished effect's result on reconnect is part of the protocol.

### Security

- **No user code in Materialize.** `clusterd` holds persist credentials for the
  whole environment. Embedding user code there would let it bypass RBAC and
  corrupt any shard, and a user's crash or memory use would take the replica
  down. Workers hold their own credentials for models and external systems.
  Materialize never sees them.
- **Privileges.**

  | Operation | Privilege |
  |---|---|
  | Create a runtime | `CREATE` on the schema's database and on the cluster |
  | Add a version | Ownership of the runtime, and `SELECT` on every relation the manifest reads |
  | Serve as a worker | `USAGE` on the runtime, and `SELECT` on every relation the version's manifest reads |
  | Start cases, send events, answer approvals, operate | `INSERT` on the matching input table |
  | Read state | `SELECT` on the relation |

  A worker receives rows of the relations its workflows read. Requiring
  `SELECT` on them keeps registering as a worker from being a way around table
  privileges.
- **Revocation.** Tickets are short lived (15 minutes). The controller also
  tells the driver when a relevant privilege is revoked, and the driver closes
  connections whose ticket predates the revocation.
- **Surface.** The worker listener accepts only the protocol's messages, from
  holders of a valid ticket, and only on a replica with an active driver.

### Observability and autoscaling

New relations in `mz_internal`:

| Relation | Contents |
|---|---|
| `mz_workflow_runtimes` | Runtime, cluster, schema, active replica, epoch, status |
| `mz_workflow_versions` | Runtime, version, manifest digest, rollout state, cases assigned |
| `mz_workflow_workers` | Runtime, connection, role, version, kinds, credits, in-flight tasks, connected since |
| `mz_workflow_backlog` | Runtime, version, kind, actionable count, age of the oldest |
| `mz_workflow_runtime_statuses` | Status history, as sources and sinks have |

`mz_workflow_backlog` counts only work a worker could take now. It excludes
cases waiting on a future timer, work in retry backoff, and work held by a
pause, a conflict or an operator. Otherwise a failing downstream system would
grow the backlog and an autoscaler would add workers that can only fail
faster. Because Materialize speaks pgwire, a customer can point a standard
query-based autoscaler such as KEDA's PostgreSQL scaler at this relation with
no code from us. The same numbers are exported as Prometheus metrics.

The driver also exports metrics for append latency, agenda lag, invocations,
time holding a read timestamp, tasks by outcome, and protocol violations.
Tracing spans carry the invocation ID across the driver and the worker.

### Testing

- **The prototype's engine tests** run against the native runtime through the
  same SDK and are the acceptance suite for "the model is unchanged".
- **The specification.** The TLA+ model gains the fence and group commit: one
  writer per epoch, appends that carry several rows at one stamp, and a
  deposed writer that may still receive answers. TLC rechecks safety and
  liveness at the bounds used today.
- **Conformance.** The Rust hashing and verification must pass
  `docs/conformance/vectors.json`.
- **Failure injection** in mzcompose: kill the active replica while an effect
  is in flight, partition a worker, restart `environmentd`, and run a
  zero-downtime upgrade with cases in every state. Each asserts no effect is
  sent outside its declared window and no decision is lost.
- **Platform checks** for runtimes surviving restarts and upgrades, and a
  parallel-workload action that creates, alters and drops runtimes under
  concurrent DDL.
- **A test worker** driven from testdrive, so SQL-level tests can script a
  worker's answers.

### Delivery

| Phase | Scope | Exit |
|---|---|---|
| 1 | `mz-workflow` crate: view generator and templates. Catalog object, schema and input tables. Journal with epoch fence. Driver with all six loops. Worker listener reached directly, in the emulator. Single-replica clusters only. | The prototype's engine tests pass against it |
| 2 | Tickets, privileges, balancerd route and per-runtime service. `mz_internal` relations and metrics. Read-only mode. | Workers connect in a cloud environment. Upgrade tests pass |
| 3 | Multi-replica clusters with controller-driven activation and failover. | Failure-injection suite passes |
| 4 | Follow-ups: dataflow replacement without a pause, the reservation simplification, push transport, further SDKs. | |

The Python SDK's user-facing API does not change. Its HTTP endpoint is
replaced by the worker client.

## Minimal Viable Prototype

The `mz-agents` repository is the prototype. It runs against an unmodified
Materialize and includes ten example applications, a user guide, the TLA+
specification and Lean proofs, and comparisons of the same scenarios in
Temporal, Restate and DBOS.

What it validated:

- The execution model, including withdrawal and compensation, expressed
  entirely as SQL views that Materialize maintains.
- That an ordinary async function with no ordering rules and no versioning API
  is a workable programming model for this class of process.
- That a model-driven agent, LangChain, the OpenAI Agents SDK and MCP tools can
  run inside a body.

What it did not validate, and what this design therefore carries as risk:

- Anything about workers dialing in. Version 2 of the protocol is a draft with
  no implementation.
- Performance at scale. Its numbers are from the emulator, at hundreds of
  cases.
- Operation with more than one runtime, failover or upgrades.

A reasonable next prototype is phase 1 cut down to one loop: the journal, the
fence, and the Invoker against a hand-written worker, to measure the cost of a
step when the SQL session is gone.

## Alternatives

**Keep the runtime external and improve SQL.** Add what the prototype lacked:
a way to learn a write's commit timestamp, `mz_now()` in writes, a lease
primitive for fencing. Each is useful on its own. It leaves the customer
operating a stateful process, leaves the latency of SQL sessions in every
step, and leaves fencing to be assembled from parts by each client. It is the
right fallback if this design is judged too large.

**Embed user code in `clusterd`.** Python through an embedded interpreter is
ruled out by the security argument above and by its effect on Timely workers.
WebAssembly is a serious option for workflow bodies specifically: they are
pure, deterministic and need no network, which is what a sandbox with no
ambient authority provides, and embedding them would remove a network round
trip from every invocation. Python on WebAssembly is not yet mature enough to
build on. Bodies in WebAssembly remain a possible later addition beside
workers, not instead of them, since observables and actions need the network
and the customer's credentials.

**Run user code as sidecars or managed pods.** Hosting customer images in our
Kubernetes needs strong sandboxing and a supply-chain story, and it ties code
lifecycle to replica lifecycle. If we offer hosting later, it should be hosting
for workers that speak the same protocol.

**The runtime calls user code over HTTP (push).** This is the prototype's
shape and what Restate and Flink Stateful Functions do. It needs the user's
code to be reachable from the cluster, which for most customers means
PrivateLink or a public endpoint, and long calls fight HTTP and load-balancer
timeouts. Systems that started with push added an outbound path later. Push
remains valuable for serverless targets and is kept as a follow-up transport
for the same messages.

**Host the driver in `environmentd`.** Webhook sources set the precedent of
`environmentd` appending to persist, and it would need no new network path.
It puts every workflow step and every worker connection on the coordinator's
process, which runs against the direction of making `environmentd` smaller,
and it gives one process per environment the job of a horizontally placeable
workload.

**Route worker connections through `environmentd`.** Simpler networking, since
balancerd already routes there. It puts `environmentd` on the data path of
every task. Rejected in favor of the direct route.

**One shard per state table.** It keeps each table a plain collection. Persist
has no atomic write across shards, so recording a run could be observed
half-written, or would need a write-ahead log, which is txn-wal. Extending
txn-wal to a writer in `clusterd` is possible and much larger than a journal.

**Hand-written dataflows in place of generated SQL.** It might be faster. It
would discard the property that the engine is SQL one can read, explain and
check against a specification, and it would make every model change a Rust
change.

**Build on continual tasks.** They were the closest existing shape, a
cluster-hosted object that reads collections and writes a shard. They have
been removed from the product, so there is nothing to build on. Their removal
is a reason to be careful about the journal's feedback loop, where the
dataflow reads a shard its own driver writes.

## Open questions

1. **Naming.** This document uses `WORKFLOW RUNTIME`. The prototype says
   "materialized agents" and the protocol draft says `AGENT`. Product should
   choose before any syntax ships.
2. **Transport.** WebSocket as proposed, or gRPC with ALPN support added to
   balancerd and the worker listener? The protocol draft assumes gRPC and
   assumes balancerd passes TLS through, which it does not. The draft needs
   updating either way.
3. **Per-runtime service.** Is a controller-maintained service per runtime the
   right way to give balancerd a stable target, or should balancerd learn the
   active replica another way? How quickly does the route follow a failover?
4. **Stamps on input tables.** Client-written rows are stamped before they are
   written, so their stamps are not in commit order. The prototype tolerates
   this. A stricter design treats input tables as an inbox: the driver copies
   each new row into the journal with its own stamp, as it already does for
   `stay_changes`. That costs one append of latency per input. Is it needed?
5. **Group commit and row order.** Does any rule compare the order of two rows
   that could land in one append? The specification work must answer this
   before group commit is enabled.
6. **Journal encoding.** A tag plus a wide nullable row, or a tag plus one
   encoded column per table? This decides what filter pushdown the state views
   get and what schema evolution of the engine's tables looks like.
7. **Engine schema migrations.** A Materialize release may change the view
   templates or the journal's row shapes. How are existing runtimes migrated,
   and how does that interact with the dataflow replacement path?
8. **Compute or storage.** The driver is hosted by the compute worker loop
   because it needs the dataflow's arrangements. Scheduling one active
   instance is a storage-controller behavior today. With the
   [unified cluster](20260915_unified_cluster.md) the distinction narrows.
   Which controller owns activation?
9. **Isolation.** A runtime shares its cluster with whatever else is there.
   Should we require or recommend a dedicated cluster, and does the driver's
   async work need its own thread budget?
10. **Limits.** Maximum manifest size, relations per runtime, workers per
    runtime, and whether the hold of 5 s on a read timestamp is still the right
    bound when it holds back arrangement compaction on a replica.
11. **Schema ownership.** Is a runtime-owned schema acceptable to tools such as
    dbt and `mz-deploy`, or should the relations live beside the runtime with a
    name prefix, as a source's progress collection does?
12. **Where the SDK lives.** In this repository beside the protocol, or in its
    own, and how it relates to the packages the
    [Materialize SDK](20260706_materialize_sdk.md) design proposes.
