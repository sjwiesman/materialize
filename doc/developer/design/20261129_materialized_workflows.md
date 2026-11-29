# Materialized workflows

- Associated:
  - Related designs:
    [Materialize SDK](20260706_materialize_sdk.md),
    [Table from sources](20240625_source_versioning__table_from_sources.md),
    [Unified cluster](20260915_unified_cluster.md),
    [Persist contract](20261016_persist_contract.md),
    [Prometheus sinks](20260708_prometheus_cluster_metrics.md),
    [Zero-downtime upgrades, milestone 1](20240531_zero_downtime_upgrades_milestone1.md).
  - A prototype exists outside this repository. This document does not assume
    the reader has seen it. What it showed is in
    [Minimal Viable Prototype](#minimal-viable-prototype).

## Summary

A materialized view keeps a query's results current as its inputs change. A
materialized workflow keeps a set of *actions* current as the data behind a
decision changes.

A user writes an ordinary function. It reads live data from Materialize and
declares the actions its decision calls for: issue a refund, open a ticket, ask
a model, ask a person. Materialize runs the function, records what it read, and
carries out what it declared. When something it read changes, Materialize runs
it again and brings the actions in line with the new decision. It performs the
new ones, leaves alone the ones that still stand, and undoes the ones whose
reason went away.

This document proposes building that into Materialize as four parts:

1. **A catalog object**, `WORKFLOW RUNTIME`, that lives in a cluster.
2. **An engine written as differential dataflow programs**, which decides
   continuously what should run, what may be sent, what is settled and what can
   be forgotten.
3. **A journal**, one persist shard per runtime that only the runtime writes,
   with `compare_and_append` as its fence against a second writer.
4. **Workers**, processes the customer runs that host the user's code. They
   connect out to Materialize, through balancerd, directly to the cluster
   replica that hosts the runtime.

Users never query the journal. They create tables from a runtime, the way they
create tables from a source, to see its cases and effects and to send it
input.

## The Problem

Customers use Materialize to keep a correct, current picture of their
business. The next thing they want is to act on it: hold a payment when a
delivery falls short, page whoever is on call now, revoke access when a
subscription lapses, have a model triage an incident and route it. Today they
build this themselves on `SUBSCRIBE`, and it is hard to get right, because
three requirements pull against each other.

- **Durability.** A process that takes hours must survive restarts and
  redeploys without losing its place.
- **Reactivity.** A decision made on facts that later change should be
  revisited. Before it is acted on, that means not acting. After, it means
  undoing.
- **Effects done once.** A refund or an email cannot be rolled back, and it is
  not transactional with the database. Each must happen at most once per
  intended write, and the system must know whether it happened.

Existing durable-execution systems (Temporal, Restate and others) solve the
first requirement by recording a history and replaying code against it. That
leaves reactivity to the application: the code has to subscribe to changes,
decide what a change invalidates, and write its own compensation logic.

Materialize is in a position to do better, because "which decisions read a
value that has since changed" is a join between recorded reads and current
values, and keeping a join current is what Materialize does.

The [Materialize SDK](20260706_materialize_sdk.md) design covers correct
`SUBSCRIBE` consumption and custom sinks. It puts exactly-once side effects
and coordination across parallel workers out of scope. This design is the
complement.

## Success Criteria

- A user can create a runtime with SQL, deploy their code to workers they run,
  and see cases execute. There is no stateful process of ours for them to
  operate.
- When data a decision read changes, the decision is made again without the
  user writing any subscription or invalidation logic.
- An external effect is sent at most once per business key, or is marked as
  uncertain for an operator. This holds across replica failure and
  zero-downtime upgrades.
- At most one writer acts for a runtime at any time, enforced by the system.
- No user code and no user credentials for external systems run or live inside
  `environmentd` or `clusterd`.
- Workers need outbound network access to Materialize only.
- Users inspect and drive a runtime through ordinary tables with ordinary
  privileges. The runtime's internal state is not part of the user interface.
- State held by a runtime is proportional to its declared relations and its
  live work, not to its history, without a periodic job.
- A customer can autoscale workers from a relation Materialize maintains.

## Out of Scope

- **Running user code in Materialize.** Not in `clusterd`, not as a sidecar,
  not as managed pods. See [Alternatives](#alternatives).
- **Conversational and low-latency agents.** The target is back-office
  processes that run for minutes to days. Every awaited answer costs a durable
  write and a pass through a dataflow.
- **Pushing work to serverless targets** such as Lambda. The protocol allows
  for it. It is a follow-up.
- **SDKs in languages other than Python.** The protocol is language neutral.
- **Pricing and metering.**
- **A Console experience.** The tables it would read are in scope.

## Concepts

This section explains the execution model. The rest of the document builds on
these terms.

### What a user writes

```python
tickets  = View("tickets",  row=Ticket)       # relations the runtime declares,
payments = View("payments", row=Payment)      # referred to by alias

@workflow(cases=tickets)                      # one case per row of `tickets`
async def order_exception(ctx, ticket):
    payment = ctx.rows(payments)[ticket.order_id]
    if payment.open_chargeback:
        return Remedy(kind="reply_only")

    evidence = await ctx.observe(track_parcel, ticket.tracking_no)   # a tool call
    remedy = await ctx.observe(choose_remedy, ticket, evidence)      # a model call

    if remedy.kind == "refund":
        if remedy.amount_cents > 20_000:
            await ctx.approval("refund", show=remedy, queue="refunds")  # a person
        await ctx.act(refund, order_id=ticket.order_id,
                      amount_cents=remedy.amount_cents)                 # an effect
    return remedy
```

Nothing in this function says "when the chargeback flag changes, do this". If a
chargeback opens while the reviewer is deciding, the read of `open_chargeback`
no longer matches, the function runs again, returns `reply_only`, and the
approval request leaves the reviewer's queue. If the chargeback opens after the
refund was paid, the new decision no longer declares the refund, and the undo
that the `refund` action declares is sent.

### Terms

| Term | Meaning |
|---|---|
| **Workflow** | One function body, like `order_exception` above |
| **Case** | One instance of a workflow, identified by (workflow, case ID). Usually one per row of a *case relation*: the row entering starts the case and the row leaving ends it. A case can also be started explicitly, or by a parent case |
| **Run** | One execution of the body for one case, from its first line, against one snapshot at one timestamp |
| **Key** | A name for one readable value: a column of a row, the result of a call, a person's answer, a timer, the outcome of an effect |
| **Read** | A key a run looked at, recorded with the value it saw. A key with no value yet is read as *absent* |
| **Declaration** | Something a run states that its case wants: an *effect* (a write to an external system), a *request* (a question for a tool, a model or a person), or a *child* (another case) |
| **Action** | A named kind of effect, such as `refund`. It declares its *business key* (here `order_id`), whether it is idempotent, how to retry, and optionally its *undo* |
| **Observable** | A named tool or model call. It may be called more than once, so it must be safe to repeat |

### How a case progresses

1. **A run is a transaction over a snapshot.** The runtime picks a timestamp,
   gives the body the values of the keys it reads as of that timestamp, and
   executes the body from the top. When the body awaits a key that is absent
   (a model has not answered, a person has not approved), the run stops there
   as `pending`. Otherwise it returns (`done`) or raises (`failed`).
2. **The run is recorded** with every key it read, the value it saw, and
   everything it declared. Declaring does nothing by itself.
3. **Validation never stops.** A run is *valid* while every recorded read still
   matches the key's current value. When one stops matching, because a row
   changed or an awaited answer arrived, the case is *due* and the body runs
   again from the top. Answers already recorded are read back by key, so a
   model is not called twice and a reviewer is not asked twice.
4. **Acceptance.** A run is *accepted* when a check made strictly after it was
   recorded finds it still valid. Acceptance is what makes a decision count. A
   case *owns* what its runs declared, from its newest accepted run to its
   latest. Only an accepted run withdraws what it no longer declares. A run
   that is pending, failed or stale withdraws nothing: what it omits is *held*,
   neither sent nor undone, until the case decides.
5. **The gate.** Effects are the one declaration that cannot be taken back, so
   each passes a gate. An effect is *admissible* when its case's decision
   stands, it has been declared for the action's *settle window* (a delay that
   lets late inputs arrive), no other effect holds its business key, and it is
   not paused or over budget. The gate writes an `attempting` record before it
   sends, and then records the outcome.

   | Outcome | Next |
   |---|---|
   | `confirmed` | The effect happened. Its result becomes a key the body can read |
   | Refused, retryable | Tried again, up to the action's limit |
   | Refused, permanent | `failed` |
   | No answer, or an answer that cannot say | Sent again with the same idempotency key if the action is idempotent and its window is open. Otherwise `unknown`, which waits for an operator |

6. **Undo.** A confirmed effect that no case owns any longer is an *orphan*.
   Its action's undo is declared on its behalf and passes the same gate.
7. **Ending.** A case ends when its body returns a final result and that run is
   accepted, when its row leaves the case relation, or when it is stopped.

### What the model asks of user code

A body must be a function of what it reads. It may not read a clock, generate
randomness or perform I/O except through `ctx`. The SDK enforces what it can.
In exchange there is no rule about the order of commands and no versioning
API: a new version of the code simply runs the case again.

### Roles

- The **engine** computes every decision above: which cases are due, which runs
  are valid, what each case owns, which effects are admissible, which effects
  are orphans.
- The **driver** makes no decisions. It watches the engine's outputs and moves
  things: it has a worker run a body and records the run, has a worker answer a
  call and records the answer, sends an effect and records the outcome.
- **Workers** run user code and hold no state.

## Solution Proposal

### Architecture

```mermaid
flowchart TB
    subgraph customer[Customer environment]
        W1[Workers: bodies]
        W2[Workers: tools, models, actions]
        APP[Applications, reviewers, operators]
    end
    subgraph mz[Materialize]
        BAL[balancerd]
        ENV[environmentd]
        subgraph replica[Active replica of the runtime's cluster]
            ENG[Engine: differential dataflows]
            DRV[Driver]
            ENG -->|agenda, lookups| DRV
        end
        J[(Journal)]
        IN[(Input tables)]
        OUT[(Output tables)]
        UR[(User relations)]
    end
    W1 -->|connect| BAL
    W2 -->|connect| BAL
    BAL -->|relay| DRV
    W1 -.->|ticket| ENV
    APP -->|INSERT, SELECT| ENV
    ENV --> IN
    ENV --- OUT
    DRV -->|compare_and_append| J
    J --> ENG
    IN --> ENG
    UR --> ENG
    ENG -->|persist sinks| OUT
```

The data flows in a loop. The engine reads the journal, the input tables and
the user's relations, and computes an *agenda*: the work that should happen
now. The driver takes items from the agenda, involves a worker where user code
is needed, and appends what happened to the journal. The engine sees the new
records and updates the agenda.

### SQL surface

#### The runtime

```sql
CREATE WORKFLOW RUNTIME support
    IN CLUSTER workflows (
        RELATION tickets  FROM support.open_tickets   KEY (case_id),
        RELATION payments FROM payments.payment_state KEY (order_id)
    )
    WITH (RETENTION = '7 days');

ALTER WORKFLOW RUNTIME support
    ADD RELATION carriers FROM logistics.carriers KEY (carrier_id);
ALTER WORKFLOW RUNTIME support DROP RELATION carriers;

-- Deploy a code version. The SDK generates the manifest from the user's
-- declarations: workflows, the relation aliases and columns they read,
-- actions and observables with their policies.
ALTER WORKFLOW RUNTIME support ADD VERSION '42' (MANIFEST = '<json>');

-- Move cases to it, optionally a few at a time.
ALTER WORKFLOW RUNTIME support SET ROLLOUT FOR order_exception
    (LIVE = '42', CANARY = '43', CANARY PERCENT = 5);

ALTER WORKFLOW RUNTIME support DROP VERSION '41';
GRANT USAGE ON WORKFLOW RUNTIME support TO support_workers;
DROP WORKFLOW RUNTIME support CASCADE;
```

The runtime is the only new object type. Workflows, actions and observables
are declarations inside a version's manifest, not catalog objects, because
their identity and schema come from user code and change with it.

`RETENTION` is how long a finished case remains visible before the runtime
forgets it.

#### Relations

A `RELATION` clause declares one relation that user code may read.

| Part | Example | Meaning |
|---|---|---|
| Alias | `payments` | The name user code uses. It exists only inside the runtime. It is not a catalog object and cannot be queried |
| Target | `payments.payment_state` | A table, source table, materialized view, or a view indexed on the runtime's cluster. The runtime depends on it as a materialized view depends on its inputs, with the usual `DROP ... CASCADE` behavior |
| Key | `(order_id)` | The columns that identify one row |

Code uses a declared relation in two ways, and one declaration serves both.

- As a **case relation**, `@workflow(cases=tickets)`: one case per row, with
  the case ID taken from the key.
- As a **lookup**, `ctx.rows(payments)[order_id]`: the row with that key, or
  absent.

Relations are declared on the object, not in the manifest, for five reasons.

- *The catalog tracks dependencies.* Names are resolved once, at DDL time, so
  renames, cascades, `SHOW CREATE` and deployment tools behave as they do for
  any object. A name inside a manifest's JSON gets none of that.
- *Code cannot widen its own reach.* Lookups are how row contents are sent to
  workers. The owner declares what may be read. A version whose manifest reads
  an alias the runtime does not declare is refused at `ADD VERSION`, and the
  driver refuses a worker's request for a key outside the declared relations.
- *Deploys are predictable.* The engine is rendered again only when the set of
  relations changes. With the set on the object, `ADD VERSION` never restarts
  the engine, and the step that does is an explicit `ADD RELATION`.
- *Keys must be stated.* Materialize does not enforce keys and cannot infer
  one.
- *Code is decoupled from object names.* The same build runs against a staging
  runtime whose aliases point elsewhere.

What stays in code: which columns a lookup reads
(`ctx.rows(payments, fields=("open_chargeback",))`), since that decides what
counts as a read and changes with the code, and which keys, which are computed
per run. The SDK generates the `RELATION` clauses from the code's declarations,
so the two do not drift by hand.

Rules:

- A relation has one key. To look the same target up by another key, declare
  it again under another alias.
- If two rows of a target share a key, the runtime does not choose between
  them. The lookup is reported in the `attention` output and the cases that
  read it wait.
- The first version reads only targets that already exist as data, as listed
  above. Pointing a relation at a plain view is an
  [open question](#open-questions).
- `DROP RELATION` is refused while a live version's manifest reads the alias.

**Every relation is arranged by its key.** The runtime keeps each declared
relation arranged by its key, in memory on its cluster, as part of the engine.
The user creates no index for this. It is what makes a lookup fast: the driver
reads a row directly from the arrangement at the run's timestamp, and the
engine joins recorded reads against the same arrangement to notice when a row
changes.

The cost is memory proportional to the size of every declared relation, on
every replica of the cluster. That is the main input to sizing a runtime's
cluster, and it is a reason to declare a narrow materialized view in place of
a wide table. The arrangements appear in the existing arrangement-size
introspection relations, attributed to the runtime. Where an index on exactly
the key columns already exists on the cluster, the engine imports it instead
of building a second copy. This changes memory use only, not behavior.

#### One runtime, many workflows

A runtime holds many workflows, and an environment may have many runtimes.

Workflows that interact belong in one runtime:

- *The gate is per runtime.* An action's business key is admitted once across
  every workflow of a runtime. Two workflows that can both refund the same
  order are only safe from doing it twice if they share a gate.
- *Parents, children and undos* refer to cases of other workflows in the same
  runtime.
- *Each runtime has a fixed cost:* an engine, a journal, a driver and an append
  every tick. One per workflow would be wasteful.

Unrelated applications belong in separate runtimes:

- *Isolation.* A runtime is the unit of cluster placement, failure and engine
  restart. One team's `ADD RELATION` should not pause another team's cases.
- *Ownership and privileges.* Output tables cover every workflow of a runtime,
  so table privileges cannot separate two teams inside one.
- *Settings.* Retention, declared relations and worker access are per runtime.

The boundary has a consequence users must know: **deduplication stops at the
runtime.** Two runtimes that send the same action for the same business key do
not see each other. Actions that touch the same external resource belong in
one runtime.

The statements are gated by a system parameter, `enable_workflow_runtimes`.
Its production default is a product decision.

#### Tables from a runtime

Users see and drive a runtime through tables they create from it, following
the pattern of [`CREATE TABLE ... FROM SOURCE`](20240625_source_versioning__table_from_sources.md).

```sql
CREATE TABLE support_cases   FROM WORKFLOW RUNTIME support (REFERENCE cases);
CREATE TABLE support_waits   FROM WORKFLOW RUNTIME support (REFERENCE waits);

-- Typed by the user's own declarations.
CREATE TABLE refunds         FROM WORKFLOW RUNTIME support
    (REFERENCE effects FOR ACTION refund);
CREATE TABLE ticket_cases    FROM WORKFLOW RUNTIME support
    (REFERENCE cases FOR WORKFLOW order_exception);

-- An input.
CREATE TABLE support_answers FROM WORKFLOW RUNTIME support
    (REFERENCE approval_responses);
```

A reference names one relation the runtime offers. It is either an *output*,
which the runtime writes and users read, or an *input*, which users write with
`INSERT` and the runtime reads. A user creates only the tables they want, in
any schema, under any name, and grants privileges on each as on any table.

**Schemas are typed.** Three rules apply to every reference.

- *Every column has a SQL type.* Times are `timestamptz`, counts are integers,
  flags are `bool`. A column that holds one of a fixed set of values is `text`
  with the values documented, since Materialize has no enum type.
- *No column is a bag.* Where a value would be a list or a nested object, it is
  a relation of its own. What a case waits on is the `waits` reference, not a
  list column on `cases`.
- *User-shaped data gets the user's types.* A refund's arguments, a workflow's
  result and an event's payload differ per declaration, so they cannot be
  columns of a table that covers every declaration. They appear in a *typed
  reference*, `REFERENCE ... FOR ...`, whose extra columns come from that one
  declaration. Nothing is `jsonb` unless the user's own type is.

**General references** cover a whole runtime and have only system columns.

*Outputs.*

| Reference | One row per | Columns |
|---|---|---|
| `cases` | Case | `workflow text`, `case_id text`, `parent_workflow text`, `parent_case_id text`, `status text` (`running`, `waiting`, `finished`, `failed`, `stopped`), `code_version text`, `runs int8`, `started_at timestamptz`, `updated_at timestamptz`, `finished_at timestamptz`, `error_type text`, `error_message text` |
| `waits` | Thing a case is waiting on | `workflow text`, `case_id text`, `kind text` (`call`, `approval`, `timer`, `effect`, `child`, `event`, `row`), `subject text`, `since timestamptz`, `deadline timestamptz` |
| `runs` | Run of a retained case | `workflow text`, `case_id text`, `run int8`, `status text` (`done`, `pending`, `failed`), `reason text`, `read_at mz_timestamp`, `recorded_at timestamptz`, `valid bool`, `accepted bool`, `code_version text`, `error_type text`, `error_message text` |
| `reads` | Key read by a case's latest run | `workflow text`, `case_id text`, `kind text` (`row`, `call`, `approval`, `timer`, `effect`, `child`, `event`), `relation text`, `key text`, `column_name text`, `matches bool` |
| `effects` | Effect | `effect_id text`, `action text`, `state text` (`held`, `waiting`, `attempting`, `confirmed`, `failed`, `unknown`, `undone`), `hold_reason text`, `attempts int4`, `undo_of text`, `declared_at timestamptz`, `ready_at timestamptz`, `settled_at timestamptz`, `error_type text`, `error_message text` |
| `effect_declarers` | Case that declares an effect | `effect_id text`, `workflow text`, `case_id text`, `owned bool` |
| `calls` | Tool or model call | `call_id text`, `observable text`, `state text` (`open`, `answered`, `failed`), `attempts int4`, `asked_at timestamptz`, `answered_at timestamptz`, `expires_at timestamptz`, `error_type text`, `error_message text` |
| `approvals` | Open request to a person | `approval_id text`, `workflow text`, `case_id text`, `name text`, `queue text`, `asked_at timestamptz`, `deadline timestamptz` |
| `timers` | Pending deadline | `workflow text`, `case_id text`, `name text`, `fire_at timestamptz` |
| `attention` | Thing an operator must resolve | `kind text` (`unknown_effect`, `conflict`, `failed_undo`, `rejected_input`, `duplicate_key`), `workflow text`, `case_id text`, `action text`, `effect_id text`, `relation text`, `input_id text`, `message text`, `since timestamptz` |
| `logs` | Log line from a body | `workflow text`, `case_id text`, `run int8`, `level text`, `message text`, `logged_at timestamptz`, `fields jsonb` |

`logs.fields` is the one `jsonb` column. Log fields are free-form by nature.

*Inputs.* Every input row carries a caller-chosen `id text`. Rows with the same
`id` are one input, so a client can retry an `INSERT` safely.

| Reference | A row means | Columns besides `id` |
|---|---|---|
| `stops` | Stop a case | `workflow text`, `case_id text` |
| `approval_responses` | A person's answer | `approval_id text`, `outcome text` (`approved`, `rejected`), `note text`, `approver text` |
| `pauses` | Pause or resume an action | `action text`, `paused bool` |
| `conflict_resolutions` | Choose between two effects that want one business key | `action text`, `effect_id text` |
| `effect_decisions` | Settle an `unknown` effect | `effect_id text`, `choice text` (`done`, `reissue`, `abandon`), `note text` |

Each operator instruction is its own reference with its own columns. There is
no generic command table with a kind and a payload.

**Typed references** cover one declaration and add its fields as columns.

| Reference | Direction | System columns | Added columns |
|---|---|---|---|
| `cases FOR WORKFLOW w` | Output | As `cases`, without `workflow` | The case's input, prefixed `input_`. The workflow's result, prefixed `result_` |
| `effects FOR ACTION a` | Output | As `effects`, without `action` | The action's arguments, prefixed `arg_`. Its result, prefixed `result_` |
| `calls FOR OBSERVABLE o` | Output | As `calls`, without `observable` | Arguments, prefixed `arg_`. Result, prefixed `result_` |
| `approvals FOR APPROVAL w.name` | Output | As `approvals`, without `workflow` and `name` | What the reviewer is shown, prefixed `show_` |
| `starts FOR WORKFLOW w` | Input | `id`, `case_id` | The workflow's input, prefixed `input_` |
| `events FOR EVENT w.name` | Input | `id`, `case_id` | The event's payload, prefixed `payload_` |
| `effect_decisions FOR ACTION a` | Input | As `effect_decisions` | The result to record when the choice is `done`, prefixed `result_` |

For the example workflow, `refunds` above has this shape:

```
effect_id text, state text, hold_reason text, attempts int4, undo_of text,
declared_at timestamptz, ready_at timestamptz, settled_at timestamptz,
error_type text, error_message text,
arg_order_id text, arg_amount_cents int8,
result_provider_ref text
```

`starts` and `events` exist only as typed references, because a start's input
and an event's payload have no type outside one declaration.

**Where the types come from.** A version's manifest carries, for each workflow
input and result, action arguments and result, observable arguments and
result, approval and event, a list of columns with SQL types. The SDK derives
them from the code's type annotations.

| In user code | Column type |
|---|---|
| `str` | `text` |
| `int` | `int8` |
| `Decimal` | `numeric` |
| `float` | `float8` |
| `bool` | `bool` |
| `datetime` with a timezone | `timestamptz` |
| `date` | `date` |
| `UUID` | `uuid` |
| A list of one of the above | A list of that type |
| An optional value | The same type, nullable |
| A nested object, a union, or an untyped value | `jsonb` |

For a workflow whose cases come from a relation, the case's input columns take
their types from the relation's own columns.

The driver checks every value against its declared type when it records it. A
worker's answer whose arguments or result do not fit the declaration is
rejected like any other invalid answer, so a typed table never holds a value of
the wrong type.

**A table's schema is fixed when it is created.** It is taken from the
declaration in the version named with `VERSION`, or the live version by
default. This is the rule tables from sources follow.

- A later version that *adds* a field deploys normally. Existing tables do not
  show the field. Creating a new table does.
- A later version that *removes or retypes* a field some table has as a column
  is refused at `ADD VERSION`, with the tables named. The user drops those
  tables, or declares the changed action or workflow under a new name. This is
  how any dependency on a column behaves in the catalog.
- General references never change with user code.

**What this looks like in use.**

```sql
-- What is this ticket waiting on?
SELECT kind, subject, since FROM support_waits
WHERE workflow = 'order_exception' AND case_id = 'ticket-3';

-- Refunds over $200 that have not gone out, and why.
SELECT arg_order_id, arg_amount_cents, state, hold_reason FROM refunds
WHERE arg_amount_cents > 20000 AND state <> 'confirmed';

-- A reviewer answers.
INSERT INTO support_answers (id, approval_id, outcome, approver)
VALUES ('a-881', '9a8b7c', 'approved', 'ana');

-- Everything that needs an operator.
SELECT kind, action, effect_id, message FROM support_attention;
```

Output tables are ordinary persisted collections. They can be indexed, joined
with business data, used in materialized views and sunk to Kafka. The Python
SDK's client and a future Console are thin layers over the same tables.

An input the runtime cannot apply, such as an event for a case that does not
exist, appears in `attention` as a `rejected_input` with the reason.

**The journal is not a reference.** It is internal, its format is not stable,
and nothing above exposes it.

### The engine

The engine is a set of differential dataflow programs, written in Rust in a new
crate, `mz-workflow`, and rendered in the replica's Timely cluster. It is not
generated SQL and it does not go through the SQL planner.

**Why hand-written dataflows.** The engine's logic is fixed. It does not depend
on the user's code, only on configuration. Writing it directly gives us:

- *Typed data.* Reads and values are rows, compared natively, and user-shaped
  values are stored with the types their declarations give them. Nothing is
  encoded to `jsonb` to fit a generic key-and-value shape. This is also what
  lets output tables have typed columns.
- *Configuration as data.* Workflows, actions, budgets and rollouts are input
  collections of a fixed dataflow. Deploying a version adds rows. It does not
  re-plan or re-render the engine.
- *Control over state.* We choose every arrangement and share each one among
  all the operators and lookups that need it.
- *Operators SQL does not have,* such as stamping, and scheduling work at a
  future timestamp.
- *Stability.* An optimizer change cannot alter the engine's plan.

What this gives up is in [Alternatives](#alternatives).

**Inputs.**

| Input | Source |
|---|---|
| Journal | The runtime's journal shard |
| Input tables | The tables users created from input references |
| Configuration | Manifests and rollout settings, from the catalog |
| User relations | The runtime's declared relations, each arranged by its declared key |

All are on the `EpochMilliseconds` timeline.

**Programs.** The engine is organized as layers. Each reads only the layers
above it.

| Program | Computes | Notes |
|---|---|---|
| **Cases** | Which cases exist: rows of case relations, explicit starts, children of existing cases, and cases derived for undos | Recursive (`iterate`): a child exists while a case that declares it exists |
| **Ownership** | Each case's newest accepted run, its latest run, and the declarations it owns between them | |
| **Current values** | The current value of every key some live run reads | Row keys are a semi-join of the relations' key arrangements against live reads, so what the engine derives beyond those arrangements is proportional to what is read. Timer keys become present at their fire time |
| **Validity** | Which runs have a read that no longer matches | The join of recorded reads with current values |
| **Settlement** | Which runs and scopes can be accepted, and which cases are fully decided | Recursive: a parent is settled when its children are |
| **Gate** | Each effect's state, who holds each business key, conflicts, budgets, and which effects are admissible | Settle windows and budget windows are time-based |
| **Orphans** | Confirmed effects no case owns, and whether each undo may proceed | Recursive: an undo waits for every case that asked for its target |
| **Agenda** | The work for the driver, below | |
| **Retirement** | Journal records that no program can ever read again | See [continuous maintenance](#continuous-maintenance) |
| **Exports** | The output references | Rendered only for references that have tables |

**The agenda.** These collections are the engine's instructions to the driver.

| Agenda | An item means |
|---|---|
| `due` | Run this case's body |
| `open_calls` | This tool or model call has no answer |
| `acceptable` | This run or scope can be accepted |
| `eligible` | This effect is admissible and its business key is free |
| `commit_due` | A promised effect's time has come |
| `stay_changes` | A row entered, left or returned to a case relation |
| `inbox` | An input row has not been recorded yet |
| `retirable` | These journal records can be retracted |

**Time.** Deadlines, settle windows, budget windows and retention all depend on
time. The engine handles them the way Materialize's temporal filters do: a
record that becomes relevant at time `T` is introduced into the downstream
collection at timestamp `T`, so a timer firing is an ordinary update at its
instant. No scheduler process exists.

**Changing the set of relations.** `ADD RELATION` and `DROP RELATION` change
the dataflow's inputs. In the first implementation the driver pauses, the
engine is rendered again and hydrates from persist, and the driver resumes. No
state is lost. Rendering the replacement beside the running engine and cutting
over is a follow-up. Every other change, including adding a version, is data
and takes effect without a restart.

**Running on every replica.** The engine runs on every replica of the cluster,
like an index. A standby replica is therefore hydrated and can take over
without rebuilding state.

### The journal

**One shard, one writer.** Everything the driver records goes into a single
persist shard per runtime. Each record has a kind: run, read, declaration,
acceptance, request, result, effect transition, stay, ingested input, log,
leader.

One shard, because recording a run writes its reads and its declarations with
it, and they must become visible together. Persist's unit of atomicity is the
shard. Atomic writes across shards are txn-wal's job, only `environmentd`
drives txn-wal, and writing a table's shard from `clusterd` is undefined
behavior by txn-wal's own warning. A single shard gives the driver an atomic
write of any mix of records with one `compare_and_append`.

**The append is the fence.** `compare_and_append` succeeds only when the
caller's expected upper equals the shard's upper, and it linearizes all
writers. A driver whose append succeeds has therefore seen every record written
before its own. When a driver becomes active it appends a `leader` record with
a new epoch. A driver whose append fails reads forward, finds a higher epoch
than its own, and stops. A deposed driver can never record anything after its
successor's first write, whatever answers it still receives from workers.

**Stamps are write timestamps.** Each append happens at one timestamp, the
larger of the shard's upper and the wall clock, and advances the upper past it.
Every record in the append carries that timestamp as its stamp. Three useful
properties follow.

- Stamps are in commit order, because one fenced writer takes them from the
  shard's own upper.
- Two appends never share a stamp.
- The driver knows the timestamp of its own write. "Check strictly after it was
  recorded" means waiting for the engine's frontier to pass that timestamp.

**Group commit.** The driver batches whatever its handlers have ready into one
append. No rule may depend on an order between two records of one append. The
driver enforces this by running at most one handler per case for acceptance and
one per business key at the gate, each waiting for its write to be durable
before its next step.

**Keeping time moving.** The engine's frontier cannot pass the journal's upper.
If the upper stood still, no timer would fire and no input would be seen. The
active driver advances it at least once per tick, one second by default, with
an empty append, as sources do.

**Inputs enter through the journal.** An input row written by a user has no
trustworthy stamp: the engine could see when it arrived, but that knowledge
would be lost when a replica rehydrates. The `inbox` agenda lists input rows
not yet recorded, and the driver appends an *ingested input* record for each.
The engine's rules read the ingested record, with its stamp, never the input
table directly. This gives inputs commit-ordered stamps, makes `id` the
deduplication key, and is where an input is validated and possibly rejected. It
costs one append of delay per input.

### Continuous maintenance

Without maintenance the journal would grow with history. The engine computes
what can be forgotten as one more dataflow, so there is no periodic job and no
pause.

The **retirement** program derives the set of journal records that no program
can ever read again:

- records of a run that a later run of the same case has superseded and that no
  owned declaration depends on,
- a result that a newer result for the same call has replaced,
- reads of a part of a case whose outcome is fixed,
- every record of a case that has ended, is fully decided (no effect in flight,
  no undo outstanding, all children ended), and whose retention has elapsed.

The driver takes items from the `retirable` agenda and retracts those records
in its ordinary appends, at a bounded rate. Persist compaction then reclaims
the space, and the engine's own arrangements shrink as the retractions flow
through.

Two properties make this safe.

- *Retirability is monotone.* Once a record is retirable it stays retirable, so
  a retraction computed at one timestamp is still correct when it is written
  later. The implementation must uphold this for every rule above, and tests
  must check it.
- *Retraction goes through the fence.* Only the active driver retracts.

One thing is kept on purpose. A confirmed effect leaves a single small record
for its business key after everything else about it is retired, so the same
effect can never be admitted twice. See [Open questions](#open-questions).

Output tables follow the same retention: a finished case's rows are retracted
from `cases`, `runs` and the others when the case is retired. Users who want
history for longer keep it the way they keep any history in Materialize, with a
sink or their own table.

### Output tables

Each output reference is a collection the engine derives from the journal and
its other inputs. For each reference that has at least one table, the engine
renders an export that writes the collection to the table's shard with the
self-correcting persist sink that materialized views use.

- Exports are deterministic functions of persisted inputs at each timestamp. So
  every replica may write them, concurrent writers converge as they do for
  materialized views, and two output tables read at one timestamp are
  consistent with each other.
- An export is a small dataflow that imports the engine's arrangements. Creating
  or dropping a table adds or removes one without touching the engine.
- Exports obey read-only mode like any persist sink.

Information about connected workers is not deterministic, so it is not an
output reference. It is in `mz_internal`. See
[Observability](#observability-and-autoscaling).

### The driver

The driver is a component of `clusterd`, in the `mz-workflow` crate, hosted
beside the engine. It runs one loop per agenda, each with bounded concurrency
and at most one handler in flight per key.

**How it reads.** The driver uses the engine in two ways.

- *Agenda updates* arrive in process with frontier progress, the way a
  subscribe sink delivers them, routed to one worker thread.
- *Lookups* read the engine's arrangements at a timestamp the driver chooses.
  The Timely worker that owns a key answers, the way peeks are served.

Agenda updates are for liveness only. A handler takes each decision from a
lookup of its own, so a stale agenda item causes no write.

**Running a body.**

1. The driver picks `read_at`, the newest timestamp the engine is complete for,
   and holds back compaction of the arrangements it will read at `read_at`.
2. It sends a worker the case, the reason it is due, and a snapshot: the values
   at `read_at` of the keys the case's previous run read. Row values come from
   the relations' key arrangements.
3. The body runs. When it reads a key the snapshot lacks, the worker asks for
   it, the driver looks it up at the same `read_at`, and the body continues.
   The driver refuses a key in a relation the runtime does not declare or the
   worker's version does not list.
4. The worker answers with the outcome, the keys the body read, and what it
   declared. It does not send back values. The driver records the values it
   sent, so the journal holds exactly what the engine held.
5. The driver verifies the answer (below), releases the hold, and records the
   run in its next append.

If an input changed between `read_at` and the append, the recorded read
already fails to match. The run lands stale and the case is due again. The
window does not need closing.

The hold is on arrangements in the replica's memory, and it is bounded. After a
limit (5 s by default) the driver abandons the invocation and starts again at a
fresh `read_at` with the keys learned so far.

**Verification.** A worker computes the identity of each call, effect and part
of a case it declares, as a hash over canonical JSON (RFC 8785), because only
user code sees their full content. The driver recomputes each identity from
the answer and rejects a mismatch. It also rejects an answer that claims to
have read a key the driver never sent, and an answer whose arguments, result
or output do not fit the types the version's manifest declares. A rejected
answer records nothing.

**Answering calls.** For an open call the driver has a worker run the
observable, retries by the observable's policy, and records the result or the
final error. A model runs inside the worker, so Materialize holds no model
credentials.

**Accepting.** For an acceptable run the driver waits for the engine's frontier
to pass the run's stamp, looks up whether it is still acceptable, and records
the acceptance.

**The gate.** For an eligible effect the handler of its business key looks up
that it is still admissible, records `attempting`, and only after that record
is durable sends the effect to a worker. It then records the outcome by the
table in [Concepts](#how-a-case-progresses). A periodic sweep finds effects
left in `attempting` with no handler, which is what a crash leaves, and treats
each as an unanswered send.

**Ingesting and retiring** are the two loops described under the journal and
maintenance.

**Recovery.** The driver has no recovery path of its own. After a restart or a
failover the agenda says what is due, open, acceptable and eligible. An
invocation that was in flight recorded nothing, so its case is still due. A
call that was in flight is still open.

### Workers and the protocol

A **worker** is a process the customer runs, built with the SDK, hosting the
bodies, observables and actions of one code version. It opens a long-lived
connection to the driver and receives tasks. Temporal, LittleHorse, Zeebe and
Inngest Connect work this way. It means no inbound networking into the
customer's environment, natural backpressure, and scaling by adding processes.

**Messages.**

| Direction | Message | Purpose |
|---|---|---|
| Worker → driver | `Register` | First message: ticket, code version, digest of that version's manifest, kinds of work taken (`invoke`, `observe`, `act`) |
| Driver → worker | `Registered` or `Refused` | Accept, or refuse with a reason: bad ticket, unknown version, digest mismatch, not the active replica, read-only |
| Worker → driver | `Credit` | Grant capacity for N more tasks of a kind |
| Driver → worker | `Task` | One unit of work with a deadline: run a body, run an observable, or perform an effect |
| Worker → driver | `Need` | A running body read keys its snapshot lacks |
| Driver → worker | `Values` | Those keys' values at the task's `read_at` |
| Worker → driver | `Heartbeat` | The task is still making progress. Renews its lease |
| Worker → driver | `Result` | The task's outcome |
| Driver → worker | `Cancel` | Stop a body or an observation. Never an effect |
| Either | `Drain`, `Closing` | Stop taking work, finish what is in flight, close |

**Rules.**

- *Declarations are fixed by DDL.* A worker proves with the digest that it was
  built against the deployed version. It cannot change declarations by
  connecting.
- *Credits bound work.* The driver never has more tasks outstanding on a
  connection than the worker granted. This is the worker's statement of
  capacity and the only flow control.
- *Leases.* A task whose lease lapses is treated as lost, whether or not the
  connection is open. A model call that takes minutes heartbeats and lives. One
  that hangs is reclaimed.
- *Routing.* A case's body goes to a worker registered for the version its
  rollout assigns. An observable or action goes to any worker whose version
  declares it. Work with no eligible worker waits. That is not an error, and it
  is what the backlog relation counts.
- *Payloads* are JSON inside a binary envelope. Numbers keep their exact
  decimal text end to end, so a `numeric` loses no digits.

**When a connection is lost.**

| In flight | What the driver does |
|---|---|
| A body | Nothing was recorded. The case is still due and goes to another worker |
| An observation | It is safe to repeat. Counted as a failed attempt and sent again |
| An effect | Waits a short grace period. A worker that finished the effect but lost its connection may deliver the result when it reconnects. After that it is an unanswered send, handled by the gate's table |

The protocol's full specification, with message schemas and conformance
vectors for the identity hashes, is a deliverable of this work and lives beside
the `mz-workflow` crate.

### Networking: through balancerd, directly to the replica

Workers connect to the active replica. `environmentd` is not on the data path.
Its only role is to authenticate a worker and hand it a ticket.

```mermaid
sequenceDiagram
    participant W as Worker
    participant E as environmentd
    participant B as balancerd
    participant C as clusterd (active replica)
    W->>E: Request a ticket (authenticated as a role)
    E-->>W: ticket, hostname, expiry
    W->>B: TLS, SNI = the runtime's hostname
    B->>C: relay to the worker port
    W->>C: Register(ticket, version, digest, kinds)
    C-->>W: Registered
    loop
        W->>C: Credit
        C->>W: Task
        W->>C: Result
    end
```

This is new ground. Today balancerd routes only to `environmentd`. `clusterd`
has no externally reachable listener, no TLS and no authentication.
`environmentd` validates tokens but issues none. The pieces needed:

1. **A worker listener in `clusterd`.** One new port per replica process,
   serving only while a driver in that process is active.
2. **A stable address per runtime.** Replica service names contain the replica
   and the deploy generation, so they change on failover and on upgrade. The
   controller maintains one service per runtime that points at the active
   replica's worker port and repoints it when the active replica changes. The
   orchestrator interface gains the call to do so.
3. **A route in balancerd.** Balancerd's HTTPS path already picks a target from
   the SNI name, terminates TLS, optionally re-encrypts to the backend, and
   relays bytes without parsing them. We add a class of hostname that resolves
   to a runtime's service. Its tenant extraction, which today assumes the
   target is `environmentd`, is extended for the new name.
4. **Tickets.** `environmentd` gains an endpoint that issues a short-lived
   signed ticket to an authenticated role holding the privileges below. The
   ticket names the role, the runtime, the version and an expiry. The signing
   key is generated per runtime and stored as an internal secret, which
   `clusterd` reads with the secrets reader it already has for connections. The
   driver verifies the ticket at registration and on each renewal.
5. **Transport.** Balancerd's relay does no HTTP/2 negotiation today, so gRPC
   would need ALPN support added on both hops. A WebSocket over HTTP/1.1 passes
   through the existing relay unchanged and also survives corporate proxies. We
   propose WebSocket with binary protobuf frames for the first version. See
   [Open questions](#open-questions).

In the emulator, and in self-managed deployments without balancerd, a worker
connects to the replica's worker port directly with the same ticket.

### Single writer, failover and upgrades

**One active driver.** Every replica runs the engine. One replica's driver is
active. The controller chooses it the way the storage controller already
schedules sinks and single-replica sources: the replica with the lowest ID,
moving only when that replica goes away. The controller's choice gives
stability and liveness. The journal's epoch gives safety. If the controller is
wrong, or two controllers disagree, the epoch still admits one writer.

**Activation.** A newly active driver waits until its engine reflects the
journal up to its upper, appends its `leader` record, and starts its loops.
Workers connected to the old replica are disconnected and reconnect to the same
hostname.

**Read-only mode.** During a zero-downtime upgrade the new generation's
replicas start read-only and hydrate. A driver writes and acts on external
systems, so while read-only it does nothing: no appends, no listener, no tasks.
It may activate only once the controller allows writes to the journal, as for
any persist sink. The old generation serves until cutover. At cutover the new
driver's first append fences the old one.

**Effects across a failover.** An effect the old driver had in flight is, to
the new driver, an `attempting` record with no outcome. The gate's rule for an
unanswered send applies: send again with the same idempotency key if the action
is idempotent and its window is open, otherwise mark it `unknown`. Failover
adds no way to send twice. It does make the uncertain case more frequent than a
crash alone would, which is why a worker may deliver a finished effect's result
on reconnect.

### Security

- **No user code in Materialize.** `clusterd` holds persist credentials for the
  whole environment. User code there could bypass RBAC and corrupt any shard,
  and its crashes and memory use would take the replica down. Workers hold
  their own credentials for models and external systems. Materialize never
  sees them.
- **Privileges.**

  | Operation | Privilege |
  |---|---|
  | Create a runtime | `CREATE` on the schema and on the cluster |
  | Declare a relation | Ownership of the runtime, and `SELECT` on the target |
  | Add a version | Ownership of the runtime |
  | Create a table from a runtime | Ownership of the runtime, and `CREATE` on the table's schema |
  | Serve as a worker | `USAGE` on the runtime, and `SELECT` on the target of every relation the version's manifest reads |
  | Read an output table, write an input table | `SELECT` or `INSERT` on that table |

  A worker receives rows of the relations its workflows read. Requiring
  `SELECT` on them keeps registering as a worker from being a way around table
  privileges.
- **Revocation.** Tickets live 15 minutes. The controller also tells the driver
  when a relevant privilege is revoked, and the driver closes connections whose
  ticket predates the revocation.
- **Surface.** The worker listener accepts only protocol messages, only from
  holders of a valid ticket, and only on a replica with an active driver.

### Observability and autoscaling

New relations in `mz_internal`:

| Relation | Contents |
|---|---|
| `mz_workflow_runtimes` | Runtime, cluster, active replica, epoch, status |
| `mz_workflow_versions` | Runtime, version, manifest digest, rollout state, cases assigned |
| `mz_workflow_tables` | Runtime, table, reference, direction |
| `mz_workflow_workers` | Runtime, connection, role, version, kinds, credits, tasks in flight, connected since |
| `mz_workflow_backlog` | Runtime, version, kind, actionable count, age of the oldest |
| `mz_workflow_runtime_statuses` | Status history, as sources and sinks have |

`mz_workflow_backlog` counts only work a worker could take now. It excludes
cases waiting on a future timer, work in retry backoff, and work held by a
pause, a conflict or an operator. Otherwise a failing downstream system would
grow the backlog and an autoscaler would add workers that can only fail faster.
Because Materialize speaks pgwire, a customer can point a query-based
autoscaler such as KEDA's PostgreSQL scaler at this relation with no code from
us. The same numbers are exported as Prometheus metrics.

The engine's dataflows appear in the existing compute introspection relations.
The driver exports metrics for append latency, agenda lag, journal size,
retirement rate, invocations, time holding a read timestamp, tasks by outcome,
and rejected answers. Tracing spans carry an invocation's ID across the driver
and the worker.

### Testing

Hand-written dataflows have no SQL text to read against a specification, so
testing carries more weight here.

- **A specification.** The execution model is written down as rules and as a
  TLA+ specification, checked by TLC for safety and liveness. It includes the
  fence, group commit, a deposed writer that still receives answers, and
  monotone retirement.
- **A reference engine in SQL.** Each engine program has a SQL view that states
  the same logic. In tests, both run over the same recorded journals and their
  outputs are compared at every timestamp. The SQL is a test oracle only and
  never ships in the product path.
- **Model-based and property tests** generate journals and input changes and
  check the model's invariants on the engine's outputs: one writer per business
  key, nothing admitted for a case whose decision does not stand, nothing
  retired that is later read.
- **Conformance vectors** for the identity hashes, shared with every SDK.
- **Failure injection** in mzcompose: kill the active replica with an effect in
  flight, partition a worker, restart `environmentd`, run a zero-downtime
  upgrade with cases in every state. Each asserts that no effect is sent
  outside its declared window and no decision is lost.
- **Platform checks** for runtimes and their tables surviving restarts and
  upgrades, and a parallel-workload action that creates, alters and drops
  runtimes and tables under concurrent DDL.
- **A scripted worker** for testdrive, so SQL-level tests can play a worker's
  answers.

### Delivery

| Phase | Scope | Exit |
|---|---|---|
| 1 | `mz-workflow` crate: engine programs, journal with fence, driver with all loops, retirement. Catalog object, versions, tables from a runtime. Worker listener reached directly, in the emulator. Single-replica clusters. | The reference-engine comparison and the example applications pass |
| 2 | Tickets, privileges, balancerd route, per-runtime service. `mz_internal` relations and metrics. Read-only mode. | Workers connect in a cloud environment. Upgrade tests pass |
| 3 | Multi-replica clusters with controller-driven activation and failover. | Failure-injection suite passes |
| 4 | Follow-ups: engine replacement without a pause, pushing work to serverless targets, further SDKs. | |

## Minimal Viable Prototype

A prototype of the execution model exists as a separate project. It runs
against an unmodified Materialize. Its engine is about 95 SQL views over about
20 tables, and an external Python process subscribes to those views, inserts
rows, and calls user code over HTTP. It includes ten example applications, a
TLA+ specification, and comparisons of the same scenarios in Temporal, Restate
and DBOS.

**What it showed.**

- The execution model works end to end, including withdrawal and undo.
- An ordinary async function with no ordering rules is a workable programming
  model for this class of process.
- Model-driven agents and common agent frameworks can run inside a body.
- Engine state can be kept proportional to live work.

**What it showed about building this outside the database.**

- Nothing fences a second runtime, and there is no failover.
- SQL is the wrong interface for the runtime's own work. Reads and writes
  cannot share a transaction, a writer cannot learn its commit timestamp, and
  `mz_now()` is not allowed in a write. Each gap needed a workaround that costs
  a round trip.
- A step costs roughly 0.3 to 0.5 s on the emulator: two commits of 35 to 70 ms
  each, a fresh read after a write of 50 to 110 ms, and a subscription tick.
- Maintenance is a periodic job of deletes.

**What it did not show,** and what this design therefore carries as risk:

- Anything about workers connecting in. That protocol has a draft and no
  implementation.
- The engine as hand-written dataflows.
- Performance beyond hundreds of cases.
- Failover and upgrades.

The prototype's SQL views are the starting point for the reference engine used
in testing.

A good next prototype is a thin slice of phase 1: the journal with its fence,
the Validity and Agenda programs, and the body-running loop against a scripted
worker. It would measure what a step costs once the SQL session is gone, and
test whether the dataflows are as tractable to write as we expect.

## Alternatives

**Express the engine as SQL views.** Generate the engine's SQL from manifests
and run it through the planner as ordinary views and indexes. This is what the
prototype does. Its strengths are real: the logic is readable, `EXPLAIN` works
on it, and a model change is a SQL change that can be checked against a
specification line by line. We chose dataflows because the engine's logic is
fixed and worth specializing. SQL forces a generic key-and-value encoding of
user data, re-plans the engine on each deploy, exposes about a hundred internal
views in the catalog, cannot stamp or ingest, and leaves maintenance as a
separate job. We keep the SQL as a test oracle, which preserves most of its
value as a specification.

**Keep the runtime external and improve SQL.** Add a way to learn a write's
commit timestamp, `mz_now()` in writes, and a lease for fencing. Each is useful
by itself. It leaves the customer operating a stateful process, keeps a SQL
session in every step, and leaves fencing to be assembled by each client. It is
the fallback if this design is judged too large.

**Embed user code in `clusterd`.** An embedded Python interpreter is ruled out
by the security argument and by its effect on Timely workers. WebAssembly is a
serious option for workflow bodies specifically. They are pure and need no
network, which a sandbox with no ambient authority suits, and embedding them
would remove a network round trip from every run. Python on WebAssembly is not
mature enough to build on today. It remains a possible addition beside workers,
not a replacement, since observables and actions need the network and the
customer's credentials.

**Run user code as sidecars or managed pods.** Hosting customer images in our
Kubernetes needs strong sandboxing and a supply-chain story, and it ties code
lifecycle to replica lifecycle. If we offer hosting later, it should host
workers that speak the same protocol.

**The runtime calls user code over HTTP.** This is what Restate and Flink
Stateful Functions do. It requires the user's code to be reachable from the
cluster, which for most customers means PrivateLink or a public endpoint, and
long calls fight HTTP and load-balancer timeouts. Systems that started this
way later added an outbound path. It remains valuable for serverless targets
and is kept as a follow-up transport for the same messages.

**Host the driver in `environmentd`.** Webhook sources set a precedent for
`environmentd` appending to persist, and no new network path would be needed.
It puts every step and every worker connection on the coordinator's process,
against the direction of making `environmentd` smaller.

**Route worker connections through `environmentd`.** Simpler networking, since
balancerd already routes there. It puts `environmentd` on the data path of
every task.

**One shard per kind of record.** Persist has no atomic write across shards, so
a run could be observed half recorded, or the driver would need a write-ahead
log, which is txn-wal. Extending txn-wal to a writer in `clusterd` is possible
and much larger than a journal.

**Expose the journal, or views over it, as the user interface.** It costs
nothing to build. It would freeze an internal format, show users records they
must interpret themselves, and tie what users can see to what the engine
happens to store. Purpose-built references let the two evolve separately.

**A fixed schema of relations created with the runtime.** Simpler than tables
on demand. It creates objects users did not ask for, in a place they did not
choose, and writes shards nobody reads.

**Periodic maintenance.** A job that deletes on a timer is simpler to reason
about than a monotone dataflow. It lets state grow between passes, competes
with foreground work when it runs, and is one more thing that can silently
stop.

## Open questions

1. **Naming.** `WORKFLOW RUNTIME`, `WORKFLOW`, or `AGENT`? The object holds many
   workflows, which argues against plain `WORKFLOW`. The keyword `RELATION` and
   the shape of its clause are also a sketch. Product should choose before any
   syntax ships.
2. **Transport.** WebSocket as proposed, or gRPC with ALPN support added to
   balancerd and the worker listener?
3. **Per-runtime service.** Is a controller-maintained service per runtime the
   right way to give balancerd a stable target? How quickly does the route
   follow a failover?
4. **Which controller.** The engine needs to import indexes, which is compute's
   ability. Scheduling one active instance is the storage controller's
   behavior today. The [unified cluster](20260915_unified_cluster.md) narrows
   the gap. Who owns the runtime's dataflows and its activation?
5. **Reading plain views.** The first version reads only targets that exist as
   data. Should the coordinator plan a small dataflow fragment per relation so
   a `RELATION` can point at any view, and how would that fragment feed the
   engine?
   A related question is whether very large relations need an alternative to
   a full in-memory arrangement, for example arranging only a declared
   projection of columns.
6. **Reference schemas.** The columns in this document are a proposal. Each
   reference's schema is a compatibility commitment and needs its own review.
   Three points are least settled. The prefixes for user fields (`arg_`,
   `result_`, `input_`, `payload_`, `show_`) avoid collisions with system
   columns at the cost of longer names. Nested objects become `jsonb`, where
   record types or flattening are alternatives. And refusing a version that
   retypes a column some table has is the safe default, but it lets an
   introspection table block a deploy.
7. **History.** Output tables forget a case after `RETENTION`. Is "keep it
   yourself with a sink" enough, or do we want an append-only `history`
   reference that is never retracted?
8. **Input table growth.** Ingested input rows stay in the user's table until
   the user deletes them. Should the runtime, or a table option, expire them?
9. **Business key records.** One record per confirmed effect is kept so its
   business key is never admitted twice. Should an action be able to declare
   how long that matters?
10. **Group commit.** Is "one handler per key, each waiting for durability"
    enough to guarantee no rule compares two records of one append? The
    specification must answer this before group commit is enabled.
11. **Journal format migrations.** A Materialize release may change record
    shapes or engine rules. How are existing journals migrated, and how does
    that interact with zero-downtime upgrades, where two versions of the engine
    read one journal?
12. **Isolation and limits.** Should a runtime require a dedicated cluster?
    What are the limits on manifest size, imported relations, tables and
    workers per runtime, and is 5 s the right bound on holding a read
    timestamp?
13. **Where the SDK lives,** and how it relates to the packages the
    [Materialize SDK](20260706_materialize_sdk.md) design proposes.
