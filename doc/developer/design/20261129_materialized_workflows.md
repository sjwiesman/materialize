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
3. **A journal**, one persist shard per runtime. Any replica of the cluster may
   append to it, and `compare_and_append` keeps their appends consistent. Only
   one replica at a time hands work to workers.
4. **Workers**, processes the customer runs that host the user's code. A
   worker asks `environmentd` how to connect, then opens a gRPC stream through
   balancerd directly to the cluster replica that hosts the runtime.

Users never query the journal. They create tables from a runtime, the way they
create tables from a source. The main one is a *result table* per workflow,
holding what the workflow returned for each case. Others are for introspection
and for sending input.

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
- At most one replica hands work to workers at any time, enforced by the
  system. Every replica may record to the journal without corrupting it.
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
        await ctx.maintain(refund, order_id=ticket.order_id,
                           amount_cents=remedy.amount_cents)            # an effect
    return remedy
```

Nothing in this function says "when the chargeback flag changes, do this". If a
chargeback opens while the reviewer is deciding, the read of `open_chargeback`
no longer matches, the function runs again, returns `reply_only`, and the
approval request leaves the reviewer's queue. If the chargeback opens after the
refund was paid, the new decision no longer declares the refund, and the undo
that the `refund` action declares is sent.

That is what `maintain` means: the effect holds while the case declares it. The
other mode is `ctx.commit`, for a write that should happen once and then stand
whatever changes later, such as a notification. And because this body returns
a plain value, the case stays live and keeps reacting until its ticket leaves
`tickets`. A body that wants to finish for good returns `ctx.end(value)`.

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
| **Maintain, commit** | The two ways to declare an effect. A *maintained* effect is undone when an accepted run stops declaring it. A *committed* effect is sent once and never undone |
| **Scope** | A part of a body whose result can be fixed independently: a step, one iteration of a loop, or a choice among several waits. Once a scope is *sealed*, later runs reuse its result instead of running it again |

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

6. **Undo.** A confirmed, maintained effect that no case owns any longer is an
   *orphan*. Its action's undo is declared on its behalf and passes the same
   gate. Committed effects are never orphans.
7. **Ending.** A case ends when its body returns `ctx.end(value)` and that run
   is accepted, when its row leaves the case relation, or when it is stopped.
   Ending by `ctx.end` is final: the case keeps its result and what it
   committed. A case that ends because its row left or it was stopped has what
   it maintained undone.

This is the model in outline. [Specification](#specification) defines it
exactly.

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
        OUT[(Result and introspection tables)]
        UR[(User relations)]
    end
    W1 -->|connect| BAL
    W2 -->|connect| BAL
    BAL -->|relay| DRV
    W1 -.->|handshake| ENV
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
| Target | `payments.payment_state` | Any relation: a table, a source table, a materialized view or a view. The runtime depends on it as a materialized view depends on its inputs, with the usual `DROP ... CASCADE` behavior |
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
  them. A read of that key fails the run, the case's earlier decision is held,
  and the key is reported in the `attention` output
  ([S9](#s9-relations-and-duplicate-keys)).
- `DROP RELATION` is refused while a live version's manifest reads the alias.

**Every relation is arranged by its key.** The runtime keeps each declared
relation arranged by its key, in memory on its cluster, by building an index
on it that the engine imports ([I2](#i2-the-dataflows-of-one-runtime)). The
user creates no index for this. It is what makes a lookup fast: the driver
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
- *Each runtime has a fixed cost:* an engine, a journal, a driver and a
  periodic append. One per workflow would be wasteful.

Unrelated applications belong in separate runtimes:

- *Isolation.* A runtime is the unit of cluster placement, failure and engine
  restart. One team's `ADD RELATION` should not pause another team's cases.
- *Ownership and privileges.* Result tables are per workflow, but
  introspection tables cover every workflow of a runtime, so table privileges
  cannot fully separate two teams inside one.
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
There are three kinds.

```sql
-- A result table: what a workflow returns, one row per case.
CREATE TABLE ticket_remedies FROM WORKFLOW RUNTIME support
    (WORKFLOW order_exception);

-- Introspection tables: how the runtime is getting there.
CREATE TABLE support_waits   FROM WORKFLOW RUNTIME support (INTROSPECTION waits);
CREATE TABLE refunds         FROM WORKFLOW RUNTIME support
    (INTROSPECTION effects FOR ACTION refund);

-- An input table.
CREATE TABLE support_answers FROM WORKFLOW RUNTIME support
    (INPUT approval_responses);
```

A user creates only the tables they want, in any schema, under any name, and
grants privileges on each as on any table. Result and introspection tables are
written by the runtime and read by users. Input tables are written by users
with `INSERT` and read by the runtime.

##### Result tables

A result table is the main thing a workflow produces for SQL users. A workflow
is a function from a case to a value, and its result table is that function as
a relation: one row per case, holding what the workflow returned for it. It is
to a workflow what a materialized view's contents are to its query.

For the example workflow, whose cases come from `tickets` keyed by `case_id`
and whose body returns a `Remedy`:

```
ticket_remedies (
    case_id        text,      -- the case relation's key column, with its type
    kind           text,      -- the fields of Remedy
    amount_cents   int8,
    rationale      text
)
```

```sql
-- Tickets the workflow decided to refund, joined with business data.
SELECT t.customer_id, r.amount_cents
FROM ticket_remedies r JOIN support.open_tickets t USING (case_id)
WHERE r.kind = 'refund';
```

- **Columns.** First the case's key: for a workflow with a case relation, the
  relation's key columns under their own names and types. For a workflow whose
  cases are started explicitly or by a parent, one column `case_id text`. Then
  the fields of the workflow's return type, typed as described below. A
  workflow that returns a single value has one column, `result`. A workflow
  that returns nothing has key columns only, and its table is the set of cases
  that have reached a decision.
- **Which value.** The row holds the output of the case's newest *accepted*
  done run. That is the decision the runtime acts on: effects follow it too.
  For a case that ended with `ctx.end(value)` it is that value, and it is
  final.
- **While a case is deciding again.** A case that is running again, waiting or
  failed keeps its row as it was. This is the same hold that applies to its
  effects. The row changes when a new run is accepted. A case that has never
  had an accepted done run has no row.
- **When a row leaves.** When the case's row leaves the case relation, or the
  case is stopped, its result row is retracted. A case that ended with
  `ctx.end` keeps its row until the case is retired, `RETENTION` after it
  ended.
- **Stays.** For a case relation, the row is that of the row's current stay.
- **Consistency.** A result table is a deterministic function of the journal
  at each timestamp, so it is consistent with the introspection tables and with
  other result tables read at the same timestamp. It is not transactionally
  consistent with the case relation: a new ticket has no result row until its
  workflow has decided.

Result tables are ordinary persisted collections. They can be indexed, joined,
used in materialized views, sunk to Kafka, and read by other workflows as
declared relations.

##### Introspection tables

A result table says what was decided. Introspection tables say everything
else: which cases exist and what each waits on, what was read, which effects
were declared and why one has not been sent, what needs a person. They serve
operators, reviewers' queues, alerting and debugging.

They are created on demand like result tables, from a fixed set of
*introspection references* that Materialize defines.

**Schemas are typed.** Three rules apply to every introspection and input
reference.

- *Every column has a SQL type.* Times are `timestamptz`, counts are integers,
  flags are `bool`. A column that holds one of a fixed set of values is `text`
  with the values documented, since Materialize has no enum type.
- *No column is a bag.* Where a value would be a list or a nested object, it is
  a relation of its own. What a case waits on is the `waits` reference, not a
  list column on `cases`.
- *User-shaped data gets the user's types.* A refund's arguments and an
  event's payload differ per declaration, so they cannot be columns of a table
  that covers every declaration. They appear in a *typed reference*,
  `... FOR ...`, whose extra columns come from that one declaration. Nothing is
  `jsonb` unless the user's own type is.

**General references** cover a whole runtime and have only system columns.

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

##### Input tables

Every input row carries a caller-chosen `id text`. Rows with the same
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
| `cases FOR WORKFLOW w` | Introspection | As `cases`, without `workflow` | The case's input, prefixed `input_`. The workflow's result is in its result table |
| `effects FOR ACTION a` | Introspection | As `effects`, without `action` | The action's arguments, prefixed `arg_`. Its result, prefixed `result_` |
| `calls FOR OBSERVABLE o` | Introspection | As `calls`, without `observable` | Arguments, prefixed `arg_`. Result, prefixed `result_` |
| `approvals FOR APPROVAL w.name` | Introspection | As `approvals`, without `workflow` and `name` | What the reviewer is shown, prefixed `show_` |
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

**Where the types come from.** This applies to result tables and typed
references alike. A version's manifest carries, for each workflow input and
result, action arguments and result, observable arguments and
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
- General introspection and input references never change with user code.

**What this looks like in use.**

```sql
-- A ticket has no remedy yet. What is it waiting on?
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

Introspection tables are ordinary persisted collections too. The Python SDK's
client and a future Console are thin layers over these tables, and the SDK's
deploy command can create a standard set of them.

An input the runtime cannot apply, such as an event for a case that does not
exist, appears in `attention` as a `rejected_input` with the reason.

Runtime-level status that is not about individual cases, such as connected
workers and backlog, is in `mz_internal`. See
[Observability](#observability-and-autoscaling).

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
| Configuration | Manifests and rollout settings, from a builtin table the coordinator writes with the DDL |
| User relations | The runtime's declared relations, each arranged by its declared key |

All are on the `EpochMilliseconds` timeline.

**Programs.** The engine is organized as layers. Each reads only the layers
above it. [S6](#s6-derived-relations) defines every relation they compute.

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
| **Exports** | Workflow results and the introspection references | Rendered only for those that have tables |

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

**One shard.** Everything a driver records goes into a single persist shard
per runtime. Each record has a kind: run, read, declaration, acceptance,
request, result, effect transition, stay, ingested input, log, dispatcher.
[S5](#s5-journal-records) lists them with their fields.

One shard, because recording a run writes its reads and its declarations with
it, and they must become visible together. Persist's unit of atomicity is the
shard. Atomic writes across shards are txn-wal's job, only `environmentd`
drives txn-wal, and writing a table's shard from `clusterd` is undefined
behavior by txn-wal's own warning. A single shard gives a driver an atomic
write of any mix of records with one `compare_and_append`.

**Any replica may append.** Every replica runs a driver, and every driver may
write the journal. What keeps them from contradicting each other is how they
append, not who they are.

`compare_and_append` succeeds only when the caller's expected upper equals the
shard's upper, and it linearizes all writers. A driver makes a decision from
its engine's view at a frontier that covers the journal up to some upper `u`,
and appends expecting `u`. If the append succeeds, no record was written
between the view and the append, so the decision was made with everything
before it in sight. If it fails, another replica wrote first. The driver waits
for its engine to reach the new upper, checks each pending decision again, and
appends what still holds.

Two replicas therefore cannot both accept the same run, ingest the same input
twice, or retract the same record twice. The second to try sees the first's
record before it can append, and finds it has nothing left to do. This is the
critical section that optimistic concurrency control needs, and the journal
provides it without a leader.

**One replica dispatches.** A record derived from the journal alone can be
written by anyone. Handing a task to a worker is different. Two replicas that
both send the same effect have sent it twice, and a replica that finds another
replica's attempt in flight cannot tell a live attempt from an abandoned one.
So exactly one replica is the *dispatcher*: the only one that accepts worker
connections and sends tasks. On every other replica, the worker-facing half of
the driver does nothing. See
[One dispatcher](#one-dispatcher-failover-and-upgrades).

**Stamps are write timestamps.** Each append happens at one timestamp, the
shard's upper, and advances the upper past it. Every record in the append
carries that timestamp as its stamp. Three useful properties follow.

- Stamps are in commit order, because every writer takes them from the shard's
  own upper.
- Two appends never share a stamp.
- The driver knows the timestamp of its own write. "Check strictly after it was
  recorded" means waiting for the engine's frontier to pass that timestamp.

**Group commit.** The driver batches whatever its handlers have ready into one
append. No rule may depend on an order between two records of one append. The
driver enforces this by running at most one handler per case for acceptance and
one per business key at the gate, each waiting for its write to be durable
before its next step. Where a rule orders records of different effects, it
breaks ties by effect ID ([I10](#i10-rules-the-earlier-sections-left-loose)).

**Keeping time moving.** The engine's frontier cannot pass the journal's upper.
If the upper stood still, no timer would fire and no input would be seen. A
driver advances it with empty appends so that it follows the engine's
other inputs, a little behind them. Why behind, and by how much, is in
[I4](#i4-timestamps).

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
- *Retraction is a conditional append* like any other, so two replicas cannot
  retract one record twice.

One thing is kept on purpose. A confirmed effect leaves a single small record
for its business key after everything else about it is retired, so the same
effect can never be admitted twice. See [Open questions](#open-questions).

Result and introspection tables follow the same retention: a finished case's rows are retracted
from `cases`, `runs` and the others when the case is retired. Users who want
history for longer keep it the way they keep any history in Materialize, with a
sink or their own table.

### Output tables

Each result table and each introspection reference is a collection the engine
derives from the journal and its other inputs. For each one that has at least
one table, the engine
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
introspection reference. It is in `mz_internal`. See
[Observability](#observability-and-autoscaling).

### The driver

The driver is a component of `clusterd`, in the `mz-workflow` crate, hosted
beside the engine. It runs one loop per agenda, each with bounded concurrency
and at most one handler in flight per key. This section describes how it
works. [S8](#s8-the-drivers-steps) gives each step exactly.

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
| Worker → driver | `Register` | First message: the ticket from the handshake, a worker ID, kinds of work taken (`invoke`, `observe`, `act`) |
| Driver → worker | `Registered` or `Refused` | Accept, or refuse with a reason: bad or expired ticket, not the dispatcher, read-only |
| Worker → driver | `Credit` | Grant capacity for N more tasks of a kind |
| Driver → worker | `Task` | One unit of work with a deadline: run a body, run an observable, or perform an effect |
| Worker → driver | `Need` | A running body read keys its snapshot lacks |
| Driver → worker | `Values` | Those keys' values at the task's `read_at` |
| Worker → driver | `Heartbeat` | The task is still making progress. Renews its lease |
| Worker → driver | `Result` | The task's outcome |
| Driver → worker | `Cancel` | Stop a body or an observation. Never an effect |
| Either | `Drain`, `Closing` | Stop taking work, finish what is in flight, close |

**Rules.**

- *Declarations are fixed by DDL.* A worker proves in the handshake, with the
  digest, that it was built against the deployed version. It cannot change
  declarations by connecting.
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

### Networking: a handshake, then gRPC through balancerd to the replica

A worker connects in two steps. It first asks `environmentd` how to connect.
It then opens a gRPC stream, through balancerd, directly to the replica that
hosts the runtime. `environmentd` is on the path of the handshake only. No task
passes through it.

```mermaid
sequenceDiagram
    participant W as Worker
    participant E as environmentd
    participant B as balancerd
    participant C as clusterd (dispatcher replica)
    W->>E: Connect request: runtime, version, manifest digest (authenticated as a role)
    E-->>W: address, server name, ticket, expiry
    W->>B: TLS with ALPN h2, SNI = server name
    B->>C: relay HTTP/2 to the replica's worker port
    W->>C: gRPC Connect stream opens, Register(ticket, kinds)
    C-->>W: Registered
    loop
        W->>C: Credit
        C->>W: Task
        W->>C: Result
    end
```

#### The handshake

The worker calls a new endpoint on `environmentd`'s HTTP API, authenticated as
a role the way any API request is.

```
POST /api/workflows/connect
{"runtime": "db.schema.support", "code_version": "42", "manifest_digest": "9f2c..."}

200
{"address": "<balancerd host>:<worker port>",
 "server_name": "<name that routes to the dispatcher replica>",
 "ticket": "<signed>",
 "expires_at": 1793905800000}
```

`environmentd` does every check that needs the catalog, because it has the
catalog and `clusterd` does not.

- The role holds `USAGE` on the runtime and `SELECT` on the target of every
  relation the version reads.
- The version exists, and the digest matches its deployed manifest.
- A replica of the runtime's cluster is ready to take worker connections.

A failure is an ordinary HTTP error with a reason, before any stream is
opened: `403` for privileges, `404` for an unknown runtime or version, `409`
for a digest mismatch, `503` with a retry hint when no replica is ready or the
environment is read-only.

On success the response tells the worker how to connect.

- `address` is where to dial: balancerd's worker listener.
- `server_name` is the TLS server name to present. It encodes the route to the
  chosen replica's worker port. The worker treats it as opaque.
- `ticket` is a short-lived credential naming the role, the runtime, the
  version, the manifest digest, the replica it was issued for, an expiry and
  the catalog's privilege epoch. It is signed by `environmentd` with a key
  whose public half the replicas hold ([I7](#i7-handshake-and-tickets)).

The handshake is also how a worker finds the dispatcher. There is no
stable per-runtime address to maintain. When the dispatcher changes, the
stream closes, the worker repeats the handshake, and the answer names the new
replica. This is the same step that follows a zero-downtime upgrade, where the
replica's address changes with the deploy generation.

#### The stream

```proto
service WorkflowRuntime {
  rpc Connect(stream WorkerMessage) returns (stream RuntimeMessage);
}
```

One bidirectional gRPC stream per worker process carries the messages listed
under [Workers and the protocol](#workers-and-the-protocol). The driver
verifies the ticket's signature, expiry, runtime and replica at `Register`. It
does not consult the catalog. It refuses a ticket issued for another replica
with `not_dispatcher`, and the worker repeats the handshake.

A ticket lives 15 minutes. Before it expires the worker repeats the handshake
and presents the new ticket on the open stream. A stream whose ticket lapses is
closed.

#### What has to be built

This is new ground. Today balancerd routes only to `environmentd`. `clusterd`
has no externally reachable listener, no TLS and no authentication.
`environmentd` validates tokens but issues none.

1. **The handshake endpoint in `environmentd`,** with ticket signing.
2. **A worker listener in `clusterd`.** One new port per replica process,
   serving gRPC only while a driver in that process is active, and verifying
   tickets.
3. **A worker listener in balancerd.** Balancerd's HTTPS path already picks a
   target from the SNI name, terminates TLS, optionally re-encrypts to the
   backend, and relays bytes without parsing them. That relay carries HTTP/2
   unchanged, but balancerd negotiates no ALPN today, and gRPC clients require
   `h2`. The worker listener is a separate port that offers only `h2`. The hop
   from balancerd to `clusterd` is HTTP/2 without TLS, as controller traffic to
   `clusterd` is today.
4. **Routing to a replica.** Balancerd turns the server name into the address
   of the chosen replica's pod. How the name encodes the replica, and what
   differs between cloud, self-managed and the emulator, is in
   [I8](#i8-routing-a-worker-to-the-replica).

Where there is no balancer, in the emulator or when workers run inside the
cluster network, the handshake returns the replica's worker address and the
worker connects to it directly with the same ticket.

### One dispatcher, failover and upgrades

Every replica runs the engine and a driver. The driver has two halves.

| Half | Steps | Runs on |
|---|---|---|
| Journal only | Settle, Stays, Ingest, Commit, Retire, following the upper | Every replica |
| Worker facing | Invoke, Call, Gate, and accepting worker connections | The dispatcher |

**Why the gate needs one replica.** The gate records `attempting` before it
sends. A replica that finds an `attempting` record it did not write must treat
it as an attempt that may have been abandoned, and resend or give up. That rule
is right when the writer is gone, and wrong when the writer is alive and about
to get its answer. So only one replica may run the gate at a time.

**How a replica becomes the dispatcher.** The handshake is the mechanism.
There is no separate election and no new controller command.

1. `environmentd` chooses a replica for worker connections: the lowest replica
   ID among those that are running and whose engine has hydrated, moving only
   when that replica goes away. This is the rule the storage controller uses
   for sinks, with hydration added, because a replica that is still rebuilding
   its state cannot answer a lookup.
2. Each ticket names that replica and carries a *dispatch epoch*, a number that
   `environmentd` takes from the timestamp oracle, so later tickets carry
   larger epochs.
3. A replica that receives a valid ticket naming itself, while the journal's
   newest `Dispatcher` record names another replica, another incarnation of
   this replica, or none, appends `Dispatcher(replica, incarnation, epoch)`
   with the ticket's epoch. The epoch must exceed the recorded one. The
   incarnation is a value the process picks when it starts, so a restarted
   replica does not mistake its predecessor's claim for its own.
4. From that record on, the replica is the dispatcher. It runs the gate's
   sweep and starts its worker-facing loops.

**How the others become no-ops.** A replica's worker-facing half checks one
thing before it accepts a connection or sends a task: that the journal's
newest `Dispatcher` record names it. If not, it sends nothing. A replica that
was the dispatcher finds out the same way every writer finds out anything: its
next conditional append fails, its engine catches up, and the newest
`Dispatcher` record names someone else. It closes its worker connections, and
its workers repeat the handshake.

**What a former dispatcher may still record.** Answers already on their way
are not thrown away. A run that a worker returns is recorded, since a run is
never refused. An effect's outcome is recorded if that effect's newest record
is still the `attempting` record this replica wrote. Recording a true outcome
late is better than leaving the effect uncertain.

**No needless failover.** If the dispatcher is healthy and its workers stay
connected, nothing changes, even if `environmentd` briefly believes otherwise.
A change happens only when a worker shows up at another replica with a newer
ticket.

**When the dispatcher restarts or goes away.** Its workers' streams drop, and
what was in flight is covered by the rules for a lost connection: a body
recorded nothing and its case is still due, an observation is repeated, and an
effect is an `attempting` record with no outcome.

- *Other replicas exist.* They keep running the journal-only steps, so runs
  are still accepted, inputs ingested and timers noticed. Nothing is
  dispatched until workers repeat the handshake, which names the next ready
  replica with a newer epoch. That replica claims dispatch on the first
  connection. The gap is the time for workers to notice the drop, a few
  seconds with keepalives, plus the time for `environmentd` to see the replica
  as gone. A handshake that still names the dead replica fails to connect and
  is retried.
- *It was the only replica.* Everything stops, including the journal-only
  steps and the result tables, until the replica is back and its engine has
  hydrated. Hydration reads the relation indexes and the journal from persist,
  so it takes time in proportion to the declared relations and the live state.
  The handshake answers `503` meanwhile. When the replica returns it is a new
  incarnation, so it claims dispatch again and runs the sweep.
- *Nothing is lost in either case.* All state is in the journal. Timers that
  came due during the gap fire late. An effect that was in flight is resolved
  as below.

**No workers, no dispatcher.** With no worker connected anywhere, nothing can
be dispatched, and no replica claims the role. Effects left `attempting` stay
that way until a worker connects and a dispatcher runs the sweep.

**Read-only mode.** During a zero-downtime upgrade the new generation's
replicas start read-only and hydrate. A driver there appends nothing and opens
no listener until the controller allows writes to the journal, as for any
persist sink. A read-only `environmentd` issues no tickets, so no replica of
the new generation can claim the dispatcher role before cutover. After cutover
the new generation's tickets carry newer epochs.

**Effects across a change of dispatcher.** An effect the old dispatcher had in
flight is, to the new one, an `attempting` record with no outcome. The gate's
rule for an unanswered send applies: send again with the same idempotency key
if the action is idempotent and its window is open, otherwise mark it
`unknown`. A change of dispatcher adds no way to send twice. It does make the
uncertain case more frequent than a crash alone would, which is why a worker
may deliver a finished effect's result on reconnect, and why the old
dispatcher may still record an outcome it receives. A new dispatcher waits the
reconnect grace after claiming before its sweep treats an `attempting` record
as abandoned, so that workers have time to deliver. It has no memory of the
old dispatcher's tasks, so it matches a delivered result by effect ID and
attempt number, and records it only if that attempt's record is still the
effect's newest.

**Contention.** With several replicas, journal-only steps are attempted by
all of them, and all but one attempt at each step fails and is dropped. To
keep that waste small, a replica that is not the dispatcher waits a short,
jittered delay before acting on a journal-only agenda item, and acts only if
the item is still there. In the common case the dispatcher does the work and
the others stand by, with no rule that says they must.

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
- **Revocation.** Tickets live 15 minutes, and a renewal repeats the privilege
  checks. The controller also tells the driver
  when a relevant privilege is revoked, and the driver closes connections whose
  ticket predates the revocation.
- **Surface.** The worker listener accepts only protocol messages, only from
  holders of a valid ticket, and only on the dispatcher.

### Observability and autoscaling

New relations in `mz_internal`:

| Relation | Contents |
|---|---|
| `mz_workflow_runtimes` | Runtime, cluster, dispatcher replica, dispatch epoch, status |
| `mz_workflow_versions` | Runtime, version, manifest digest, rollout state, cases assigned |
| `mz_workflow_tables` | Runtime, table, kind (`result`, `introspection`, `input`), workflow or reference |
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
  several writers appending conditionally, one dispatcher at a time, a former
  dispatcher that still receives answers, group commit, and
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
- **Failure injection** in mzcompose: kill the dispatcher replica with an effect in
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
| 1 | `mz-workflow` crate: engine programs, journal with conditional appends, driver with all loops, retirement. Catalog object, versions, tables from a runtime. Worker listener reached directly, in the emulator. Single-replica clusters. | The reference-engine comparison and the example applications pass |
| 2 | Handshake and tickets, privileges, balancerd worker listener and replica routing. `mz_internal` relations and metrics. Read-only mode. | Workers connect in a cloud environment. Upgrade tests pass |
| 3 | Multi-replica clusters: several writers, one dispatcher, and changes of dispatcher. | Failure-injection suite passes |
| 4 | Follow-ups: engine replacement without a pause, pushing work to serverless targets, further SDKs. | |

## Specification

This section is normative. It defines the state, the derived relations, the
driver's steps and the wire payloads precisely enough to implement. The
sections above explain why. Where the two disagree, this section wins.

A machine-checked form of the same rules, a TLA+ specification, ships with the
`mz-workflow` crate. Rule names such as K5 below are shared with it.

### S1. Conventions

- **Time.** A *timestamp* is an `mz_timestamp`: milliseconds since the Unix
  epoch on the `EpochMilliseconds` timeline. Durations are integer
  milliseconds. Every time a rule compares is a timestamp. No rule reads a
  process clock.
- **Stamp.** Every journal record has a stamp, the timestamp of the append
  that wrote it (see [The journal](#the-journal)). Stamp order is commit order.
- **Values.** Inside the engine, values are typed rows. On the wire and in
  identity hashes they are JSON, with these fixed renderings: integers and
  `numeric` as JSON numbers with their exact digits, `text` and `uuid` as
  strings, timestamps as ISO 8601 strings, SQL `NULL` in a present row as JSON
  `null`. A reader parses any number with a fraction or exponent as an
  arbitrary-precision decimal.
- **Absent.** A key with no value is *absent*. Absent is distinct from JSON
  `null` and is itself a value a read can record.
- **Hash.** `H(tag, doc)` is the first 32 hex characters of
  `sha256(JCS([tag, 1, doc]))`, where JCS is RFC 8785 canonical JSON and `1` is
  the identity version. Decimals are encoded as strings before hashing. NaN,
  infinities, and integers beyond 2^53 that no double carries exactly have no
  canonical form and fail the run.
- **Case ID.** For a case from a case relation, the first stay's ID is the
  row's key rendered as text. Later stays are `<key>~<n>`. For a started or
  child case it is the ID given.

### S2. The programming interface

What each operation of the body's context reads and declares. "Awaiting" a key
that is absent ends the run as `pending` on that key.

| Operation | Reads | Declares |
|---|---|---|
| `ctx.rows(rel, fields=)[k]`, `.get(k)` | One `row` key per field. `[k]` awaits the row, `.get` returns `None` when absent | |
| `ctx.rows(rel).peek(k)` | The same keys, as *peeks*: recorded, but a change does not rerun the case | |
| `ctx.rows(rel).until(k, pred, timeout=)` | The row, then a timer if the predicate does not hold | |
| `ctx.observe(obs, *args)` | `result` key of the call | A request, if unanswered |
| `ctx.approval(name, show=, material=, queue=)` | `result` key of the approval | A request to a person, if unanswered |
| `ctx.maintain(action, args)` | `issue` key of the effect. `outcome` key when awaited | A *maintained* effect: it holds while the case declares it and is undone when an accepted run stops declaring it |
| `ctx.commit(action, args, once_per=)` | `obligation` key. `outcome` key when awaited | A *committed* effect: sent once for its obligation and never undone |
| `ctx.undo()` | `undoable` key of the case | The undo of the newest undoable effect the case owns, repeatedly until none is left |
| `ctx.child(workflow, id, input)` | `child_result` key | A child case |
| `ctx.step(fn, *args, key=)` | `sealed` key of the step's scope | Runs `fn` as a scope (S7) |
| `ctx.each(name, items)`, `ctx.loop(name)` | `sealed` or `checkpoint` keys | Iterations as scopes |
| `ctx.first(*waits, name=)` | `sealed` key, then the waits | A choice as a scope |
| `ctx.all(*waits)` | Every wait's key | |
| `ctx.sleep(d, name=)`, `ctx.sleep_until(t)` | `timer` key | Fixes the deadline on first read |
| `ctx.events(name)`, `ctx.signal(name)` | `events` key | |
| `ctx.end(value)` | | Returned from the body, asks to end the case with `value` as its result |
| `ctx.now` | The run's `read_at` | |
| `ctx.log(...)` | | A log line, recorded with the run |

Any operation that awaits may take `timeout=`. It then reads only a `race` key
that names the awaited key, so a late answer cannot rerun a body that already
timed out.

A body that returns without `ctx.end` leaves its case live: its return value is
the case's current outcome, and the body runs again when something it read
changes. A body that returns `ctx.end(value)` may not still maintain an effect
in that run. It commits what should stay.

**Determinism (H3).** A body is a function of its snapshot, `read_at`, the
deadlines it was given and its code version. The SDK must end a run with
exceptions user code cannot catch by accident, must offer `ctx.now` in place of
a clock, and must fail a run that awaits anything other than a context
operation.

### S3. Keys

A key names one readable value. The engine represents keys as a typed enum.
The text form is used on the wire and in the `reads` output.

| Key | Value when present | Absent when |
|---|---|---|
| `row(relation, id, column)` | The column's value, or an error when the key is duplicated (S9) | No row with that key |
| `input(case)` | The input a parent or a `starts` row gave | The case does not exist at `read_at` |
| `result(fingerprint)` | `{result, error}` of a call or an approval | No unexpired answer |
| `child_result(case)` | `{status: done or failed, output, error, input}` | The child is neither finished nor failed, or its retained result expired |
| `sealed(case, scope)` | `{status: done or voided, output, input}` | The scope is not sealed |
| `checkpoint(case, loop)` | The seal of the loop's newest sealed iteration, with its index | No iteration is sealed |
| `timer(case, name)` | `{fired_at}` | The clock is before the deadline of the latest run's read of it |
| `race(case, name)` | The raced key's value if it appeared before the deadline, else `{timed_out: true}` | Neither yet |
| `outcome(effect)` | `{state, result, error}` with state `confirmed`, `failed`, `unknown`, `superseded` or `compensated` | The effect has no final state |
| `issue(case, effect)` | The first issue at or after `effect`, along the reissue chain, that is not released to the case | Never |
| `decision(effect)` | An operator's decision on an `unknown` effect | No decision |
| `obligation(id)` | The effects recorded for a commit obligation, oldest issue first | None recorded |
| `events(case, name)` | The payloads, oldest first | No events |
| `undoable(case)` | `{open, undoable}` as defined in S6 | Both empty |
| `version(case)` | The code version assigned to the case | No rollout assigns it |

`current(k)` is the value of key `k` at a timestamp. It is maintained for every
key some live read names. The driver computes any other key on demand from the
same arrangements.

**Body input.** A case from a case relation reads the `row` keys of its own
row. A started or child case reads its `input` key. If the input is absent the
body does not run, and the run is `pending` on the input keys alone.

**Deadlines.** `sleep(d, name)` uses the deadline fixed for `(case, name)` if
one exists, otherwise `read_at + d`. The first recorded read of a timer fixes
its deadline as a timer seal, and the driver passes fixed deadlines to every
later run of the case, so a rerun cannot push its own deadline back.
`sleep_until(t)` always uses `t`, and a run that records a different `t`
replaces the seal. A name used inside a scope is prefixed with the scope.

### S4. Identities

The SDK computes each identity. The driver recomputes it from the worker's
answer and rejects a mismatch (K1).

```
call fingerprint     = H("call",     {workflow, case, scope?, request})
    request          = {kind: "observe", observable, version, args}
approval fingerprint = H("approval", {workflow, case, scope?, name, material})
business key         = JCS([args[f] for f in action.key])
                       with the target's effect ID appended, for an undo
effect ID            = H("effect",   {action, key, args: identity_args, issue})
    identity_args    = args without fields at their declared default,
                       and without the action's detail fields
obligation           = H("obligation", {action, key, scope})
    scope            = {workflow, row}    for once_per = "row" (the default)
                     | {workflow, case}   for once_per = "case"
                     | null               for once_per = "key"
committed effect ID  = H("commit",   {obligation, issue})
step label           = key's text, else H("step", args)[:16]
iteration chain(i)   = H("each", [chain(i-1), item_i]), chain(-1) = H("each_seed", [input, init])
idempotency key      = effect ID
```

Consequences an implementer must preserve:

- A maintained effect's ID does not include its case. Two cases that declare
  equal arguments under one business key declare the same effect, and it is
  sent once.
- Unequal arguments under one business key are two *versions* of the key, and
  the gate sees a conflict (S6).
- An approval's `show` and `queue` are not in its fingerprint. Rewording what a
  reviewer sees keeps an answer already given. Changing a `material` field
  asks again.
- `issue` is 0 unless the declaration reissues. Issue `i + 1` carries
  `reissue_of` naming issue `i`.

### S5. Journal records

Every record carries its stamp. Records are immutable. The only change to the
journal besides appending is retraction by retirement (S10).

| Record | Fields | Written by |
|---|---|---|
| `Dispatcher` | replica, incarnation, epoch | Claiming dispatch |
| `Run` | workflow, case, number, status (`done`, `pending`, `failed`), ends, output, error, reason, suspended_on, sleeps_until, read_at, code_version | Invoke |
| `Read` | run, key, value or absent, premise, scope, fire_at, ref | Invoke |
| `EffectDecl` | run, effect ID, action, key, args, issue, reissue_of, compensates, mode (`maintain`, `commit`), obligation, commit_after, commit_at, ready_at, scope, spend | Invoke |
| `ChildDecl` | run, workflow, case, input, retain, scope | Invoke |
| `ScopeEnd` | run, scope, output, input | Invoke |
| `Declared` | case, kind (`effect`, `child`), ref | Invoke |
| `Request` | fingerprint, kind (`observe`, `approval`), case, scope, request body, code_version | Invoke |
| `Log` | run, level, message, fields | Invoke |
| `TimerSeal` | case, name, fire_at | Invoke |
| `Accepted` | run, scope | Settle |
| `Result` | fingerprint, result or error, expires_at | Call, Ingest |
| `Outbox` | effect ID, state (`attempting`, `retryable`, `confirmed`, `failed`, `unknown`), result, error, replaces, ended | Gate |
| `Commitment` | effect ID, obligation, issue, effect_issue | Gate, Commit |
| `Stay` | workflow, row key, n, event (`arrive`, `leave`, `back`, `depart`) | Stays |
| `Input` | id, kind, fields of that input reference | Ingest |
| `InputRejected` | id, reason | Ingest |

Definitions over these records:

- `runs(c)` is the `Run` records of case `c` in number order.
- A read is a *premise* unless the run peeked it.
- A *timed wait* is a pending run whose `suspended_on` holds only timer keys,
  each read with a deadline after the run's `read_at`. Its deadline,
  `sleeps_until`, is the least of them.
- `attempts(e)` is the number of `attempting` rows of effect `e` over its whole
  life.
- `e` is *dirty* when one of its `attempting` rows is directly followed by
  another `attempting` row. Otherwise it is *clean*.
- The *window* of `e` opens at its first `attempting` row after its newest
  `retryable` row.

The driver also keeps memory that a crash erases, and nothing may depend on it
surviving: the snapshot of an invocation in flight, the verdict of a settle
check, and for each effect whether this process wrote its newest `attempting`
row and has not yet sent the request. Such an effect is *fresh*. An effect that
is `attempting` and not fresh is *uncertain*.

### S6. Derived relations

Each is a function of the journal and the other inputs at one timestamp. The
engine programs compute them. Names in the left column are the terms the rules
use.

**Runs and ownership.**

| Relation | Definition |
|---|---|
| `base(c)` | The newest run of `c` with an `Accepted` record for scope `''` |
| `finished(c)` | `base(c)` has `ends`. That run is the *sealed run* of `c` and its output is the case's result |
| `latest(c)` | For a finished case, its sealed run. Otherwise the newest run not retired |
| `owning(c)` | The runs from `base(c)` to `latest(c)` inclusive. Every run when there is no base |
| `sealed(c, S)` | The run with an `Accepted` record for scope `S`, with the output it recorded for `S` |
| `live_reads(c)` | The premises of `latest(c)` of an unfinished case, except those made in a sealed scope |
| `rolled_back(c)` | Some live read of `c` differs from `current` |
| `owned(c)` | For `c` in `cases`: the effects and children the runs of `owning(c)` declare, in the body or in a sealed scope the run reaches |
| `outcome(c)` | For a finished case, the sealed run's output. Otherwise the output of the newest done run |
| `result(c)` | For `c` in `cases`: the output of the newest run of `c` that is `done` and has an `Accepted` record for scope `''`. This is the row of `c` in its workflow's result table. It differs from `outcome(c)`, which a parent reads and which may come from a run not yet accepted |

**Existence and certainty.**

| Relation | Definition |
|---|---|
| `stopped(c)` | The row of `c` departed after its grace, or an ingested stop names `c` |
| `cases` | A root that is not stopped, or a finished case, or a child that an owning run of a case in `cases` declares and that is not stopped. A root is a stay of a case relation's row, a started case, or a derived undo or check case. A finished case is in `cases` whatever else holds |
| `settled(c)` | A root, a finished case, or a child that `latest(p)` declares for a parent `p` that stands |
| `stands(c)` | `c` is settled, and `latest(c)` is neither failed nor rolled back |
| `decided(c)` | `c` stands and `latest(c)` is `base(c)` |

These nest: a decided case stands, a case that stands is settled, a settled
case is in `cases`. A declaration is *held* when it is owned and its case does
not want it through a latest run that stands.

**Effects.**

| Relation | Definition |
|---|---|
| `state(e)` | `compensated` when the undo of `e`, or an update that replaced `e`, is `confirmed`. Otherwise `idle` when `e` has no `Outbox` row or its newest is `retryable`. Otherwise its newest row's state |
| `valid(e)` | `latest(c)` names `e` for some `c` that stands |
| `wants(c, k)` | The effects of business key `k` that `latest(c)` names. When it names none, those in `owned(c)` |
| `contended(e)` | Some case in `cases` wants another effect of `e`'s key whose state is `idle` |
| `conflict(e)` | The key has an ingested resolution naming another effect, or it has none and `e` is contended. Under the action's `on_conflict = first`, the version with the earliest `ready_at` has no conflict |
| `yields(f, e)` | `f` is `failed` or `unknown`, `e` is declared as the reissue of `f`, and `valid(e)`. Or `f` is `failed` and the key's resolution names `e` |
| `blocks(f, e)` | `f` is another effect of `e`'s key, `state(f)` is not `idle` or `compensated`, `f` has not ended, and not `yields(f, e)` |
| `committed(e)` | A `Commitment` record names `e` |
| `kept_by_parent(e)` | A finished parent's sealed run declares a child, and `base` of that child declares `e` |
| `ended(e)` | `state(e)` is `confirmed` or `failed`, `e` is committed or a sealed run declares it, and no live unfinished case owns it. Or some `Outbox` row lists `e` in `ended` |
| `orphaned(e)` | `state(e)` is `attempting` or `confirmed`, `e` compensates nothing, no case in `cases` owns it, it is not committed, and no finished parent keeps it |
| `blocked(e)` | The action is paused, or its check case has not returned false on current data, or a budget has no room, or the clock is before `ready_at` |
| `admissible(e)` | `state(e)` is `idle`, `valid(e)`, not `conflict(e)`, no effect blocks `e`, and not `blocked(e)`. For an undo, see below |
| `eligible(e)` | `admissible(e)`. This is the gate's agenda |

**Undo.**

| Relation | Definition |
|---|---|
| `askers(e)` | The cases with a `Declared` effect record for `e`, and every case with a `Declared` child record for an asker |
| `undo_case(e)` | `e` is an orphan, `confirmed`, its action declares an undo, no live case declares another version of its key under an action with `update`, and no related orphan with an undo is in flight or was confirmed later. Two effects are related when one case has `Declared` records for both |
| `undo_admissible(e)` | `undo_case(e)`, and every asker of `e` in `cases` is decided |
| `asks(c, e)` | `c` stands and `latest(c)` names the undo of `e` |
| `asked_undo(e)` | `e` is `confirmed`, some case asks for its undo, every case in `cases` that owns `e` asks for it, and every other asker in `cases` is decided |
| Admissible, for an undo `u` of target `e` | `state(u)` is `idle`, `undo_admissible(e)` or `asked_undo(e)`, no admitted update of `e` is `attempting` or `unknown`, no effect blocks `u`, and not `blocked(u)` |
| `undoable(c)` | The effects in `owned(c)` that are `confirmed`, not committed, and whose action declares an undo, newest confirmed first |
| `open(c)` | The effects in `owned(c)` that compensate nothing and are `idle`, `attempting`, or `unknown` with no decision |
| `released(c, e)` | `e` is `compensated` and `c` has no `Declared` record for the undo of `e` |
| `updates(f, e)` | `f`'s action declares `update`, `f` is `confirmed`, not committed, owned by no case, not kept by a parent, no undo of `f` is `attempting` or `unknown`, and the latest run of a live case declares `e`, another version of `f`'s key |

**Agenda.**

| Agenda | Definition |
|---|---|
| `due(c)` | `c` is in `cases`, unfinished, and has no run or is rolled back |
| `open_calls(fp)` | A `Request` of kind `observe` with no unexpired `Result`, read by the latest run of a case that stands |
| `acceptable(c, '')` | `c` stands, is neither decided nor finished, and `latest(c)` is `done` or a timed wait |
| `acceptable(c, S)` | `c` is settled and unfinished, `S` is not sealed, `latest(c)` ended `S`, and every premise made in `S` or under it is current |
| `eligible(e)` | As above |
| `commit_due(e)` | `e` is past the gate and not committed, no undo of `e` and no update replacing it has an `attempting` row, and either the latest run of a case that stands declares `e` in `commit` mode, or `e` is maintained with a commit time that has passed while an owning run of a live case declares it |
| `stay_changes` | A row of a case relation with no open stay (`arrive`). An open stay whose row is gone (`leave`). A left stay whose row is back within the workflow's grace (`back`). A left stay whose grace has passed (`depart`) |
| `inbox(id)` | A row of an input table with no `Input` or `InputRejected` record for its `id` |
| `retirable` | S10 |

**Shown to people.** An approval appears in the `approvals` output exactly
while it has no answer and the latest run of a case that stands reads its
result. It disappears while its run is rolled back and returns unchanged if the
rerun asks again with the same fingerprint.

**Derived cases.** For each effect with `undo_case(e)`, a case of the derived
workflow `undo:<action>` exists with the effect's ID as its case ID and
`{effect_id, args, result}` as input. Its body declares the action's undo with
`compensates = e`. For each `idle`, valid effect of an action with a check, a
case of `hold:<action>` exists with input `{effect_id, args}`. Its body may
only read, and returns a boolean. The effect is blocked until that case's
latest run is done, current, and returned false. Neither kind of case may
declare an effect that can itself be orphaned (H7).

### S7. Scopes

A step, a loop iteration and a choice run inside the case's own run, as a
*scope*. A scope's result can be fixed independently of the rest of the body.

- **Names.** `step:<fn>:<label>`, `each:<name>:<index>`, `loop:<name>:<index>`,
  `first:<name>`, nested with `/`. Reads, calls, approvals, effects and timers
  made in a scope carry it, and calls and approvals hash it into their
  fingerprint.
- **Ending.** A run that finishes a scope reports it with the scope's output
  and input. The driver records a `ScopeEnd`.
- **Sealing.** When `acceptable(c, S)` holds, the settle step records
  `Accepted(run, S)`. That is the scope's *seal*. An iteration is sealed only
  after the one before it.
- **Effect of a seal.** Reads made in a sealed scope stop being live, so they
  no longer rerun the case. A later run that reaches the scope reads its
  `sealed` key and takes the output without running the scope. A keyed step
  whose sealed input differs from the arguments now given fails the run.
- **Racing executions.** A run that executed a scope afresh is rolled back
  once another run's execution of that scope is sealed, and its rerun reads
  the seal.
- **Ownership.** A case declares what a sealed scope declared, in the run that
  sealed it, while one of its owning runs reaches the scope. A sealed scope no
  owning run reaches is unreached, and its effects are orphans.
- **After an undo.** A sealed scope that declared an effect the engine later
  compensated is *voided*. A body that reaches it again runs it afresh as its
  next generation, `step:<fn>~<g>:<label>`.
- **Choices.** `ctx.first` ends its scope with the first wait to resolve, in
  argument order. Once sealed, a wait that resolves later changes nothing.

### S8. The driver's steps

Each step below is one handler. A handler takes its decision from lookups it
makes itself at a stated timestamp, never from the agenda item that woke it.
"Append" means include in the driver's next journal append and wait for it to
be durable.

#### Invoke (K1)

Input: a case `c` from `due`. One handler per case.

1. Choose `read_at`, the newest timestamp the engine is complete for. Hold
   compaction at `read_at`.
2. Build the warm snapshot at `read_at`: the case's input keys, every key the
   previous run of `c` read, and `version(c)`. If `version(c)` is absent and
   more than one version serves the workflow, stop and wait.
3. Send a worker registered for that version an invoke task with the snapshot,
   the reason, and the case's fixed deadlines.
4. Answer each `Need` with `current` at `read_at` for the keys asked. Refuse a
   key outside the runtime's declared relations.
5. If `max_needs` or `max_hold` is reached, cancel the task, release the hold,
   and start again from step 1 with every key learned so far in the warm set.
   Give up and report after `max_keys`.
6. On the result, release the hold and verify (below). On failure record
   nothing, count the violation, and back off the case.
7. Compute `ready_at` for each declared effect: if the previous latest run of
   `c` declared the same effect ID, keep its `ready_at`. Otherwise
   `read_at + action.settle`.
8. Append, in one append: the `Run`. One `Read` per key reported, with the
   value the driver sent. One `EffectDecl`, `ChildDecl` and `ScopeEnd` per
   declaration. One `Declared` per effect and child not already recorded for
   `c`. One `Request` per unanswered call and approval not already recorded.
   One `TimerSeal` per timer read with no fixed deadline, or with a different
   `sleep_until` time. The `Log` lines.

The append is unconditional: it reads nothing, accepts nothing and is never
refused. A run recorded after one of its values changed is simply rolled back
on arrival. A run recorded after its case finished is never read.

**Verification.** Reject the answer if any of these fails.

- Every key in `reads` was sent in the snapshot or a `Values` message.
- Every fingerprint, effect ID, obligation and scope label equals the value
  recomputed by S4.
- Every argument, result and output fits the types the version declares.
- `suspended_on` is non-empty exactly for `pending`, and each of its keys is in
  `reads`.
- `sleeps_until` equals the value recomputed from the reads.
- `reissue_of` is absent on issue 0.
- `ends` accompanies `done` only, and the run maintains no effect outside a
  scope unless it read that effect failed or compensated.

**Answering inline.** As an optimization, when a recorded run waits only on
calls it asked for the first time, the handler may run the Call step for up to
`eager_calls` of them and invoke the case again without waiting for the agenda.
The result must be indistinguishable from the agenda doing the same work.

#### Call

Input: a fingerprint from `open_calls`. One handler per fingerprint.

1. Look up that the call is still open.
2. Send an observe task to a worker whose version declares the observable.
3. On `ok`, append a `Result` with the result, and with
   `expires_at = stamp + expire_after` if the call declared one.
4. On a retryable error, a lost task, or an expired lease, retry by the
   observable's policy. After the last attempt, or on a permanent error, append
   a `Result` with the error and `expires_at = stamp + error_retry`. The body
   sees the error raised. When it expires and a run still awaits the call, the
   call is open again.

#### Settle (K7)

Input: `(c, scope)` from `acceptable`. One handler per case, so an acceptance
and a scope seal of one case never overlap.

1. Let `r` be `latest(c)`. Wait until the engine's frontier is past the stamp
   of `r`.
2. Look up `acceptable(c, scope)` at that frontier. If it does not hold, stop.
3. Append `Accepted(r, scope)`.

For scope `''`, if `r` has `ends`, this record is the *case seal*: from it on,
the case is finished, `latest(c)` is `r`, and no later run of `c` is read. It
is final. For any other scope the record is that scope's seal. The verdict of
step 2 lives in memory between steps 2 and 3. A crash there writes nothing and
the item is offered again.

When the record ends a child that every parent declared with a retention, its
`child_result` key becomes absent that long after the stamp.

#### Gate (K5)

Input: an effect `e` from `eligible`, or from the sweep. One handler per
business key, holding an in-process lock on the key for each step. Undos pass
the same handler on their own keys.

```
             admissible                  ok             its undo confirms
  idle ------------------> attempting ------> confirmed - - - - - - - -> compensated
    ^                       |  ^   |
    |  retryable refusal,   |  |   |  uncertain and window open:
    +- clean, attempt left -+  +---+  sent again
                            |
                            +----> failed    any other refusal, clean
                            +----> unknown   any other refusal, dirty
                            +----> unknown   uncertain and window closed
```

**Attempt.** Read `state(e)` and whether `e` is fresh.

- `idle`: look up `admissible(e)`. If it holds, append an `Outbox` row
  `attempting`. In the same append, if a standing run declares `e` in `commit`
  mode, append its `Commitment`. On the row record `replaces`, the orphan this
  version updates, if `updates(f, e)` holds for some `f`, and `ended`, the
  ended effects of the key that the admission passes. If it does not hold,
  append nothing.
- `attempting` and uncertain: if the stamp of the next append would fall
  inside `e`'s window, that is before window start plus `action.ttl` minus the
  task timeout, append another `attempting` row, whatever `admissible` says.
  Otherwise append `unknown`.
- Anything else: stop.

After an `attempting` row is durable, mark `e` fresh and go to Send.

**Send.** Clear the fresh mark. Send an act task carrying the action, the
arguments, the effect ID as idempotency key, and the attempt number. If an
update replaces an orphan, the update action runs in place of the action. A
lost task, after the reconnect grace, appends nothing and leaves `e`
uncertain. Any answer is recorded by this table, where *left* means
`attempts(e) < action.max_attempts`.

| Answer | `e` is clean | `e` is dirty |
|---|---|---|
| `ok` | `confirmed`, with the result | `confirmed`, with the result |
| `retryable`, attempt left | `retryable`: `e` is `idle` again and gives its key back | Nothing: `e` stays uncertain |
| `retryable`, none left | `failed` | `unknown` |
| `permanent` | `failed` | `unknown` |
| `unknown`, attempt left | Nothing: `e` is uncertain | Nothing: `e` stays uncertain |
| `unknown`, none left | `unknown` | `unknown` |

A dirty refusal never records `failed` and never makes the effect idle,
because the refusal says nothing about the earlier request. An exception the
action body does not classify is the answer `unknown`.

**Budget refusal.** An `idle`, valid effect that is over a budget declared with
`on_exceed = fail` gets a `failed` row without being sent.

**Sweep.** On activation and every `sweep` interval, find every effect that is
`attempting` and not fresh, and run Attempt for it. This is the only recovery
the gate needs.

**The lock.** An effect holds its business key while its state is
`attempting`, `confirmed`, `failed` or `unknown`. A `retryable` row gives the
key back. So does the confirmation of its undo. A `failed` or `unknown` effect
yields the key only as `yields` defines. An ended effect holds no key. A
`failed` or `unknown` effect is never sent again.

**Retry timing.** After a `retryable` refusal the handler waits the action's
backoff before the next Attempt. This is timing only. No rule reads it.

#### Commit (K9)

Input: an effect from `commit_due`. Same handler and lock as the gate.

1. Look up that `commit_due(e)` still holds.
2. Append a `Commitment` for `e` with its obligation.

A commitment is written in exactly three places: with the `attempting` row of
an effect a standing run commits, here for an effect past the gate that a
standing run commits (a *conversion*), and here for a maintained effect whose
commit time passed. A committed effect is never an orphan and is never listed
as undoable.

#### Stays

Input: an item from `stay_changes`. One handler per row key. Look up that the
change still applies and append the `Stay` record. `arrive` opens stay `n`,
which is case `<key>` for `n = 0` and `<key>~<n>` after. `depart` stops the
case: what it maintains is orphaned and undone, and what it committed stays.

#### Ingest

Input: an input row from `inbox`. One handler per `id`.

1. Validate: a start names a workflow of a live version and an unused case ID.
   An event or stop names an existing case. An approval response names an open
   approval. A conflict resolution names an effect of a contended key. An
   effect decision names an `unknown` effect with no decision.
2. Append an `Input` record with the row's fields, or an `InputRejected` with
   the reason.

An approval response's `Input` is what makes the approval's `result` key
present. A decision is never taken back: an effect has at most one.

#### Tick

When the journal's upper has fallen more than twice `margin` behind the
minimum frontier of the engine's other inputs, make an empty append that
advances it to that frontier minus `margin`. It writes no record
([I4](#i4-timestamps)).

#### Appending

Every step above ends in an append. All appends follow one procedure.

1. Collect the records of every handler that is ready. Each came from a
   decision made at a view of the engine whose frontier covers the journal up
   to the upper `u`.
2. `compare_and_append` them, expecting `u`.
3. On success, the records are durable. Handlers continue.
4. On a mismatch, another replica appended. Wait until the engine's frontier
   covers the new upper. For each pending record, check its step's condition
   again by lookup. Keep those that still hold, drop the rest, and go to 2.

A `Run` record and its companions have no condition: a run is never refused.
They are retried as they are. An `Outbox` outcome's condition is that the
effect's newest record is the `attempting` record this replica wrote.

#### Claiming dispatch

On receiving a valid `Register` whose ticket names this replica: look up the
newest `Dispatcher` record. If it names this replica and this incarnation,
proceed. If the ticket's epoch does not exceed the recorded epoch, refuse with
`not_dispatcher`. Otherwise append
`Dispatcher(this replica, this incarnation, ticket epoch)` by the procedure
above. Once it is durable, start the Invoke, Call and Gate loops, wait
`resume_grace`, and run the gate's sweep.

Before accepting a connection or sending any task, check that the newest
`Dispatcher` record names this replica and this incarnation. If it does not, send nothing, close
worker connections, and stop the worker-facing loops. Journal-only steps
continue.

#### Recovery

No recovery step exists beyond the above. An invocation in flight recorded
nothing, so its case is still due. A settle verdict in memory wrote nothing.
An `idle` effect is attempted when admissible. An `attempting` effect that the
dispatcher did not just write is uncertain and takes the uncertain branch of
Attempt.

### S9. Relations and duplicate keys

A `row` key reads the declared relation's arrangement by key. The engine
counts rows per key for every relation whose key the planner cannot prove
unique.

- **Lookup.** If more than one row has the key at `read_at`, the key's value is
  an error. The body's read raises `DuplicateKeyError`. Uncaught, the run is
  `failed`, with the read recorded. A failed run withdraws nothing, so what the
  case decided before is held: nothing new is sent and nothing is undone. When
  the duplicate goes away the recorded read no longer matches and the case runs
  again. The key is never treated as absent, since `.get` would then report a
  missing row.
- **Case relation.** Rows that share a key are one case, which exists while at
  least one such row does. Its input read fails as above.
- **Reporting.** Each duplicated `(relation, key)` appears in `attention` as
  `duplicate_key` for as long as it lasts.
- **NULL keys.** A row with NULL in a key column cannot be looked up and starts
  no case.

### S10. Retirement

`retirable` is the set of journal records that satisfy one of the rules below.
The Retire step retracts them, in ordinary appends, at a bounded rate. Each
rule must be *monotone*: a record that satisfies it at one timestamp satisfies
it at every later one.

| Rule | Retirable records |
|---|---|
| Stale runs | The `Run`, `Read`, `EffectDecl`, `ChildDecl`, `ScopeEnd` and `Log` records of a run that is not an owning run of its case, that no `Accepted` record names, and that is not the newest done run of its case |
| Sealed reads | `Read` records made in a sealed scope, of a run the seal does not need |
| Superseded results | A `Result` that a newer `Result` for the same fingerprint replaced |
| Dead requests | A `Request` and its `Result` that no kept run reads |
| Ended cases | Every record of a case that is finished or stopped, whose effects all have final states with no undo outstanding and none inside a budget window, whose children are all retirable, that no kept run of another case names, and whose end is older than the runtime's `RETENTION` |
| Applied inputs | An `Input` or `InputRejected` whose case is retired |

Never retired while the case is kept: `Declared`, `Accepted`, and `Outbox`
records. When a case is retired, each of its confirmed or failed effects keeps
one `Outbox` record so its business key is never admitted again.

Retirement must be invisible: retracting a retirable record changes no
relation in S6.

### S11. Versions and rollout

- Each workflow has rollout settings: a live version, optionally a canary
  version with a percentage, and a drain flag.
- `version(c)` is the canary version when `crc32(case ID) mod 100` is below the
  canary percentage, otherwise the live version. With drain, a case that has
  run keeps the version of its newest run.
- Every run reads `version(c)` and records it as a read. Changing a rollout
  therefore rolls back the runs of the affected cases, and they run again on
  their new version.
- An undo or check case runs on the live version of the workflow whose case
  declared the effect.
- Two versions that declare the same action or observable must declare it
  identically. `ADD VERSION` refuses otherwise.

### S12. Task payloads

Payloads are JSON. Field names are normative.

**Invoke request.**

| Field | Meaning |
|---|---|
| `invocation_id` | Unique per invocation. For logs and tracing only |
| `workflow`, `case_id`, `code_version` | What to run |
| `reason` | Why the case is due. For logs only. A body must not branch on it |
| `read_at` | The timestamp of every value. Becomes `ctx.now` |
| `snapshot` | `{values: {key: value}, absent: [key]}`. A key in neither is not in the snapshot |
| `timers` | Deadlines the case already fixed, by timer or race key |

**Invoke result.**

| Field | Meaning |
|---|---|
| `status` | `pending`, `done` or `failed`. Over a transport without `Need`, also `needs` with only `missing` set |
| `reads` | `{key, premise, scope, fire_at, ref}` for every key read, in first-read order. Keys only, no values |
| `calls` | `{fingerprint, request, scope}` for each call whose result was absent |
| `approvals` | `{fingerprint, name, queue, show, material, scope}` for each approval whose result was absent |
| `effects` | `{effect_id, action, key, args, issue, reissue_of, compensates, mode, obligation, commit_after_ms, commit_at_ms, scope, spend}` for every effect declared this run |
| `children` | `{workflow, case_id, input, retain_ms, scope}` |
| `scopes_done` | `{scope, output, input}` for each scope that ended in this run |
| `output` | The return value, or the value given to `ctx.end` |
| `ends` | True when the body returned `ctx.end`. With `done` only |
| `error` | `{type, message, traceback}` for `failed` |
| `suspended_on` | For `pending`, the keys whose absence made the body wait |
| `sleeps_until` | For a timed wait, its deadline |
| `logs` | `{level, message, fields}` |

**Observe.** Request `{observable, version, args, fingerprint, attempt}`.
Result `{status: ok, result}` or
`{status: error, class: retryable or permanent, error}`.

**Act.** Request
`{action, effect_id, idempotency_key, args, attempt, replaces}`. Result
`{status: ok, result}` or
`{status: error, class: retryable, permanent or unknown, error}`.

### S13. Assumptions

The guarantees below hold under these.

| # | Assumption |
|---|---|
| A1 | Persist's `compare_and_append` is linearizable, and a shard's contents at a timestamp below its upper never change |
| A2 | A body is a function of its snapshot, `read_at`, its fixed deadlines and its code version |
| A3 | An observable may be called more than once |
| A4 | An action body classifies outcomes honestly: `ok` means the write happened, `retryable` and `permanent` mean this request did not write, `unknown` means either. A lost answer also means either |
| A5 | The target of an action with a nonzero `ttl` deduplicates by idempotency key and replays the first result for at least `ttl` plus one task timeout |
| A6 | No undo or check case declares an effect that can be orphaned, and child nesting is acyclic |
| A7 | An `unknown` effect is reissued only on an operator's decision |
| A8 | For liveness only: handlers with work run, a replica becomes active, workers answer, and inputs change finitely often |

Consistent appends from several writers and commit-ordered stamps are not
assumptions. The journal provides them.

### S14. Properties the implementation must uphold

These are the acceptance criteria for the engine and driver. The TLA+
specification states each, and the test suites check them.

| Property | Statement |
|---|---|
| Seal is final | A finished case stays finished with the same sealed run. A sealed scope keeps its run and output |
| Accepted was valid | An accepted run was, at some instant after it was recorded, the latest run of a settled case, current, and done or a timed wait |
| Withdrawal is decided | An effect becomes an orphan only because a valid run of each case that declared it omits it, and so does every later run |
| No held admission | An `attempting` row is written for an idle effect only if the newest run of a settled case names it, is current and did not fail |
| No undo while undecided | An `attempting` row is written for an idle undo only if every case that asked for its target and still exists is decided, or asks for the undo |
| Recorded before applied | A write happens at a target only for an effect with an `attempting` row |
| Applied once | An effect's write happens at most once. For a nonzero `ttl` this relies on A5 |
| One write per key | Of the effects of one business key, at most one is written and not compensated, not counting an `unknown` effect whose reissue an operator chose, an ended effect, or an orphan an update replaced |
| Outcome is true | A `confirmed` effect was written. A `failed` effect was not |
| Final is stable | A `confirmed`, `failed` or `unknown` row never changes |
| Given up is dead | A `failed` or `unknown` effect is never sent again |
| Once per obligation | For a commit obligation, at most one effect is `attempting`, `confirmed` or `unknown` |
| Committed is kept | A committed effect is never compensated |
| Undo newest first | Orphans one case declared are undone newest confirmed first, one at a time |
| Retirement is invisible | Retracting a retirable record changes no derived relation |
| Reactive | Under A8, the newest run of every unfinished case becomes current, a current done run is accepted, and no effect stays `attempting` or admissible |

### S15. What is not guaranteed

Users and implementers should not assume these.

- **Atomicity with the outside world.** An `attempting` row and an acceptance
  each stand on a lookup. A change that lands after the lookup does not stop
  the write that follows, and a change after an `attempting` row does not stop
  its send. The consequence is an undo, not prevention.
- **Progress while a case is undecided.** A case that stays pending on anything
  but time, failed, or rolled back keeps what it holds, keeps a contended key
  contended, and keeps undos of what it asked for waiting.
- **No repeat after an undo.** A maintained effect that was undone and is
  declared again is sent again, under its next issue. A write that must not
  repeat is committed.
- **A zero `ttl` and a crash.** A crash between an `attempting` row and its
  send cannot be told from one after it. Such an effect ends `unknown`.
- **Uncertainty resolves itself.** An `unknown` effect, and an undo that ends
  `failed` or `unknown`, wait for an operator.
- **Effects of one run together.** The effects one run declares are admitted
  one by one.
- **First through the gate.** Of two versions of a key declared at different
  times, the first to get its `attempting` row takes the key.
- **Deduplication across runtimes.** A business key is exclusive within one
  runtime only.

### S16. Configuration

| Setting | Default | Meaning |
|---|---|---|
| `margin` | One timestamp interval | How far the journal's upper trails the engine's other inputs |
| `max_needs` | 8 | `Need` messages answered in one invoke task |
| `max_hold` | 5 s | Longest an invocation holds its read timestamp |
| `max_keys` | 10,000 | Keys learned across restarts of one invocation |
| `eager_calls` | 4 | Calls one invocation may answer inline |
| `sweep` | 60 s | Interval of the gate's sweep |
| `error_retry` | 5 min | How long a call's error result stands |
| `lease` | 30 s | Task lease, renewed by heartbeats |
| `resume_grace` | 60 s | How long a lost act task waits for its worker to reconnect |
| `retire_rate` | 1,000 records per append | Bound on retractions per append |
| Per action | | `key`, `settle`, `ttl` (0 means not idempotent), `max_attempts`, `backoff`, `on_conflict` (`hold` or `first`), `undo`, `update`, budgets, check |
| Per observable | | `version`, `max_attempts`, `backoff` |
| Per workflow | | case relation, `grace` |

## Implementation

This section maps the design onto the code as it stands, naming the extension
points and the changes each needs. File references are to the repository at
the time of writing.

### I1. Where the runtime lives in the controllers

The compute controller owns a runtime. The engine has to import index
arrangements and serve lookups from arrangements, which only compute can do,
and compute's read-only mode and per-collection `AllowWrites` are what the
driver needs.

Compute has one precedent for a dataflow that is not built from a plan: the
logging dataflow (`src/compute/src/logging/initialize.rs`). It is constructed
by hand-written code, and it registers its arrangements in the replica's
`TraceManager` under `GlobalId`s so they can be imported and peeked like any
index. The engine follows that precedent, with one difference: it is created
by a command, so that it has an `as_of` and takes part in reconciliation.

- `DataflowDescription` gains an optional `workflow_engine` field holding the
  runtime's description. A dataflow with it set has no `objects_to_build`. Its
  `source_imports` are the journal, the input tables and the configuration
  table. Its `index_imports` are the relation indexes (I2). Its
  `index_exports` are the engine's own arrangements.
- `build_compute_dataflow` (`src/compute/src/render.rs`) imports sources and
  indexes as it does today, then calls the engine's constructor in
  `mz-workflow` in place of rendering plans, then exports the arrangements the
  constructor returns.
- No new command is needed for creation. `CreateDataflow`, `Schedule` and
  `AllowCompaction` apply unchanged, and command history reduction treats the
  engine like any dataflow with index exports.

### I2. The dataflows of one runtime

A runtime is several dataflows, most of them ordinary.

| Dataflow | How it is built | Runs on |
|---|---|---|
| One per declared relation | An ordinary index on the relation's key, planned and optimized by the existing pipeline. Not a catalog item: it has a transient ID and is rebuilt on boot, as curated metric sinks are (`src/adapter/src/coord/metric_sink.rs`) | Every replica |
| The engine | Hand-written, as in I1 | Every replica |
| One per result or introspection table | An ordinary dataflow that reads one engine arrangement, applies a projection and casts, and ends in the existing materialized view persist sink | Every replica |

Three consequences.

- **A relation can be any relation.** Because the relation index is planned by
  the normal pipeline, a plain view is inlined into its dataflow like any view
  an index is built on. The restriction to targets that exist as data is not
  needed. If an index on exactly the key columns already exists on the
  cluster, the engine imports that one and no second is built.
- **Typed columns are planned in SQL.** The engine exports each result and
  introspection collection in a generic shape. The table's dataflow turns it
  into the table's typed columns with an ordinary map, filter and project, so
  the mapping from user types to SQL types lives in the planner.
- **Tables do not restart the engine.** Creating or dropping a table creates
  or drops one small dataflow that imports an engine arrangement.

**Storage collections.** The journal is a storage collection created with
`CollectionDescription::for_other`, as a materialized view's is. So is each
result and introspection table's shard. No table is written by a compute
dataflow today, so the catalog needs a new table data source,
`DataSourceDesc::WorkflowExport { runtime, reference }`, beside
`IngestionExport`. Input tables are ordinary tables written through txn-wal,
with a marker linking them to the runtime and a fixed schema.

**Configuration.** Manifests and rollout settings reach the engine as data.
The coordinator writes them to one builtin table,
`mz_internal.mz_workflow_config`, in the catalog transaction that applies the
DDL. The engine imports that table filtered to its runtime. So `ADD VERSION`
and `SET ROLLOUT` take effect at a timestamp, like any table write, and the
driver reads manifests for verification from the same arrangement.

### I3. The driver inside clusterd

**Where it runs.** The driver is an async task in process 0 of each replica.
The controller already sends commands to process 0 only
(`src/compute-client/src/service.rs`). Its journal-only half starts when the
journal collection receives `AllowWrites`. Its worker-facing half starts when
it claims dispatch (I5).

**Agenda.** Each agenda collection ends in an operator that exchanges every
record to worker 0 and pushes updates and frontier progress into a channel the
driver reads. `MetricSink` hands data to a component outside the dataflow the
same way (`src/compute/src/sink/metric_sink.rs`).

**Lookups.** A lookup is a small dataflow-native request, so that it works
across workers and processes.

1. The driver sends `(request, key, read_at)` into an input on worker 0.
2. The request is exchanged by the key's hash to the worker that owns it.
3. A lookup operator there reads the arrangement as of `read_at` and emits the
   answer, which is exchanged back to worker 0 and returned to the driver.

The lookup operator holds its own clone of the trace handle. It keeps logical
compaction at the oldest `read_at` any invocation in flight is using, and sets
physical compaction to the empty frontier so that it does not pin merging.
This is what an index peek does (`PendingPeek::index` in
`src/compute/src/compute_state.rs`). An exported arrangement must not be given
a reader that pins physical compaction (see the note in
`Context::export_index`).

**Writes.** The driver opens a `WriteHandle` on the journal's shard from the
replica's persist client cache, as the materialized view sink does, and calls
`compare_and_append`.

### I4. Timestamps

This is the detail most likely to decide whether a step is fast.

The engine's frontier is the minimum over its inputs. A table's readable
frontier advances when something is written to any table, and otherwise once
per `default_timestamp_interval`, one second by default. Sources and
materialized views advance on a similar cadence. If the driver wrote the
journal at the wall clock, each record would sit at a timestamp the other
inputs had not reached, and the engine could not act on it until their next
tick. Every step would wait up to a second.

So the journal runs slightly behind its sibling inputs.

- **Append at the upper.** An append is made at `t = upper` and advances the
  upper to `t + 1`. This is the smallest timestamp persist allows and it
  consumes one millisecond of timestamp space.
- **Follow, with a margin.** Let `f` be the minimum frontier of the engine's
  other inputs. When the journal's upper falls more than `2 × margin` behind
  `f`, the driver advances it to `f − margin` with an empty append. `margin`
  defaults to one timestamp interval.
- **Result.** There are about a thousand free timestamps below `f` for every
  second of real time, and an append takes several milliseconds, so the
  journal does not catch up with `f` under load. A record is visible to the
  engine as soon as it is durable and read back. The cost is that the engine
  sees other inputs up to about two intervals late, and timers fire that much
  late. Both are acceptable for the target workloads, and lowering the
  timestamp interval lowers both.

`read_at` for an invocation is the engine's frontier minus one. Stamps are
still strictly increasing and in commit order, because the upper only moves
forward.

### I5. Writers and the dispatcher

Nothing about a runtime is targeted at one replica by the controller.

- The engine and table dataflows run on every replica.
- `AllowWrites` for the journal goes to every replica, as it does for a
  materialized view's shard. A driver starts its journal-only half when it
  receives it. A read-only controller sends no `AllowWrites` at all
  (`ComputeController::allow_writes`), so during a zero-downtime upgrade no
  driver in the new generation writes until it is promoted.
- Compute needs no single-replica scheduling for this. That matters, because
  it has none: only a static `target_replica` chosen when a dataflow is
  created, and nothing that re-places a targeted dataflow when its replica
  goes away.

The one thing that is single, dispatching to workers, is settled between
`environmentd`, the ticket and the journal, as described under
[One dispatcher](#one-dispatcher-failover-and-upgrades).

- The coordinator chooses the replica to hand out in the handshake from the
  replica statuses it already tracks (`cluster_replica_statuses`), lowest ID
  among those ready.
- The dispatch epoch is a timestamp from the oracle, so it increases across
  `environmentd` restarts and deploy generations with nothing extra stored.
- The replica's claim is a journal record, appended conditionally like any
  other.

### I6. Journal format and upgrades

- **Encoding.** One persist shard whose key is a protobuf-encoded record with
  the record kind and case first, so the engine can split kinds cheaply. The
  value is empty. The diff is `+1` for a record and `−1` for its retraction.
- **Evolution is additive.** A release may add record kinds and optional
  fields. It may not change the meaning of an existing field or rewrite
  existing records.
- **Two-release rule.** A new kind or field is first shipped as readable, and
  written only from the following release. During a zero-downtime upgrade the
  old generation is the writer until cutover and the new generation only
  reads, so the new one must read what the old one writes. After a rollback
  the old code must read what the new one wrote, which the rule guarantees.
- **Rule changes.** The engine keeps no derived state durably, so a release
  that changes a rule changes what the engine derives from the same journal
  from the moment the new generation is promoted. Result and introspection
  tables converge, because their sinks correct the shard to match. A rule
  change that could make an effect newly admissible or newly orphaned is a
  behavior change and needs the same care as any change to what gets sent.

### I7. Handshake and tickets

- **Endpoint.** A route on `environmentd`'s external HTTP server, in the base
  group, taking the `AuthedClient` extractor like `/api/sql`. It is reachable
  through balancerd today. The server is HTTP/1 only, which is fine for a
  single request.
- **Checks.** The handler sends a new adapter command, following the pattern
  of `Command::InjectAuditEvents`. The coordinator resolves the runtime, runs
  the privilege checks against the session's role, checks the version and
  digest, chooses the replica for worker connections (I5), and returns the
  route and a ticket carrying the dispatch epoch.
- **Tickets.** A ticket is a JWT signed with EdDSA, using `jsonwebtoken` with
  the `aws_lc_rs` backend, both already workspace dependencies. Ed25519 key
  generation with `aws_lc_rs` already exists in `src/ssh-util/src/keys.rs`.
- **Keys.** `environmentd` generates a key pair when it starts and never
  stores the private key. The public key is sent to replicas in
  `ComputeParameters` through `UpdateConfiguration`, which is merged and
  replayed on reconnect and does not disturb dataflows. A restarted
  `environmentd` has a new key. Open streams are unaffected, since a ticket is
  checked when presented, and a worker's next renewal gets a ticket under the
  new key. No secret is stored or distributed, and a replica cannot mint
  tickets.
- **Read-only.** A read-only `environmentd` answers the handshake with `503`.

### I8. Routing a worker to the replica

Balancerd's existing behavior
(`src/balancerd/src/lib.rs`) fixes what is possible. It keeps only the first
label of the TLS server name, substitutes it into a template to get a host,
resolves that host, and relays bytes. It uses one certificate for every name.
It sets no ALPN. In self-managed deployments its template has no placeholder,
so the server name is ignored and every connection goes to `environmentd`.

**The route.** The handshake returns a *route*, a short string that names one
replica process: `<cluster>-<replica>-<generation>-<process>`, for example
`u1-u3-7-0`. The process is always 0, where the driver runs. The four parts
are what the replica's pod name is built from
(`{prefix}cluster-{cluster}-replica-{replica}-gen-{generation}-{process}`),
and pods are in `environmentd`'s own Kubernetes namespace.

**The worker listener in balancerd.** A third public listener, with its own
TLS context using the same certificate and an ALPN callback that selects `h2`.
It has its own resolver template, which turns a route into a pod's DNS name
and the worker port. After that it is the existing relay.

| Deployment | Server name the worker presents | How balancerd finds the pod |
|---|---|---|
| Cloud, many environments per balancer | `<route>--<environment label>.<domain>` | Split the first label at `--`. Resolve the environment label as today, which yields `environmentd`'s service name and so its namespace. Build the pod's name from the route and connect to it in that namespace |
| Self-managed, one environment per balancer | `<route>.<balancer host>` | The namespace and name prefix are static arguments from orchestratord. Build the pod's name from the route |
| No balancer: emulator, or workers inside the cluster network | None | Not involved. The handshake returns the replica's worker address and the worker connects directly, without TLS |

`environmentd` composes the server name from the route and the `Host` header
of the handshake request, which is the name the worker used to reach the
environment. Which row applies is a deployment setting passed to
`environmentd`.

**Requirements this places on deployments.**

- *Certificates and DNS.* The server name is a new first label under the
  environment's domain, so the balancer's certificate and DNS must cover it
  with a wildcard. In self-managed deployments the certificate's names come
  from the user's configuration, so this is a documented requirement, and
  direct connection is the alternative when workers run inside the cluster
  network.
- *Label length.* A DNS label is at most 63 characters. Route plus
  environment label fits with room, since IDs are short. The handshake fails
  with a clear error if it would not.
- *Network policy.* Where orchestratord's internal policies are on, pods of
  one environment may already reach each other, and balancerd's pods carry the
  environment's label, so balancerd may reach replicas. The ingress policy for
  balancerd lists its SQL and HTTP ports and gains the worker port.
- *The hop to clusterd is not encrypted.* `clusterd` has no certificate, and
  controller traffic to it is plaintext today. The worker hop is HTTP/2
  without TLS inside the cluster network, which the existing `tonic` servers
  in the codebase already accept. A ticket crosses that hop in the clear. This
  matches the current posture and should be called out in security review.

**Long-lived streams.** The relay has no idle timeout and no maximum
lifetime. Its limits bear on workers as follows.

- Worker streams count against balancerd's connection limit, 5,000 by default
  and shared with SQL and HTTP.
- On shutdown balancerd stops accepting after a wait, then gives connections
  up to nine minutes, then exits. It cannot send an HTTP/2 `GOAWAY`, because
  it does not parse the stream. A worker sees the stream drop, repeats the
  handshake and reconnects, and an effect in flight is covered by the
  reconnect grace.
- Workers send HTTP/2 keepalive pings so that a dead path is noticed in
  seconds.

**The emulator.** The process orchestrator gives each named port a Unix
socket, and can proxy it to a TCP listener on an ephemeral port
(`src/orchestrator-process/src/lib.rs`). A new named port, `worker`, gets its
socket automatically. For workers outside the container, the orchestrator
must report the proxy's bound address so the handshake can return it.

### I9. Code changes, by area

Adding `CatalogItem::MetricSink` is the closest recent example of a new item
kind, and the list follows what it touched.

| Area | Change |
|---|---|
| Parser | `CREATE`, `ALTER`, `DROP`, `SHOW` for `WORKFLOW RUNTIME`. `CREATE TABLE ... FROM WORKFLOW RUNTIME` |
| Planning | Plans for the above. `CatalogItemType` and `ObjectType` variants. Privilege rules for `USAGE`. The feature flag |
| Durable catalog | A new item variant and proto version with a no-op upgrade. The table data source `WorkflowExport` |
| In-memory catalog | `CatalogItem::WorkflowRuntime` holding relations, versions, rollout, and the IDs of its journal and engine arrangements |
| Adapter | Sequencing for each statement. Bootstrap that recreates the relation indexes, the engine and the table dataflows. Drop handling. The handshake command. Builtin table updates for `mz_workflow_config` and the `mz_internal` relations |
| Compute types and client | `DataflowDescription.workflow_engine`. The ticket key in `ComputeParameters` |
| Compute | The engine branch in dataflow rendering. Hosting the driver task. The agenda and lookup operators |
| `mz-workflow` (new) | Engine programs, journal codec, driver, worker protocol and gRPC server, identity hashing, verification |
| clusterd and orchestration | The `worker` port and listener. Reporting TCP addresses in the process orchestrator |
| environmentd | The handshake route. Ticket signing |
| balancerd and orchestratord | The worker listener with ALPN, its resolver template and route parsing. Arguments and the ingress policy port |
| Tests | As listed under [Testing](#testing) |

### I10. Rules the earlier sections left loose

**Ties.** Records in one append share a stamp. Where a rule orders two
records, either they are records of one case, one scope or one effect, which
never share an append because their handler waits for durability between
steps, or the rule breaks a tie by a fixed key. Undo order among effects
confirmed at one stamp, budget order among effects with one `ready_at`, and
`on_conflict = first` all break ties by effect ID.

**Budgets.** For an action's budget `b` with partition `p`:

- An effect's *spend* in `b` is one unit toward a rate limit and its declared
  value toward a value limit, in the partition given by its arguments.
- Spend counts from the effect's first `attempting` row. It stops counting
  when the effect ends `failed`, and when it is `compensated` unless the
  budget counts undone effects.
- *Use* at time `t` is the spend whose first `attempting` row is within the
  budget's window before `t`. Windows slide, so use drains with no action.
- An idle, valid effect is *over alone* if use, not counting itself, plus its
  own spend exceeds the limit.
- Effects that are otherwise admissible and not over alone are *contenders*.
  They take the room left in order of `ready_at`, then effect ID. An effect is
  over budget if use, plus the spend of contenders ahead of it, plus its own,
  exceeds the limit.
- An effect over a budget whose policy is to wait is blocked. One over a
  budget whose policy is to fail gets a `failed` row from the gate without
  being sent.

**Loops.** These extend S7.

- An iteration of `ctx.each` over a sequence has input
  `{chain, prev, seed}`: its chain hash, the scope of the iteration before it,
  and the loop's seed. The loop reads its items' seals from the last down to
  the first that is sealed. If that seal's chain differs from the chain of the
  items now given, the run fails, because the sequence changed under a sealed
  prefix.
- An iteration of `ctx.loop` has output `{state, stop}` and input
  `{seed, prev}`. The loop reads its `checkpoint` key, starts after the newest
  sealed iteration with that iteration's state, and skips the loop when its
  `stop` is true.
- A checkpoint read is recorded in the scope of the iteration after the
  newest sealed one, so a seal that moves the checkpoint does not roll back
  the run that read it.
- A loop over a case's events reads the checkpoint, then the events after the
  sealed iterations.
- If the engine compensates an effect that any iteration declared, the loop's
  checkpoint is voided and the loop runs again as its next generation.

### I11. Expected cost of a step

Not measured. With the timestamp policy of I4, a step that records one thing
costs one `compare_and_append`, the time for the engine to read the record
back and update, and for a step that involves user code, one round trip to a
worker. Against the prototype's roughly 0.3 to 0.5 s, the two SQL commits, the
fresh read through a session, and the subscription tick are gone. The slice
proposed under [Minimal Viable Prototype](#minimal-viable-prototype) exists to
measure this before the rest is built.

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

A good next prototype is a thin slice of phase 1: the journal with conditional appends,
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

Technical questions that earlier drafts listed here are settled in
[Implementation](#implementation): which controller owns a runtime, reading
plain views, the order of records in one append, journal upgrades, and how a
server name routes to a replica. What remains is below.

**Product decisions.**

1. **Naming.** `WORKFLOW RUNTIME`, `WORKFLOW`, or `AGENT`? The object holds many
   workflows, which argues against plain `WORKFLOW`. The keyword `RELATION` and
   the shape of its clause are also a sketch.
2. **Result rows.** Whether the row shows the newest accepted output, as
   proposed, or the newest output accepted or not. Whether a result table
   should carry a column saying the case is deciding again. Whether a case that
   ended with `ctx.end` should keep its row only for `RETENTION`.
3. **Schemas.** The columns of the introspection and input references are a
   proposal, and each is a compatibility commitment. The prefixes for user
   fields, `jsonb` for nested objects, and refusing a version that retypes a
   column some table has are the least settled parts.
4. **History.** Tables forget a case after `RETENTION`. Is "keep it yourself
   with a sink" enough, or do we want an append-only history that is never
   retracted?
5. **Input table growth.** Ingested input rows stay in the user's table until
   the user deletes them. Should the runtime, or a table option, expire them?
6. **Business key records.** One record per confirmed effect is kept forever so
   its business key is never admitted twice. Should an action be able to
   declare how long that matters?
7. **Isolation.** Should a runtime require a dedicated cluster, or only
   recommend one?
8. **Where the SDK lives,** and how it relates to the packages the
   [Materialize SDK](20260706_materialize_sdk.md) design proposes.

**To confirm outside this repository.**

9. **Cloud certificates and DNS.** I8 assumes the cloud balancer's certificate
   and DNS cover a new first label under an environment's domain, and that
   replica pods in cloud follow the naming the Kubernetes orchestrator
   produces. Neither is visible from this repository.
10. **Corporate proxies.** gRPC needs HTTP/2 end to end, which some outbound
    proxies break. Do we need a WebSocket fallback carrying the same messages?

**To measure.**

11. **Step cost and the timestamp margin.** I4 and I11 are reasoned, not
    measured. The first slice should measure a step and how far behind its
    inputs the journal must run. It should also measure how much work is
    wasted when several replicas attempt the same journal-only steps, and
    whether the standby delay is enough to keep that small.
12. **Memory for large relations.** Each declared relation is fully arranged on
    every replica. Whether very large relations need an alternative, such as
    arranging a declared projection of columns, depends on what users point
    runtimes at.
13. **Zero-setup introspection.** The engine's arrangements are registered like
    log arrangements, so they could be exposed as per-replica introspection
    relations with no tables created. Worth doing if debugging without setup
    proves to matter.
