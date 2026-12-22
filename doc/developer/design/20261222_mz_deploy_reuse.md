# mz-deploy: SQL reuse and environment gating without templates

- Associated: [mz-deploy design](20260610_mz_deploy.md)

## The Problem

Teams evaluating mz-deploy ask for "something like Jinja". mz-deploy has
psql-style variables, a profile suffix, and per-profile file variants, and
nothing for sharing logic between views. When we looked at what people do with
their dbt macros, or would do with them, the requests turned out to be five
different problems:

| # | Need | Examples | Frequency |
|---|------|----------|-----------|
| A | Reuse a scalar expression | Composite and surrogate keys, date and timezone parsing (one macro is a 700-line `CASE`), sentinel-value cleanup, hash to GUID in another database's byte order, a decoder made of about 95 nested `replace()` calls | Nearly every request, often used in 20 or more views |
| B | Reuse a lookup against a reference table | Enum id to description, station to UTC offset | Two teams |
| C | Reuse a whole query with a small variation | View families that differ only by time grain, with identical aggregates | One team |
| D | Union relations whose columns differ | A helper that standardizes unioned models | One team |
| E | Run an object only in some environments | Data-quality monitors that belong only in production, merged work that is not ready for production, heavy models switched off in development to save money | One team, about 44 models |

The cost of having no answer to A is correctness, not only tedium. In one
project a hand-expanded surrogate key macro used the wrong null placeholder in
222 places across 30 files, and every resulting hash was wrong.

E is not templating. dbt users express it in Jinja because Jinja is where dbt
puts configuration.

## Success Criteria

- Shared logic is written once, and changing it redeploys exactly the views
  that use it.
- Everything in a project file is SQL. There is no second language to evaluate
  before the parser, the typechecker, or the editor can understand a file.
- `compile` still answers offline, and errors point at the line the user wrote.
- Reuse does not make a query plan worse than the hand-written equivalent.
- A project does not have to be rewritten if the server gains the same feature.

## Out of Scope

- **Environment naming and layout.** Mapping databases to arbitrary names per
  environment, and per-profile `dependencies` and `types.lock`, are real gaps.
  They belong in profile configuration and need their own design. Cluster
  aliasing already works with `IN CLUSTER :"alias"`.
- **Generating SQL from the catalog.** One team uses a macro to emit a rename
  list for every column of a source table. mz-deploy knows those columns, so an
  editor action that writes the list into the file once would fit better than a
  construct that regenerates it on every compile.
- **Tuning rewrites**, such as filling in group size hints at deploy time.
- **User-defined aggregates, recursion, and procedural bodies.**

## Solution Proposal

Do not add a template language. Add two things:

1. **SQL functions as project objects** (A, B, C). A function is one more file,
   in PostgreSQL's `CREATE FUNCTION ... LANGUAGE SQL` syntax. mz-deploy expands
   calls in the AST before deploying, so this needs nothing from the server.
2. **Environment gating in `project.toml`** (E).

D is deferred, see [Open questions](#open-questions).

### Scalar functions

```sql
-- models/app/core/surrogate_key.sql
CREATE FUNCTION surrogate_key(VARIADIC parts text[]) RETURNS text
LANGUAGE SQL
RETURN md5(array_to_string(parts, '-', '_null_'));
```

```sql
-- models/app/marts/shipments.sql
CREATE MATERIALIZED VIEW shipments IN CLUSTER marts AS
SELECT core.surrogate_key(s.company_code, s.shipment_id) AS shipment_key, ...
FROM staging.shipments AS s;
```

What gets deployed:

```sql
SELECT md5(array_to_string(
         ARRAY[(s.company_code)::text, (s.shipment_id)::text]::text[],
         '-', '_null_')) AS shipment_key, ...
```

Rules:

- The path is the identity, as for every other object, and there is one
  signature per name. `GRANT` on a function is rejected because no object is
  created. `COMMENT ON FUNCTION` is kept for the editor.
- An unqualified call resolves to a function in the caller's schema, then to a
  builtin. Defining a function that shares a builtin's name is an error, so
  adding a file can never change what an existing call means.
- Functions may call other functions. Cycles are an error.
- The body must plan on its own, with only its parameters in scope. This is
  what makes a body that accidentally names a caller's column an error in the
  function's file.
- Aggregates and window functions are not allowed in a scalar body. They are
  allowed in arguments.

The syntax is accepted by `mz_sql_parser` and rejected by the server's planner,
which is the arrangement `EXECUTE UNIT TEST` already has.

This bends one principle, that anything in a project can be pasted into psql.
A view that calls a project function cannot be, until the server supports SQL
functions. We mitigate that with an editor action and a `compile` flag that
print the expanded statement, which can.

### How calls are expanded

This is the part with traps. There are two obvious strategies, and each one is
wrong somewhere. We checked both against Materialize v26.55.

**Binding arguments in a subquery**, `(SELECT body FROM (SELECT arg AS x))`,
evaluates each argument once. For a scalar body in a select list it produced
the same plan as inlining. Elsewhere it did not hold up:

- In a join condition, it turned an equijoin into a cross join.
- With an aggregate argument, `f(sum(x))`, planning failed.
- With a lookup body, it arranged every column of the outer table, where the
  direct form arranged two.

**Substituting arguments into the body** gave the hand-written plan in the
select list and in the join condition. It captures names when the body contains
a subquery. Given a lookup body `(SELECT descr FROM enum WHERE enum.id = x)`,
the call `f(id)` expands to `WHERE enum.id = id`, and `id` now means `enum.id`.
A textual macro has this bug by construction. Over a two-row
table it failed with "more than one record produced in subquery". Over a one-row
table it silently returned that row for every input.

So mz-deploy substitutes, and prevents capture:

- Each argument is parenthesized and cast to its declared parameter type.
- If the body contains a subquery, its table aliases are renamed to fresh names
  on every expansion, and column references in arguments must be qualified. An
  unqualified one is a compile error that suggests the qualified form.

Substitution duplicates an argument once per use, so nesting multiplies. A
function that uses its parameter six times, nested five deep, expanded to
145 kB and took 1.6 s to plan. At four deep it was 24 kB and 0.3 s. We cap the
expanded size of a statement and report the call chain when the cap is hit.

### Lookup functions

The same syntax with a scalar subquery body covers B:

```sql
CREATE FUNCTION enum_label(enum_id int) RETURNS text
LANGUAGE SQL
RETURN (SELECT e.description FROM reference.enums AS e WHERE e.id = enum_id);
```

Tables read by the body become dependencies of every caller, so ordering, dirty
propagation, and unit test mocks work as if the subquery were written inline.

A lookup function buys readability, not speed. Each call is a join. The scalar
subquery form also carries a check that at most one row matches, which a
`LEFT JOIN` does not. A body using `x IN (SELECT ...)` as a condition planned
as a cross join between the distinct inputs and the reference table. The
documentation has to say this plainly, and `mz-deploy explain` should attribute
the join to the function call.

### Table functions

C is a query with a parameter, which PostgreSQL also has syntax for:

```sql
CREATE FUNCTION order_metrics(grain text)
RETURNS TABLE (period timestamptz, region text, orders bigint, revenue numeric)
LANGUAGE SQL
BEGIN ATOMIC
  SELECT date_trunc(grain, o.created_at), o.region, count(*), sum(o.amount)
  FROM staging.orders AS o
  GROUP BY 1, 2;
END;
```

```sql
CREATE MATERIALIZED VIEW orders_monthly IN CLUSTER marts AS
SELECT * FROM metrics.order_metrics('month');
```

The call expands to a derived table. In our test that optimized to the same
plan as the hand-written query. Arguments must be constants, so there is no
lateral correlation to reason about, and variables such as `:'grain'` work
because they are resolved before parsing.

This covers families that vary by a value. It does not cover families that vary
by input relation, because PostgreSQL functions cannot take one.

### Environment gating

```toml
# project.toml
[[deploy_only]]
profiles = ["production"]
objects = ["app.monitoring.*"]

[[deploy_only]]
profiles = ["development", "staging"]
objects = ["app.marts.new_forecast"]
```

- An object matched by a rule is deployed only under the listed profiles.
  Objects matched by no rule deploy everywhere. A pattern that matches nothing
  is an error, which catches renames.
- Gated objects are still compiled, typechecked, and unit tested under every
  profile. Unfinished work that is merged but not deployed must not rot.
- A deployed object that depends on a gated one is an error naming both. Today
  this would surface as an undeclared external dependency, which misleads.
- For a target that already runs the object, gating it is the same as deleting
  its file.

The rule lists where an object runs, not where it is excluded, so a newly added
profile does not start running production monitors. It is a top-level key
because of version skew. An unknown key inside a profile section is silently
ignored, so an older mz-deploy would deploy the objects anyway. In a
reproduction of the config structs, the top-level array was a parse error.

We chose configuration over a pragma in the file because the reason for gating
is usually about a group of objects, and because it leaves the SQL alone. We
chose it over the `name#profile.sql` suffix because that names one profile per
file and is deliberately disallowed for views.

### Fitting into the compiler

- **Order.** Functions are discovered and compiled first. Expansion runs after
  variable resolution and parsing, and before name normalization, so table
  references in a body get the same treatment as the caller's own.
- **Caching.** The object fingerprint has no notion of other files today. It
  gains the hashes of the functions an object used, transitively, recorded in
  its cached artifact. A miss already forces a re-typecheck, so nothing else is
  needed there. Hashing every function into every fingerprint would be simpler
  and would recompile the whole project on each function edit.
- **Deployment.** Snapshot hashes are computed from the compiled AST, so
  changing a function dirties its callers and nothing else. Two consequences
  need documenting. Moving inline SQL into a function changes the AST and
  redeploys that view once. Moving from expansion to native server functions
  would do so again.
- **Typechecking.** The typechecker should see the call, not its expansion.
  Registering project functions in the stub catalog gives errors at the call
  site and PostgreSQL's implicit cast rules. Checking only the expansion would
  accept more than a server would, because the inserted casts are explicit.
  The stub catalog currently holds `&'static` functions, so this needs a change
  in `mz_sql`.
- **Editor.** Go to definition, hover, references, and completion work on
  functions as on other objects.
- **Tests.** `EXECUTE UNIT TEST` in a function's file calls the function over
  mocked rows, using the existing lowering.

### Phasing

1. Environment gating. It is small and independent of everything else.
2. Scalar functions without subqueries. This covers most of the demand.
3. Lookup functions, which add alias renaming and dependency tracking.
4. Table functions.

## Minimal Viable Prototype

None yet. The expansion rules above come from running hand-expanded SQL against
Materialize v26.55. The prototype should be phase 2 for a single project:
parser support, expansion, and fingerprinting, tried on a real macro library.
The part most likely to change the design is registering functions in the stub
catalog, so it should come first.

## Alternatives

**Jinja or another text template language.** It would cover everything here and
ease dbt migration. It also gives up what mz-deploy is for. A template has no
type until it is rendered with specific values, so the editor and compiler
cannot check it, only one of its outputs. Errors land in rendered text. Text
substitution has the capture bug described above. Logic that hides in macros is
the main thing teams say they dislike about mature dbt projects, and once a
template language ships it cannot be taken back.

**Wait for server-side SQL functions.** This is the best end state, and the
syntax here is chosen so that the files carry over. Waiting leaves the most
common request unanswered, and it would not address gating.

**More powerful variables.** A variable holding a SQL fragment works today, and
people will try it. It has no parameters, types, or location for errors.

**A view per shared expression.** This is right when the logic belongs to one
relation, for example cleaning a source once in staging. It does not help when
20 views parse dates from 20 different tables.

**A macro syntax of our own at the AST level.** It could take relations and
column lists as parameters, which functions cannot. It would be a dialect to
learn, and it would never run in psql. We should reconsider it only if table
functions prove insufficient for C.

## Open questions

- **By-name unions (D).** We know one team has a helper for this, not what it
  does. If it aligns columns and fills missing ones with typed nulls, a
  `UNION ALL BY NAME` in Materialize's own SQL would serve everyone. We need to
  read the macro before designing anything.
- **Is C common enough for phase 4?** It rests on one team's request.
- **Does gating an already deployed view remove it?** The changeset's schema
  membership facts come only from the new project. From reading the code, a
  change that only deletes a view may not mark its schema dirty. This applies
  to deleting files today and needs a test.
- **Expansion size cap.** What limit, and should it be configurable?
- **Migration.** Do we ship a tool that finds repeated expressions in a project
  and proposes functions, or leave that to coding agents?
