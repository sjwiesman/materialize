# mz-deploy: per-environment view definitions

- Associated: DEX-223 (per-profile `dependencies` and `types.lock`)
- Extends: [mz-deploy design](./20260610_mz_deploy.md)

## The Problem

Some teams run one mz-deploy project against several regional Materialize
deployments. Application code is shared, so every region must expose the same
object names and columns. The business rules behind an object can still differ
by region, for example because of local regulation.

Consider an `invoice_status` materialized view. One region compares a due date
to `mz_now()`. Another first excludes closed invoices, then picks a warning
window and a grace period by invoice type. The output columns are identical.
The CTEs, the filters, the input columns, and the indexes are not.

mz-deploy has two tools for environment differences, and neither fits:

- **Variables** substitute text. They suit a cluster name or a threshold. To
  express a structural difference, the SQL itself has to move into
  `project.toml`.
- **File overrides** (`name#<profile>.sql`) replace a whole file, which is the
  right shape. `DatabaseObject::validate` rejects them for views and
  materialized views, "because their definitions should be consistent across
  environments".

That rule protects something real, but it protects the wrong thing. Consumers
need a consistent *interface*. The rule enforces a consistent *implementation*,
and it pushes users toward file-swapping scripts that run before mz-deploy,
where nothing is checked at all.

Lifting the rule alone is not enough, for three reasons.

1. **Overrides are keyed on the profile name, but the variation is per
   region.** A project with three regions and several environments in each has
   many more profiles than regions. The same regional SQL would be copied to
   `v#uk_dev.sql`, `v#uk_uat.sql`, and `v#uk_prod.sql`, and the copies would
   drift.
2. **Inactive variants resolve variables from the active profile.** If
   `v#uk.sql` uses a variable that only `uk` defines, `compile --profile au`
   fails with an undefined variable. This already affects overrides of tables
   and connections.
3. **Nothing compares variants.** `help compile` says that every variant is
   validated. In fact inactive variants are only parsed and checked for
   statement type. A broken UK view passes `compile --profile au`.

## Success Criteria

- A view or materialized view can have a structurally different definition per
  region, with one file per distinct definition, however many environments share
  it.
- CI can prove, before any deployment, that every environment compiles and that
  an overridden object has the same columns everywhere.
- Editing one region's definition does not redeploy the object in other
  regions.
- Projects that do not use the feature behave exactly as they do today.

## Out of Scope

- **Different columns per region.** Regions that lack a column should expose it
  as a typed `NULL`.
- **Merging or patching files.** An override replaces the whole file.
- **Templating.** Project files stay valid SQL plus psql-style variables.
- **Per-profile `types.lock`.** DEX-223 covers this. Part 3 depends on it.

## Solution Proposal

There are three parts. Parts 1 and 2 should ship together, because file names
are the user-facing format and we do not want projects to adopt one file per
environment first. Part 3 follows once DEX-223 lands.

### Part 1: allow overrides on views and materialized views

Remove the `ProfileOverrideNotAllowed` check. The existing rules for other
objects then apply unchanged:

- The override replaces the entire file, including indexes, grants, comments,
  and unit tests. An index in the default file is not inherited.
- All variants must have the same statement type.
- With no matching variant and no default, the object does not exist in that
  profile.

The last rule gives users a safe option. Omitting the default file forces every
region to state its own rules, and a new region that forgets one fails to
compile if anything in the project reads the object. Today that failure says
`undeclared external dependencies` and suggests editing `dependencies`, which
is wrong advice. It should instead say that the object is only defined for
other profiles, and list them.

Two fixes go with this:

- **Variables in inactive variants.** An unresolved variable in an inactive
  variant skips that variant instead of failing the compile. Part 3 checks it
  with the right variables.
- **LSP.** `code_lens.rs`, `completion.rs`, and `document_symbol.rs` use the raw
  file stem as the object name, so `v#uk.sql` looks up an object called `v#uk`
  and gets no results. They should use `parse_file_stem`, and only show
  explain and test lenses when the open file is the active variant.

Deployment needs no changes. Change detection hashes the compiled AST of the
active variant and compares it with state stored in the target environment, so
an edit to `v#uk.sql` does not change the hash anywhere else.

### Part 2: `extends`

A section in `project.toml` can name a parent:

```toml
[uk.variables]
tz = "Europe/London"

[uk_dev]
extends = "uk"
profile_suffix = "_dev"

[uk_prod]
extends = "uk"
```

```nofmt
models/app/billing/invoice_status.sql       default
models/app/billing/invoice_status#uk.sql    used by uk_dev and uk_prod
```

- **File overrides** resolve to the nearest match: `#uk_prod`, then `#uk`, then
  the default file. This applies everywhere overrides work, including
  connections, clusters, roles, and network policies.
- **Variables** are inherited, and the child wins.
- **Nothing else is inherited.** `profile_suffix` identifies one environment.
  Inheriting it could make two environments share database names.
- An unknown parent or a cycle is a configuration error.
- A variant whose tag matches no known section produces a warning, which
  catches a typo such as `v#ukk.sql`. It is not an error, because a profile may
  exist only in `profiles.toml`.

A parent is an ordinary section, so it needs no connection in `profiles.toml`
unless someone deploys to it. Developers who use personal profiles with
`mz-deploy dev` can extend a region and get its definitions.

Two implementation notes:

- The resolution loop exists four times today, in `object_validation.rs`, `clusters.rs`,
  `roles.rs`, and `network_policies.rs`. It should become one function that
  takes the ordered chain.
- The chain must be part of the object fingerprint. The cache is keyed on
  profile name, suffix, and variables. Without the chain, changing only
  `extends` returns the previously compiled variant.

### Part 3: `compile --all-profiles`

This replaces the protection that the old rule was meant to provide. The
command compiles and typechecks the project once for each profile, then
compares the results. Profiles come from `project.toml`. A section that is only
used as a parent is skipped.

For each object that has variants, output columns must match across all profiles
where the object exists. Name, type, and position are compared. Nullability is
not, because a region that lacks a column supplies `NULL`. A mismatch is an
error:

```nofmt
error: app.billing.invoice_status has different columns across profiles
  au_prod (invoice_status.sql):     invoice_id integer, status text
  uk_prod (invoice_status#uk.sql):  invoice_id integer, state text
```

The comparison needs little new machinery. The build cache is already separate
per profile and already stores each object's typed columns.

This part depends on DEX-223. One `types.lock` describes one target, so an
offline compile of every profile is wrong as soon as profiles use a suffix or
have different source columns.

A plain `compile` keeps checking one profile. The help text should stop
claiming more than that.

### Until this ships

The pattern below works in current releases. Put each region's logic in its own
plain view, and select one with an identifier variable:

```sql
-- invoice_status_au.sql and invoice_status_uk.sql
CREATE VIEW invoice_status_uk AS SELECT ...;

-- invoice_status.sql
CREATE MATERIALIZED VIEW invoice_status IN CLUSTER transform AS
SELECT * FROM app.billing.:"invoice_status_impl";
```

Plain views without indexes run no dataflow, so the unused one costs nothing.
Both views typecheck in every region, which is a benefit, but it also means
every region must expose the input columns that any region's logic reads.

## Minimal Viable Prototype

A prototype of parts 1 and 2 changes about 95 lines in three files. It covers
objects under `models/` only. Running `compile` on small projects showed:

| Scenario | Current `main` | Prototype |
|---|---|---|
| MV with a `#uk` override, profile `uk` | rejected | compiles, uses the override |
| Same project, profile `au`, override uses a `uk`-only variable | undefined variable | compiles, uses the default |
| Table override with a `uk`-only variable, profile `au` | undefined variable | compiles, uses the default |
| `uk_prod` and `uk_dev` extend `uk` | not supported | both use `#uk`, with their own variables |
| No default file, profile without a variant | not supported | fails, with the misleading message above |
| Override renames a column, profile `au` | not supported | **passes**, which is why part 3 is needed |
| Change only `extends`, then recompile | not supported | **stale variant**, hence the fingerprint note |
| View selected by an identifier variable | compiles | compiles |

The prototype did not cover `stage`, `promote`, or unit tests against a running
Materialize. The implementation should extend the `multi-profile` project in
`test/mz-deploy` to cover them.

## Alternatives

- **Only lift the restriction.** This is the smallest change and unblocks
  projects with one environment per region. Everyone else copies files, and
  removing those copies later means renaming files in user projects.
- **Keep the restriction and document the view-per-region pattern.** This needs
  no code. It adds two objects for each varying view, deploys every region's
  logic to every region, and requires all inputs to exist everywhere. It is a
  good interim answer and a poor permanent one.
- **Tag lists instead of `extends`,** such as `overrides = ["uk", "nonprod"]`.
  This handles two independent axes, but when both `v#uk.sql` and
  `v#nonprod.sql` exist, the winner depends on list order in another file.
  `extends` always has one nearest match. It could accept a list later.
- **One directory tree per region.** This suits regions that differ in most
  objects. When few objects differ, it hides which ones do.
- **`CASE` or `UNION ALL` on a region literal.** This keeps one file, but mixes
  every region's rules in one query and still requires all inputs everywhere.
- **Templating.** Conditionals in SQL files would break the property that
  project files are SQL, which the parser, LSP, and typechecker rely on.

## Open questions

1. Is one parent enough, or do users already need region and tier as separate
   axes?
2. Should a column mismatch be an error from the start? This document proposes
   that it is. The alternative is a warning for one release.
3. If DEX-223 slips, should part 3 ship first for projects whose profiles share
   one valid lock file?
