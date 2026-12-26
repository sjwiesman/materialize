# Lowering LIR to DDIR

- Associated: "Explicit physical rendering structure" (Linear project),
  [Pinned LIR](20260826_pinned_lir.md), which asks "What happens when we move to DDIR?"

This is an exploration, not an accepted design.
It reports what a prototype could and could not do, and proposes a path from there.

DDIR is the intermediate representation in the `interactive` crate on differential dataflow's `master-next` branch.
All statements about it are about commit `a08385c`.
The crate describes itself as a research project, is not published, and says not to rely on it.

## Summary

* LIR lowers to DDIR operator by operator.
  In the prototype every LIR operator that our tests and benchmark plans use has a translation of a few statements.
  The results agree with Materialize on 50 of 50 test queries under inserts and deletes.
* The hard part is not the operators. It is the scalar language, the diff type, and errors.
  All 73 benchmark plans we tried translate structurally, but only 12 avoid functions or aggregates that DDIR lacks.
  Numerics account for most of the rest.
* DDIR makes explicit much of what the renderer decides implicitly today, and errors benefit most.
  The renderer builds an error collection next to every collection.
  In the prototype 41 of the 50 queries need no error path at all.
* LIR is missing information that DDIR needs, most of all column types.
  Adding it is useful on its own and is the natural first step.
* We recommend adopting DDIR's scope tree first, with our own scalar functions and spines plugged into it.
  Moving to its expression language and columnar runtime is a second, separable decision.
  This needs changes upstream, because the interface for plugging in is private today.

## The Problem

`src/compute/src/render.rs` and `src/compute/src/render/` turn an LIR plan directly into timely and differential operators.
LIR says which operator runs. The renderer decides much of how:

* It carries `oks` and `errs` side by side through every operator, and arranges errors wherever it arranges data.
* It splits a reduction or a top-k into a chain of arrangements, consolidates before recursive feedback, and applies temporal bucketing.
* It tracks bundles of raw and arranged forms, and decides which form each consumer reads.

These decisions appear in no plan. `EXPLAIN` does not show them, the optimizer cannot improve them, and a pinned plan does not pin them.
`src/compute-types/CLAUDE.md` states the goal that LIR operators be irreducible, and lists flags that violate it.
Those flags exist because LIR has no lower level to hand such decisions to.

## Success Criteria

* The physical structure of a dataflow is a value that can be printed, tested, compared, and transformed before anything is rendered.
* Results, including errors, are the same as today's.
* Dataflows are no larger and no slower than today's.
* The change can land behind a flag, one dataflow at a time.

## Out of Scope

* Generating DDIR from SQL, HIR, or MIR. See [Alternatives](#alternatives).
* Storing DDIR durably. Pinned plans would stay LIR, and lowering to DDIR would be invisible to them.
* Performance. We measured none, and claim none.

## Minimal Viable Prototype

`src/compute-types/examples/lir_to_ddir.rs` reads `EXPLAIN PHYSICAL PLAN AS JSON` and writes a DDIR program as `.ddp` text.
`misc/lir-to-ddir/check.py` compares it with a running Materialize.

For example, a recursive reachability query:

```sql
WITH MUTUALLY RECURSIVE r (x int, y int) AS (
  SELECT src, dst FROM e UNION SELECT r.x, e.dst FROM r JOIN e ON r.y = e.src
) SELECT * FROM r
```

becomes this, where a nullable column is a pair `(is_null, value)`:

```
let in_u820 = input "u820" : ((int, int), ());
let src_2 = in_u820 | map((r, _) -> r);
let rec_1 = loop {
    var l0_var : ((int, int), (int, int));
    let arr_3 = l0_var | map(r -> (((r.1.0, r.1.1)), ((r.0.0, r.0.1))));
    let arr_4 = arr_3 | arrange;
    let arr_5 = src_2 | map(r -> (((0, r.0)), (r.1)));
    let arr_6 = arr_5 | arrange;
    let l6_7 = arr_4 | join(arr_6, (k, (l, r)) -> ((l.0.0, l.0.1), r.0));
    let coerce_8 = src_2 | map(r -> ((0, r.0), r.1));
    let l7_9 = coerce_8 + l6_7;
    let l8_10 = l7_9 | map(r -> (((r.0.0, r.0.1), (0, r.1)), ()));
    let l8_11 = l8_10 | arrange;
    let l8_12 = l8_11 | reduce((k, vals) -> (1, ((), 1)) enlist filter);
    let l9_13 = l8_12 | map((k, v) -> ((k.0.0, k.0.1), (k.1.0, k.1.1)));
    let l0 = l9_13;
    let net_14 = l0 | map(r -> (r, ())) | arrange | map((r, _) -> r);
    set l0_var = net_14;
};
let l0_15 = rec_1::l0;
output "oks" = l0_15 | map(r -> (r, ()));
```

Everything the renderer would do is visible: the arrangements, the coercion to a common type, and the consolidation before feedback.
DDIR's own passes run on this afterwards. They move `arr_5`, `arr_6`, and `coerce_8` out of the loop, and drop the arrangement in `net_14` because the reduction before it already consolidates.

### How operators translate

| LIR | DDIR |
|---|---|
| `Mfp` | `map`, or `flatmap` of a zero-or-one list when it filters |
| `Mfp` with `mz_now()` | `join_function`, which emits the row at its lower bound and retracts it at its upper bound |
| `Mfp` that can fail | a `map` to `(keep, error, row)`, then one `flatmap` for rows and one for errors |
| `Join` (linear) | `join` for each stage |
| `Join` (delta) | per path, `lift`, one `half_join` per stage, `delay`. A stage is strict when its relation precedes the path's source. |
| `Reduce` (distinct) | `arrange`, `reduce` |
| `Reduce` (accumulable) | `scale` moves `(count, (nonnull, sum), ..)` into the diff, then `arrange`, `reduce` |
| `Reduce` (hierarchical) | one `reduce` for each bucket level, keyed by `hash and (buckets - 1)` |
| `TopK` | one `reduce(limit n)` for each bucket level, over values encoded to sort in the requested order |
| `Threshold`, `Negate`, `Union` | `reduce`, `negate`, `+` |
| `ArrangeBy` | one `arrange` for each key |
| `LetRec` | `loop`. Reading `var` or the `let` of a binding expresses the sequential semantics. Limits use `lift` to read the round. |
| index imports and exports | trace imports and exports |

### What was checked

| Check | Result |
|---|---|
| 50 queries, random data, four rounds of inserts and deletes, five seeds, one to three workers. Joins, outer joins, aggregates, top-k, set operations, recursion, and errors. | All agree at every step. Errors are compared by presence, not message. |
| Temporal filters: a live `SUBSCRIBE` to the input replayed through DDIR at the same timestamps. | Agrees with a `SUBSCRIBE` to the view at every time at which it changed, and just before. |
| Benchmark plans: 22 CH-benCHmark, 22 TPC-H, 29 LDBC BI. | All 73 translate and pass DDIR's shape check. 12 use only supported functions. None were run. |

Primary keys were removed from the CH-benCHmark tables, because only unsafe mode accepts them, so those plans may be larger than with keys.

The prototype replaces a function it does not know with a constant of the right type, which is how the other 61 plans pass the shape check.
The functions and aggregates they lack, by number of plans, are led by `sum(numeric)` (30), numeric literals (27), timestamp literals (21), casts from date to timestamp (21), numeric multiplication (18), and `LIKE` (15).

### What the structure shows

Counting arrangements inside each dataflow, without output sinks:

| Query | Materialize, data | Materialize, errors | DDIR, data | DDIR, errors |
|---|--:|--:|--:|--:|
| two-way join | 2 | 2 | 2 | 0 |
| `count(*), sum(b)` by key | 2 | 3 | 2 | 0 |
| `min(b), max(b)` by key | 16 | 2 | 16 | 0 |
| left join | 4 | 9 | 5 | 0 |
| reachability | 4 | 9 | 4 | 0 |

Data arrangements match, and the exceptions have known causes.
The left join's fifth is the consolidation in `Union`, which Materialize also performs but does not list as an arrangement.
Queries on indexed tables show more in DDIR because the prototype feeds those inputs as updates and does not share a trace.
DDIR also holds an arrangement where the prototype reads a constant or a consolidated union.

The error arrangements are what a type-directed lowering removes.
They are empty in the dataflows above, so what they cost is operators, scheduling, and compaction work, not memory.
At least two belong to each dataflow's export, which also distinguishes errors, and would remain unless exports change too.
A lowering could remove many of them without DDIR, because LIR expressions already know whether they `could_error`.

## What DDIR lacks

Ordered by how much of the workload each blocks.

1. **Numerics, and wide accumulation.**
   Scalars are 64-bit integers, floats, and lists, products, and sums of them. There is no numeric.
   Diffs are tuples of 64-bit integers and wrap.
   Materialize accumulates integers in 128 bits, floats in fixed point, and numerics in a wide decimal.
   `sum` of `bigint`, floats, or numerics therefore has no faithful translation.
   This needs host-defined diff leaves, or an encoding of a wide integer into several leaves with carries repaired in the reducer.
2. **Other scalar types and functions.**
   DDIR lets the host register functions over whole columns, which covers `LIKE`, dates, JSON, and so on.
   Each needs a columnar adapter. Our function registry lists more than 600 functions.
3. **Errors.**
   Arithmetic never fails. `x / 0` is `0`, and overflow wraps.
   A lowering has to test for every failure and carry the result, as the prototype does with integer codes.
   A faithful one needs a sum type that holds `EvalError` and its payloads.
   A `reduce` has one output, so a fallible aggregate runs twice, once for rows and once for errors.
   The prototype also omits the renderer's checks for negative multiplicities, which would be more such reductions.
4. **Monotonic reductions.**
   Materialize keeps the best value in the diff with a min or max semigroup. DDIR's diffs only add.
   One-shot `SELECT`s rely on this, and in the prototype such plans fall back to an unbucketed reduction, which is correct but scales poorly with group size.
5. **Literal lookups.** An index lookup becomes a filter over the whole index, or a join with an input that holds the literal.
6. **Constants.** There is no constant collection. The host must feed one, and even `SELECT count(*) FROM t` needs it for its default row.
7. **Filters in joins.** A join projects but does not filter, so a closure with a predicate materializes rows that the next step drops.
8. **Renderer services.** Temporal bucketing, fueled join yielding, hydration logging, and memory limiting have no counterpart. They belong in the backend, not in the language.

`HalfJoin` takes the place of the `half_join` variants that our delta joins use, including where they yield.
Whether it is as responsive under load has not been tested.

## What LIR lacks

These surfaced as soon as anything had to consume LIR other than the renderer.

1. **Types.**
   LIR records no types for relations. `Row` is self-describing, so the renderer never asks.
   Constants carry untyped rows, so a `NULL` has no type and an empty constant has no known types at all.
   Recursive bindings have no types either, and the prototype infers them by translating each loop repeatedly until they settle.
2. **Nullability.**
   With static shapes, join keys must have equal shapes, and the inputs of a union must be coerced.
   The prototype encodes every key as nullable to avoid the question. A real lowering should know.
3. **One expression language.**
   Operators pushed into source imports are still MIR with `mz_now()` in place. Everywhere else is LIR.
4. **Column references have two meanings.**
   An expression over an arrangement addresses columns in key-then-value order when `input_key` is set, and in row order when it is not.
   This is easy to get wrong, and the prototype did at first.
5. **Implicit behavior.**
   `ArrangeBy` applies `input_mfp` only if a collection is missing.

Adding types changes the serialized form of LIR, so it needs a new `LIR_VERSION`.

## Solution Proposal

DDIR is two things that can be adopted separately.
One is a *structure*: a tree of scopes that holds operators, with arrangements, feedback, and imports made explicit, and passes over it.
The other is a *runtime*: an expression language (corgi) and columnar operators.

| | A. Structure only | B. Structure and runtime | C. Hybrid |
|---|---|---|---|
| Scalars | `LirScalarExpr` over `Row` | corgi | corgi, with our functions registered as host kernels |
| Arrangements | today's spines | DDIR's chunks | DDIR's chunks |
| Results | same by construction | must be shown | must be shown |
| Needs upstream | a public, more generic backend interface | numerics, errors, semigroups | wide or host-defined diffs, semigroups |
| Gains | explicit plans, passes, `EXPLAIN` | also the columnar runtime | also the columnar runtime |

We propose A, and then C one type and operator at a time. B asks for semantics that DDIR deliberately excludes, such as failing arithmetic, `NULL`, and dates.

### Steps

1. **Complete LIR.** Add types to constants, recursive bindings, and `Get`. Lower source operators to LIR.
   This is worth doing regardless, and helps `EXPLAIN` and pinned plans.
2. **Make upstream pluggable.** Today `Backend` and `render_tree` are private to the crate.
   `Backend` is generic over containers and arrangements, but its methods take compiled corgi lambdas, and its timestamp is fixed.
   A needs all three opened: the visibility, an associated type for row functions, and our `Timestamp`, whose `Product` form is close to DDIR's.
   This also means moving to the differential version that `master-next` uses, which is newer than ours.
3. **Lower to the scope tree** in `mz-compute-types`, as a pure function from LIR to a `Program`. The text form is for people and tests.
   Decide here what the renderer decides now: error paths by `could_error`, consolidation, bucketing levels, and which form of a collection each consumer reads.
4. **Render behind a flag**, for each dataflow, with the current renderer as the reference.
   The checks in the prototype become a test mode that runs both and compares.
   Start with dataflows whose operators all have a counterpart, and use the old renderer for the rest.
5. **Try corgi where it fits.** Integer and text plans without fallible functions can move first, and give a fair performance comparison.
6. **Remove the old renderer**, along with the LIR flags whose job the lowering has taken over.

The first three steps commit us to nothing. The decision point is step 4, and its evidence is dataflow size, hydration time, and steady-state cost against the current renderer.

## Alternatives

* **Improve the renderer in place.** Omitting error paths and naming consolidation can be done today.
  This gives much of the size reduction, but the structure still exists only as operators, with nothing to print or transform.
* **Define our own IR at this level.** It would fit exactly, and we would own the timestamp, errors, and diffs.
  It would look much like DDIR's scope tree, without the passes and tools that exist there.
  It is the fallback if step 2 is not welcome upstream, and steps 1 and 3 carry over unchanged.
* **Go from MIR to DDIR and skip LIR.** LIR's join and reduction choices carry over almost one for one, so this repeats work.
  It also conflicts with pinned plans, which make LIR the durable format.
* **Generate DDIR directly from SQL.** This tests DDIR's reach, but it bypasses the optimizer.

## Open Questions

* Would upstream accept an open `Backend`, with a different expression language and timestamp?
* Can error payloads be a sum type without making each infallible query pay for it?
* Which accumulations need a wide diff in practice? Is a pair of 64-bit leaves enough, with carries repaired in the reducer?
* How do we tolerate changes in an IR that makes no stability promise? Pinned plans are LIR, so only the lowering would have to follow.
* Can operator logging map to LIR ids as it does today? DDIR labels each operator with the statement that made it, and the prototype's names already carry the LIR id.
