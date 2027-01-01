# OpenSearch query coverage

The gateway in `src/opensearch` should answer as much of what OpenSearch can be asked as is sensible, and say clearly what it does not. This plan covers searching only. Documents still change only through Materialize.

## Principles

1. **An error is better than a wrong answer.** An option that would change the result is either honored or refused. It is never accepted and ignored.
2. **Coverage is measured, not claimed.** The list of features comes from OpenSearch's own API specification, and results are compared with a real OpenSearch.
3. **Searches must keep running together.** The host merges waiting queries with the same plan. A feature whose queries do not merge works for one client and not for many, so each milestone measures merging.
4. **One index format change, not several.** A runtime keeps the program it got first, so a new format means a new runtime for every user. Everything that needs one is designed together, in milestone 5.

## Where we are

Milestones 1 to 5 are built, apart from what is listed here. The README of `src/opensearch` says what works.

* Milestone 0: the ledger, the runner for the YAML tests and the comparison as an mzcompose test do not exist. Recorded answers of OpenSearch 3.10.1 in `src/opensearch/tests` take the place of the last one.
* Milestone 2: ordering `terms` by a metric still fails above 65,535 candidates.
* Milestone 3: derived fields.
* Milestone 4: percentiles and cardinalities are always exact, so there are no sketches. Scans with different patterns run together only in part. 64 clients with different regular expressions get 1.4 times the searches per second of one client, and those with one text query 4 times.
* Milestone 5: the types `version` and `date_nanos`. OpenSearch 3.10.1 does not know `histogram` and `aggregate_metric_double`.

## Milestones

Milestones 0 to 3 need no new index format, so existing runtimes keep working. Each one can ship by itself.

### 0. Measure, and stop wrong answers

* A ledger generated from a pinned commit of the API specification, with every query, aggregation, option, URL parameter and field type. Each is `supported`, `partial`, `refused` or `out of scope`. A test fails if one is missing or if a request disagrees with its status.
* The comparison with a real OpenSearch, which is a script today, as an mzcompose test. It uses one pinned version, which the gateway also reports. That should be 3.10 or later and not the 3.0.0 of today, since `hybrid` weights and fusion came with 3.10.
* A runner for OpenSearch's own YAML tests, which loads their documents through Materialize. Version 3.1.0 has 241 relevant files with 1,243 tests. It reports a test that cannot be set up apart from one that fails.
* Fix the table above.
* Keep a query that panics from stopping the others. Host functions and scripts make this more likely.

Done when nothing is ignored silently and the pass rate of the YAML tests is known and in CI.

### 1. Finish the queries that exist

Gateway only.

* `match`, `multi_match`: `zero_terms_query`, `max_expansions`, `fuzzy_transpositions`, `fuzzy_rewrite`, `lenient`, `cross_fields`. Conditional `minimum_should_match`, like `2<-25%`.
* `query_string`, `simple_query_string`: `flags`, ranges, boosts of groups, and their other options but for regular expressions (milestone 4) and `phrase_slop` (milestone 5).
* `range` with `from`, `to` and all date formats. `prefix` with `case_insensitive`. `rewrite`.
* `knn` with `min_score` and `max_distance`. `hybrid` weights and fusion.
* New: named queries, `terms` lookup, also by query, `terms` with a bitmap, `terms_set` with a field, `wrapper`, `common`, `combined_fields`, `more_like_this`, search templates, `indices_boost`, sort modes, field aliases, `slice`, `terminate_after`, cancellation, the list of points in time. The `template` query, which a search processor fills in.
* `terms` on numbers makes one check for each value today. It becomes one join.

### 2. Aggregations

Mostly gateway only. Results become typed states that can be merged, then finished, then given to pipeline aggregations.

* `terms`: include, exclude, partitions, `format`, `min_doc_count: 0`, deeper order paths. Histograms: `offset`, `hard_bounds`, `missing`, `order`, named time zones.
* New buckets: `composite`, `multi_terms`, `rare_terms`, `significant_terms`, `auto_date_histogram`, `variable_width_histogram`, `adjacency_matrix`, `sampler`, `diversified_sampler`. `significant_text` reads the text of a sample.
* New metrics: `percentiles`, `percentile_ranks`, `median_absolute_deviation`, `weighted_avg`, `matrix_stats`. The API specification also lists `boxplot`, `rate`, `t_test` and `normalize`, but OpenSearch 3.10.1 answers that it does not know them, so they are out of scope.
* All pipeline aggregations but for those with scripts, in the gateway.
* Aggregations over several indexes. A term can be second in each index and first in both, so states are merged before anything is cut off.

### 3. Scores and shaping of results

* Computed scores as a stage between matching and choosing the top: `function_score`, `script_score`, and `distance_feature` on dates. `rescore` is a second stage, on the top of the first.
* Scripts: one typed and bounded expression language in the gateway, with Lucene expressions and a subset of Painless as its two syntaxes. It compiles to ordinary DDIR. Anything beyond the subset, such as loops without a bound, is refused by name.
* `script`, `script_fields`, `script` sorts, `bucket_script`, `bucket_selector`, `moving_fn`, `terms_set` with a script, derived fields.
* `collapse`, `top_hits` and `inner_hits`, which share one way of choosing hits per group.
* `explain`, `_explain`, `_validate/query`, `_rank_eval`, the term suggester, scores of named queries, highlighter options that need no positions.

### 4. Host functions

DDIR programs can call functions that the host registers. These work on whole columns.

* `regexp`, and faster `wildcard` and `fuzzy`. The gateway compiles a pattern to a bounded automaton and passes it as data. The host keeps decoded ones by content.
* These patterns scan the list of terms, and such scans do not merge when patterns differ. With patterns as rows and not as literals, they can.
* Sketches for percentiles and cardinality where exact results cost too much.

### 5. Index format 2

Designed as a whole, but each part is only built for fields that ask for it.

* Analyzers: tokenizers, filters, stop words, stemmers for languages, synonyms, n-grams, character filters, normalizers, separate analyzers for searching.
* Positions, position lengths and gaps between values in a column by document. Compact posting blocks stay as they are.
* One traversal of positions with separate rules for `slop`, the `span_*` family and `intervals`. The fast path for exact phrases stays.
* What needs positions or shingles elsewhere: `phrase_slop`, the phrase suggester, the fast vector highlighter.
* Types: `ip` with `ip_range`, `rank_feature` and `rank_features` with their query, `wildcard`, `version`, `histogram`, `aggregate_metric_double`, `unsigned_long`, `scaled_float`, `date_nanos`, ranges, `constant_keyword`, `token_count`, `search_as_you_type`, `completion`. Mapping options such as `fielddata`, `doc_values`, `store`, `null_value`, `copy_to`, `similarity` and `norms`.
* `nested`, `reverse_nested` and nested inner hits, with an identity of parent, path and position for each nested document.
* `join` fields with `has_child`, `has_parent`, `parent_id`, `children` and `parent`, over an explicit relation between documents.
* `geo_point` and `xy_point` with distance, box, polygon, grids, `geo_bounds`, `geo_centroid`, and `distance_feature` from a place. Then shapes.

### 6. Long tail

`percolate`, span and interval corner cases, term vectors, `profile`, remaining language analyzers. Order by what users ask for.

## Out of scope

* Writes, ingest pipelines, cluster administration.
* Queries that need a model: `neural`, `neural_sparse` with a model, `agentic`, `sltr`. `neural_sparse` with tokens in the request is possible on `rank_features`.
* All of Painless, and `scripted_metric`.
* Shard behavior. Options that only tune shards are accepted when they cannot change the result.

## Experiments to do first

These decide designs, and each is small. They run during milestone 0, since milestone 5 depends on the second.

| Question | Experiment |
|---|---|
| Do host functions keep queries merged and data fresh? | 64 clients with different regular expressions on one field while rows arrive. Compare literals, patterns as rows, and today's `wildcard`. Measure searches per second, p99 and the time of a step. |
| What do positions cost? | 100,000 documents with several values, stop words and overlapping synonyms. Compare today's column with a column of positions and with positions in postings. Measure memory, the time of a step, and scores against OpenSearch. |
| Can merged states stay small and right? | Two indexes with a term that is second in each and first in both, with `composite` pages while documents change. Measure the size of the states. |

## Checks for every milestone

* The ledger, the comparison with OpenSearch and the YAML tests. No test that passed may fail.
* Searches of different clients at the same time give the same answers as one at a time.
* 1 and 64 clients, with and without 1,000 rows per second. Nothing that exists gets more than 5% slower.
* All reads of a request use one time and one clock, also when a feature needs several passes.
* Limits on operators, expansions, candidates and buckets, so that one search cannot stop the runtime.
