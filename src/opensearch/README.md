# OpenSearch gateway

Serves the inputs of a DDIR runtime as read-only OpenSearch indexes. The runtime maintains the indexes
as the inputs change, and any OpenSearch client can search them. The mapping comes from SQL types.

## Setup

The gateway runs as a container of the runtime. Its image adds a config to `mz-opensearch`:

```dockerfile
FROM mz-opensearch
COPY config.json /etc/mz-opensearch/config.json
```

```sql
CREATE MATERIALIZED VIEW products AS
SELECT id, title, body, status::varchar, price, attributes FROM raw_products;

CREATE DDIR RUNTIME search (SIZE '...') INPUTS (products FROM products) OUTPUT DATABASE materialize;

CREATE CONTAINER opensearch (SIZE '...') IMAGE '...' USING DDIR RUNTIME search PORTS (9200);
```

The gateway installs its program in the runtime when it starts.

## Text and attributes

Every document has the whole row in `_source`. The type of a column decides how one can search it:

| SQL | Field |
|---|---|
| `text` | `text`, with the exact value in the subfield `keyword` |
| `varchar`, `char`, `uuid`, `text` in the `_id`, and types not in this table | `keyword` |
| `smallint`, `integer`, `bigint` and unsigned integers | `short`, `integer`, `long` |
| `real`, `double precision`, `numeric` | `float`, `double` |
| `boolean`, `date`, `timestamp`, `timestamptz` | `boolean`, `date` |
| `jsonb`, `map`, records | `flat_object`, where each path is a keyword |
| arrays and lists | the field of their elements, with many values |
| `bytea` | none, only in `_source` |

So casting a column to `varchar` in the view makes it an attribute.

## Config

```json
{
  "users": {"app": "a password"},
  "indexes": {
    "products": {
      "aliases": ["shop"],
      "id": ["id"],
      "expected_documents": 1000000,
      "mappings": {
        "properties": {
          "embedding": {"type": "knn_vector", "dimension": 384, "space_type": "cosinesimil"},
          "attributes": {"properties": {"brand": {"type": "keyword"}, "blurb": {"type": "text"}}}
        }
      }
    }
  }
}
```

* Without `users`, the gateway only starts with `"allow_anonymous": true`. Connections are not
  encrypted.
* `id` names the columns that make the `_id`. By default this is a key that Materialize knows of. If
  two rows have the same `_id`, searches of the index fail until there is only one.
* `expected_documents` balances the cost of changes against that of searches.
* A runtime keeps the program it got first. Other mappings or columns need a new runtime.

## What works

The gateway answers like OpenSearch 3.10.1. `tests/gateway/reference.json` and
`tests/aggregations/reference.json` have over a thousand requests with the answers of that version, and
the tests compare them. `tests/gateway/record.py` records the first file again.

* Full text: `match` and its variants, `multi_match` of all types, `combined_fields`, `common`,
  `query_string`, `simple_query_string`, `more_like_this`, `span_*` and `intervals`.
* Terms: `term`, `terms` with lookups and bitmaps, `terms_set`, `range`, `exists`, `ids`, `prefix`,
  `wildcard`, `regexp` and `fuzzy`.
* Compound: `bool`, `dis_max`, `boosting`, `constant_score`, `function_score`, `script_score`, `script`,
  `wrapper`, `template`, and `hybrid` with the search pipeline in the request.
* Vectors and features: `knn` (exact, not approximate), `rank_feature`, `distance_feature` and
  `neural_sparse` with `query_tokens`.
* Relations and places: `nested`, `has_child`, `has_parent`, `parent_id`, `geo_distance`,
  `geo_bounding_box`, `geo_polygon`, `geo_shape` and `xy_shape`.
* Aggregations: buckets, metrics and pipelines, in each other and over several indexes. Percentiles and
  cardinalities are exact.
* Results: sorting, `search_after`, `slice`, scrolls, points in time, `collapse`, `inner_hits`,
  `rescore`, `fields`, `script_fields`, named queries, suggesters and the three highlighters.
* Other requests: `_msearch`, `_mget`, `_count`, `_explain`, `_validate/query`, `_rank_eval`, `_analyze`,
  `_field_caps` and search templates in the request.
* Analysis: the built-in analyzers, and those that `settings.analysis` of an index defines.

Scripts are Lucene expressions or a subset of Painless without regular expressions, random numbers, the
current time or access to `_source`.

Anything else is an error that names what is not supported. Among these are:

* Queries that need a model, `percolate`, `scripted_metric`, `geohex_grid`, `profile`, derived fields and
  stored templates.
* The field types `version`, `date_nanos` and `binary`.
* `rank_features` with a negative impact, and sorting on a range.

Writes fail, since only Materialize changes the documents.

`_refresh` returns once searches see every write to Materialize that finished before it.

Scrolls and points in time are in the memory of the gateway, and end when it restarts.
Several gateways can serve one runtime, but each only knows the ones that it opened.
