# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Asks an OpenSearch at the given URL every request of reference.json, and records its answers.

It deletes and creates the index of the documents. Use OpenSearch 3.10.1 with the k-NN plugin.
"""

import copy
import json
import sys
from pathlib import Path
from typing import Any

import requests

FILE = Path(__file__).parent / "reference.json"
# These say how an answer came about, or are about shards.
IGNORED = {"took", "_shards", "_shard", "_node", "_routing", "status", "timed_out"}


def clean(json: Any) -> Any:
    if isinstance(json, list):
        return [clean(item) for item in json]
    if not isinstance(json, dict):
        return json
    cleaned = {k: clean(v) for k, v in json.items() if k not in IGNORED}
    for key in ("_explanation", "explanation"):
        if isinstance(cleaned.get(key), dict):
            cleaned[key] = {"value": cleaned[key]["value"]}
    return cleaned


def record(url: str) -> None:
    reference = json.loads(FILE.read_text())
    name = reference["index"]
    mappings = copy.deepcopy(reference["mappings"])
    for field in mappings["properties"].values():
        if field["type"] == "knn_vector":
            field["method"] = {
                "name": "hnsw",
                "engine": "lucene",
                "space_type": field.pop("space_type"),
            }
    requests.delete(f"{url}/{name}")
    settings = {
        **reference["settings"],
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "index.knn": True,
    }
    created = requests.put(
        f"{url}/{name}", json={"settings": settings, "mappings": mappings}
    )
    created.raise_for_status()
    lines = []
    for document in reference["documents"]:
        # Documents that a field joins have to be on one shard.
        action = {"index": {"_id": str(document["id"]), "routing": "1"}}
        lines += [json.dumps(action), json.dumps(document)]
    loaded = requests.post(
        f"{url}/{name}/_bulk?refresh=true",
        data="\n".join(lines) + "\n",
        headers={"content-type": "application/x-ndjson"},
    ).json()
    assert not loaded["errors"], loaded
    requests.post(f"{url}/{name}/_forcemerge?max_num_segments=1").raise_for_status()
    for case in reference["cases"]:
        answer = requests.post(f"{url}{case['path']}", json=case["body"])
        case["status"] = answer.status_code
        case["answer"] = clean(answer.json()) if answer.ok else None
    write(reference)


def write(reference: Any) -> None:
    """Writes one document or case per line."""
    entries = []
    for key, value in reference.items():
        text = json.dumps(value)
        if key in ("documents", "cases"):
            text = "[\n" + ",\n".join(json.dumps(item) for item in value) + "\n]"
        entries.append(f"{json.dumps(key)}: {text}")
    FILE.write_text("{\n" + ",\n".join(entries) + "\n}\n")


if __name__ == "__main__":
    record(sys.argv[1].rstrip("/"))
