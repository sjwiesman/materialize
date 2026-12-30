# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Submits claims to a DDIR runtime, each one only after the previous one is decided.

Port 18888 says how many are.
"""

import http.client
import json
import os
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HOST = urllib.parse.urlparse(os.environ["MZ_DDIR_RUNTIME_URL"]).netloc
HEADERS = {
    "Authorization": f"Bearer {os.environ['MZ_DDIR_RUNTIME_TOKEN']}",
    "Content-Type": "application/json",
}
CLAIMS = int(os.environ.get("CLAIMS", "200"))
MANIFEST = {
    "program": Path("claims.ddp").read_text(),
    "events": {"claims": "pulse"},
    "outputs": {
        "claims_out": {
            "decisions": [
                ["account", "text"],
                ["id", "bigint"],
                ["amount", "bigint"],
                ["accepted", "boolean"],
            ],
            "available": [["account", "text"], ["amount", "bigint"]],
        },
    },
    "lookups": ["available"],
}


def request(method: str, path: str, body: object = None) -> http.client.HTTPResponse:
    connection = http.client.HTTPConnection(HOST, timeout=30)
    connection.request(method, path, json.dumps(body), HEADERS)
    return connection.getresponse()


def claim(id: int) -> None:
    event = {"input": "claims", "key": f"tuple(list(97,100,97),{id})", "val": "1"}
    request("POST", "/events", {"events": [event]}).read()


class Progress(BaseHTTPRequestHandler):
    decided = 0

    def do_GET(self) -> None:
        self.send_response(200)
        self.end_headers()
        self.wfile.write(f"{Progress.decided} decided\n".encode())


def run() -> None:
    installed = request("PUT", "/program", MANIFEST)
    if installed.status >= 300:
        raise RuntimeError(f"{installed.status}: {installed.read().decode()}")
    changes = request("GET", "/changes?outputs=decisions")
    if changes.status != 200:
        raise RuntimeError(f"{changes.status}: {changes.read().decode()}")
    # The stream starts with every earlier decision, so nothing needs to be remembered here.
    decided: set[str] = set()
    sent = None
    while line := changes.readline():
        cut = json.loads(line)
        decided.update(c["key"] for c in cut["changes"].get("decisions", []))
        id = Progress.decided = len(decided)
        if id != sent and id < CLAIMS:
            claim(id)
            sent = id
        elif id == CLAIMS and sent != id:
            at = cut["upper"] - 1
            assert request("POST", "/hold", {"at": at}).status == 200
            query = {"output": "available", "key": "list(97,100,97)", "at": at}
            print("available", request("POST", "/lookup", [query]).read(), flush=True)
            sent = id


server = ThreadingHTTPServer(("", 18888), Progress)
threading.Thread(target=server.serve_forever, daemon=True).start()
while True:
    try:
        run()
    except (OSError, http.client.HTTPException, RuntimeError) as e:
        print(f"trying again: {e}", flush=True)
    time.sleep(0.2)
