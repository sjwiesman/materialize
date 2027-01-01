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
from typing import Any

HOST = urllib.parse.urlparse(os.environ["MZ_DDIR_RUNTIME_URL"]).netloc
TOKEN = os.environ["MZ_DDIR_RUNTIME_TOKEN"]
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


# `src/ddir-client/src/wire.rs` describes these forms.
def uint(x: int) -> bytes:
    return bytes([x]) if x < 128 else bytes([x % 128 + 128]) + uint(x // 128)


def integer(x: int) -> bytes:
    return uint(2 * x if x >= 0 else -2 * x - 1)


def sized(x: bytes) -> bytes:
    return uint(len(x)) + x


def message(x: bytes) -> bytes:
    return len(x).to_bytes(4, "little") + x


# The value that the program has as a list of the bytes of a text.
ADA = uint(2 * len(b"ada") + 1) + b"ada"


class Input:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.position = 0

    def take(self, count: int) -> bytes:
        self.position += count
        return self.data[self.position - count : self.position]

    def uint(self) -> int:
        byte = self.take(1)[0]
        return byte if byte < 128 else byte - 128 + 128 * self.uint()

    def integer(self) -> int:
        x = self.uint()
        return -(x // 2) - 1 if x % 2 else x // 2

    def sized(self) -> bytes:
        return self.take(self.uint())


def request(
    method: str, path: str, body: bytes | dict[str, Any] = b""
) -> http.client.HTTPResponse:
    """Sends bytes as they are and a dict as JSON."""
    headers = {"Authorization": f"Bearer {TOKEN}"}
    if isinstance(body, dict):
        headers["Content-Type"] = "application/json"
        body = json.dumps(body).encode()
    connection = http.client.HTTPConnection(HOST, timeout=30)
    connection.request(method, path, body, headers)
    return connection.getresponse()


def claim(id: int) -> None:
    # At no time in particular, after nothing, without an id, without waiting, and holding nothing.
    header = (
        uint(0) + uint(0) + sized(b"") + sized(b"") + uint(0) + uint(0) + sized(b"")
    )
    names = uint(1) + sized(b"claims")
    # The first name, at the time of the commit, once.
    event = (
        uint(0) + uint(0) + integer(1) + sized(ADA + integer(id)) + sized(integer(1))
    )
    # One frame with one event.
    end = bytes(4) + (1).to_bytes(4, "little") + (1).to_bytes(8, "little")
    body = message(header) + message(names + uint(1) + event) + end
    committed = request("POST", "/events", body)
    if committed.status != 200:
        raise RuntimeError(f"{committed.status}: {committed.read().decode()}")


def available(at: int) -> list[int]:
    """What the account has left. There is no row for nothing."""
    lookup = sized(b"available") + sized(ADA) + uint(at)
    found = Input(request("POST", "/lookup", uint(1) + lookup).read())
    assert found.uint() == 1
    rows = []
    for _ in range(found.uint()):
        assert found.integer() == 1
        rows.append(Input(found.sized()).integer())
    return rows


def read_cut(
    changes: http.client.HTTPResponse,
) -> tuple[int | None, list[bytes]] | None:
    """The `upper` of the next cut and the keys that changed, or nothing at the end."""
    length = changes.read(4)
    if len(length) < 4:
        return None
    cut = Input(changes.read(int.from_bytes(length, "little")))
    upper = cut.uint() if cut.uint() else None
    keys = []
    for _ in range(cut.uint()):
        cut.sized()
        for _ in range(cut.uint()):
            cut.integer()
            cut.integer()
            keys.append(cut.sized())
            cut.sized()
    return upper, keys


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
    decided: set[bytes] = set()
    sent = None
    while cut := read_cut(changes):
        upper, keys = cut
        decided.update(keys)
        id = Progress.decided = len(decided)
        if id != sent and id < CLAIMS:
            claim(id)
            sent = id
        elif id == CLAIMS and sent != id:
            assert upper is not None
            at = upper - 1
            assert request("POST", "/hold", {"at": at}).status == 200
            print("available", available(at), flush=True)
            sent = id


server = ThreadingHTTPServer(("", 18888), Progress)
threading.Thread(target=server.serve_forever, daemon=True).start()
while True:
    try:
        run()
    except (OSError, http.client.HTTPException, RuntimeError) as e:
        print(f"trying again: {e}", flush=True)
    time.sleep(0.2)
