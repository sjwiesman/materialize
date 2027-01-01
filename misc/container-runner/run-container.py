#!/usr/bin/env python3

# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Runs an image for the process orchestrator, for use as
`environmentd --orchestrator-process-container-runner`.

usage: run-container.py [--publish=PORT...] NAME IMAGE [ARG...]

Each published port has the same number on this machine's loopback interface, so two containers
cannot publish the same one.

The image gets this process's MZ_* variables. A DDIR runtime's URL can name a Unix socket, which a
container cannot reach, so this process forwards a TCP port to it. The container stops with this
process, even if this process is killed.
"""

import os
import socket
import subprocess
import sys
import threading

URL = "MZ_DDIR_RUNTIME_URL"


def copy(source: socket.socket, sink: socket.socket) -> None:
    try:
        while data := source.recv(65536):
            sink.sendall(data)
    except OSError:
        pass
    # Each direction ends on its own, so that a client may finish sending before it reads.
    try:
        sink.shutdown(socket.SHUT_WR)
    except OSError:
        pass


def forward(client: socket.socket, path: str) -> None:
    with client, socket.socket(socket.AF_UNIX) as host:
        try:
            host.connect(path)
        except OSError:
            return
        back = threading.Thread(target=copy, args=(host, client), daemon=True)
        back.start()
        copy(client, host)
        back.join()


def serve(listener: socket.socket, path: str) -> None:
    while True:
        client, _ = listener.accept()
        threading.Thread(target=forward, args=(client, path), daemon=True).start()


def main() -> int:
    args = sys.argv[1:]
    ports = []
    while args[0].startswith("--publish="):
        ports.append(int(args.pop(0).removeprefix("--publish=")))
    name, image, *args = args
    env = {k: v for k, v in os.environ.items() if k.startswith("MZ_DDIR_RUNTIME_")}
    if env.get(URL, "").startswith("unix:"):
        # Containers reach this through the host's gateway, which is not the loopback interface on
        # Linux. The runtime's token keeps others out.
        listener = socket.create_server(("0.0.0.0", 0))
        port = listener.getsockname()[1]
        path = env[URL].removeprefix("unix:")
        threading.Thread(target=serve, args=(listener, path), daemon=True).start()
        env[URL] = f"http://host.docker.internal:{port}"

    remove = ["docker", "rm", "--force", name]
    # A previous run may have been killed together with its watchdog.
    subprocess.run(remove, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    # The pipe closes when this process ends, however it ends.
    watchdog = subprocess.Popen(
        ["sh", "-c", 'cat; exec "$@" >/dev/null 2>&1', "watchdog", *remove],
        stdin=subprocess.PIPE,
        start_new_session=True,
    )
    assert watchdog.stdin is not None
    run = ["docker", "run", "--rm", "--name", name]
    run += ["--add-host", "host.docker.internal:host-gateway"]
    for port in ports:
        run += ["--publish", f"127.0.0.1:{port}:{port}"]
    for key in env:
        # Without a value, so that the token does not show up in the list of processes.
        run += ["--env", key]
    return subprocess.run([*run, image, *args], env={**os.environ, **env}).returncode


if __name__ == "__main__":
    sys.exit(main())
