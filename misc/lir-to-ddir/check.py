#!/usr/bin/env python3
# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Check the LIR to DDIR translator against a running Materialize.

See doc/developer/design/20261226_lir_to_ddir.md. Needs `psql`, a Materialize it may
create schemas in (MZ_URL), the translator built with
`cargo build -p mz-compute-types --example lir_to_ddir`, and `ddir_server` and `ddir-plan`
built from differential-dataflow's `master-next` branch (directory DDIR_BIN).

    check.py compare    run queries.sql in both systems over random changing data
    check.py temporal   replay a SUBSCRIBE of temporal filters through DDIR
    check.py coverage   translate and shape-check the benchmark queries in test/sqllogictest
    check.py structure  count the arrangements of the views that `compare` left behind
"""

import json
import os
import random
import re
import subprocess
import sys
import tempfile
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
URL = os.environ.get("MZ_URL", "postgres://materialize@127.0.0.1:6875/materialize")
DDIR_BIN = Path(os.environ.get("DDIR_BIN", "."))
TRANSLATOR = ROOT / "target/debug/examples/lir_to_ddir"
OUT = Path(os.environ.get("OUT", tempfile.gettempdir())) / "lir-to-ddir"
SCHEMA = os.environ.get("SCHEMA", "ddir_check")
SEED = int(os.environ.get("SEED", "1"))

SEP = "\x1f"
NULL = "\\N"

# SQL types, as `mz_columns` and as the DDL below spell them, to `ReprScalarType`.
REPR = {
    "smallint": "Int16",
    "int": "Int32",
    "integer": "Int32",
    "bigint": "Int64",
    "text": "String",
    "character varying": "String",
    "character": "String",
    "boolean": "Bool",
    "numeric": "Numeric",
    "double precision": "Float64",
    "real": "Float32",
    "date": "Date",
    "timestamp without time zone": "Timestamp",
    "timestamp with time zone": "TimestampTz",
}

TABLES = {
    "t": "a int not null, b int",
    "u": "b int, c int not null",
    "v": "c int, d int",
    "e": "src int not null, dst int not null",
    "p": "id int not null, name text",
    # Indexed copies, which get delta joins and index reads.
    "ti": "a int not null, b int",
    "ui": "b int, c int not null",
    "vi": "c int, d int",
    "ei": "src int not null, dst int not null",
}
INDEXES = {"ti": ["b"], "ui": ["b", "c"], "vi": ["c"], "ei": ["src", "dst"]}


def errors(stderr: str) -> list[str]:
    return [line for line in stderr.split("\n") if "ERROR" in line]


def psql(sql: str, check: bool = True) -> tuple[str, list[str]]:
    r = subprocess.run(
        ["psql", URL, "-XqAt", "-F", SEP, "-P", f"null={NULL}"],
        input=sql,
        capture_output=True,
        text=True,
    )
    errs = errors(r.stderr)
    if check and (errs or r.returncode):
        raise RuntimeError(errs or r.stderr)
    return r.stdout, errs


def table_ids(schema: str) -> dict[str, str]:
    out, _ = psql(
        "select o.id, o.name from mz_tables o join mz_schemas s on o.schema_id = s.id"
        f" where s.name = '{schema}'"
    )
    return dict(line.split(SEP) for line in out.strip().split("\n"))


def translate(explain: str, relations: dict[str, Any]) -> dict[str, Any]:
    request = json.dumps({"explain": json.loads(explain), "relations": relations})
    r = subprocess.run([TRANSLATOR], input=request, capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError(r.stderr.strip()[-400:])
    return json.loads(r.stdout)


def ddir(commands: list[str]) -> tuple[dict[str, str], dict[str, list[Any]]]:
    """Run a server session. Returns errors and data lines by request label."""
    env = dict(os.environ, DDIR_BIND="127.0.0.1:0", DDIR_WS_BIND="127.0.0.1:0")
    r = subprocess.run(
        [DDIR_BIN / "ddir_server"],
        input="\n".join([*commands, "exit"]) + "\n",
        capture_output=True,
        text=True,
        timeout=100,
        env=env,
    )
    failed: dict[str, str] = {}
    data = defaultdict(list)
    for line in r.stdout.split("\n"):
        label, _, rest = line.partition(" ")
        kind, _, rest = rest.partition(" ")
        if kind == "err":
            failed.setdefault(label, rest)
        elif kind == "data" and label.startswith("R|"):
            row, *fields = rest.split(" ")
            diff = dict(f.split("=", 1) for f in fields).get("diff", 1)
            data[label].append((row, int(diff)))
    if r.returncode:
        raise RuntimeError(f"ddir_server: {r.returncode} {r.stderr[-400:]}")
    return failed, data


def encode(v: Any, spec: list[bool]) -> str:
    is_list, _, nullable = spec
    if is_list:
        x = "list(%s)" % ",".join(str(b) for b in (v or "").encode())
    else:
        x = str(0 if v is None else v)
    return f"tuple({int(v is None)},{x})" if nullable else x


def encode_row(vs: Any, specs: list[list[bool]]) -> str:
    return "tuple(%s)" % ",".join(encode(v, s) for v, s in zip(vs, specs))


def decode_row(text: str, specs: list[list[bool]]) -> tuple[str, ...]:
    """A row as `psql` prints it."""
    value = json.loads(re.sub(r"(tuple|list)\(", "[", text).replace(")", "]"))

    def decode(v: Any, spec: list[bool]) -> str:
        is_list, _, nullable = spec
        if nullable:
            if v[0]:
                return NULL
            v = v[1]
        return bytes(v).decode() if is_list else str(v)

    return tuple(decode(v, s) for v, s in zip(value, specs))


def columns(table: str) -> list[tuple[str, str, bool]]:
    parts = [c.split() for c in TABLES[table].split(", ")]
    return [(p[0], p[1], "not" not in p) for p in parts]


Step = tuple[dict[str, list[tuple[Any, int]]], dict[str, list[Any]]]


def random_steps() -> list[Step]:
    """Changes by table at each of a few times, with the contents they lead to."""
    rng = random.Random(SEED)

    def value(kind: str, nullable: bool) -> Any:
        if nullable and rng.random() < 0.15:
            return None
        if kind == "text":
            stem = rng.choice(["ann", "bob", "bo", "", "cat", "an", "zed"])
            return stem + rng.choice(["", "", "x"])
        return rng.randrange(0, 7)

    state: dict[str, list[Any]] = {t: [] for t in TABLES}
    steps = []
    for inserts in [12, 4, 3, 0]:
        changes = defaultdict(list)
        for t in TABLES:
            for row in rng.sample(state[t], len(state[t]) // 3):
                state[t].remove(row)
                changes[t].append((row, -1))
            for _ in range(inserts):
                row = tuple(value(k, n) for _, k, n in columns(t))
                state[t].append(row)
                changes[t].append((row, 1))
        steps.append((dict(changes), {t: list(rows) for t, rows in state.items()}))
    return steps


def literal(v: Any) -> str:
    return "null" if v is None else f"'{v}'" if isinstance(v, str) else str(v)


def compare() -> bool:
    lines = [li.strip() for li in (HERE / "queries.sql").read_text().split("\n")]
    names = [li.split(":")[1].strip() for li in lines if li.startswith("-- name:")]
    queries = dict(zip(names, [li for li in lines if li and not li.startswith("--")]))

    ddl = [f"drop schema if exists {SCHEMA} cascade", f"create schema {SCHEMA}"]
    ddl.append(f"set schema = {SCHEMA}")
    ddl += [f"create table {t} ({c})" for t, c in TABLES.items()]
    ddl += [f"create index {t}_{k} on {t} ({k})" for t in INDEXES for k in INDEXES[t]]
    psql(";\n".join(ddl) + ";")
    describe = "".join(f"\\echo @{n}\n{q} \\gdesc\n" for n, q in queries.items())
    out, _ = psql(f"set schema = {SCHEMA};\n{describe}")
    arity = {}
    for part in out.split("@")[1:]:
        name, *cols = part.strip().split("\n")
        arity[name] = len(cols)
    psql(
        f"set schema = {SCHEMA};\n"
        + "".join(
            f"create materialized view q_{n} ({', '.join(f'c{i}' for i in range(arity[n]))}) as {q};\n"
            for n, q in queries.items()
        )
    )

    ids = table_ids(SCHEMA)
    relations = {
        i: [{"scalar_type": REPR[k], "nullable": n} for _, k, n in columns(t)]
        for i, t in ids.items()
    }
    programs, broken = {}, {}
    OUT.mkdir(parents=True, exist_ok=True)
    for n in queries:
        plan, _ = psql(
            f"explain physical plan as json for materialized view {SCHEMA}.q_{n}"
        )
        try:
            programs[n] = translate(plan, relations)
        except RuntimeError as e:
            broken[n] = str(e)
            continue
        (OUT / f"{SCHEMA}_{n}.ddp").write_text(programs[n]["ddp"])

    # What Materialize answers after each step: rows, or an error.
    steps = random_steps()
    want: list[dict[str, Any]] = []
    for changes, state in steps:
        sql = f"set schema = {SCHEMA};"
        # Tables are replaced whole, because SQL cannot delete one copy of a duplicate.
        for t in changes:
            sql += f"delete from {t};"
            if state[t]:
                rows = ("(%s)" % ", ".join(map(literal, r)) for r in state[t])
                sql += f"insert into {t} values {', '.join(rows)};"
        psql(sql)
        out, _ = psql(
            "".join(f"\\echo @{n}\nselect * from {SCHEMA}.q_{n};\n" for n in queries),
            check=False,
        )
        answers: dict[str, Any] = {}
        for part in out.split("@")[1:]:
            n, _, text = part.partition("\n")
            if not text:
                # Either no rows or an error, whose message has no marker. Ask again.
                text, errs = psql(f"select * from {SCHEMA}.q_{n}", check=False)
                if errs:
                    answers[n] = errs[0]
                    continue
            rows = (tuple(li.split(SEP)) for li in text.split("\n")[:-1])
            # Booleans are integers in the encoding.
            bools = {"t": "1", "f": "0"}
            answers[n] = Counter(tuple(bools.get(x, x) for x in r) for r in rows)
        want.append(answers)

    # The same changes, fed to the translated programs.
    commands = []
    for n, p in programs.items():
        commands.append(f"load|{n} load {n} from {OUT}/{SCHEMA}_{n}.ddp")
        for label, spec in p["inputs"].items():
            for s, (changes, _) in enumerate(steps):
                rows = []
                if "constant" in spec:
                    feed = spec["constant"] if s == 0 else []
                    rows = [(encode_row(r, spec["cols"]), "tuple()", d) for r, d in feed]
                elif "error" in spec:
                    rows = [(str(spec["error"]), "tuple()", 1)] if s == 0 else []
                else:
                    for r, d in changes.get(ids[spec["relation"]], []):
                        k, v = encode_row(r, spec["cols"]), "tuple()"
                        if "key" in spec:
                            thin = spec["thinning"]
                            k = encode_row([r[c] for c in spec["key"]], spec["key_cols"])
                            v = encode_row(
                                [r[c] for c in thin], [spec["cols"][c] for c in thin]
                            )
                        rows.append((k, v, d))
                if rows:
                    commands.append(f"feed {n} {label} time={s} begin")
                    commands += [f"{k} val={v} diff={d}" for k, v, d in rows]
                    commands.append("end-feed")
            commands.append(f"seal {n} {label} {len(steps)}")
        for s in range(len(steps)):
            for output in ["oks", "errs"] if p["errs"] else ["oks"]:
                commands.append(f"R|{n}|{s}|{output} peek {n}::{output} as-of {s}")
    failed, got = ddir(commands)

    passed = 0
    for n in queries:
        problems, rows, failing = [], 0, 0
        if n in broken:
            problems.append(broken[n])
        elif programs[n]["unsupported"]:
            problems.append(f"unsupported: {programs[n]['unsupported']}")
        elif f"load|{n}" in failed:
            problems.append(failed[f"load|{n}"])
        for s in range(len(steps)) if not problems else []:
            answer, errs = want[s][n], got.get(f"R|{n}|{s}|errs")
            if f"R|{n}|{s}|oks" in failed:
                problems.append(f"step {s}: {failed[f'R|{n}|{s}|oks']}")
            elif isinstance(answer, str):
                failing += 1
                if not errs:
                    problems.append(f"step {s}: expected {answer}")
            elif errs:
                problems.append(f"step {s}: unexpected errors {errs}")
            else:
                rows += answer.total()
                actual: Counter[Any] = Counter()
                for row, d in got.get(f"R|{n}|{s}|oks", []):
                    actual[decode_row(row, programs[n]["cols"])] += d
                if actual != answer:
                    problems.append(f"step {s}: want {answer}, got {actual}")
        passed += not problems
        print("FAIL" if problems else "ok", n, f"rows={rows} errors={failing}/{len(steps)}")
        for problem in problems[:2]:
            print("   ", problem[:600])
    print(f"{passed}/{len(queries)}")
    return passed == len(queries)


def temporal() -> bool:
    schema = f"{SCHEMA}_temporal"
    views = {
        "w": "select id, lo from ev where mz_now() >= lo and mz_now() < hi",
        "agg": "select id % 2 as p, count(*) from ev where mz_now() >= lo and mz_now() < hi group by id % 2",
    }
    psql(
        f"drop schema if exists {schema} cascade; create schema {schema}; set schema = {schema};"
        "create table ev (id int not null, lo bigint, hi bigint not null);"
        + "".join(f"create materialized view {n} as {q};" for n, q in views.items())
    )
    [ev_id] = table_ids(schema)
    rng = random.Random(SEED)

    def now() -> int:
        return int(time.time() * 1000)

    # DDIR times and the rows' own bounds are shifted alike, which keeps them aligned.
    base, up_to = now() - 10_000, now() + 11_000
    subscribes = {
        r: subprocess.Popen(
            ["psql", URL, "-Xqc", f"copy (subscribe {schema}.{r} up to {up_to}) to stdout"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        for r in ["ev", *views]
    }

    def insert(ids: range) -> None:
        rows = []
        for i in ids:
            lo = now() + rng.randrange(-2000, 4000)
            hi = lo + rng.randrange(-300, 3000)
            rows.append(f"({i}, {'null' if rng.random() < 0.1 else lo}, {hi})")
        psql(f"insert into {schema}.ev values {', '.join(rows)}")

    time.sleep(1.5)
    insert(range(0, 20))
    time.sleep(1)
    psql(f"delete from {schema}.ev where id % 5 = 0")
    insert(range(100, 115))
    time.sleep(1)
    insert(range(200, 210))

    updates = {}
    for r, process in subscribes.items():
        lines = [li.split("\t") for li in process.communicate()[0].strip().split("\n")]
        updates[r] = [(int(t) - base, int(d), tuple(row)) for t, d, *row in lines]
    end = up_to - base
    relations = {
        ev_id: [
            {"scalar_type": "Int32", "nullable": False},
            {"scalar_type": "Int64", "nullable": True},
            {"scalar_type": "Int64", "nullable": False},
        ]
    }

    OUT.mkdir(parents=True, exist_ok=True)
    good = True
    for n in views:
        plan, _ = psql(f"explain physical plan as json for materialized view {schema}.{n}")
        program = translate(plan, relations)
        path = OUT / f"{schema}_{n}.ddp"
        path.write_text(program["ddp"])
        commands = [f"load p from {path}"]
        by_time = defaultdict(list)
        for t, d, row in updates["ev"]:
            by_time[t].append((row, d))
        for t in sorted(by_time):
            commands.append(f"feed p {ev_id} time={t} begin")
            for (i, lo, hi), d in by_time[t]:
                row = [i, None if lo == NULL else int(lo) - base, int(hi) - base]
                specs = [[False, False, c["nullable"]] for c in relations[ev_id]]
                commands.append(f"{encode_row(row, specs)} val=tuple() diff={d}")
            commands.append("end-feed")
        commands.append(f"seal p {ev_id} {end}")
        changes = {t for t, _, _ in updates[n]}
        times = sorted(changes | {t - 1 for t in changes} | {end - 1})
        commands += [f"R|{t} peek p::oks as-of {t}" for t in times]
        failed, got = ddir(commands)
        wrong = 0
        for t in times:
            want: Counter[Any] = Counter()
            for at, d, row in updates[n]:
                if at <= t:
                    want[row] += d
            actual: Counter[Any] = Counter()
            for text, d in got.get(f"R|{t}", []):
                key, val = decode_row(text, program["cols"])
                actual[(key, str(int(val) + base) if n == "w" else val)] += d
            wrong += actual != +want
        print(n, f"times={len(times)} updates={len(updates[n])} mismatches={wrong}")
        for e in list(failed.values())[:2]:
            print("   ", e)
        good &= not wrong and not failed and len(changes) > 0
    return good


def coverage() -> bool:
    good = True
    needs: Counter[str] = Counter()
    for file in ["chbench", "tpch_create_materialized_view", "ldbc_bi"]:
        schema = f"{SCHEMA}_{file}"
        psql(f"drop schema if exists {schema} cascade; create schema {schema};")
        ddl, queries = [], []
        text = (ROOT / f"test/sqllogictest/{file}.slt").read_text()
        for record in re.split(r"\n\s*\n(?=statement|query|#|simple|mode|$)", text):
            lines = [li for li in record.strip().split("\n") if not re.match("#|--(?!--)", li)]
            head, _, body = "\n".join(lines).partition("\n")
            body = body.split("\n----")[0].strip().rstrip(";")
            if head == "statement ok" and re.match("create", body, re.I):
                if re.match(r"create\s+table", body, re.I):
                    # Only unsafe mode accepts keys. Without them a plan can be larger.
                    key = r",?\s*(primary key|unique)\s*(\([^)]*\))?"
                    body = re.sub(key, "", body, flags=re.I)
                ddl.append(body)
            elif head.startswith("query") and re.match("explain optimized", body, re.I):
                prefix = r"^explain.*? for\s+(create\s+materialized\s+view\s+\w+\s+as\s)?"
                query = re.sub(prefix, "", body, count=1, flags=re.S | re.I)
                if re.match(r"\s*(select|with)", query, re.I):
                    queries.append(query)
        psql(f"set schema = {schema};\n" + ";\n".join(ddl) + ";")
        out, _ = psql(
            "select o.id, c.type, c.nullable from mz_columns c"
            " join mz_objects o on o.id = c.id join mz_schemas s on o.schema_id = s.id"
            f" where s.name = '{schema}' order by o.id, c.position"
        )
        relations = defaultdict(list)
        for line in out.strip().split("\n"):
            i, ty, nullable = line.split(SEP)
            relations[i].append({"scalar_type": REPR[ty], "nullable": nullable == "t"})

        def one(numbered: tuple[int, str]) -> tuple[str | None, dict[str, int]]:
            i, query = numbered
            try:
                cols, _ = psql(f"set schema = {schema};\n{query} \\gdesc\n")
                names = ", ".join(f"c{c}" for c in range(len(cols.strip().split("\n"))))
                plan, _ = psql(
                    f"set schema = {schema};\nexplain physical plan as json for"
                    f" create materialized view x ({names}) as {query};"
                )
                program = translate(plan, relations)
            except RuntimeError as e:
                return str(e), {}
            path = OUT / f"{file}_{i}.ddp"
            path.write_text(program["ddp"])
            r = subprocess.run(
                [DDIR_BIN / "ddir-plan", path], capture_output=True, text=True
            )
            problem = (r.stdout + r.stderr)[-400:] if r.returncode else None
            return problem, program["unsupported"]

        OUT.mkdir(parents=True, exist_ok=True)
        with ThreadPoolExecutor(3) as pool:
            results = list(pool.map(one, enumerate(queries)))
        problems = [p for p, _ in results if p]
        complete = sum(not p and not u for p, u in results)
        print(
            f"{file}: queries={len(queries)} shape-checked={len(queries) - len(problems)}"
            f" complete={complete}"
        )
        for problem in problems:
            print("   ", problem)
        for _, unsupported in results:
            needs.update(unsupported.keys())
        good &= not problems and len(queries) > 0
    print("queries by what they lack:")
    for what, count in needs.most_common():
        print(f"    {count:3} {what}")
    return good


def structure() -> bool:
    out, _ = psql(
        "select d.dataflow_name, d.name from mz_introspection.mz_arrangement_sizes s"
        " join mz_introspection.mz_dataflow_operator_dataflows d on d.id = s.operator_id"
    )
    ours: dict[str, Counter[str]] = defaultdict(Counter)
    for line in out.strip().split("\n"):
        dataflow, name = line.split(SEP)
        if m := re.search(rf"\.{SCHEMA}\.q_(\w+)$", dataflow):
            # Both sides have an output index or sink, which is not part of the plan.
            if not name.startswith("mv_sink"):
                ours[m.group(1)]["error" if "err" in name.lower() else "data"] += 1
    print(f"{'':22}{'Materialize':>14}{'DDIR':>14}")
    print(f"{'query':22}{'data':>7}{'error':>7}{'data':>7}{'error':>7}")
    for n, counts in sorted(ours.items()):
        text = subprocess.run(
            [DDIR_BIN / "ddir-plan", OUT / f"{SCHEMA}_{n}.ddp"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        # The report repeats the program after each pass. The last is what is rendered.
        final = text[text.rindex('\nscope "root"') :]
        stmts = re.findall(r'^\s*let "(\w+).*\n\s*: (.*)', final, re.M)
        arranged = [name for name, info in stmts if info.endswith("output arrangement")]
        errs = sum(name.startswith("err") for name in arranged)
        print(
            f"{n:22}{counts['data']:7}{counts['error']:7}{len(arranged) - errs:7}{errs:7}"
        )
    return bool(ours)


if __name__ == "__main__":
    modes = {f.__name__: f for f in [compare, temporal, coverage, structure]}
    if len(sys.argv) != 2 or sys.argv[1] not in modes:
        sys.exit(__doc__)
    sys.exit(0 if modes[sys.argv[1]]() else 1)
