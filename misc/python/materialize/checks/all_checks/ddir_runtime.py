# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
from textwrap import dedent

from materialize.checks.actions import Testdrive
from materialize.checks.checks import Check
from materialize.checks.executors import Executor
from materialize.mz_version import MzVersion


class DdirRuntime(Check):
    """Boot has to load a runtime after the views it reads, and its tables after
    the runtime. Testdrive cannot reach a runtime's host, so no runtime here gets
    a program. The log and state have no contents until then, and reading them
    would block."""

    def _can_run(self, e: Executor) -> bool:
        return self.base_version >= MzVersion.parse_mz("v26.57.0-dev")

    def initialize(self) -> Testdrive:
        return Testdrive(dedent("""
                > CREATE TABLE ddir_runtime_table (account text NOT NULL, amount bigint NOT NULL)

                > CREATE MATERIALIZED VIEW ddir_runtime_mv AS SELECT * FROM ddir_runtime_table

                > CREATE SCHEMA ddir_runtime_out1

                > CREATE SCHEMA ddir_runtime_out2

                > CREATE DDIR RUNTIME ddir_runtime_out1.ddir_runtime1 (SIZE 'scale=1,workers=1') INPUTS (limits FROM ddir_runtime_mv) OUTPUT DATABASE materialize

                > CREATE DDIR RUNTIME ddir_runtime_out1.ddir_runtime_dropped (SIZE 'scale=1,workers=1') OUTPUT DATABASE materialize

                # This makes one runtime read what another one writes.
                > CREATE MATERIALIZED VIEW ddir_runtime_log_mv AS SELECT key FROM ddir_runtime_out1.ddir_runtime1_log
                """))

    def manipulate(self) -> list[Testdrive]:
        return [
            Testdrive(dedent(s))
            for s in [
                """
                > CREATE DDIR RUNTIME ddir_runtime_out2.ddir_runtime2 (SIZE 'scale=1,workers=1') INPUTS (keys FROM ddir_runtime_log_mv) OUTPUT DATABASE materialize

                > ALTER SCHEMA ddir_runtime_out1 RENAME TO ddir_runtime_renamed
                """,
                """
                > DROP DDIR RUNTIME ddir_runtime_renamed.ddir_runtime_dropped

                > ALTER MATERIALIZED VIEW ddir_runtime_mv RENAME TO ddir_runtime_mv_renamed
                """,
            ]
        ]

    def validate(self) -> Testdrive:
        return Testdrive(dedent("""
                > SELECT s.name, t.name FROM mz_tables t JOIN mz_schemas s ON t.schema_id = s.id WHERE s.name LIKE 'ddir_runtime_%'
                ddir_runtime_renamed ddir_runtime1_log
                ddir_runtime_renamed ddir_runtime1_state
                ddir_runtime_out2 ddir_runtime2_log
                ddir_runtime_out2 ddir_runtime2_state

                ! DROP MATERIALIZED VIEW ddir_runtime_mv_renamed
                contains:still depended upon by

                ! DROP TABLE ddir_runtime_renamed.ddir_runtime1_state
                contains:still depended upon by

                ! CREATE DDIR RUNTIME ddir_runtime_renamed.ddir_runtime1 (SIZE 'scale=1,workers=1') OUTPUT DATABASE materialize
                contains:already exists
                """))
