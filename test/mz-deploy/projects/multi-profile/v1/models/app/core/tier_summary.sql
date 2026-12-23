-- Copyright Materialize, Inc. and contributors. All rights reserved.
--
-- Use of this software is governed by the Business Source License
-- included in the LICENSE file.
--
-- As of the Change Date specified in that file, in accordance with
-- the Business Source License, use of this software will be governed
-- by the Apache License, Version 2.0.

CREATE MATERIALIZED VIEW tier_summary
    IN CLUSTER compute
    AS
    SELECT label, 'default'::text AS variant FROM app.core.tier;

CREATE INDEX tier_summary_idx IN CLUSTER compute ON tier_summary (label);
