// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Metrics of a running program.

use mz_ore::metric;
use mz_ore::metrics::{Histogram, MetricsRegistry};
use mz_ore::stats::histogram_seconds_buckets;

/// Where the time of a step goes.
#[derive(Clone, Debug)]
pub struct Metrics {
    /// Making events durable.
    pub(crate) log: Histogram,
    /// Running the dataflow.
    pub(crate) dataflow: Histogram,
    /// Waiting until earlier outputs and state are durable, because too much is not.
    pub(crate) outputs: Histogram,
    /// Making one output or the state durable. The next steps run meanwhile.
    pub(crate) save: Histogram,
    /// Giving up history.
    pub(crate) trim: Histogram,
}

impl Metrics {
    pub fn register_into(registry: &MetricsRegistry) -> Self {
        let part = |part: &str| {
            registry.register(metric!(
                name: "mz_ddir_host_step_part_seconds",
                help: "The time that each part of a step of a DDIR program took.",
                const_labels: {"part" => part},
                buckets: histogram_seconds_buckets(0.000_500, 32.),
            ))
        };
        Metrics {
            log: part("log"),
            dataflow: part("dataflow"),
            outputs: part("outputs"),
            save: part("save"),
            trim: part("trim"),
        }
    }
}
