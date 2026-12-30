// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Makes results durable while the program goes on.

use std::sync::Arc;

use differential_dataflow::consolidation::consolidate_updates;
use mz_ore::metrics::Histogram;
use mz_ore::task::AbortOnDropHandle;
use tokio::sync::mpsc;

use crate::HostError;
use crate::engine::Changes;
use crate::shard::{Appender, Upper, passed, reached};

/// How many steps can wait for one append. They stay in memory, and a restart computes them again.
const BACKLOG: usize = 16;

type Updates = Arc<Changes>;

/// Appends to one shard, in order. What waits for an append shares the next one.
#[derive(Debug)]
pub struct Saver {
    steps: mpsc::Sender<(Updates, Upper)>,
    _task: AbortOnDropHandle<()>,
}

impl Saver {
    /// Reports each upper that the shard reaches, along with `sink`. It stops at the first error.
    pub fn start(
        sink: usize,
        mut appender: Appender,
        saves: mpsc::UnboundedSender<Result<(usize, Upper), HostError>>,
        duration: Histogram,
    ) -> Self {
        let (steps, mut waiting) = mpsc::channel::<(Updates, Upper)>(BACKLOG);
        let task = mz_ore::task::spawn(|| format!("ddir-host-save:{sink}"), async move {
            while let Some((updates, mut upper)) = waiting.recv().await {
                let mut updates = Arc::unwrap_or_clone(updates);
                while let Ok((more, later)) = waiting.try_recv() {
                    updates.extend(Arc::unwrap_or_clone(more));
                    upper = later;
                }
                // An earlier incarnation may have stored more in this shard than in others.
                let stored = appender.upper();
                if reached(stored, upper) {
                    continue;
                }
                updates.retain(|(_, time, _)| !passed(stored, *time));
                consolidate_updates(&mut updates);
                let timer = duration.start_timer();
                let saved = appender.append(updates, upper).await;
                timer.observe_duration();
                let failed = saved.is_err();
                // The host is gone if sending fails.
                if saves.send(saved.map(|()| (sink, upper))).is_err() || failed {
                    return;
                }
            }
        });
        Saver {
            steps,
            _task: task.abort_on_drop(),
        }
    }

    /// Hands over every update before `upper` that was not handed over yet. Returns whether that
    /// worked.
    pub async fn save(&self, updates: Updates, upper: Upper) -> bool {
        self.steps.send((updates, upper)).await.is_ok()
    }
}
