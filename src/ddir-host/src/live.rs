// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Hands results to whoever follows them, before they are durable.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tokio::sync::broadcast;

use crate::engine::Changes;
use crate::shard::Upper;

/// How many steps a follower can be behind. One that is further behind reads the shards.
const BACKLOG: usize = 64;

/// The changes to the outputs since the previous step.
#[derive(Debug)]
pub struct Step {
    pub upper: Upper,
    pub updates: BTreeMap<String, Arc<Changes>>,
}

#[derive(Clone, Debug)]
pub struct Live(Arc<Mutex<State>>);

#[derive(Debug)]
struct State {
    upper: Upper,
    steps: broadcast::Sender<Arc<Step>>,
}

impl Default for Live {
    fn default() -> Self {
        let (steps, _) = broadcast::channel(BACKLOG);
        Live(Arc::new(Mutex::new(State {
            upper: Some(0),
            steps,
        })))
    }
}

impl Live {
    /// Declares that the shards have or will have everything before `time`, and that the steps have
    /// the rest.
    pub(crate) fn begin(&self, time: u64) {
        self.0.lock().expect("lock poisoned").upper = Some(time);
    }

    pub(crate) fn publish(&self, step: Step) {
        let mut state = self.0.lock().expect("lock poisoned");
        state.upper = step.upper;
        // Nobody follows if this fails.
        let _ = state.steps.send(Arc::new(step));
    }

    /// The steps from now on, and the upper of the last one before them.
    pub(crate) fn follow(&self) -> (broadcast::Receiver<Arc<Step>>, Upper) {
        let state = self.0.lock().expect("lock poisoned");
        (state.steps.subscribe(), state.upper)
    }
}
