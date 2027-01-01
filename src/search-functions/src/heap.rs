// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The heap that Lucene has. What it gives first of several equal entries, or of entries that
//! changed while they were in it, decides which matches some queries find.

/// Entries are indexes. The order comes with each call, since what is behind an index changes.
#[derive(Debug, Default)]
pub struct Heap(Vec<usize>);

impl Heap {
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn top(&self) -> Option<usize> {
        self.0.first().copied()
    }

    pub fn push(&mut self, entry: usize, less: impl Fn(usize, usize) -> bool) {
        self.0.push(entry);
        let mut at = self.0.len() - 1;
        while at > 0 {
            let parent = (at + 1) / 2 - 1;
            if !less(entry, self.0[parent]) {
                break;
            }
            self.0[at] = self.0[parent];
            at = parent;
        }
        self.0[at] = entry;
    }

    pub fn pop(&mut self, less: impl Fn(usize, usize) -> bool) -> Option<usize> {
        if self.0.is_empty() {
            return None;
        }
        let top = self.0.swap_remove(0);
        self.update_top(less);
        Some(top)
    }

    /// Restores the order after the first entry changed.
    pub fn update_top(&mut self, less: impl Fn(usize, usize) -> bool) {
        let Some(entry) = self.top() else { return };
        let mut at = 0;
        loop {
            let mut child = 2 * at + 1;
            if child + 1 < self.0.len() && less(self.0[child + 1], self.0[child]) {
                child += 1;
            }
            if child >= self.0.len() || !less(self.0[child], entry) {
                break;
            }
            self.0[at] = self.0[child];
            at = child;
        }
        self.0[at] = entry;
    }
}
