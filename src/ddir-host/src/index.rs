// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The contents of an output at every time from some floor on, by key.
//!
//! The dataflow has them too. But whoever asks it waits until it has finished its step.

use std::collections::BTreeMap;

use differential_dataflow::consolidation::{consolidate, consolidate_updates};
use mz_ddir_client::{Bytes, Found};
use mz_ore::collections::HashMap;

/// A change to an output.
#[derive(Clone, Debug)]
pub struct Entry {
    pub key: Bytes,
    pub val: Bytes,
    pub time: u64,
    pub diff: i64,
}

#[derive(Debug, Default)]
pub struct Index {
    rows: HashMap<Bytes, Vec<(Bytes, u64, i64)>>,
    /// The keys that changed at each time whose history is still there.
    changed: BTreeMap<u64, Vec<Bytes>>,
}

impl Index {
    pub fn extend(&mut self, entries: Vec<Entry>) {
        for Entry {
            key,
            val,
            time,
            diff,
        } in entries
        {
            self.changed
                .entry(time)
                .or_default()
                .push(Bytes::clone(&key));
            self.rows.entry(key).or_default().push((val, time, diff));
        }
    }

    /// The rows with this key. The caller makes sure that `at` is not before the floor.
    pub fn get(&self, key: &[u8], at: u64) -> Vec<Found> {
        let history = self.rows.get(key).into_iter().flatten();
        let mut rows: Vec<_> = history
            .filter(|(_, time, _)| *time <= at)
            .map(|(val, _, diff)| (val, *diff))
            .collect();
        consolidate(&mut rows);
        let rows = rows.into_iter().map(|(val, diff)| Found {
            val: val.clone(),
            diff,
        });
        rows.collect()
    }

    /// Forgets what only a lookup before `floor` needs.
    pub fn trim(&mut self, floor: u64) {
        let later = self.changed.split_off(&(floor + 1));
        let mut keys: Vec<_> = std::mem::replace(&mut self.changed, later)
            .into_values()
            .flatten()
            .collect();
        keys.sort_unstable();
        keys.dedup();
        for key in keys {
            let Some(history) = self.rows.get_mut(&key) else {
                continue;
            };
            for (_, time, _) in history.iter_mut() {
                *time = (*time).max(floor);
            }
            consolidate_updates(history);
            if history.is_empty() {
                self.rows.remove(&key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(key: &'static str, val: &'static str, time: u64, diff: i64) -> Entry {
        Entry {
            key: key.into(),
            val: val.into(),
            time,
            diff,
        }
    }

    #[mz_ore::test]
    fn trimming_changes_no_later_answer() {
        let entries = vec![
            entry("a", "1", 1, 1),
            entry("b", "1", 2, 1),
            entry("a", "1", 5, -1),
            entry("a", "2", 5, 1),
            entry("b", "1", 6, -1),
            entry("a", "3", 9, 2),
        ];
        let mut whole = Index::default();
        whole.extend(entries.clone());
        for floor in 0..=10 {
            let mut trimmed = Index::default();
            trimmed.extend(entries.clone());
            // An earlier floor must not get in the way of a later one.
            trimmed.trim(floor / 2);
            trimmed.trim(floor);
            for at in floor..=10 {
                for key in ["a", "b", "c"] {
                    assert_eq!(
                        trimmed.get(key.as_bytes(), at),
                        whole.get(key.as_bytes(), at),
                        "{key} at {at} from {floor}"
                    );
                }
            }
        }
        whole.trim(10);
        assert_eq!(whole.rows[&b"a"[..]].len(), 2, "deleted rows stay");
        assert!(!whole.rows.contains_key(&b"b"[..]), "deleted keys stay");
        assert!(whole.changed.is_empty());
    }
}
