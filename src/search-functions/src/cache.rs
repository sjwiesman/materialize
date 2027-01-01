// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Keeps what was made of the codes that the entry points get with every row.

use std::collections::BTreeMap;
use std::rc::Rc;

const MAX_ENTRIES: usize = 1024;
const MAX_WEIGHT: usize = 64 << 20;

struct Entry<T> {
    value: Rc<T>,
    weight: usize,
    used: u64,
}

/// Values by the bytes that they were made of. The least recently used ones go when there are too
/// many or when they weigh too much.
pub struct Cache<T> {
    entries: BTreeMap<Box<[u8]>, Entry<T>>,
    last: Option<(Box<[u8]>, Rc<T>)>,
    weight: usize,
    clock: u64,
}

impl<T> Cache<T> {
    pub const fn new() -> Cache<T> {
        Cache {
            entries: BTreeMap::new(),
            last: None,
            weight: 0,
            clock: 0,
        }
    }

    /// `make` returns the value and about how many bytes it takes.
    pub fn get(&mut self, code: &[u8], make: impl FnOnce(&[u8]) -> (T, usize)) -> Rc<T> {
        if let Some((last, value)) = &self.last {
            if **last == *code {
                return Rc::clone(value);
            }
        }
        self.clock += 1;
        let value = match self.entries.get_mut(code) {
            Some(entry) => {
                entry.used = self.clock;
                Rc::clone(&entry.value)
            }
            None => {
                let (value, weight) = make(code);
                let value = Rc::new(value);
                let weight = weight.saturating_add(code.len());
                self.make_room(weight);
                self.weight += weight;
                let entry = Entry {
                    value: Rc::clone(&value),
                    weight,
                    used: self.clock,
                };
                self.entries.insert(code.into(), entry);
                value
            }
        };
        self.last = Some((code.into(), Rc::clone(&value)));
        value
    }

    /// Removes half of the entries at once, so that it is rarely needed.
    fn make_room(&mut self, weight: usize) {
        while !self.entries.is_empty()
            && (self.entries.len() >= MAX_ENTRIES
                || self.weight.saturating_add(weight) > MAX_WEIGHT)
        {
            let mut used: Vec<_> = self.entries.values().map(|entry| entry.used).collect();
            used.sort_unstable();
            let median = used[used.len() / 2];
            self.entries.retain(|_, entry| entry.used > median);
            self.weight = self.entries.values().map(|entry| entry.weight).sum();
        }
    }
}
