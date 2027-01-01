// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Phrases, as Lucene's `ExactPhraseMatcher` and `SloppyPhraseMatcher` find them.

use crate::heap::Heap;

/// Where a term of a phrase is in the document.
pub struct Slot<'a> {
    /// The position in the phrase.
    pub offset: i64,
    /// Sorted. A position is there twice if two alternatives of the term are at it.
    pub at: Vec<i64>,
    /// Which tokens match.
    pub tokens: Vec<usize>,
    /// The word, if the term has no alternatives.
    pub word: Option<&'a str>,
}

/// How often the phrase occurs, where a match counts less the more its words are moved.
pub fn frequency(slots: &[Slot], slop: u32) -> f32 {
    if slots.is_empty() || slots.iter().any(|slot| slot.at.is_empty()) {
        return 0.0;
    }
    if let [slot] = slots {
        return slot.at.iter().fold(0.0, |sum, _| sum + 1.0);
    }
    if slop == 0 {
        return exact(slots);
    }
    Sloppy::new(slots, slop.into()).frequency()
}

fn exact(slots: &[Slot]) -> f32 {
    let Some(lead) = slots.iter().min_by_key(|slot| slot.offset) else {
        return 0.0;
    };
    // Lucene counts a match twice if two alternatives of the first term are at its position, but
    // not for the other terms.
    let matches = lead.at.iter().filter(|at| {
        let start = *at - lead.offset;
        let found = |slot: &Slot| slot.at.binary_search(&(start + slot.offset)).is_ok();
        slots.iter().all(found)
    });
    matches.fold(0.0, |count, _| count + 1.0)
}

struct Sloppy<'a> {
    slots: &'a [Slot<'a>],
    slop: i64,
    /// For each slot, how many of its positions were read.
    read: Vec<usize>,
    /// For each slot, the position in the document less that in the phrase.
    position: Vec<i64>,
    /// Slots that can match the same token, in the order of the phrase.
    groups: Vec<Vec<usize>>,
    /// For each slot, its group and its index in it.
    group: Vec<Option<(usize, usize)>>,
    alternatives: bool,
    queue: Heap,
    end: i64,
}

impl<'a> Sloppy<'a> {
    fn new(slots: &'a [Slot<'a>], slop: i64) -> Sloppy<'a> {
        let mut sloppy = Sloppy {
            slots,
            slop,
            read: vec![0; slots.len()],
            position: vec![0; slots.len()],
            groups: Vec::new(),
            group: vec![None; slots.len()],
            alternatives: false,
            queue: Heap::default(),
            end: i64::MIN,
        };
        sloppy.find_groups();
        sloppy
    }

    fn find_groups(&mut self) {
        let shares = |a: &Slot, b: &Slot| match (a.word, b.word) {
            (Some(a), Some(b)) => a == b,
            _ => a.tokens.iter().any(|t| b.tokens.binary_search(t).is_ok()),
        };
        let mut groups: Vec<Vec<usize>> = Vec::new();
        for (i, slot) in self.slots.iter().enumerate() {
            let (joined, mut rest): (Vec<_>, Vec<_>) = groups
                .into_iter()
                .partition(|group| group.iter().any(|j| shares(slot, &self.slots[*j])));
            let mut group = joined.concat();
            group.push(i);
            rest.push(group);
            groups = rest;
        }
        groups.retain(|group| group.len() > 1);
        for group in &mut groups {
            group.sort_by_key(|i| (self.slots[*i].offset, *i));
        }
        self.alternatives = groups
            .iter()
            .flatten()
            .any(|i| self.slots[*i].word.is_none());
        if !self.alternatives {
            for group in &mut groups {
                group.dedup_by_key(|i| self.slots[*i].offset);
            }
            groups.retain(|group| group.len() > 1);
        }
        groups.sort();
        for (g, group) in groups.iter().enumerate() {
            for (index, i) in group.iter().enumerate() {
                self.group[*i] = Some((g, index));
            }
        }
        self.groups = groups;
    }

    fn next_position(&mut self, i: usize) -> bool {
        let Some(at) = self.slots[i].at.get(self.read[i]) else {
            return false;
        };
        self.read[i] += 1;
        self.position[i] = at - self.slots[i].offset;
        true
    }

    fn advance(&mut self, i: usize) -> bool {
        let more = self.next_position(i);
        if more {
            self.end = self.end.max(self.position[i]);
        }
        more
    }

    fn push(&mut self, i: usize) {
        let less = less(self.slots, &self.position);
        self.queue.push(i, less);
    }

    fn pop(&mut self) -> Option<usize> {
        let less = less(self.slots, &self.position);
        self.queue.pop(less)
    }

    fn frequency(mut self) -> f32 {
        for i in 0..self.slots.len() {
            self.next_position(i);
        }
        if !self.separate_groups() {
            return 0.0;
        }
        for i in 0..self.slots.len() {
            self.end = self.end.max(self.position[i]);
            self.push(i);
        }
        let mut frequency = 0.0;
        let mut positioned = true;
        while positioned {
            let Some(length) = self.next_match(&mut positioned) else {
                break;
            };
            #[allow(clippy::as_conversions)]
            let length = length as f32;
            frequency += 1.0 / (1.0 + length);
        }
        frequency
    }

    /// The length of the next match.
    fn next_match(&mut self, positioned: &mut bool) -> Option<i64> {
        let mut i = self.pop()?;
        let mut length = self.end - self.position[i];
        let mut next = self.position[self.queue.top()?];
        while self.advance(i) {
            if !self.resolve(i) {
                break;
            }
            if self.position[i] > next {
                self.push(i);
                if length <= self.slop {
                    return Some(length);
                }
                i = self.pop()?;
                next = self.position[self.queue.top()?];
                length = self.end - self.position[i];
            } else {
                length = length.min(self.end - self.position[i]);
            }
        }
        *positioned = false;
        (length <= self.slop).then_some(length)
    }

    fn lesser(&self, i: usize, j: usize) -> usize {
        let key = |i: usize| (self.position[i], self.slots[i].offset);
        if key(i) < key(j) { i } else { j }
    }

    /// Another slot of the group that is at the same token.
    fn collision(&self, i: usize) -> Option<usize> {
        let (group, _) = self.group[i]?;
        let token = |i: usize| self.position[i] + self.slots[i].offset;
        let mut others = self.groups[group].iter().copied();
        others.find(|j| *j != i && token(*j) == token(i))
    }

    /// Moves the slots of a group on until no two are at the same token. False if one has no more
    /// positions.
    fn resolve(&mut self, i: usize) -> bool {
        let Some((group, own)) = self.group[i] else {
            return true;
        };
        let mut moved = vec![false; self.groups[group].len()];
        let mut current = i;
        while let Some(other) = self.collision(current) {
            current = self.lesser(current, other);
            if !self.advance(current) {
                return false;
            }
            // The index is that of the slot collided with, even if the other one moved.
            if let Some((_, index)) = self.group[other].filter(|(_, index)| *index != own) {
                moved[index] = true;
            }
        }
        let mut stack = Vec::new();
        while moved.iter().any(|moved| *moved) {
            let Some(j) = self.pop() else { break };
            stack.push(j);
            if let Some((_, index)) = self.group[j] {
                if let Some(moved) = moved.get_mut(index) {
                    *moved = false;
                }
            }
        }
        while let Some(j) = stack.pop() {
            self.push(j);
        }
        true
    }

    /// Gives the slots of each group different tokens at the start.
    fn separate_groups(&mut self) -> bool {
        for group in self.groups.clone() {
            if !self.alternatives {
                for (j, i) in group.iter().enumerate() {
                    for _ in 0..j {
                        if !self.next_position(*i) {
                            return false;
                        }
                    }
                }
                continue;
            }
            let mut at = 0;
            'slots: while at < group.len() {
                while let Some(other) = self.collision(group[at]) {
                    let lesser = self.lesser(group[at], other);
                    if !self.advance(lesser) {
                        return false;
                    }
                    if self.group[lesser].is_some_and(|(_, index)| index < at) {
                        continue 'slots;
                    }
                }
                at += 1;
            }
        }
        true
    }
}

fn less<'a>(slots: &'a [Slot], position: &'a [i64]) -> impl Fn(usize, usize) -> bool + 'a {
    let key = |i: usize| (position[i], slots[i].offset, i);
    move |i, j| key(i) < key(j)
}
