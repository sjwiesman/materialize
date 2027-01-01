// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Finite automata over characters. The operations build the states that Lucene builds, so that
//! what is too complex for Lucene is too complex here.

use std::collections::{BTreeMap, VecDeque};

/// How many transitions building one automaton may create in all of its steps.
const MAX_WORK: usize = 4_000_000;

pub const MAX_CHAR: u32 = 0x10ffff;

/// A transition on the characters from `lo` to `hi`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Edge {
    lo: u32,
    hi: u32,
    to: usize,
}

/// State 0 is the first. An automaton without states matches nothing.
#[derive(Clone, Debug, Default)]
pub struct Automaton {
    edges: Vec<Vec<Edge>>,
    accept: Vec<bool>,
}

/// What is left of [`MAX_WORK`].
pub struct Budget(usize);

impl Default for Budget {
    fn default() -> Self {
        Budget(MAX_WORK)
    }
}

impl Budget {
    fn spend(&mut self, work: usize) -> Result<(), String> {
        self.0 = self
            .0
            .checked_sub(work)
            .ok_or("the pattern is too complex")?;
        Ok(())
    }
}

impl Automaton {
    pub fn chars(ranges: &[(u32, u32)]) -> Automaton {
        let mut a = Automaton::default();
        a.state(false);
        a.state(true);
        let mut ranges = ranges.to_vec();
        ranges.sort_unstable();
        for (lo, hi) in ranges {
            match a.edges[0].last_mut() {
                // Overlapping ranges would make this look as if it was not deterministic.
                Some(last) if lo <= last.hi + 1 => last.hi = last.hi.max(hi),
                _ => a.edges[0].push(Edge { lo, hi, to: 1 }),
            }
        }
        a
    }

    pub fn any_string() -> Automaton {
        let mut a = Automaton::default();
        a.state(true);
        a.edges[0].push(Edge {
            lo: 0,
            hi: MAX_CHAR,
            to: 0,
        });
        a
    }

    pub fn empty_string() -> Automaton {
        let mut a = Automaton::default();
        a.state(true);
        a
    }

    /// The decimal numbers from `min` to `max`, with exactly that many digits or, for 0 digits,
    /// with any number of zeros in front.
    pub fn numbers(min: u32, max: u32, digits: usize) -> Automaton {
        let width = if digits > 0 {
            digits
        } else {
            max.to_string().len()
        };
        let x = format!("{min:0>width$}").into_bytes();
        let y = format!("{max:0>width$}").into_bytes();
        let mut a = Automaton::default();
        if digits == 0 {
            a.state(false);
        }
        let mut initials = Vec::new();
        a.between(&x, &y, 0, &mut initials, digits == 0);
        if digits == 0 {
            let zero = u32::from(b'0');
            a.edges[0].push(Edge {
                lo: zero,
                hi: zero,
                to: 0,
            });
            for initial in initials {
                a.epsilon(0, initial);
            }
        }
        a.trimmed()
    }

    fn digit(&mut self, from: usize, to: usize, lo: u8, hi: u8) {
        if lo <= hi {
            self.edges[from].push(Edge {
                lo: lo.into(),
                hi: hi.into(),
                to,
            });
        }
    }

    fn any_digits(&mut self, n: usize) -> usize {
        let s = self.state(n == 0);
        if n > 0 {
            let next = self.any_digits(n - 1);
            self.digit(s, next, b'0', b'9');
        }
        s
    }

    fn at_least(&mut self, x: &[u8], n: usize, initials: &mut Vec<usize>, zeros: bool) -> usize {
        let s = self.state(x.len() == n);
        if x.len() > n {
            if zeros {
                initials.push(s);
            }
            let next = self.at_least(x, n + 1, initials, zeros && x[n] == b'0');
            self.digit(s, next, x[n], x[n]);
            let any = self.any_digits(x.len() - n - 1);
            self.digit(s, any, x[n] + 1, b'9');
        }
        s
    }

    fn at_most(&mut self, y: &[u8], n: usize) -> usize {
        let s = self.state(y.len() == n);
        if y.len() > n {
            let next = self.at_most(y, n + 1);
            self.digit(s, next, y[n], y[n]);
            let any = self.any_digits(y.len() - n - 1);
            self.digit(s, any, b'0', y[n] - 1);
        }
        s
    }

    fn between(
        &mut self,
        x: &[u8],
        y: &[u8],
        n: usize,
        initials: &mut Vec<usize>,
        zeros: bool,
    ) -> usize {
        let s = self.state(x.len() == n);
        if x.len() > n {
            if zeros {
                initials.push(s);
            }
            let zeros = zeros && x[n] == b'0';
            if x[n] == y[n] {
                let next = self.between(x, y, n + 1, initials, zeros);
                self.digit(s, next, x[n], x[n]);
            } else {
                let low = self.at_least(x, n + 1, initials, zeros);
                self.digit(s, low, x[n], x[n]);
                let high = self.at_most(y, n + 1);
                self.digit(s, high, y[n], y[n]);
                let any = self.any_digits(x.len() - n - 1);
                self.digit(s, any, x[n] + 1, y[n] - 1);
            }
        }
        s
    }

    fn state(&mut self, accept: bool) -> usize {
        self.edges.push(Vec::new());
        self.accept.push(accept);
        self.edges.len() - 1
    }

    fn len(&self) -> usize {
        self.edges.len()
    }

    /// About how much memory and work a copy takes.
    pub fn size(&self) -> usize {
        self.len() + self.edges.iter().map(Vec::len).sum::<usize>()
    }

    fn append(&mut self, other: &Automaton) -> usize {
        let offset = self.len();
        for (edges, accept) in other.edges.iter().zip(&other.accept) {
            let moved = edges.iter().map(|e| Edge {
                to: e.to + offset,
                ..*e
            });
            self.edges.push(moved.collect());
            self.accept.push(*accept);
        }
        offset
    }

    /// Makes `from` do all that `to` does.
    fn epsilon(&mut self, from: usize, to: usize) {
        let copied = self.edges[to].clone();
        self.edges[from].extend(copied);
        self.accept[from] |= self.accept[to];
    }

    pub fn concat(list: &[Automaton], budget: &mut Budget) -> Result<Automaton, String> {
        let mut result = Automaton::default();
        if list.iter().any(|a| a.len() == 0) {
            return Ok(result);
        }
        for a in list {
            budget.spend(a.size())?;
            result.append(a);
        }
        let mut offset = 0;
        for (i, a) in list.iter().enumerate() {
            for s in (0..a.len()).filter(|s| a.accept[*s]) {
                result.accept[offset + s] = false;
                let mut next = offset + a.len();
                let mut accept = true;
                for follow in &list[i + 1..] {
                    budget.spend(1 + follow.edges[0].len())?;
                    let moved = follow.edges[0].iter().map(|e| Edge {
                        to: e.to + next,
                        ..*e
                    });
                    result.edges[offset + s].extend(moved);
                    next += follow.len();
                    if !follow.accept[0] {
                        accept = false;
                        break;
                    }
                }
                result.accept[offset + s] = accept;
            }
            offset += a.len();
        }
        if result.len() == 0 {
            result.state(true);
        }
        Ok(result.trimmed())
    }

    pub fn union(list: &[Automaton], budget: &mut Budget) -> Result<Automaton, String> {
        let mut result = Automaton::default();
        result.state(false);
        for a in list.iter().filter(|a| a.len() > 0) {
            budget.spend(a.size())?;
            let start = result.append(a);
            result.epsilon(0, start);
        }
        let mut result = result.trimmed();
        // One final state without transitions is enough.
        let last = |a: &Automaton, s: usize| s > 0 && a.accept[s] && a.edges[s].is_empty();
        if let Some(keep) = (0..result.len()).find(|s| last(&result, *s)) {
            let merged: Vec<_> = (0..result.len()).map(|s| last(&result, s)).collect();
            for edge in result.edges.iter_mut().flatten() {
                if merged[edge.to] {
                    edge.to = keep;
                }
            }
            result = result.trimmed();
        }
        Ok(result)
    }

    pub fn optional(self, budget: &mut Budget) -> Result<Automaton, String> {
        budget.spend(self.size())?;
        if self.len() == 0 {
            return Ok(Automaton::empty_string());
        }
        if self.accept[0] {
            return Ok(self);
        }
        if self.edges.iter().flatten().all(|e| e.to != 0) {
            let mut result = self;
            result.accept[0] = true;
            return Ok(result);
        }
        let mut result = Automaton::empty_string();
        let start = result.append(&self);
        result.epsilon(0, start);
        Ok(result)
    }

    pub fn star(&self, budget: &mut Budget) -> Result<Automaton, String> {
        let accepts = self.accept.iter().filter(|accept| **accept).count();
        if self.len() == 0 || (self.accept[0] && accepts == 1) {
            budget.spend(self.size())?;
            return Ok(self.clone());
        }
        let mut result = Automaton::empty_string();
        let map: Vec<_> = (0..self.len())
            .map(|s| match (self.accept[s], self.edges[s].is_empty()) {
                (true, true) => 0,
                (accept, _) => result.state(accept),
            })
            .collect();
        budget.spend(self.size() + accepts * self.edges[0].len())?;
        let mapped = |s: usize| {
            self.edges[s].iter().map(|e| Edge {
                to: map[e.to],
                ..*e
            })
        };
        for s in 0..self.len() {
            result.edges[map[s]].extend(mapped(s));
        }
        result.edges[0].extend(mapped(0));
        for s in (0..self.len()).filter(|s| self.accept[*s] && map[*s] != 0) {
            result.edges[map[s]].extend(mapped(0));
        }
        Ok(result.trimmed())
    }

    fn copies(&self, count: usize, budget: &mut Budget) -> Result<Vec<Automaton>, String> {
        budget.spend(count.saturating_mul(self.size().max(1)))?;
        Ok(vec![self.clone(); count])
    }

    pub fn at_least_times(&self, min: usize, budget: &mut Budget) -> Result<Automaton, String> {
        if min == 0 {
            return self.star(budget);
        }
        let mut list = self.copies(min, budget)?;
        list.push(self.star(budget)?);
        Automaton::concat(&list, budget)
    }

    pub fn times(&self, min: usize, max: usize, budget: &mut Budget) -> Result<Automaton, String> {
        let mut result = match min {
            0 => Automaton::empty_string(),
            1 => self.clone(),
            _ => Automaton::concat(&self.copies(min, budget)?, budget)?,
        };
        budget.spend((max - min).saturating_mul(self.size().max(1)))?;
        if self.len() == 0 {
            return Ok(result.trimmed());
        }
        let accepting =
            |a: &Automaton| -> Vec<usize> { (0..a.len()).filter(|s| a.accept[*s]).collect() };
        let mut ends = accepting(&result);
        let own_ends = accepting(self);
        for _ in min..max {
            let start = result.append(self);
            for end in ends {
                budget.spend(1 + self.edges[0].len())?;
                result.epsilon(end, start);
            }
            ends = own_ends.iter().map(|s| s + start).collect();
        }
        Ok(result.trimmed())
    }

    pub fn intersection(
        &self,
        other: &Automaton,
        budget: &mut Budget,
    ) -> Result<Automaton, String> {
        let mut result = Automaton::default();
        if self.len() == 0 || other.len() == 0 {
            return Ok(result);
        }
        result.state(false);
        let mut states = BTreeMap::from([((0, 0), 0)]);
        let mut queue = VecDeque::from([(0, 0)]);
        while let Some((a, b)) = queue.pop_front() {
            let state = states[&(a, b)];
            result.accept[state] = self.accept[a] && other.accept[b];
            budget.spend(1 + self.edges[a].len() * other.edges[b].len())?;
            for x in &self.edges[a] {
                for y in &other.edges[b] {
                    let (lo, hi) = (x.lo.max(y.lo), x.hi.min(y.hi));
                    if lo > hi {
                        continue;
                    }
                    let to = *states.entry((x.to, y.to)).or_insert_with(|| {
                        queue.push_back((x.to, y.to));
                        result.state(false)
                    });
                    result.edges[state].push(Edge { lo, hi, to });
                }
            }
        }
        Ok(result.trimmed())
    }

    /// `limit` is as in [`Automaton::determinized`].
    pub fn complement(self, limit: usize, budget: &mut Budget) -> Result<Automaton, String> {
        let mut a = self.determinized(limit, budget)?;
        if a.len() == 0 {
            a.state(false);
        }
        budget.spend(a.size())?;
        let sink = a.state(false);
        for edges in &mut a.edges {
            edges.sort_unstable();
            let mut next = 0;
            let mut missing = Vec::new();
            for edge in edges.iter() {
                if edge.lo > next {
                    missing.push((next, edge.lo - 1));
                }
                next = edge.hi + 1;
            }
            if next <= MAX_CHAR {
                missing.push((next, MAX_CHAR));
            }
            edges.extend(
                missing
                    .into_iter()
                    .map(|(lo, hi)| Edge { lo, hi, to: sink }),
            );
        }
        for accept in &mut a.accept {
            *accept = !*accept;
        }
        Ok(a.trimmed())
    }

    /// An equal automaton that has at most one transition for a state and a character, sorted.
    /// `limit` is Lucene's `max_determinized_states`, which bounds an effort and not a number of
    /// states.
    pub fn determinized(mut self, limit: usize, budget: &mut Budget) -> Result<Automaton, String> {
        for edges in &mut self.edges {
            edges.sort_unstable();
        }
        let mut pairs = self.edges.iter().flat_map(|edges| edges.windows(2));
        if self.len() <= 1 || pairs.all(|pair| pair[0].hi < pair[1].lo) {
            return Ok(self);
        }
        let too_complex =
            || format!("Determinizing the automaton would require more than {limit} effort.");
        let mut effort = limit.saturating_mul(10);
        let mut result = Automaton::default();
        result.state(self.accept[0]);
        let mut sets = BTreeMap::from([(vec![0], 0)]);
        let mut queue = VecDeque::from([(vec![0], 0)]);
        while let Some((set, state)) = queue.pop_front() {
            effort = effort.saturating_sub(set.len());
            if effort == 0 {
                return Err(too_complex());
            }
            // Where a transition starts or, for false, no longer applies.
            let mut points = Vec::new();
            for s in &set {
                for edge in &self.edges[*s] {
                    points.push((edge.lo, true, edge.to));
                    points.push((edge.hi + 1, false, edge.to));
                }
            }
            points.sort_unstable();
            let mut current: BTreeMap<usize, usize> = BTreeMap::new();
            let mut from = 0;
            for (at, starts, to) in points {
                if at > from && !current.is_empty() {
                    budget.spend(1 + current.len() / 8)?;
                    let next: Vec<_> = current.keys().copied().collect();
                    let target = match sets.get(&next) {
                        Some(target) => *target,
                        None => {
                            let target = result.state(next.iter().any(|s| self.accept[*s]));
                            sets.insert(next.clone(), target);
                            queue.push_back((next, target));
                            target
                        }
                    };
                    let edges = &mut result.edges[state];
                    match edges.last_mut() {
                        Some(last) if last.to == target && last.hi + 1 == from => last.hi = at - 1,
                        _ => edges.push(Edge {
                            lo: from,
                            hi: at - 1,
                            to: target,
                        }),
                    }
                }
                from = at;
                if starts {
                    *current.entry(to).or_default() += 1;
                } else if let Some(count) = current.get_mut(&to) {
                    *count -= 1;
                    if *count == 0 {
                        current.remove(&to);
                    }
                }
            }
        }
        Ok(result)
    }

    /// Without the states that no match goes through.
    pub fn trimmed(self) -> Automaton {
        let n = self.len();
        if n == 0 {
            return self;
        }
        let mut reached = vec![false; n];
        let mut stack = vec![0];
        reached[0] = true;
        let mut before = vec![Vec::new(); n];
        while let Some(s) = stack.pop() {
            for edge in &self.edges[s] {
                before[edge.to].push(s);
                if !reached[edge.to] {
                    reached[edge.to] = true;
                    stack.push(edge.to);
                }
            }
        }
        let mut live = vec![false; n];
        let mut stack: Vec<_> = (0..n).filter(|s| reached[*s] && self.accept[*s]).collect();
        for s in &stack {
            live[*s] = true;
        }
        while let Some(s) = stack.pop() {
            for from in &before[s] {
                if !live[*from] {
                    live[*from] = true;
                    stack.push(*from);
                }
            }
        }
        if !live[0] {
            return Automaton::default();
        }
        if live.iter().all(|live| *live) {
            return self;
        }
        let mut result = Automaton::default();
        let map: Vec<_> = (0..n)
            .map(|s| live[s].then(|| result.state(self.accept[s])))
            .collect();
        for (s, edges) in self.edges.into_iter().enumerate() {
            let Some(state) = map[s] else { continue };
            let kept = edges
                .into_iter()
                .filter_map(|e| map[e.to].map(|to| Edge { to, ..e }));
            result.edges[state].extend(kept);
        }
        result
    }

    /// Whether a determinized automaton matches.
    pub fn matches(&self, text: &str) -> bool {
        if self.len() == 0 {
            return false;
        }
        let mut state = 0;
        for c in text.chars() {
            let c = u32::from(c);
            let edges = &self.edges[state];
            let after = edges.partition_point(|e| e.hi < c);
            match edges.get(after) {
                Some(edge) if edge.lo <= c => state = edge.to,
                _ => return false,
            }
        }
        self.accept[state]
    }

    /// The prefix that all matches of a determinized and trimmed automaton share.
    pub fn prefix(&self) -> String {
        let mut prefix = String::new();
        let mut state = 0;
        // More steps than states mean a cycle that never ends in a match.
        for _ in 0..self.len() {
            match &self.edges[state][..] {
                [edge] if !self.accept[state] && edge.lo == edge.hi => {
                    let Some(c) = char::from_u32(edge.lo) else {
                        break;
                    };
                    prefix.push(c);
                    state = edge.to;
                }
                _ => break,
            }
        }
        prefix
    }
}
