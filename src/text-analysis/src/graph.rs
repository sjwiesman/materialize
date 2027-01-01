// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Synonyms, which make a graph of tokens: a token may span several positions, next to a sequence
//! of others.

use std::collections::BTreeMap;
use std::ops::Bound;

use crate::chain::{Stream, Term};

const SYNONYM: &str = "SYNONYM";

/// What takes the place of sequences of words.
#[derive(Clone, Debug, Default)]
pub(crate) struct Synonyms {
    rules: BTreeMap<Vec<String>, Rule>,
}

#[derive(Clone, Debug, Default)]
struct Rule {
    outputs: Vec<Vec<String>>,
    keep_original: bool,
}

impl Synonyms {
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    pub fn add(&mut self, input: Vec<String>, output: Vec<String>, keep_original: bool) {
        let rule = self.rules.entry(input).or_default();
        rule.keep_original |= keep_original;
        if !rule.outputs.contains(&output) {
            rule.outputs.push(output);
        }
    }

    /// The rule for the longest sequence that these tokens start with, and its length.
    fn find(&self, terms: &[Term]) -> Option<(&Rule, usize)> {
        let mut words: Vec<String> = vec![];
        let mut longest = None;
        for term in terms {
            words.push(term.text.clone());
            let from = (Bound::Included(&words[..]), Bound::Unbounded);
            match self.rules.range::<[String], _>(from).next() {
                Some((input, rule)) if input.starts_with(&words) => {
                    if input.len() == words.len() {
                        longest = Some((rule, words.len()));
                    }
                }
                _ => break,
            }
        }
        longest
    }

    /// Adds synonyms at the positions of the tokens. Those with several words overlap what
    /// follows.
    pub fn apply(&self, mut stream: Stream) -> Stream {
        #[derive(Clone, Default)]
        struct Slot {
            keep: bool,
            matched: bool,
            /// Words, with where they end if that is not where the token here does.
            outputs: Vec<(String, Option<usize>, usize)>,
        }
        let inputs = &stream.terms;
        let mut slots = vec![Slot::default(); inputs.len()];
        let mut terms = vec![];
        let mut unmatched = 0;
        for at in 0..inputs.len() {
            if at >= unmatched {
                unmatched = at + 1;
                if let Some((rule, count)) = self.find(&inputs[at..]) {
                    unmatched = at + count;
                    for output in &rule.outputs {
                        slots.resize(slots.len().max(at + output.len()), Slot::default());
                        for (i, word) in output.iter().enumerate() {
                            let (end, length) = match output.len() {
                                1 if rule.keep_original => {
                                    (Some(inputs[at + count - 1].end), count)
                                }
                                1 => (Some(inputs[at + count - 1].end), 1),
                                _ => (None, 1),
                            };
                            slots[at + i].outputs.push((word.clone(), end, length));
                        }
                    }
                    for slot in &mut slots[at..at + count] {
                        slot.keep |= rule.keep_original;
                        slot.matched = true;
                    }
                }
            }
            let input = &inputs[at];
            let slot = &slots[at];
            let mut gap = 1;
            if slot.keep || !slot.matched {
                terms.push(input.clone());
                gap = 0;
            }
            for (word, end, length) in &slot.outputs {
                terms.push(Term {
                    gap: std::mem::take(&mut gap),
                    length: *length,
                    ..Term::new(word.clone(), input.start, end.unwrap_or(input.end), SYNONYM)
                });
            }
        }
        // What is longer than the text.
        if let Some(last) = inputs.last() {
            for slot in &slots[inputs.len()..] {
                for (i, (word, _, _)) in slot.outputs.iter().enumerate() {
                    terms.push(Term {
                        gap: usize::from(i == 0),
                        ..Term::new(word.clone(), last.start, last.end, SYNONYM)
                    });
                }
            }
        }
        stream.terms = terms;
        stream
    }

    /// Adds synonyms such that each path through the graph is one of the alternatives.
    pub fn apply_graph(&self, mut stream: Stream) -> Stream {
        let inputs = &stream.terms;
        let mut terms = vec![];
        // The positions of the last token, counted from one, and of the next.
        let mut last = 0;
        let mut next = 1;
        let mut at = 0;
        while at < inputs.len() {
            let Some((rule, count)) = self.find(&inputs[at..]) else {
                let term = inputs[at].clone();
                last += term.gap;
                next = last + term.length;
                terms.push(term);
                at += 1;
                continue;
            };
            let matched = &inputs[at..at + count];
            let (start, end) = (matched[0].start, matched[count - 1].end);
            let synonym = |word: &String| Term::new(word.clone(), start, end, SYNONYM);
            let mut paths: Vec<Vec<Term>> = rule
                .outputs
                .iter()
                .map(|words| words.iter().map(synonym).collect())
                .collect();
            if rule.keep_original {
                paths.push(matched.to_vec());
            }
            let first_node = next;
            let inner = paths.iter().map(|path| path.len() - 1).sum::<usize>();
            let end_node = first_node + inner + 1;
            let mut push = |term: &Term, from: usize, to: usize| {
                terms.push(Term {
                    gap: from - last,
                    length: to - from,
                    ..term.clone()
                });
                last = from;
            };
            // Each path has nodes of its own between the first and the last.
            let mut node = first_node + 1;
            let mut nodes = vec![];
            for path in &paths {
                let to = if path.len() == 1 { end_node } else { node };
                push(&path[0], first_node, to);
                nodes.push(node);
                node += path.len() - 1;
            }
            for (path, node) in paths.iter().zip(nodes) {
                for (i, term) in path.iter().enumerate().skip(1) {
                    let from = node + i - 1;
                    let to = if i + 1 == path.len() {
                        end_node
                    } else {
                        from + 1
                    };
                    push(term, from, to);
                }
            }
            next = end_node;
            at += count;
        }
        stream.terms = terms;
        stream
    }
}

#[derive(Default)]
struct InputNode {
    tokens: Vec<Term>,
    known: bool,
    max_to: Option<usize>,
    min_to: Option<usize>,
    output: Option<usize>,
    next: usize,
}

#[derive(Default)]
struct OutputNode {
    inputs: Vec<usize>,
    known: bool,
    next: usize,
    start: Option<usize>,
    end: Option<usize>,
}

/// Nodes that come into being when they are asked for.
#[derive(Default)]
struct Nodes<T>(Vec<T>);

impl<T: Default> Nodes<T> {
    fn get(&mut self, at: usize) -> &mut T {
        while self.0.len() <= at {
            self.0.push(T::default());
        }
        &mut self.0[at]
    }
}

/// Puts the paths of a graph next to each other, as Lucene's `FlattenGraphFilter` does.
///
/// The tokens keep their order, but no longer tell which of them belong together.
pub(crate) fn flatten(mut stream: Stream) -> Stream {
    let mut graph = Flatten::default();
    let origin = graph.inputs.get(0);
    origin.known = true;
    origin.output = Some(0);
    let origin = graph.outputs.get(0);
    origin.known = true;
    origin.inputs.push(0);
    origin.start = Some(0);
    let mut from = None;
    for mut term in stream.terms {
        if from.is_none() {
            term.gap = term.gap.max(1);
        }
        let at = from.map_or(0, |from| from + 1) + term.gap - 1;
        graph.add(term, from, at);
        from = Some(at);
        graph.release(Some(at));
    }
    graph.release(None);
    stream.terms = graph.terms;
    stream
}

#[derive(Default)]
struct Flatten {
    inputs: Nodes<InputNode>,
    outputs: Nodes<OutputNode>,
    terms: Vec<Term>,
    /// The next output node whose tokens are to come out.
    from: usize,
    last_from: Option<usize>,
    last_start: usize,
}

impl Flatten {
    /// Adds a token at an input node, after one at `before`.
    fn add(&mut self, term: Term, before: Option<usize>, at: usize) {
        let to = at + term.length.max(1);
        let gap = term.gap;
        if !self.inputs.get(at).known {
            self.recover(at, before, term.start);
        } else {
            let output = self.inputs.get(at).output;
            let mut index = output.unwrap_or(0);
            if gap > 1
                && let Some(before) = before
            {
                let node = self.inputs.get(before);
                let near = output.map_or(0, |o| o + 1) <= node.output.map_or(0, |o| o + 1) + 1;
                if near && node.min_to != Some(at) {
                    let old = self.outputs.get(index);
                    old.inputs.retain(|input| *input != at);
                    let end = old.end;
                    self.inputs.get(at).output = None;
                    index = self.recover(at, Some(before), term.start);
                    self.outputs.get(index).end = end;
                }
            }
            let output = self.outputs.get(index);
            output.start = output.start.max(Some(term.start));
        }
        let end = term.end;
        let source = self.inputs.get(at);
        source.tokens.push(term);
        source.max_to = source.max_to.max(Some(to));
        source.min_to = Some(source.min_to.map_or(to, |min| min.min(to)));
        let output = source.output.map_or(0, |output| output + 1);
        let target = self.inputs.get(to);
        target.known = true;
        if target.output < Some(output) {
            if let Some(old) = target.output.replace(output) {
                self.outputs.get(old).inputs.retain(|input| *input != to);
            }
            self.outputs.get(output).inputs.push(to);
        }
        let output = self.inputs.get(to).output.unwrap_or(output);
        let output = self.outputs.get(output);
        output.end = Some(output.end.map_or(end, |old| old.min(end)));
    }

    /// Finds an output node for an input node that no token leads to.
    fn recover(&mut self, at: usize, before: Option<usize>, start: usize) -> usize {
        self.inputs.get(at).known = true;
        let max = self.outputs.0.len() - 1;
        let index = match before {
            Some(before) => match self.inputs.get(before).min_to {
                Some(to) if to < at => self.inputs.get(to).output.map_or(0, |output| output + 1),
                _ => max,
            },
            None => max + 1,
        };
        self.inputs.get(at).output = Some(index);
        let output = self.outputs.get(index);
        output.known = true;
        output.start = output.start.max(Some(start));
        output.inputs.push(at);
        index
    }

    /// Lets out what no token after `from` can change, or all if there is none.
    fn release(&mut self, from: Option<usize>) {
        while self.from + 1 < self.outputs.0.len() {
            let index = self.from;
            if self.outputs.get(index).inputs.is_empty() {
                self.from += 1;
                continue;
            }
            let inputs = self.outputs.get(index).inputs.clone();
            let max_to = inputs.iter().map(|input| self.inputs.get(*input).max_to);
            if from.is_some_and(|from| max_to.max().flatten() > Some(from)) {
                return;
            }
            let output = self.outputs.get(index);
            let Some(input) = output.inputs.get(output.next).copied() else {
                self.from += 1;
                continue;
            };
            let start = output.start.unwrap_or(0);
            let node = self.inputs.get(input);
            let Some(mut term) = node.tokens.get(node.next).cloned() else {
                output.next += 1;
                continue;
            };
            node.next += 1;
            let to = self.inputs.get(input + term.length.max(1)).output;
            let to = to.unwrap_or(index + 1).max(index + 1);
            term.gap = self.last_from.map_or(index + 1, |last| index - last);
            term.length = to - index;
            self.last_from = Some(index);
            term.start = self.last_start.max(start);
            term.end = term.start.max(self.outputs.get(to).end.unwrap_or(0));
            self.last_start = term.start;
            self.terms.push(term);
        }
    }
}
