// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The `fvh` highlighter: Lucene's `FastVectorHighlighter`.
//!
//! It takes the offsets of tokens from term vectors, so OpenSearch refuses fields without them.
//! There are none here, but analyzing the text again gives the same.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use mz_search_functions::pattern::{Matcher, TermPattern};

use super::breaks::{Sentences, following, preceding, words};
use super::spans::Node;
use super::text::{Token, all_tokens, slice, units};
use super::wanted::{Depth, Wanted, What};
use super::{Options, Scanner};
use crate::mapping::Field;

/// A term or a phrase, without anything around it.
#[derive(Clone, Debug, PartialEq)]
struct Flat {
    /// `None` if it can be in any field.
    field: Option<usize>,
    terms: Vec<String>,
    positions: Vec<u32>,
    slop: u32,
    boost: f32,
    /// Whether Lucene has it inside of a query with a boost, which it then does not take for equal
    /// to the same query without.
    boosted: bool,
}

/// The most terms at all positions of a phrase together. With more, each counts on its own.
const MOST_TERMS: usize = 16;

fn flatten(wanted: &[&Wanted], tokens: &[Token], own_field_only: bool) -> Vec<Flat> {
    let vocabulary: BTreeSet<&str> = tokens.iter().map(|token| token.term.as_str()).collect();
    let expand = |matcher: &Matcher| {
        let terms = vocabulary.iter().filter_map(|term| {
            let boost = matcher.matches(term.as_bytes());
            (boost > 0.0).then(|| (term.to_string(), boost))
        });
        terms.collect::<Vec<_>>()
    };
    let mut found: Vec<Flat> = vec![];
    for wanted in wanted {
        if wanted.depth == Depth::Closed {
            continue;
        }
        let mut add = |terms: Vec<String>, slop, boost: f32| {
            let positions = match (&wanted.what, terms.len()) {
                (What::Phrase { terms, .. }, 2..) => terms.iter().map(|t| t.position).collect(),
                _ => vec![0],
            };
            let flat = Flat {
                field: own_field_only.then_some(wanted.field),
                slop: if terms.len() == 1 { 0 } else { slop },
                terms,
                positions,
                boost,
                boosted: boost != 1.0,
            };
            if !found.contains(&flat) {
                found.push(flat);
            }
        };
        match &wanted.what {
            What::Term(term) | What::Blended(term) | What::Span(Node::Term(term)) => {
                add(vec![term.to_string()], 0, wanted.boost);
            }
            What::Set(set) => {
                let set: BTreeSet<_> = set.iter().map(String::as_str).collect();
                for term in set.intersection(&vocabulary) {
                    add(vec![term.to_string()], 0, wanted.boost);
                }
            }
            What::Matching { matcher, .. } => {
                for (term, boost) in expand(matcher) {
                    #[allow(clippy::as_conversions)]
                    add(vec![term.to_string()], 0, wanted.boost * boost as f32);
                }
            }
            What::Span(Node::Matching(matcher)) => {
                // Lucene makes an "or" of several, which this highlighter does not know.
                if let [(term, _)] = &expand(matcher)[..] {
                    add(vec![term.to_string()], 0, wanted.boost);
                }
            }
            What::Span(_) | What::Unknown { .. } => (),
            What::Phrase { terms, slop, .. } => {
                let mut single = true;
                let slots = terms.iter().map(|slot| {
                    let mut any = vec![];
                    for pattern in &slot.any {
                        match pattern {
                            TermPattern::Exact { text } => any.push(text.clone()),
                            pattern => {
                                single = false;
                                let matcher = Matcher::new(pattern).ok();
                                let terms = matcher.iter().flat_map(expand);
                                any.extend(terms.map(|(term, _)| term));
                            }
                        }
                    }
                    single &= any.len() == 1;
                    any
                });
                let slots: Vec<Vec<String>> = slots.collect();
                // Lucene asks the whole index for the words that a phrase can end with, and looks for
                // the rest alone if there are none. That is not known here, but unlikely.
                if slots.iter().any(Vec::is_empty) {
                    continue;
                }
                let boost = if single { wanted.boost } else { 1.0 };
                if !single && slots.iter().map(Vec::len).sum::<usize>() > MOST_TERMS {
                    slots
                        .iter()
                        .flatten()
                        .for_each(|term| add(vec![term.to_string()], 0, 1.0));
                    continue;
                }
                let mut phrases: Vec<Vec<String>> = vec![vec![]];
                for slot in &slots {
                    let longer = phrases.iter().flat_map(|phrase| {
                        slot.iter().map(|term| {
                            let mut phrase = phrase.clone();
                            phrase.push(term.clone());
                            phrase
                        })
                    });
                    phrases = longer.collect();
                }
                for phrase in phrases {
                    add(phrase, *slop, boost);
                }
            }
        }
    }
    found
}

/// Adds the phrases that two phrases make together if the end of one is the start of the other.
fn overlapping(flat: Vec<Flat>) -> Vec<Flat> {
    let mut found: Vec<Flat> = vec![];
    let add = |found: &mut Vec<Flat>, flat: Flat| {
        if !found.contains(&flat) {
            found.push(flat);
        }
    };
    let join = |found: &mut Vec<Flat>, a: &Flat, b: &Flat| {
        for i in 1..a.terms.len() {
            let shared = a.terms.len() - i;
            if shared < b.terms.len() && a.terms[i..] == b.terms[..shared] {
                let terms: Vec<_> = a.terms.iter().chain(&b.terms[shared..]).cloned().collect();
                let joined = Flat {
                    field: a.field,
                    positions: (0..).take(terms.len()).collect(),
                    terms,
                    slop: a.slop,
                    boost: 1.0,
                    boosted: a.boosted,
                };
                add(found, joined);
            }
        }
    };
    for (i, a) in flat.iter().enumerate() {
        add(&mut found, a.clone());
        for b in &flat[i + 1..] {
            let phrases = a.terms.len() > 1 && b.terms.len() > 1;
            if phrases && a.slop == b.slop && a.field == b.field {
                join(&mut found, a, b);
                join(&mut found, b, a);
            }
        }
    }
    found
}

/// The phrases to look for, as a tree of their terms.
#[derive(Default)]
struct Tree {
    nodes: Vec<Branch>,
    roots: BTreeMap<Option<usize>, usize>,
}

#[derive(Default)]
struct Branch {
    next: BTreeMap<String, usize>,
    /// If a phrase ends here.
    phrase: Option<Phrase>,
}

#[derive(Clone, Copy)]
struct Phrase {
    slop: i64,
    boost: f32,
    /// Decides which of the tags it gets.
    number: usize,
}

impl Tree {
    fn new(flat: Vec<Flat>) -> Self {
        let mut tree = Tree::default();
        for (number, flat) in flat.into_iter().enumerate() {
            let mut at = match tree.roots.get(&flat.field) {
                Some(root) => *root,
                None => {
                    let root = tree.branch();
                    tree.roots.insert(flat.field, root);
                    root
                }
            };
            for term in flat.terms {
                at = match tree.nodes[at].next.get(&term) {
                    Some(next) => *next,
                    None => {
                        let next = tree.branch();
                        tree.nodes[at].next.insert(term, next);
                        next
                    }
                };
            }
            tree.nodes[at].phrase = Some(Phrase {
                slop: flat.slop.into(),
                boost: flat.boost,
                number,
            });
        }
        tree
    }

    fn branch(&mut self) -> usize {
        self.nodes.push(Branch::default());
        self.nodes.len() - 1
    }

    /// The phrase that these tokens are, if they are not too far apart.
    fn phrase(&self, at: usize, tokens: &[&Token]) -> Option<Phrase> {
        let phrase = self.nodes[at].phrase?;
        let near = tokens.windows(2).all(|pair| {
            let distance = pair[1].position - pair[0].position - 1;
            distance.abs() <= phrase.slop
        });
        near.then_some(phrase)
    }

    fn search(&self, root: usize, tokens: &[&Token]) -> Option<Phrase> {
        let mut at = root;
        for token in tokens {
            at = *self.nodes[at].next.get(&token.term)?;
        }
        self.phrase(at, tokens)
    }
}

/// A phrase in the text, which has a range for each run of tokens without a gap.
#[derive(Clone, Debug)]
struct Match {
    ranges: Vec<(usize, usize)>,
    boost: f32,
    number: usize,
}

impl Match {
    fn new(tokens: &[&Token], phrase: Phrase) -> Self {
        let mut ranges: Vec<(usize, usize)> = vec![];
        let mut before = None;
        for token in tokens {
            match ranges.last_mut() {
                Some(range) if before == Some(token.position - 1) => range.1 = token.end,
                _ => ranges.push((token.start, token.end)),
            }
            before = Some(token.position);
        }
        Match {
            ranges,
            boost: phrase.boost,
            number: phrase.number,
        }
    }

    fn start(&self) -> usize {
        self.ranges[0].0
    }

    fn end(&self) -> usize {
        self.ranges[self.ranges.len() - 1].1
    }
}

fn matches(tree: &Tree, field: Option<usize>, tokens: &[Token], limit: i64) -> Vec<Match> {
    let mut found: Vec<Match> = vec![];
    let Some(&root) = tree.roots.get(&field) else {
        return found;
    };
    // Only the terms of the query matter, also for what is next to each other.
    let mut terms = BTreeSet::new();
    let mut branches = vec![root];
    while let Some(branch) = branches.pop() {
        terms.extend(tree.nodes[branch].next.keys());
        branches.extend(tree.nodes[branch].next.values());
    }
    let mut tokens: Vec<_> = tokens.iter().filter(|t| terms.contains(&t.term)).collect();
    tokens.sort_by(|a, b| (a.position, &a.term).cmp(&(b.position, &b.term)));
    // The tokens at each position, beginning with the one to try first.
    let mut stack: VecDeque<Vec<&Token>> = VecDeque::new();
    for token in tokens {
        match stack.back_mut() {
            Some(same) if same[0].position == token.position => same.push(token),
            _ => stack.push_back(vec![token]),
        }
    }
    let step = |at: usize, same: &[&Token]| {
        let next = |token: &&Token| tree.nodes[at].next.get(&token.term).copied();
        same.iter()
            .enumerate()
            .find_map(|(i, t)| Some((i, next(t)?)))
    };
    let add = |found: &mut Vec<Match>, own: Match| {
        let overlaps = |other: &&mut Match| own.start() < other.end() && other.start() < own.end();
        match found.iter_mut().find(overlaps) {
            Some(other) => other.boost += own.boost,
            None => found.push(own),
        }
    };
    while i64::try_from(found.len()).is_ok_and(|n| n < limit)
        && let Some(mut same) = stack.pop_front()
    {
        let Some((i, mut at)) = step(root, &same) else {
            continue;
        };
        same.rotate_left(i);
        let mut candidate = vec![same];
        while let Some(mut same) = stack.pop_front() {
            let Some((i, next)) = step(at, &same) else {
                // Lucene has gone all the way around when nothing fits, so the last one is first.
                same.rotate_right(1);
                stack.push_front(same);
                break;
            };
            same.rotate_left(i);
            candidate.push(same);
            at = next;
        }
        let own: Vec<&Token> = candidate.iter().map(|same| same[0]).collect();
        if let Some(phrase) = tree.phrase(at, &own) {
            add(&mut found, Match::new(&own, phrase));
            continue;
        }
        // Tries shorter phrases, and leaves the tokens behind them for later.
        for length in (1..candidate.len()).rev() {
            stack.extend(candidate.pop());
            stack.rotate_right(1);
            if let Some(phrase) = tree.search(root, &own[..length]) {
                add(&mut found, Match::new(&own[..length], phrase));
                break;
            }
        }
    }
    found
}

/// Makes one list of the matches in several fields, where those that touch become one.
fn merge(lists: Vec<Vec<Match>>) -> Vec<Match> {
    let mut all: Vec<_> = lists.into_iter().flatten().collect();
    all.sort_by(|a, b| {
        let places = (a.start(), a.end()).cmp(&(b.start(), b.end()));
        places.then(a.boost.total_cmp(&b.boost))
    });
    let mut found: Vec<Match> = vec![];
    let mut end = 0;
    for own in all {
        match found.last_mut() {
            Some(last) if own.start() <= end => {
                end = end.max(own.end());
                last.boost += own.boost;
                last.ranges.extend(own.ranges);
            }
            _ => {
                end = own.end();
                found.push(own);
            }
        }
    }
    for own in &mut found {
        own.ranges.sort();
        let mut ranges: Vec<(usize, usize)> = vec![];
        for (start, end) in own.ranges.drain(..) {
            match ranges.last_mut() {
                Some(last) if start <= last.1 => last.1 = last.1.max(end),
                _ => ranges.push((start, end)),
            }
        }
        own.ranges = ranges;
    }
    found
}

#[derive(Debug)]
struct Fragment {
    start: usize,
    end: usize,
    matches: Vec<Match>,
    boost: f32,
}

impl Fragment {
    fn new(start: usize, end: usize, matches: Vec<Match>) -> Self {
        Fragment {
            start,
            end,
            boost: matches.iter().map(|own| own.boost).sum(),
            matches,
        }
    }
}

/// How much text is at least in front of a match, unless the request says it.
const MARGIN: i64 = 6;

/// Says what Lucene does if fragments would be too short.
pub fn check(options: &Options) -> Result<(), String> {
    let margin = options.margin.unwrap_or(MARGIN);
    if options.fragments == 0 {
        return Ok(());
    }
    if margin < 0 {
        return Err(format!(
            "margin({margin}) is too small. It must be 0 or higher."
        ));
    }
    let least = (margin * 3).max(1);
    if options.size < least {
        return Err(format!(
            "fragCharSize({}) is too small. It must be {least} or higher.",
            options.size
        ));
    }
    Ok(())
}

fn fragments(options: &Options, matches: Vec<Match>) -> Vec<Fragment> {
    if options.fragments == 0 {
        return match matches.is_empty() {
            true => vec![],
            false => vec![Fragment::new(0, usize::MAX, matches)],
        };
    }
    let size = usize::try_from(options.size).unwrap_or(0);
    let margin = usize::try_from(options.margin.unwrap_or(MARGIN)).unwrap_or(0);
    let mut found = vec![];
    let mut from = 0;
    let mut matches = matches.into_iter().peekable();
    while let Some(first) = matches.next() {
        if first.start() < from {
            continue;
        }
        let start = first.start();
        let mut end = first.end();
        let reach = end.max(start.saturating_sub(margin).max(from) + size);
        // A phrase with gaps that is too long for a fragment is left out.
        let fits =
            |own: &Match, end: usize| own.ranges.len() <= 1 || end.max(start) - start <= size;
        let mut own = vec![];
        if fits(&first, end) {
            own.push(first);
        }
        while let Some(next) = matches.next_if(|next| next.end() <= reach) {
            end = next.end();
            if fits(&next, end) {
                own.push(next);
            }
        }
        if own.is_empty() {
            continue;
        }
        let length = end.max(start) - start;
        let begin = start
            .saturating_sub(size.saturating_sub(length) / 2)
            .max(from);
        from = begin + length.max(size);
        found.push(Fragment::new(begin, from, own));
    }
    found
}

/// Cuts fragments that are in several values.
fn split(fragments: Vec<Fragment>, lengths: &[usize]) -> Vec<Fragment> {
    let mut found = vec![];
    'fragments: for mut fragment in fragments {
        let mut field_end = 0;
        for length in lengths {
            if *length == 0 {
                field_end += 1;
                continue;
            }
            let field_start = field_end;
            field_end += length + 1;
            if fragment.start >= field_start && fragment.end <= field_end {
                found.push(fragment);
                continue 'fragments;
            }
            let Some(first) = fragment.matches.first() else {
                continue 'fragments;
            };
            if fragment.start >= field_end || first.start() >= field_end {
                continue;
            }
            let start = fragment.start.max(field_start);
            let end = match fragment.end {
                end if end > field_start && end < field_end => end,
                _ => field_end,
            };
            let mut own = vec![];
            for whole in &mut fragment.matches {
                let mut here = vec![];
                whole.ranges.retain(|(from, to)| {
                    if *from >= field_end {
                        return true;
                    }
                    here.push((*from.max(&field_start), *to.min(&(field_end - 1))));
                    *to >= field_end
                });
                if !here.is_empty() {
                    own.push(Match {
                        ranges: here,
                        ..*whole
                    });
                }
            }
            fragment.matches.retain(|own| !own.ranges.is_empty());
            found.push(Fragment::new(start, end, own));
        }
    }
    found.sort_by_key(|fragment| fragment.start);
    found
}

/// The first place from which one can start to show a text, and the last where one can end.
fn bounds(options: &Options, buffer: &[u16], start: usize, end: usize) -> (usize, usize) {
    let sentence = match options.scanner {
        Some(Scanner::Word) => false,
        Some(Scanner::Sentence) => true,
        None | Some(Scanner::Chars) => {
            let is_bound = |at: &usize| options.boundary_chars.contains(&buffer[*at]);
            let mut scanned = (0..start.min(buffer.len())).rev().take(options.max_scan);
            let begin = match scanned.find(is_bound) {
                _ if start > buffer.len() => start,
                Some(at) => at + 1,
                None if start <= options.max_scan => 0,
                None => start,
            };
            let finish = (end..buffer.len()).take(options.max_scan).find(is_bound);
            return (begin, finish.unwrap_or(end));
        }
    };
    let begin = match start {
        0 => 0,
        start if start > buffer.len() => start,
        start => {
            let text = slice(buffer, 0, start);
            match sentence {
                true => Sentences::new(&text).preceding(start),
                false => preceding(&words(&text), start).unwrap_or(0),
            }
        }
    };
    let text = slice(buffer, end, buffer.len());
    let finish = match sentence {
        true => Sentences::new(&text).following(0),
        false => following(&words(&text), 0),
    };
    (begin, end + finish.unwrap_or(0))
}

/// `analyzed` are the fields whose tokens can match.
pub fn highlight(
    options: &Options,
    analyzed: &[(usize, &Field)],
    wanted: &[&Wanted],
    values: &[String],
) -> Vec<String> {
    if values.is_empty() {
        return vec![];
    }
    let tokens: Vec<_> = analyzed
        .iter()
        .map(|(i, field)| (*i, all_tokens(field, values, None)))
        .collect();
    let all: Vec<_> = tokens
        .iter()
        .flat_map(|(_, tokens)| tokens)
        .cloned()
        .collect();
    let tree = Tree::new(overlapping(flatten(wanted, &all, options.own_field_only)));
    let mut lists = tokens.iter().map(|(i, tokens)| {
        let field = options.own_field_only.then_some(*i);
        matches(&tree, field, tokens, options.phrases)
    });
    let matches = match options.matched {
        true => merge(lists.collect()),
        false => lists.next().unwrap_or_default(),
    };
    let most = match options.fragments {
        0 => usize::MAX,
        fragments => fragments,
    };
    let shown = show(options, fragments(options, matches), values, most);
    if !shown.is_empty() || options.without_match == 0 {
        return shown;
    }
    let start = Fragment::new(0, options.without_match, vec![]);
    show(options, vec![start], values, 1)
}

fn show(
    options: &Options,
    mut fragments: Vec<Fragment>,
    values: &[String],
    most: usize,
) -> Vec<String> {
    if values.len() > 1 {
        let lengths: Vec<_> = values.iter().map(|v| v.encode_utf16().count()).collect();
        fragments = split(fragments, &lengths);
    }
    if options.fragments > 0 && options.by_score {
        fragments.sort_by(|a, b| b.boost.total_cmp(&a.boost).then(a.start.cmp(&b.start)));
    }
    // A scanner only sees the values up to the one where a fragment ends.
    let mut buffer: Vec<u16> = vec![];
    let mut values = values.iter();
    let shown = fragments.into_iter().take(most).map(|mut fragment| {
        while buffer.len() < fragment.end
            && let Some(value) = values.next()
        {
            buffer.extend(units(value));
            buffer.push(u16::from(b' '));
        }
        // Tokens can come in another order than their text.
        fragment.matches.sort_by_key(Match::start);
        if let Some(first) = fragment.matches.first() {
            fragment.start = fragment.start.min(first.start());
        }
        let length = buffer.len() - 1;
        let (start, end) = bounds(options, &buffer, fragment.start, fragment.end.min(length));
        let end = if length < fragment.end { length } else { end };
        let mut out = String::new();
        let mut at = start;
        for own in &fragment.matches {
            let before = &options.before[own.number % options.before.len()];
            let after = &options.after[own.number % options.after.len()];
            for (from, to) in &own.ranges {
                out.push_str(&options.encode(&buffer, at, *from));
                out.push_str(before);
                out.push_str(&options.encode(&buffer, *from, (*to).min(end)));
                out.push_str(after);
                at = *to;
            }
        }
        out.push_str(&options.encode(&buffer, at, end));
        out
    });
    shown.collect()
}
