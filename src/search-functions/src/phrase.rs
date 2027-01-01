// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Terms that follow each other in a document with one token at each position. All other phrases
//! are for [`crate::positions`].

use std::cell::RefCell;
use std::ops::Range;

use serde::{Deserialize, Serialize};

use crate::cache::Cache;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Phrase {
    pub terms: Vec<String>,
    /// Whether the last term stands for all that start with it, up to the one that
    /// [`occurrences`] gets.
    pub open: bool,
}

impl Phrase {
    fn occurrences(&self, last: &[u8], tokens: &[&[u8]]) -> usize {
        let Some((end, exact)) = self.terms.split_last() else {
            return 0;
        };
        let ends = |token: &[u8]| match self.open {
            true => token.starts_with(end.as_bytes()) && token <= last,
            false => token == end.as_bytes(),
        };
        let windows = tokens.windows(self.terms.len());
        let found = windows.filter(|window| {
            let mut pairs = exact.iter().zip(*window);
            pairs.all(|(term, token)| term.as_bytes() == *token) && ends(window[exact.len()])
        });
        found.count()
    }
}

/// Columns with the occurrences of terms.
pub struct Spots<'a> {
    pub documents: &'a [i64],
    pub tokens: &'a [i64],
    /// Where the positions of each document end.
    pub ends: &'a [i64],
    pub positions: &'a [i64],
}

/// Finds documents in which a term of each place comes one position after the one of the place
/// before it.
///
/// A list is a place and its part of the documents, which ascend, as do their positions. The lists
/// of a place are of other terms or other documents. Gives `(document, tokens, times)` in ascending
/// order.
pub fn adjacent(
    places: usize,
    lists: &[(usize, Range<usize>)],
    spots: &Spots<'_>,
) -> Vec<(i64, i64, i64)> {
    let positions = |i: usize| {
        let end = |i: usize| usize::try_from(spots.ends[i]).expect("a position");
        &spots.positions[i.checked_sub(1).map_or(0, end)..end(i)]
    };
    // Some place then has no terms.
    if places > lists.len() {
        return vec![];
    }
    let mut by_place = vec![(0, vec![]); places];
    for (place, range) in lists {
        if let Some((size, lists)) = by_place.get_mut(*place) {
            *size += range.len();
            lists.push((*place, range.clone()));
        }
    }
    by_place.sort_by_key(|(size, _)| *size);
    let Some(((_, first), rest)) = by_place.split_first() else {
        return vec![];
    };
    // `(document, where the phrase starts, tokens)`
    let mut found = vec![];
    for (place, range) in first {
        let place = i64::try_from(*place).expect("few places");
        for i in range.clone() {
            let (document, tokens) = (spots.documents[i], spots.tokens[i]);
            found.extend(positions(i).iter().map(|at| (document, at - place, tokens)));
        }
    }
    found.sort_unstable();
    let mut kept = vec![];
    for (_, lists) in rest {
        kept.clear();
        kept.resize(found.len(), false);
        for (place, range) in lists {
            let place = i64::try_from(*place).expect("few places");
            let mut next = range.start;
            for (kept, (document, start, _)) in kept.iter_mut().zip(&found) {
                let rest = &spots.documents[next..range.end];
                // The next one is close if the lists have about the same length.
                let near = rest.iter().take(8).position(|other| other >= document);
                next += near.unwrap_or_else(|| rest.partition_point(|other| other < document));
                if next == range.end {
                    break;
                }
                *kept |= spots.documents[next] == *document
                    && positions(next).binary_search(&(start + place)).is_ok();
            }
        }
        let mut kept = kept.iter();
        found.retain(|_| *kept.next().expect("one for each"));
    }
    let same = found.chunk_by(|a, b| a.0 == b.0);
    let times = same.map(|same| {
        let times = i64::try_from(same.len()).expect("fits");
        (same[0].0, same[0].2, times)
    });
    times.collect()
}

thread_local! {
    static PHRASES: RefCell<Cache<Option<Phrase>>> = const { RefCell::new(Cache::new()) };
}

/// How often a [`Phrase`] as JSON is in the tokens, which are as in [`crate::positions`]. Never if
/// it is not valid.
pub fn occurrences(code: &[u8], last: &[u8], tokens: &[&[u8]]) -> usize {
    let phrase = PHRASES.with_borrow_mut(|phrases| {
        phrases.get(code, |code| (serde_json::from_slice(code).ok(), code.len()))
    });
    let phrase: Option<&Phrase> = phrase.as_ref().as_ref();
    phrase.map_or(0, |phrase| phrase.occurrences(last, tokens))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn places_follow_each_other() {
        // Each term has its place and `(document, positions)`.
        let times = |places, terms: &[(usize, &[(i64, &[i64])])]| {
            let (mut documents, mut ends, mut positions) = (vec![], vec![], vec![]);
            let mut lists = vec![];
            for (place, entries) in terms {
                let start = documents.len();
                for (document, at) in *entries {
                    documents.push(*document);
                    positions.extend_from_slice(at);
                    ends.push(i64::try_from(positions.len()).unwrap());
                }
                lists.push((*place, start..documents.len()));
            }
            let spots = Spots {
                documents: &documents,
                tokens: &vec![9; documents.len()],
                ends: &ends,
                positions: &positions,
            };
            let found = adjacent(places, &lists, &spots);
            let found = found.into_iter().map(|(document, tokens, times)| {
                assert_eq!(tokens, 9);
                (document, times)
            });
            found.collect::<Vec<_>>()
        };
        let a: &[(i64, &[i64])] = &[(-5, &[0, 4]), (1, &[3]), (2, &[0]), (3, &[1, 2])];
        let b: &[(i64, &[i64])] = &[(-5, &[1, 5]), (2, &[2]), (3, &[0, 2])];
        assert_eq!(times(2, &[(0, a), (1, b)]), [(-5, 2), (3, 1)]);
        assert_eq!(times(2, &[(1, a), (0, b)]), [(3, 1)]);
        assert_eq!(times(2, &[(0, a), (1, a)]), [(3, 1)]);
        // Several terms at the last place, and one place without any.
        let c: &[(i64, &[i64])] = &[(1, &[4]), (2, &[1])];
        assert_eq!(
            times(2, &[(0, a), (1, b), (1, c)]),
            [(-5, 2), (1, 1), (2, 1), (3, 1)]
        );
        assert!(times(3, &[(0, a), (1, b)]).is_empty());
        let many: Vec<(i64, &[i64])> = (0..100).map(|i| (i, &[7][..])).collect();
        assert_eq!(
            times(2, &[(0, &many), (1, &[(50, &[8]), (99, &[8])])]),
            [(50, 1), (99, 1)]
        );
    }

    #[mz_ore::test]
    fn terms_follow_each_other() {
        let count = |terms: &str, last: Option<&str>, text: &str| {
            let phrase = Phrase {
                terms: terms.split(' ').map(String::from).collect(),
                open: last.is_some(),
            };
            let code = serde_json::to_vec(&phrase).unwrap();
            let tokens: Vec<_> = text.split(' ').map(str::as_bytes).collect();
            occurrences(&code, last.unwrap_or("").as_bytes(), &tokens)
        };
        assert_eq!(count("a b", None, "a b x a b a"), 2);
        assert_eq!(count("a a", None, "a a a"), 2);
        assert_eq!(count("a b", None, "a \0 b"), 0);
        // Two spaces have an empty token between them.
        assert_eq!(count("a b", None, "a  b"), 0);
        assert_eq!(count("a b c", None, "a b"), 0);
        assert_eq!(count("a b", Some("bb"), "a b a bb a bc a c"), 2);
        assert_eq!(occurrences(b"?", b"", &[b"a"]), 0);
    }
}
