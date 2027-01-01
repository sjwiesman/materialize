// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The functions that programs can call besides those of DDIR.
//!
//! They come from `mz_search_functions`. What they compute is an argument, a list of bytes, so that
//! programs that only compute different things have the same operators.
//!
//! | function | arguments | result |
//! |---|---|---|
//! | `search_term` | code, term | how well the term matches, where 0 is not at all |
//! | `search_positions` | code, mean length, tokens | the score of the tokens, or 0 |
//! | `search_phrase` | code, last term, tokens | how often the phrase is in the tokens |
//! | `search_adjacent` | number of places, lists of a place, documents and positions | the documents with the phrase |
//! | `search_number` | code, score, longs, doubles, texts | a number, or NaN if that fails |
//! | `search_texts` | code, score, longs, doubles, texts | texts |
//! | `search_digest` | code, sorted values with counts | numbers |
//! | `search_evaluate` | code, lists of hits | the documents that match, in ascending order |

use std::sync::{Arc, Once};

use corgi::{Field, Handle, Heap, HostKernel, Shape};
use mz_search_functions::evaluate::{self, Hits};
use mz_search_functions::phrase::Spots;
use mz_search_functions::{compute, digest, pattern, phrase, positions};

struct Function {
    name: &'static str,
    input: Shape,
    output: Shape,
    /// Gets the arguments and adds a result for each row.
    eval: fn(&mut Heap<'_>, &[Field<'_>], usize) -> Handle,
}

impl HostKernel for Function {
    fn name(&self) -> &str {
        self.name
    }

    fn input(&self) -> &Shape {
        &self.input
    }

    fn output(&self) -> &Shape {
        &self.output
    }

    fn eval(&self, heap: &mut Heap<'_>, input: Handle) -> Handle {
        let rows = heap.rows(&input);
        // Lists of a heap can only be read once they are out of it.
        let input = corgi::publish(heap, input).expect("within the limits of any value");
        let Shape::Prod(args) = &self.input else {
            unreachable!("all of them have arguments");
        };
        let args: Vec<_> = (0..args.len())
            .map(|i| input.root().child(i).expect("has the declared shape"))
            .collect();
        (self.eval)(heap, &args, rows)
    }
}

/// Makes the functions known to all programs that are parsed from now on.
pub fn register() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        for function in functions() {
            interactive::lambda::register(Arc::new(function));
        }
    });
}

fn functions() -> [Function; 8] {
    let list = |shape| Shape::List(Box::new(shape));
    let text = || list(Shape::Int);
    let entry = || Shape::Prod(vec![Shape::Int, Shape::Int, Shape::Int]);
    let hits = || {
        let damping = Shape::Prod(vec![Shape::Float, Shape::Float]);
        let word = vec![Shape::Int, Shape::Int, Shape::Int, Shape::Float, damping];
        Shape::Prod(vec![Shape::Prod(word), list(entry())])
    };
    let values = || {
        vec![
            text(),
            Shape::Float,
            list(list(Shape::Int)),
            list(list(Shape::Float)),
            list(list(text())),
        ]
    };
    [
        Function {
            name: "search_term",
            input: Shape::Prod(vec![text(), text()]),
            output: Shape::Float,
            eval: |heap, args, rows| {
                let (codes, terms) = (Texts::new(args[0]), Texts::new(args[1]));
                let results = (0..rows)
                    .map(|i| contained(f64::NAN, || pattern::term(codes.get(i), terms.get(i))));
                heap.f64(results.collect())
            },
        },
        Function {
            name: "search_positions",
            input: Shape::Prod(vec![text(), Shape::Float, list(text())]),
            output: Shape::Float,
            eval: |heap, args, rows| {
                let (codes, means) = (Texts::new(args[0]), args[1].floats());
                let tokens = Lists::new(args[2]);
                let terms = Texts::new(tokens.inner);
                let results = (0..rows).map(|i| {
                    let tokens: Vec<_> = tokens.range(i).map(|j| terms.get(j)).collect();
                    contained(f64::NAN, || {
                        positions::positions(codes.get(i), means[i], &tokens)
                    })
                });
                heap.f64(results.collect())
            },
        },
        Function {
            name: "search_phrase",
            input: Shape::Prod(vec![text(), text(), list(text())]),
            output: Shape::Int,
            eval: |heap, args, rows| {
                let [codes, lasts] = [0, 1].map(|i| Texts::new(args[i]));
                let lists = Lists::new(args[2]);
                let terms = Texts::new(lists.inner);
                let mut tokens = vec![];
                let results = (0..rows).map(|i| {
                    tokens.clear();
                    tokens.extend(lists.range(i).map(|j| terms.get(j)));
                    let times = contained(0, || {
                        phrase::occurrences(codes.get(i), lasts.get(i), &tokens)
                    });
                    i64::try_from(times).expect("fits")
                });
                heap.i64(results.collect())
            },
        },
        Function {
            name: "search_adjacent",
            input: Shape::Prod(vec![
                Shape::Int,
                list(Shape::Prod(vec![
                    Shape::Int,
                    list(entry()),
                    list(list(Shape::Int)),
                ])),
            ]),
            output: list(entry()),
            eval: |heap, args, rows| {
                let (places, groups) = (args[0].ints(), Lists::new(args[1]));
                let own = field(groups.inner, 0).ints();
                let [entries, spots] = [1, 2].map(|i| Lists::new(field(groups.inner, i)));
                let positions = Lists::new(spots.inner);
                let numbers = positions.inner.ints();
                let [documents, tokens] = [0, 1].map(|i| field(entries.inner, i).ints());
                let columns = Spots {
                    documents: &documents,
                    tokens: &tokens,
                    ends: &positions.ends,
                    positions: &numbers,
                };
                let size = |x: i64| usize::try_from(x).unwrap_or(usize::MAX);
                let (mut all, mut ends) = (vec![], Vec::with_capacity(rows));
                for i in 0..rows {
                    let lists = groups.range(i).map(|j| (size(own[j]), entries.range(j)));
                    let lists: Vec<_> = lists.collect();
                    all.extend(contained(vec![], || {
                        phrase::adjacent(size(places[i]), &lists, &columns)
                    }));
                    ends.push(all.len());
                }
                let columns: [fn(&(i64, i64, i64)) -> i64; 3] = [|x| x.0, |x| x.1, |x| x.2];
                let columns = columns.map(|of| heap.i64(all.iter().map(of).collect()));
                let found = heap.prod(columns);
                heap.list_from_ends(ends, found)
                    .expect("ends do not descend")
            },
        },
        Function {
            name: "search_number",
            input: Shape::Prod(values()),
            output: Shape::Float,
            eval: |heap, args, rows| {
                let mut results = Vec::with_capacity(rows);
                Values::new(args).each(rows, |code, score, longs, doubles, texts| {
                    results.push(contained(f64::NAN, || {
                        compute::number(code, score, longs, doubles, texts)
                    }));
                });
                heap.f64(results)
            },
        },
        Function {
            name: "search_texts",
            input: Shape::Prod(values()),
            output: list(text()),
            eval: |heap, args, rows| {
                let (mut bytes, mut ends) = (vec![], vec![]);
                let mut lists = Vec::with_capacity(rows);
                Values::new(args).each(rows, |code, score, longs, doubles, texts| {
                    let texts = contained(vec![], || {
                        compute::texts(code, score, longs, doubles, texts)
                    });
                    for text in texts {
                        bytes.extend(text.into_iter().map(i64::from));
                        ends.push(bytes.len());
                    }
                    lists.push(ends.len());
                });
                let bytes = heap.i64(bytes);
                let texts = heap
                    .list_from_ends(ends, bytes)
                    .expect("ends do not descend");
                heap.list_from_ends(lists, texts)
                    .expect("ends do not descend")
            },
        },
        Function {
            name: "search_digest",
            input: Shape::Prod(vec![
                text(),
                list(Shape::Prod(vec![Shape::Float, Shape::Int])),
            ]),
            output: list(Shape::Float),
            eval: |heap, args, rows| {
                let (codes, pairs) = (Texts::new(args[0]), Lists::new(args[1]));
                let child = |i| pairs.inner.child(i).expect("a pair");
                let (values, counts) = (child(0).floats(), child(1).ints());
                let (mut results, mut ends) = (vec![], Vec::with_capacity(rows));
                for i in 0..rows {
                    let values: Vec<_> = pairs.range(i).map(|j| (values[j], counts[j])).collect();
                    results.extend(contained(vec![], || digest::digest(codes.get(i), &values)));
                    ends.push(results.len());
                }
                let results = heap.f64(results);
                heap.list_from_ends(ends, results)
                    .expect("ends do not descend")
            },
        },
        Function {
            name: "search_evaluate",
            input: Shape::Prod(vec![text(), list(Shape::Prod(vec![hits(), Shape::Int]))]),
            output: list(Shape::Prod(vec![Shape::Int, Shape::Float, Shape::Int])),
            eval: |heap, args, rows| {
                let codes = Texts::new(args[0]);
                let groups = Lists::new(args[1]);
                let found = field(groups.inner, 0);
                let (words, lists) = (field(found, 0), Lists::new(field(found, 1)));
                let [slots, numbers, tags] = [0, 1, 2].map(|i| field(words, i).ints());
                let (weights, damping) = (field(words, 3).floats(), field(words, 4));
                let [bases, slopes] = [0, 1].map(|i| field(damping, i).floats());
                let [documents, tokens, times] = [0, 1, 2].map(|i| field(lists.inner, i).ints());
                let (mut hits, mut matches) = (vec![], vec![]);
                let (mut all, mut ends) = (vec![], Vec::with_capacity(rows));
                for i in 0..rows {
                    hits.clear();
                    for j in groups.range(i) {
                        let found = Hits {
                            slot: slots[j],
                            word: numbers[j],
                            tag: tags[j],
                            weight: weights[j],
                            damping: (bases[j], slopes[j]),
                        };
                        let range = lists.range(j);
                        hits.extend(range.map(|k| found.hit(documents[k], tokens[k], times[k])));
                    }
                    matches.clear();
                    contained((), || {
                        evaluate::evaluate(codes.get(i), &mut hits, &mut matches)
                    });
                    all.extend_from_slice(&matches);
                    ends.push(all.len());
                }
                let documents = heap.i64(all.iter().map(|(document, _, _)| *document).collect());
                let scores = all.iter().map(|(_, score, _)| *score);
                let scores = heap.f64(scores.collect());
                let flags = heap.i64(all.iter().map(|(_, _, flags)| *flags).collect());
                let matches = heap.prod([documents, scores, flags]);
                heap.list_from_ends(ends, matches)
                    .expect("ends do not descend")
            },
        },
    ]
}

fn field(of: Field<'_>, i: usize) -> Field<'_> {
    of.child(i).expect("has the declared shape")
}

/// Runs a function on one row. The dataflow of every query and index is on this thread, and a panic
/// that gets out ends all of them.
fn contained<T>(failed: T, f: impl FnOnce() -> T) -> T {
    match mz_ore::panic::catch_unwind_str(std::panic::AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(panic) => {
            tracing::error!(%panic, "a function of a query failed");
            failed
        }
    }
}

/// A column of lists.
struct Lists<'a> {
    ends: std::borrow::Cow<'a, [i64]>,
    inner: Field<'a>,
}

impl<'a> Lists<'a> {
    fn new(field: Field<'a>) -> Self {
        Lists {
            ends: field.ends(),
            inner: field.child(0).expect("a list"),
        }
    }

    fn range(&self, i: usize) -> std::ops::Range<usize> {
        let end = |i: usize| usize::try_from(self.ends[i]).expect("a position");
        let start = i.checked_sub(1).map_or(0, end);
        start..end(i)
    }
}

/// A column of lists of bytes.
struct Texts<'a> {
    lists: Lists<'a>,
    bytes: Vec<u8>,
}

impl<'a> Texts<'a> {
    fn new(field: Field<'a>) -> Self {
        let lists = Lists::new(field);
        let bytes = lists.inner.ints();
        // What is not a byte cannot be in a text, and neither can this one.
        let bytes = bytes.iter().map(|x| u8::try_from(*x).unwrap_or(u8::MAX));
        Texts {
            bytes: bytes.collect(),
            lists,
        }
    }

    fn get(&self, i: usize) -> &[u8] {
        &self.bytes[self.lists.range(i)]
    }
}

/// The arguments of functions that read the fields of documents.
struct Values<'a> {
    codes: Texts<'a>,
    scores: &'a [f64],
    longs: Lists<'a>,
    doubles: Lists<'a>,
    texts: Lists<'a>,
}

impl<'a> Values<'a> {
    fn new(args: &[Field<'a>]) -> Self {
        Values {
            codes: Texts::new(args[0]),
            scores: args[1].floats(),
            longs: Lists::new(args[2]),
            doubles: Lists::new(args[3]),
            texts: Lists::new(args[4]),
        }
    }

    fn each(
        &self,
        rows: usize,
        mut eval: impl FnMut(&[u8], f64, &[&[i64]], &[&[f64]], &[&[&[u8]]]),
    ) {
        let (longs, doubles) = (Lists::new(self.longs.inner), Lists::new(self.doubles.inner));
        let texts = Lists::new(self.texts.inner);
        let (all_longs, all_doubles) = (longs.inner.ints(), doubles.inner.floats());
        let all_texts = Texts::new(texts.inner);
        for i in 0..rows {
            let longs: Vec<_> = self
                .longs
                .range(i)
                .map(|j| &all_longs[longs.range(j)])
                .collect();
            let doubles = self
                .doubles
                .range(i)
                .map(|j| &all_doubles[doubles.range(j)]);
            let doubles: Vec<_> = doubles.collect();
            let texts = self.texts.range(i).map(|j| {
                let texts = texts.range(j).map(|k| all_texts.get(k));
                texts.collect::<Vec<_>>()
            });
            let texts: Vec<_> = texts.collect();
            let texts: Vec<_> = texts.iter().map(|texts| &texts[..]).collect();
            eval(self.codes.get(i), self.scores[i], &longs, &doubles, &texts);
        }
    }
}
