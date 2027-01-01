// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Chinese, Japanese and Korean, which have no spaces between words.

use crate::chain::Term;
use crate::filter::Filter;

/// Puts neighboring characters of types that `is_paired` accepts into pairs.
pub(crate) fn bigrams(
    is_paired: impl Fn(&str) -> bool + Send + Sync + 'static,
    unigrams: bool,
) -> Filter {
    Filter::ahead(move |mut stream| {
        let mut terms = vec![];
        // Characters that follow each other without a space, and where each is.
        let mut run: Vec<(char, usize, usize)> = vec![];
        let mut last_end = 0;
        for term in stream.terms {
            if !is_paired(term.kind) {
                flush(&mut run, unigrams, &mut terms);
                terms.push(term);
                continue;
            }
            if term.start != last_end {
                flush(&mut run, unigrams, &mut terms);
            }
            last_end = term.end;
            let fits = term.end.checked_sub(term.start) == Some(crate::chain::len(&term.text));
            let mut start = term.start;
            for c in term.text.chars() {
                let end = if fits {
                    start + c.len_utf16()
                } else {
                    term.end
                };
                run.push((c, start, end));
                if fits {
                    start = end;
                }
            }
        }
        flush(&mut run, unigrams, &mut terms);
        stream.terms = terms;
        stream
    })
}

fn flush(run: &mut Vec<(char, usize, usize)>, unigrams: bool, terms: &mut Vec<Term>) {
    let alone = run.len() == 1;
    for (i, (c, start, end)) in run.iter().enumerate() {
        if unigrams || alone {
            terms.push(Term::new(c.to_string(), *start, *end, "<SINGLE>"));
        }
        if let Some((next, _, end)) = run.get(i + 1) {
            let text = String::from_iter([c, next]);
            let mut pair = Term::new(text, *start, *end, "<DOUBLE>");
            if unigrams {
                pair.gap = 0;
                pair.length = 2;
            }
            terms.push(pair);
        }
    }
    run.clear();
}

/// Replaces wide Latin characters and narrow Japanese ones by the usual ones.
pub(crate) fn normalize_width(text: &mut Vec<char>) {
    const KANA: &str = "・ヲァィゥェォャュョッーアイウエオカキクケコサシスセソタチツテトナニヌネノハヒフヘホマミムメモヤユヨラリルレロワン\u{3099}\u{309A}";
    let mut out: Vec<char> = Vec::with_capacity(text.len());
    for c in text.iter() {
        let code = u32::from(*c);
        match c {
            '\u{FF01}'..='\u{FF5E}' => out.extend(char::from_u32(code - 0xFEE0)),
            '\u{FF65}'..='\u{FF9F}' => {
                if let ('\u{FF9E}' | '\u{FF9F}', Some(last)) = (c, out.last_mut())
                    && let Some(voiced) = voice(*last, *c == '\u{FF9F}')
                {
                    *last = voiced;
                } else {
                    out.extend(
                        KANA.chars()
                            .nth(usize::try_from(code - 0xFF65).unwrap_or(0)),
                    );
                }
            }
            c => out.push(*c),
        }
    }
    *text = out;
}

/// The character with a mark that changes its sound, if there is one.
fn voice(c: char, half: bool) -> Option<char> {
    let step = match (c, half) {
        ('ウ', false) => 78,
        ('ハ' | 'ヒ' | 'フ' | 'ヘ' | 'ホ', true) => 2,
        (
            'カ' | 'キ' | 'ク' | 'ケ' | 'コ' | 'サ' | 'シ' | 'ス' | 'セ' | 'ソ' | 'タ' | 'チ'
            | 'ツ' | 'テ' | 'ト' | 'ハ' | 'ヒ' | 'フ' | 'ヘ' | 'ホ' | 'ヽ',
            false,
        ) => 1,
        ('ワ' | 'ヰ' | 'ヱ' | 'ヲ', false) => 8,
        _ => return None,
    };
    char::from_u32(u32::from(c) + step)
}
