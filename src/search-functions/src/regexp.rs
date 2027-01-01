// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Lucene's regular expressions, which are not those of other libraries: an expression always
//! matches a whole term, and it has operators for intersections and intervals.

use crate::automaton::{Automaton, Budget, MAX_CHAR};
use crate::fold;
use crate::pattern::flags;

/// Lets `<name>` parse, which then is an error since no automaton has a name.
const AUTOMATON: u32 = 0x0010;

const MAX_DEPTH: usize = 100;
const MAX_DIGITS: usize = 64;

/// Lucene does not let a request choose this limit.
const COMPLEMENT_LIMIT: usize = 10_000;

struct Parser<'a> {
    chars: &'a [char],
    pos: usize,
    flags: u32,
    fold: bool,
    depth: usize,
    budget: Budget,
}

/// A determinized automaton that matches what the expression does.
pub fn compile(
    pattern: &str,
    flags: u32,
    fold: bool,
    max_states: usize,
) -> Result<Automaton, String> {
    let chars: Vec<_> = pattern.chars().collect();
    let mut parser = Parser {
        chars: &chars,
        pos: 0,
        flags,
        fold,
        depth: 0,
        budget: Budget::default(),
    };
    let automaton = if chars.is_empty() {
        Automaton::empty_string()
    } else {
        parser.union()?
    };
    if parser.pos < chars.len() {
        return Err(format!(
            "end-of-string expected at position {}",
            parser.position()
        ));
    }
    let automaton = automaton.determinized(max_states, &mut parser.budget)?;
    Ok(automaton.trimmed())
}

impl Parser<'_> {
    /// Java counts UTF-16 units.
    fn position(&self) -> usize {
        self.chars[..self.pos].iter().map(|c| c.len_utf16()).sum()
    }

    fn has(&self, flag: u32) -> bool {
        self.flags & flag != 0
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn peek_any(&self, set: &str) -> bool {
        self.peek().is_some_and(|c| set.contains(c))
    }

    fn eat(&mut self, c: char) -> bool {
        let found = self.peek() == Some(c);
        self.pos += usize::from(found);
        found
    }

    fn next(&mut self) -> Result<char, String> {
        let c = self.peek().ok_or("unexpected end-of-string")?;
        self.pos += 1;
        Ok(c)
    }

    fn expect(&mut self, c: char) -> Result<(), String> {
        if self.eat(c) {
            Ok(())
        } else {
            Err(format!("expected '{c}' at position {}", self.position()))
        }
    }

    fn union(&mut self) -> Result<Automaton, String> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(format!(
                "a regular expression has more than {MAX_DEPTH} levels"
            ));
        }
        let mut list = vec![self.intersection()?];
        while self.eat('|') {
            list.push(self.intersection()?);
        }
        self.depth -= 1;
        self.combine(list, Automaton::union)
    }

    fn combine(
        &mut self,
        mut list: Vec<Automaton>,
        by: impl Fn(&[Automaton], &mut Budget) -> Result<Automaton, String>,
    ) -> Result<Automaton, String> {
        match list.len() {
            1 => Ok(list.remove(0)),
            _ => by(&list, &mut self.budget),
        }
    }

    fn intersection(&mut self) -> Result<Automaton, String> {
        let mut result = self.concat()?;
        while self.has(flags::INTERSECTION) && self.eat('&') {
            let other = self.concat()?;
            result = result.intersection(&other, &mut self.budget)?;
        }
        Ok(result)
    }

    fn concat(&mut self) -> Result<Automaton, String> {
        let mut list = vec![self.repeat()?];
        while self.peek().is_some()
            && !self.peek_any(")|")
            && !(self.has(flags::INTERSECTION) && self.peek_any("&"))
        {
            list.push(self.repeat()?);
        }
        self.combine(list, Automaton::concat)
    }

    fn number(&mut self) -> Result<Option<usize>, String> {
        let start = self.pos;
        while self.peek_any("0123456789") {
            self.pos += 1;
        }
        if start == self.pos {
            return Ok(None);
        }
        let digits: String = self.chars[start..self.pos].iter().collect();
        match digits.parse::<i32>() {
            Ok(n) => Ok(usize::try_from(n).ok()),
            Err(_) => Err(format!("For input string: \"{digits}\"")),
        }
    }

    fn repeat(&mut self) -> Result<Automaton, String> {
        let mut e = self.complement()?;
        loop {
            if self.eat('?') {
                e = e.optional(&mut self.budget)?;
            } else if self.eat('*') {
                e = e.star(&mut self.budget)?;
            } else if self.eat('+') {
                e = e.at_least_times(1, &mut self.budget)?;
            } else if self.eat('{') {
                let Some(min) = self.number()? else {
                    return Err(format!("integer expected at position {}", self.position()));
                };
                let max = if self.eat(',') {
                    self.number()?
                } else {
                    Some(min)
                };
                self.expect('}')?;
                e = match max {
                    Some(max) if min > max => {
                        return Err(format!(
                            "invalid repetition range(out of order): {min}..{max}"
                        ));
                    }
                    Some(max) => e.times(min, max, &mut self.budget)?,
                    None => e.at_least_times(min, &mut self.budget)?,
                };
            } else {
                return Ok(e);
            }
        }
    }

    fn complement(&mut self) -> Result<Automaton, String> {
        let mut count = 0;
        while self.has(flags::COMPLEMENT) && self.eat('~') {
            count += 1;
        }
        let mut e = self.class()?;
        for _ in 0..count {
            e = e.complement(COMPLEMENT_LIMIT, &mut self.budget)?;
        }
        Ok(e)
    }

    fn class(&mut self) -> Result<Automaton, String> {
        if !self.eat('[') {
            return self.simple();
        }
        let negated = self.eat('^');
        let mut ranges = Vec::new();
        loop {
            if self.eat('\\') {
                if !self.predefined(&mut ranges)? {
                    let c = u32::from(self.next()?);
                    ranges.push((c, c));
                }
            } else {
                let c = u32::from(self.next()?);
                if self.eat('-') {
                    self.eat('\\');
                    let to = u32::from(self.next()?);
                    if c > to {
                        return Err(format!("invalid range: from ({c}) cannot be > to ({to})"));
                    }
                    ranges.push((c, to));
                } else {
                    self.single(c, &mut ranges);
                }
            }
            if self.peek().is_none() || self.peek_any("]") {
                break;
            }
        }
        self.expect(']')?;
        if negated {
            ranges = inverted(ranges);
        }
        Ok(Automaton::chars(&ranges))
    }

    fn single(&self, c: u32, ranges: &mut Vec<(u32, u32)>) {
        if self.fold {
            fold::expand(c, |c| ranges.push((c, c)));
        } else {
            ranges.push((c, c));
        }
    }

    /// Reads what follows a backslash if it is a letter or another backslash.
    fn predefined(&mut self, ranges: &mut Vec<(u32, u32)>) -> Result<bool, String> {
        let Some(c) = self
            .peek()
            .filter(|c| c.is_ascii_alphabetic() || *c == '\\')
        else {
            return Ok(false);
        };
        self.pos += 1;
        let of = |list: &[(char, char)]| -> Vec<(u32, u32)> {
            list.iter()
                .map(|(lo, hi)| (u32::from(*lo), u32::from(*hi)))
                .collect()
        };
        let digits = of(&[('0', '9')]);
        let spaces = of(&[('\t', '\n'), ('\r', '\r'), (' ', ' ')]);
        let words = of(&[('0', '9'), ('A', 'Z'), ('_', '_'), ('a', 'z')]);
        ranges.extend(match c {
            '\\' => of(&[('\\', '\\')]),
            'd' => digits,
            'D' => inverted(digits),
            's' => spaces,
            'S' => inverted(spaces),
            'w' => words,
            'W' => inverted(words),
            _ => return Err(format!("invalid character class \\{c}")),
        });
        Ok(true)
    }

    fn text(&self, text: impl IntoIterator<Item = char>) -> Vec<Automaton> {
        let chars = text.into_iter().map(|c| {
            let mut ranges = Vec::new();
            self.single(c.into(), &mut ranges);
            Automaton::chars(&ranges)
        });
        chars.collect()
    }

    fn simple(&mut self) -> Result<Automaton, String> {
        if self.eat('.') {
            return Ok(Automaton::chars(&[(0, MAX_CHAR)]));
        }
        if self.has(flags::EMPTY) && self.eat('#') {
            return Ok(Automaton::default());
        }
        if self.has(flags::ANYSTRING) && self.eat('@') {
            return Ok(Automaton::any_string());
        }
        if self.eat('"') {
            let start = self.pos;
            while self.peek().is_some_and(|c| c != '"') {
                self.pos += 1;
            }
            let text = self.text(self.chars[start..self.pos].iter().copied());
            self.expect('"')?;
            return Automaton::concat(&text, &mut self.budget);
        }
        if self.eat('(') {
            if self.eat(')') {
                return Ok(Automaton::empty_string());
            }
            let e = self.union()?;
            self.expect(')')?;
            return Ok(e);
        }
        if self.has(AUTOMATON | flags::INTERVAL) && self.eat('<') {
            return self.interval();
        }
        if self.eat('\\') {
            let mut ranges = Vec::new();
            if self.predefined(&mut ranges)? {
                return Ok(Automaton::chars(&ranges));
            }
        }
        let c = self.next()?;
        Ok(self.text([c]).remove(0))
    }

    fn interval(&mut self) -> Result<Automaton, String> {
        let start = self.pos;
        while self.peek().is_some_and(|c| c != '>') {
            self.pos += 1;
        }
        let name: String = self.chars[start..self.pos].iter().collect();
        self.expect('>')?;
        let wrong = |what: &str, at: usize| format!("{what} at position {}", at - 1);
        let Some((min, max)) = name.split_once('-') else {
            return Err(if self.has(AUTOMATON) {
                format!("'{name}' not found")
            } else {
                wrong("interval syntax error", self.position())
            });
        };
        if !self.has(flags::INTERVAL) {
            return Err(wrong("illegal identifier", self.position()));
        }
        let number = |text: &str| -> Option<u32> {
            let digits = text.bytes().all(|b| b.is_ascii_digit());
            let n = text.parse::<i32>().ok().filter(|_| digits)?;
            u32::try_from(n).ok()
        };
        let (Some(x), Some(y)) = (number(min), number(max)) else {
            return Err(wrong("interval syntax error", self.position()));
        };
        let digits = if min.len() == max.len() { min.len() } else { 0 };
        if digits > MAX_DIGITS {
            return Err(format!(
                "a number in an interval has more than {MAX_DIGITS} digits"
            ));
        }
        Ok(Automaton::numbers(x.min(y), x.max(y), digits))
    }
}

/// The characters that are in none of the ranges.
fn inverted(mut ranges: Vec<(u32, u32)>) -> Vec<(u32, u32)> {
    ranges.sort_unstable();
    let mut result = Vec::new();
    let mut next = 0;
    for (lo, hi) in ranges {
        if lo > next {
            result.push((next, lo - 1));
        }
        next = next.max(hi + 1);
    }
    if next <= MAX_CHAR {
        result.push((next, MAX_CHAR));
    }
    result
}
