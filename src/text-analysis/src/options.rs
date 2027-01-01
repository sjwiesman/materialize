// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The options of an analyzer or of a part of one, as OpenSearch reads them.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::filter::Words;
use crate::language::stop_words;

/// Takes options out one by one. What is left at the end is unknown.
#[derive(Clone, Debug)]
pub(crate) struct Options {
    /// For example `analyzer.my_analyzer`.
    path: String,
    values: BTreeMap<String, Value>,
}

impl Options {
    pub fn new(path: String, values: &Map<String, Value>) -> Options {
        let values = values.iter().filter(|(_, value)| !value.is_null());
        Options {
            path,
            values: values.map(|(k, v)| (k.clone(), v.clone())).collect(),
        }
    }

    /// Those of a part that is not configured.
    pub fn none(path: &str) -> Options {
        Options::new(path.into(), &Map::new())
    }

    /// The name of what has these options.
    pub fn name(&self) -> &str {
        self.path
            .split_once('.')
            .map_or(&*self.path, |(_, name)| name)
    }

    /// Fails if there are options that nothing took.
    pub fn finish(&self) -> Result<(), String> {
        match self.values.keys().next() {
            Some(key) if key.ends_with("_path") => Err(format!(
                "[index.analysis.{}.{key}] is not supported, since there are no files to read",
                self.path
            )),
            Some(key) => Err(format!(
                "unknown setting [index.analysis.{}.{key}]",
                self.path
            )),
            None => Ok(()),
        }
    }

    pub fn has(&self, key: &str) -> bool {
        self.values.contains_key(key)
    }

    pub fn take(&mut self, key: &str) -> Option<Value> {
        self.values.remove(key)
    }

    pub fn text(&mut self, key: &str) -> Result<Option<String>, String> {
        self.values
            .remove(key)
            .map(|value| self.scalar(key, value))
            .transpose()
    }

    fn scalar(&self, key: &str, value: Value) -> Result<String, String> {
        match value {
            Value::String(text) => Ok(text),
            Value::Bool(_) | Value::Number(_) => Ok(value.to_string()),
            _ => Err(format!(
                "Failed to parse value [{value}] for setting [index.analysis.{}.{key}]",
                self.path
            )),
        }
    }

    pub fn flag(&mut self, key: &str, default: bool) -> Result<bool, String> {
        match self.text(key)?.as_deref() {
            None => Ok(default),
            Some("true") => Ok(true),
            Some("false") => Ok(false),
            Some(other) => Err(format!(
                "Failed to parse value [{other}] as only [true] or [false] are allowed."
            )),
        }
    }

    pub fn number(&mut self, key: &str, default: i32) -> Result<i32, String> {
        let Some(text) = self.text(key)? else {
            return Ok(default);
        };
        text.parse().map_err(|_| {
            let path = &self.path;
            format!("Failed to parse int setting [index.analysis.{path}.{key}] with value [{text}]")
        })
    }

    /// As `number`, but fails with a message if it is below a limit.
    pub fn at_least(
        &mut self,
        key: &str,
        default: i32,
        min: usize,
        message: impl Fn(i32) -> String,
    ) -> Result<usize, String> {
        let number = self.number(key, default)?;
        let checked = usize::try_from(number).ok().filter(|n| *n >= min);
        checked.ok_or_else(|| message(number))
    }

    /// A single value may have commas between its parts.
    pub fn list(&mut self, key: &str) -> Result<Option<Vec<String>>, String> {
        let Some(value) = self.values.remove(key) else {
            return Ok(None);
        };
        let Value::Array(values) = value else {
            let text = self.scalar(key, value)?;
            if text.trim().is_empty() {
                return Ok(Some(vec![]));
            }
            return Ok(Some(text.split(',').map(|s| s.trim().into()).collect()));
        };
        let values = values.into_iter().map(|value| self.scalar(key, value));
        values.collect::<Result<_, _>>().map(Some)
    }

    /// A list of rules, which may have comments, with the number of each line.
    pub fn rules(&mut self, key: &str) -> Result<Option<Vec<(usize, String)>>, String> {
        let is_comment = |rule: &str| {
            let arrow = rule.strip_prefix('#').map(str::trim_start);
            arrow.is_some_and(|rest| !rest.starts_with("=>"))
        };
        let rules = self.list(key)?;
        Ok(rules.map(|rules| {
            let numbered = rules.into_iter().enumerate().map(|(i, rule)| (i + 1, rule));
            numbered.filter(|(_, rule)| !is_comment(rule)).collect()
        }))
    }

    /// Parses each rule. An error names the line.
    pub fn parse_rules<T>(
        &mut self,
        key: &str,
        parse: impl Fn(&str) -> Result<T, String>,
    ) -> Result<Option<Vec<T>>, String> {
        let Some(rules) = self.rules(key)? else {
            return Ok(None);
        };
        let rules = rules.into_iter();
        let parsed = rules.map(|(i, rule)| parse(&rule).map_err(|e| format!("Line [{i}]: {e}")));
        parsed.collect::<Result<_, _>>().map(Some)
    }

    /// A list of words that may have comments. The option `<key>_case` says to ignore the case.
    pub fn words(&mut self, key: &str) -> Result<Option<Words>, String> {
        let ignore_case = self.flag(&format!("{key}_case"), false)?;
        let rules = self.rules(key)?;
        Ok(rules.map(|rules| Words::new(rules.into_iter().map(|(_, word)| word), ignore_case)))
    }

    /// A list of words where names as `_english_` stand for the stop words of a language.
    pub fn named_words(&mut self, key: &str, ignore_case: bool) -> Result<Option<Words>, String> {
        let words = self.plain_words(key)?;
        let named = |word: String| match word.strip_prefix('_').and_then(|w| w.strip_suffix('_')) {
            Some(name) if !name.is_empty() => stop_words(name)
                .map(|words| words.to_vec())
                .ok_or_else(|| format!("stop words [{word}] are not supported")),
            _ => Ok(vec![word]),
        };
        let words = words.map(|words| {
            let words = words.into_iter().map(named);
            let words = words.collect::<Result<Vec<_>, _>>()?;
            Ok(Words::new(words.into_iter().flatten(), ignore_case))
        });
        words.transpose()
    }

    /// A list of words, or `_none_`.
    pub fn plain_words(&mut self, key: &str) -> Result<Option<Vec<String>>, String> {
        let mut words = self.list(key)?;
        if let Some(list) = &mut words
            && list[..] == ["_none_"]
        {
            list.clear();
        }
        Ok(words)
    }

    /// The option `stopwords`.
    pub fn stop_words(&mut self) -> Result<Option<Words>, String> {
        let ignore_case = self.flag("stopwords_case", false)?;
        self.named_words("stopwords", ignore_case)
    }
}

/// Resolves escapes with a backslash, as in the rules of a `mapping` filter.
pub(crate) fn unescape(text: &str) -> Result<String, String> {
    let error = || format!("Invalid escaped char in [{text}]");
    let mut out = String::new();
    let mut chars = text.chars();
    // Escapes are UTF-16 units, so two of them may be one character.
    let mut high = None;
    while let Some(c) = chars.next() {
        let c = match c {
            '\\' => match chars.next().ok_or_else(error)? {
                'n' => '\n',
                't' => '\t',
                'r' => '\r',
                'b' => '\u{8}',
                'f' => '\u{c}',
                'u' => {
                    let digits: String = chars.by_ref().take(4).collect();
                    let is_hex = digits.len() == 4 && digits.bytes().all(|c| c.is_ascii_hexdigit());
                    let unit = u16::from_str_radix(&digits, 16);
                    let unit = unit.ok().filter(|_| is_hex).ok_or_else(error)?;
                    let units = high.take().into_iter().chain([unit]);
                    match char::decode_utf16(units).next() {
                        Some(Ok(c)) => c,
                        _ if (0xd800..0xdc00).contains(&unit) => {
                            high = Some(unit);
                            continue;
                        }
                        _ => return Err(error()),
                    }
                }
                c => c,
            },
            c => c,
        };
        if high.is_some() {
            return Err(error());
        }
        out.push(c);
    }
    match high {
        Some(_) => Err(error()),
        None => Ok(out),
    }
}

/// Splits a rule at its last arrow.
pub(crate) fn arrow(rule: &str) -> Option<(&str, &str)> {
    let (from, to) = rule.rsplit_once("=>")?;
    Some((from.trim(), to.trim()))
}
