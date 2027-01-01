// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The `_source` of documents.

use serde_json::{Map, Value as Json, json};

use crate::date_format::{Format, Zone};
use crate::dates;
use crate::error::Result;
use crate::mapping::{FieldType, Index};
use crate::query::{flag, known, many, named, object, text};

/// Reads a row that the host wrote.
pub fn parse(index: &Index, row: &str) -> std::result::Result<Json, anyhow::Error> {
    let mut source: Json = serde_json::from_str(row)?;
    for column in &index.times {
        if let Some(value) = source.get_mut(column) {
            to_iso(value);
        }
    }
    Ok(source)
}

fn to_iso(value: &mut Json) {
    match value {
        Json::String(text) => {
            if let Some(iso) = dates::from_sql(text) {
                *text = iso;
            }
        }
        Json::Array(items) => items.iter_mut().for_each(to_iso),
        _ => (),
    }
}

/// All values at a path, also inside of lists.
pub fn values<'a>(source: &'a Json, path: &str) -> Vec<&'a Json> {
    match source {
        Json::Array(items) => items.iter().flat_map(|item| values(item, path)).collect(),
        value if path.is_empty() => vec![value],
        Json::Object(fields) => {
            let mut found = vec![];
            for (name, value) in fields {
                let rest = path.strip_prefix(name.as_str());
                match rest.map(|rest| (rest, rest.strip_prefix('.'))) {
                    Some(("", _)) => found.extend(values(value, "")),
                    Some((_, Some(rest))) => found.extend(values(value, rest)),
                    _ => (),
                }
            }
            found
        }
        _ => vec![],
    }
}

/// Which parts of the source a response has.
#[derive(Clone, Debug)]
pub struct Filter {
    /// Nothing at all, and not even an empty object.
    pub none: bool,
    includes: Vec<String>,
    excludes: Vec<String>,
}

impl Default for Filter {
    fn default() -> Self {
        Filter {
            none: false,
            includes: vec![],
            excludes: vec![],
        }
    }
}

impl Filter {
    pub fn parse(json: Option<&Json>) -> Result<Self> {
        let patterns = |json: Option<&Json>| {
            let patterns = json.map_or(&[][..], many).iter();
            patterns
                .map(|json| text(json, "_source"))
                .collect::<Result<Vec<_>>>()
        };
        let mut filter = Filter::default();
        match json {
            None | Some(Json::Null) => (),
            Some(json @ Json::Bool(_)) => filter.none = !flag(json, "_source")?,
            Some(json @ Json::Object(options)) => {
                let keys = ["includes", "include", "excludes", "exclude"];
                known(object(json, "_source")?, "_source", &keys)?;
                filter.includes = patterns(options.get("includes").or(options.get("include")))?;
                filter.excludes = patterns(options.get("excludes").or(options.get("exclude")))?;
            }
            Some(json) => filter.includes = patterns(Some(json))?,
        }
        Ok(filter)
    }

    pub fn of_lists(includes: Option<&str>, excludes: Option<&str>) -> Result<Self> {
        let list = |text: Option<&str>| -> Json {
            text.map_or(json!([]), |text| text.split(',').collect())
        };
        Self::parse(Some(
            &json!({"includes": list(includes), "excludes": list(excludes)}),
        ))
    }

    pub fn apply(&self, source: &Json) -> Json {
        if self.includes.is_empty() && self.excludes.is_empty() {
            return source.clone();
        }
        let included = self.includes.is_empty();
        let kept = self.keep(source, "", included);
        kept.unwrap_or_else(|| json!({}))
    }

    /// What is left of a value, or nothing.
    fn keep(&self, value: &Json, path: &str, included: bool) -> Option<Json> {
        match value {
            Json::Object(fields) => {
                let mut kept = Map::new();
                for (name, value) in fields {
                    let path = match path {
                        "" => name.clone(),
                        path => format!("{path}.{name}"),
                    };
                    let any =
                        |patterns: &[String]| patterns.iter().any(|pattern| named(pattern, &path));
                    if any(&self.excludes) {
                        continue;
                    }
                    let included = included || any(&self.includes);
                    if let Some(value) = self.keep(value, &path, included) {
                        kept.insert(name.clone(), value);
                    }
                }
                (included || !kept.is_empty()).then_some(Json::Object(kept))
            }
            Json::Array(items) => {
                let kept: Vec<_> = items
                    .iter()
                    .filter_map(|item| self.keep(item, path, included))
                    .collect();
                (included || !kept.is_empty()).then_some(Json::Array(kept))
            }
            value => included.then(|| value.clone()),
        }
    }
}

/// A nested document.
pub struct Place {
    /// The source of the root document with nothing but this nested one.
    pub alone: Json,
    /// What a hit says about where it is.
    pub described: Json,
}

/// Finds the nested document with a number among all of its scope.
pub fn place(index: &Index, source: &Json, scope: usize, number: i64) -> Option<Place> {
    let mut paths = vec![];
    let mut at = scope;
    while at > 0 {
        let nested = &index.nested[at - 1];
        paths.push(nested.path.as_str());
        at = nested.parent;
    }
    paths.reverse();
    let mut left = usize::try_from(number).ok()?;
    let (offsets, found) = find(source, &paths, 0, &mut left)?;
    let mut described = Json::Null;
    let mut around = 0;
    let mut names = vec![];
    for path in &paths {
        names.push(&path[around..]);
        around = path.len() + 1;
    }
    for (name, offset) in names.iter().zip(&offsets).rev() {
        let mut outer = json!({"field": name, "offset": offset});
        if !described.is_null() {
            outer["_nested"] = described;
        }
        described = outer;
    }
    let path = paths.last()?.split('.').rev();
    let alone = path.fold(found.clone(), |inner, name| json!({ name: inner }));
    Some(Place { alone, described })
}

/// Where the nested document is in the list of each scope around it, and the document. Counts
/// `left` down to it.
fn find<'a>(
    source: &'a Json,
    paths: &[&str],
    skipped: usize,
    left: &mut usize,
) -> Option<(Vec<usize>, &'a Json)> {
    let (path, rest) = paths.split_first()?;
    let objects = values(source, &path[skipped..]).into_iter();
    for (offset, object) in objects.filter(|value| value.is_object()).enumerate() {
        if rest.is_empty() {
            if *left == 0 {
                return Some((vec![offset], object));
            }
            *left -= 1;
        } else if let Some((mut offsets, found)) = find(object, rest, path.len() + 1, left) {
            offsets.insert(0, offset);
            return Some((offsets, found));
        }
    }
    None
}

/// What is at a path that has only one value.
pub fn below(mut source: Json, path: &str) -> Json {
    for name in path.split('.') {
        source = source.get_mut(name).map_or(json!({}), |inner| inner.take());
    }
    source
}

/// The values of fields as lists, which is what the `fields` option asks for.
pub fn fields(
    index: &Index,
    source: &Json,
    pattern: &str,
    format: Option<&Format>,
) -> Map<String, Json> {
    let mut out = Map::new();
    for field in &index.fields {
        if field.hidden || !named(pattern, &field.name) {
            continue;
        }
        let found = values(source, field.path())
            .into_iter()
            .filter(|value| !value.is_null());
        let found: Vec<_> = found
            .map(|value| match (&field.typ, value) {
                (FieldType::Date, Json::String(date)) => match dates::parse(date, 0, false, 0) {
                    Ok(millis) => match format {
                        Some(format) => json!(format.show(millis, Zone::default())),
                        None => json!(dates::format(millis)),
                    },
                    Err(_) => value.clone(),
                },
                _ => value.clone(),
            })
            .collect();
        if !found.is_empty() {
            out.insert(field.name.clone(), json!(found));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn filters_keep_paths() {
        let source = json!({"a": {"b": 1, "c": [{"d": 2, "e": 3}]}, "f": 4});
        for (filter, expected) in [
            (json!(true), source.clone()),
            (json!("a.b"), json!({"a": {"b": 1}})),
            (json!(["a.c.*"]), json!({"a": {"c": [{"d": 2, "e": 3}]}})),
            (
                json!({"excludes": ["a.c.d", "f"]}),
                json!({"a": {"b": 1, "c": [{"e": 3}]}}),
            ),
            (
                json!({"includes": "a", "excludes": "*.b"}),
                json!({"a": {"c": [{"d": 2, "e": 3}]}}),
            ),
            (json!("x"), json!({})),
        ] {
            let parsed = Filter::parse(Some(&filter)).unwrap();
            assert_eq!(parsed.apply(&source), expected, "{filter}");
        }
        assert_eq!(values(&source, "a.c.d"), [&json!(2)]);
    }
}
