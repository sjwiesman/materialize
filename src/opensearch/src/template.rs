// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Search templates, in the part of the Mustache language that OpenSearch has.

use serde_json::{Map, Value as Json, json};

use crate::error::{Error, Result};
use crate::query::{Object, known, object};

/// How deep sections go.
const MAX_DEPTH: usize = 32;

#[derive(Debug, PartialEq)]
enum Part<'a> {
    Text(&'a str),
    Value {
        name: &'a str,
        raw: bool,
    },
    Section {
        name: &'a str,
        inverted: bool,
        parts: Vec<Part<'a>>,
    },
}

/// Makes the body of a search from a request with a template.
pub fn render(request: &Object) -> Result<Json> {
    known(
        request,
        "template",
        &["source", "id", "params", "explain", "profile"],
    )?;
    if request.contains_key("id") {
        return Err(Error::unsupported("a stored template"));
    }
    let source = request.get("source");
    let source = source.ok_or_else(|| Error::illegal("template is missing"))?;
    let source = match source {
        Json::String(source) => source.clone(),
        source => source.to_string(),
    };
    let empty = json!({});
    let params = request.get("params").filter(|params| !params.is_null());
    let params = object(params.unwrap_or(&empty), "params")?;
    let rendered = fill(&source, params)?;
    let mut body: Json = serde_json::from_str(&rendered)
        .map_err(|e| Error::parsing(format!("the template makes invalid JSON: {e}")))?;
    for key in ["explain", "profile"] {
        if let (Some(value), Some(body)) = (request.get(key), body.as_object_mut()) {
            body.insert(key.into(), value.clone());
        }
    }
    Ok(body)
}

/// Fills in a template.
pub fn fill(source: &str, params: &Map<String, Json>) -> Result<String> {
    let mut rest = source;
    let parts = parse(&mut rest, None, 0)?;
    let params = Json::Object(params.clone());
    let mut out = String::new();
    write(&parts, &mut vec![&params], &mut out)?;
    Ok(out)
}

fn invalid(reason: impl std::fmt::Display) -> Error {
    Error::new(
        axum::http::StatusCode::BAD_REQUEST,
        "general_script_exception",
        format!("cannot compile the template: {reason}"),
    )
}

/// Reads up to the end of the section `inside`, or to the end of the text.
fn parse<'a>(rest: &mut &'a str, inside: Option<&str>, depth: usize) -> Result<Vec<Part<'a>>> {
    if depth > MAX_DEPTH {
        return Err(invalid("the sections are too deep"));
    }
    let mut parts = vec![];
    loop {
        let Some(start) = rest.find("{{") else {
            parts.push(Part::Text(rest));
            *rest = "";
            return match inside {
                Some(name) => Err(invalid(format!("the section [{name}] does not end"))),
                None => Ok(parts),
            };
        };
        parts.push(Part::Text(&rest[..start]));
        let after = &rest[start + 2..];
        let raw = after.starts_with('{');
        let (after, end) = match raw {
            true => (&after[1..], "}}}"),
            false => (after, "}}"),
        };
        let close = after
            .find(end)
            .ok_or_else(|| invalid("a tag does not end"))?;
        let tag = after[..close].trim();
        *rest = &after[close + end.len()..];
        let name = tag.get(1..).unwrap_or_default().trim();
        match tag.chars().next() {
            _ if raw => parts.push(Part::Value { name: tag, raw }),
            Some('&') => parts.push(Part::Value { name, raw: true }),
            Some('!') => (),
            Some('/') if inside == Some(name) => return Ok(parts),
            Some('/') => return Err(invalid(format!("[{name}] ends but did not start"))),
            Some(kind @ ('#' | '^')) => parts.push(Part::Section {
                name,
                inverted: kind == '^',
                parts: parse(rest, Some(name), depth + 1)?,
            }),
            Some('>' | '=') => return Err(invalid(format!("[{tag}] is not supported"))),
            _ => parts.push(Part::Value { name: tag, raw }),
        }
    }
}

fn find<'a>(name: &str, scopes: &[&'a Json]) -> Option<&'a Json> {
    if name == "." {
        return scopes.last().copied();
    }
    scopes.iter().rev().find_map(|scope| {
        name.split('.').try_fold(*scope, |at, part| match at {
            Json::Array(items) => items.get(part.parse::<usize>().ok()?),
            at => at.get(part),
        })
    })
}

fn is_false(value: Option<&Json>) -> bool {
    match value {
        None | Some(Json::Null | Json::Bool(false)) => true,
        Some(Json::String(text)) => text.is_empty(),
        Some(Json::Array(items)) => items.is_empty(),
        _ => false,
    }
}

fn plain(value: &Json) -> String {
    match value {
        Json::String(text) => text.clone(),
        Json::Null => String::new(),
        value => value.to_string(),
    }
}

fn write(parts: &[Part], scopes: &mut Vec<&Json>, out: &mut String) -> Result<()> {
    for part in parts {
        match part {
            Part::Text(text) => out.push_str(text),
            Part::Value { name, raw } => {
                let text = find(name, scopes).map(plain).unwrap_or_default();
                if *raw {
                    out.push_str(&text);
                } else {
                    let quoted = Json::String(text).to_string();
                    out.push_str(&quoted[1..quoted.len() - 1]);
                }
            }
            Part::Section {
                name,
                inverted: false,
                parts,
            } if *name == "toJson" || *name == "url" || name.split(' ').next() == Some("join") => {
                function(name, parts, scopes, out)?;
            }
            Part::Section {
                name,
                inverted,
                parts,
            } => {
                let value = find(name, scopes);
                match (inverted, is_false(value), value) {
                    (true, true, _) => write(parts, scopes, out)?,
                    (false, false, Some(Json::Array(items))) => {
                        for item in items {
                            scopes.push(item);
                            write(parts, scopes, out)?;
                            scopes.pop();
                        }
                    }
                    (false, false, Some(value)) => {
                        scopes.push(value);
                        write(parts, scopes, out)?;
                        scopes.pop();
                    }
                    _ => (),
                }
            }
        }
    }
    Ok(())
}

/// Writes what one of the functions of OpenSearch makes of its section.
fn function(name: &str, parts: &[Part], scopes: &mut Vec<&Json>, out: &mut String) -> Result<()> {
    if name == "url" {
        let mut text = String::new();
        write(parts, scopes, &mut text)?;
        for byte in text.bytes() {
            match byte {
                b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => {
                    out.push(char::from(byte));
                }
                b' ' => out.push('+'),
                byte => out.push_str(&format!("%{byte:02X}")),
            }
        }
        return Ok(());
    }
    let mut parts = parts.iter().filter(|part| **part != Part::Text(""));
    let (Some(Part::Text(variable)), None) = (parts.next(), parts.next()) else {
        return Err(invalid(format!(
            "Mustache function [{name}] must contain one and only one identifier"
        )));
    };
    let value = find(variable.trim(), scopes).unwrap_or(&Json::Null);
    if name == "toJson" {
        match value {
            Json::Null => (),
            value => out.push_str(&value.to_string()),
        }
        return Ok(());
    }
    let delimiter = match name.strip_prefix("join").unwrap_or_default().trim() {
        "" => ",",
        option => {
            let quoted = option.strip_prefix("delimiter=");
            let quoted = quoted.and_then(|x| x.strip_prefix('\'')?.strip_suffix('\''));
            quoted.ok_or_else(|| invalid(format!("[{option}] is no option of [join]")))?
        }
    };
    let items = match value {
        Json::Array(items) => items.iter().map(plain).collect::<Vec<_>>().join(delimiter),
        value => plain(value),
    };
    let quoted = Json::String(items).to_string();
    out.push_str(&quoted[1..quoted.len() - 1]);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn templates_have_sections_and_functions() {
        let params = json!({"x": "a\"b c", "l": ["p", "q"], "o": {"k": 1}, "no": false});
        let params = params.as_object().unwrap();
        for (source, expected) in [
            ("{{x}}|{{{x}}}|{{&x}}", "a\\\"b c|a\"b c|a\"b c"),
            ("{{#toJson}}l{{/toJson}}{{! note }}", r#"["p","q"]"#),
            ("{{#join}}l{{/join}}", "p,q"),
            ("{{#join delimiter=':'}}l{{/join delimiter=':'}}", "p:q"),
            ("{{#url}}{{o.k}} /{{/url}}", "1+%2F"),
            ("{{#l}}<{{.}}>{{/l}}{{l.1}}", "<p><q>q"),
            ("{{#o}}{{k}}{{x}}{{/o}}", "1a\\\"b c"),
            ("{{size}}{{^size}}10{{/size}}{{#no}}!{{/no}}", "10"),
        ] {
            assert_eq!(fill(source, params).unwrap(), expected, "{source}");
        }
        for source in ["{{#a}}", "{{/a}}", "{{a", "{{#toJson}}{{x}}{{/toJson}}"] {
            assert!(fill(source, params).is_err(), "{source}");
        }
    }
}
