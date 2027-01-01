// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::ast::Name;
use super::value::V;

#[derive(Clone, Debug, PartialEq)]
pub enum Token {
    Const(V),
    Word(Name),
    Symbol(&'static str),
    /// A constant that is only valid after a minus.
    Least(V),
    End,
}

/// Longer ones first.
const SYMBOLS: &[&str] = &[
    ">>>=", "==~", ">>>", "<<=", ">>=", "===", "!==", "=~", "->", "::", "?.", "?:", "++", "--",
    "+=", "-=", "*=", "/=", "%=", "&=", "|=", "^=", "&&", "||", "==", "!=", "<=", ">=", "<<", ">>",
    "+", "-", "*", "/", "%", "&", "|", "^", "~", "!", "<", ">", "=", "?", ":", ";", ",", ".", "(",
    ")", "[", "]", "{", "}",
];

const MAX_SOURCE: usize = 65_535;

/// Whole numbers without a suffix are doubles in expressions, which also allow `.5`.
pub fn tokens(source: &str, expression: bool) -> Result<Vec<Token>, String> {
    if source.len() > MAX_SOURCE {
        return Err(format!(
            "exceeded max allowed inline script size in bytes [{MAX_SOURCE}] with size [{}]",
            source.len()
        ));
    }
    let mut tokens = Vec::new();
    let mut rest = source;
    loop {
        rest = rest.trim_start();
        if let Some(comment) = rest.strip_prefix("//") {
            rest = comment.split_once('\n').map_or("", |(_, rest)| rest);
            continue;
        }
        if let Some(comment) = rest.strip_prefix("/*") {
            let end = comment.split_once("*/");
            rest = end.ok_or("a comment does not end")?.1;
            continue;
        }
        let Some(first) = rest.chars().next() else {
            tokens.push(Token::End);
            return Ok(tokens);
        };
        let decimal =
            expression && first == '.' && rest[1..].starts_with(|c: char| c.is_ascii_digit());
        let after_dot = tokens.last() == Some(&Token::Symbol("."));
        let (token, len) = if first.is_alphabetic() || first == '_' || first == '$' {
            let end = rest.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'));
            let end = end.unwrap_or(rest.len());
            (Token::Word(rest[..end].into()), end)
        } else if first.is_ascii_digit() && after_dot {
            let end = rest.find(|c: char| !c.is_ascii_digit());
            let end = end.unwrap_or(rest.len());
            (Token::Word(rest[..end].into()), end)
        } else if first.is_ascii_digit() || decimal {
            number(rest, expression)?
        } else if first == '"' || first == '\'' {
            text(rest, first)?
        } else {
            let mut symbols = SYMBOLS.iter().filter(|symbol| rest.starts_with(**symbol));
            let symbol = symbols.next();
            let symbol = *symbol.ok_or_else(|| format!("unexpected character [{first}]"))?;
            let is_regex = symbol == "/" || symbol == "/=";
            let ends_value = match tokens.last() {
                Some(Token::Const(_)) => true,
                Some(Token::Word(word)) => !matches!(&**word, "return" | "in"),
                Some(Token::Symbol(symbol)) => matches!(*symbol, ")" | "]" | "}" | "++" | "--"),
                _ => false,
            };
            if is_regex && !ends_value || matches!(symbol, "=~" | "==~") {
                return Err("regular expressions are not supported".to_owned());
            }
            (Token::Symbol(symbol), symbol.len())
        };
        tokens.push(token);
        rest = &rest[len..];
    }
}

fn text(rest: &str, quote: char) -> Result<(Token, usize), String> {
    let mut text = String::new();
    let mut chars = rest.char_indices().skip(1);
    while let Some((at, c)) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some((_, c)) if c == '\\' || c == quote => text.push(c),
                _ => {
                    return Err(format!(
                        "unexpected character after [\\]: only [\\\\] and [\\{quote}] are valid \
                         escapes in [{quote}] strings"
                    ));
                }
            },
            c if c == quote => return Ok((Token::Const(V::text(text)), at + 1)),
            c => text.push(c),
        }
    }
    Err("a string does not end".to_owned())
}

fn number(rest: &str, expression: bool) -> Result<(Token, usize), String> {
    let digits = |from: usize, radix: u32| {
        let end = rest[from..].find(|c: char| !c.is_digit(radix));
        end.map_or(rest.len(), |end| from + end)
    };
    let hex = rest.starts_with("0x") || rest.starts_with("0X");
    let octal = !hex && rest.starts_with('0') && digits(1, 8) > 1 && digits(1, 8) == digits(1, 10);
    let (from, radix) = match (hex, octal) {
        (true, _) => (2, 16),
        (_, true) => (1, 8),
        _ => (0, 10),
    };
    let mut end = digits(from, radix);
    let mut real = false;
    if radix == 10 {
        let bytes = rest.as_bytes();
        if bytes.get(end) == Some(&b'.') && bytes.get(end + 1).is_some_and(u8::is_ascii_digit) {
            end = digits(end + 1, 10);
            real = true;
        }
        if matches!(bytes.get(end), Some(b'e' | b'E')) {
            let sign = usize::from(matches!(bytes.get(end + 1), Some(b'+' | b'-')));
            let last = digits(end + 1 + sign, 10);
            if last > end + 1 + sign {
                end = last;
                real = true;
            }
        }
    }
    let own = &rest[from..end];
    let suffix = rest[end..].chars().next().unwrap_or(' ');
    let bad = |kind: &str| format!("Invalid {kind} constant [{own}].");
    let (value, len) = match suffix {
        'f' | 'F' if radix == 10 => (V::Float(own.parse().map_err(|_| bad("float"))?), end + 1),
        'd' | 'D' if radix == 10 => (V::Double(own.parse().map_err(|_| bad("double"))?), end + 1),
        _ if real || (expression && radix == 10) => {
            (V::Double(own.parse().map_err(|_| bad("double"))?), end)
        }
        'l' | 'L' => {
            let n = u64::from_str_radix(own, radix).map_err(|_| bad("long"))?;
            if radix == 10 && n > 1 << 63 {
                return Err(bad("long"));
            }
            (V::Long(n.cast_signed()), end + 1)
        }
        _ => {
            let n = u32::from_str_radix(own, radix).map_err(|_| {
                format!(
                    "{} If you want a long constant then change it to [{own}L].",
                    bad("int")
                )
            })?;
            if radix == 10 && n > 1 << 31 {
                return Err(bad("int"));
            }
            (V::Int(n.cast_signed()), end)
        }
    };
    let next = rest[len..].chars().next();
    if next.is_some_and(|c| c.is_alphanumeric()) {
        return Err(format!("unexpected character after the number [{own}]"));
    }
    let least = radix == 10 && matches!(value, V::Int(i32::MIN) | V::Long(i64::MIN));
    let token = if least { Token::Least } else { Token::Const };
    Ok((token(value), len))
}
