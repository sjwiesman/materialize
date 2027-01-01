// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The functions that OpenSearch adds to scripts.

use super::run::{Run, null};
use super::time;
use super::value::{ARGUMENT, Object, Result, UNSUPPORTED, V, fail};
use crate::compute::{DecayKind, vector};
use crate::geo;

/// The counts of arguments that a function can have.
pub fn arguments(name: &str) -> Option<&'static [usize]> {
    Some(match name {
        "emit" => &[1, 2],
        "saturation" | "randomScore" => &[2],
        "sigmoid" => &[3],
        name if decay(name).is_some() => &[5],
        "cosineSimilarity" => &[2, 3],
        "dotProduct" | "innerProduct" | "l2Squared" | "l1Norm" | "lInfNorm" | "hamming" => &[2],
        _ => return None,
    })
}

/// Whether a function takes the values of a field as a vector.
pub fn takes_vector(name: &str) -> bool {
    arguments(name).is_some_and(|counts| counts.contains(&2))
        && !matches!(name, "emit" | "saturation" | "randomScore")
}

fn decay(name: &str) -> Option<(&str, DecayKind)> {
    let name = name.strip_prefix("decay")?;
    let kinds = [
        ("Gauss", DecayKind::Gauss),
        ("Exp", DecayKind::Exp),
        ("Linear", DecayKind::Linear),
    ];
    let mut found = kinds
        .into_iter()
        .filter_map(|(suffix, kind)| Some((name.strip_suffix(suffix)?, kind)));
    found.find(|(of, _)| matches!(*of, "Numeric" | "Geo" | "Date"))
}

pub fn call(run: &mut Run, name: &str, args: &[V]) -> Result {
    if let (Some((of, kind)), [origin, scale, offset, factor, value]) = (decay(name), args) {
        let factor = run.real(factor)?;
        let distance;
        let (scale, offset) = match of {
            "Numeric" => {
                distance = (run.real(value)? - run.real(origin)?).abs();
                (run.real(scale)?, run.real(offset)?)
            }
            "Geo" => {
                let origin = run.chars(origin)?;
                let Some(from) = geo::parse_point(&origin) else {
                    return fail(ARGUMENT, format!("failed to parse [{origin}] as a point"));
                };
                let V::Point(lat, lon) = value else {
                    return fail(ARGUMENT, format!("[{name}] needs a point"));
                };
                distance = geo::arc_distance(from, (*lat, *lon));
                let meters = |text: &V| {
                    let text = run.chars(text)?;
                    let meters = geo::parse_distance(&text);
                    let bad = || fail(ARGUMENT, format!("failed to parse distance [{text}]"));
                    meters.map_or_else(bad, Ok)
                };
                (meters(scale)?, meters(offset)?)
            }
            _ => {
                let V::Date(moment, _) = value else {
                    return fail(ARGUMENT, format!("[{name}] needs a date"));
                };
                let from = time::parse_origin(&run.chars(origin)?)?;
                #[allow(clippy::as_conversions)]
                let float = |millis: i64| millis as f64;
                distance = float(moment.millis()?.saturating_sub(from).saturating_abs());
                let millis = |text: &V| time::parse_duration(&run.chars(text)?).map(float);
                (millis(scale)?, millis(offset)?)
            }
        };
        let beyond = (distance - offset).max(0.0);
        return Ok(V::Double(kind.at(beyond, kind.factor(scale, factor))));
    }
    match (name, args) {
        ("emit", args) => {
            let value = match args {
                [lat, lon] => V::Point(run.real(lat)?, run.real(lon)?),
                args => args[0].clone(),
            };
            let value = run.export(&value)?;
            run.charge(1)?;
            run.env.emitted.borrow_mut().push(value);
            Ok(V::Null)
        }
        ("saturation", [value, k]) => {
            let (value, k) = (run.real(value)?, run.real(k)?);
            Ok(V::Double(value / (k + value)))
        }
        ("sigmoid", [value, k, a]) => {
            let (value, k, a) = (run.real(value)?, run.real(k)?, run.real(a)?);
            Ok(V::Double(value.powf(a) / (k.powf(a) + value.powf(a))))
        }
        ("randomScore", [seed, field]) => {
            let seed = run.int(seed)?;
            let V::Doc(field) = field else {
                return fail(ARGUMENT, "[randomScore] needs a seed and a field");
            };
            let value = run.value(*field, 0)?;
            let value = run.show(&value)?;
            #[allow(clippy::as_conversions)]
            let hash = murmur3(value.as_bytes(), mix(seed as u32));
            Ok(V::Double(f64::from(hash & 0x00FF_FFFF) / 16_777_216.0))
        }
        ("cosineSimilarity", [a, b, rest @ ..]) => {
            let (a, b) = vectors(run, a, b)?;
            if a.iter().all(|n| *n == 0.0) {
                return fail(
                    ARGUMENT,
                    "zero vector is not supported when space type is [cosinesimil]",
                );
            }
            if rest.is_empty() && b.iter().all(|n| *n == 0.0) {
                return float(f64::NAN);
            }
            let norm = match rest {
                [norm] => vector::single(run.real(norm)?),
                _ => vector::dot(&a, &a),
            };
            float(vector::cosine(&b, &a, norm))
        }
        (_, [a, b]) => {
            let (a, b) = vectors(run, a, b)?;
            float(match name {
                "dotProduct" | "innerProduct" => f64::from(vector::dot(&a, &b)),
                "l2Squared" => f64::from(vector::l2(&a, &b)),
                "l1Norm" => f64::from(vector::l1(&a, &b)),
                "lInfNorm" => f64::from(vector::linf(&a, &b)),
                _ => f64::from(vector::hamming(&a, &b)),
            })
        }
        _ => fail(UNSUPPORTED, format!("Unknown call [{name}]")),
    }
}

/// OpenSearch computes with single precision here.
fn float(n: f64) -> Result {
    Ok(V::Float(vector::single(n)))
}

fn vectors(run: &mut Run, a: &V, b: &V) -> Result<(Vec<f32>, Vec<f32>)> {
    let mut vector = |of: &V| {
        // Reads the numbers in place, since vectors can be long and scripts run for each row.
        let items = match of {
            V::Ref(number) => match run.object(*number) {
                Object::List(items, _) => items,
                _ => return fail(ARGUMENT, "a vector needs to be a list of numbers"),
            },
            V::Null => return null("the vector"),
            of => &run.items(of)?,
        };
        let numbers: Result<Vec<f32>> = items
            .iter()
            .map(|item| run.real(item).map(vector::single))
            .collect();
        numbers
    };
    let (query, own) = (vector(a)?, vector(b)?);
    if own.is_empty() && matches!(b, V::Doc(_)) {
        return fail(
            super::value::STATE,
            "One of the document doesn't have a value for the vector field. This can be avoided by \
             checking if a document has a value for the field or not by doc[<field>].size() == 0 ? \
             0 : {your script}",
        );
    }
    if query.len() != own.len() {
        return fail(
            ARGUMENT,
            format!(
                "query vector dimension mismatch. Expected: {}, Given: {}",
                own.len(),
                query.len()
            ),
        );
    }
    run.charge(query.len())?;
    Ok((query, own))
}

/// `BitMixer.mix32`
fn mix(n: u32) -> u32 {
    let n = (n ^ (n >> 16)).wrapping_mul(0x85eb_ca6b);
    let n = (n ^ (n >> 13)).wrapping_mul(0xc2b2_ae35);
    n ^ (n >> 16)
}

/// `StringHelper.murmurhash3_x86_32`
fn murmur3(bytes: &[u8], seed: u32) -> u32 {
    let scrambled = |k: u32| {
        k.wrapping_mul(0xcc9e_2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593)
    };
    let mut hash = seed;
    let mut chunks = bytes.chunks_exact(4);
    for chunk in &mut chunks {
        let k = chunk.iter().rev().fold(0, |k, b| k << 8 | u32::from(*b));
        hash = (hash ^ scrambled(k))
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64);
    }
    let rest = chunks.remainder();
    if !rest.is_empty() {
        hash ^= scrambled(rest.iter().rev().fold(0, |k, b| k << 8 | u32::from(*b)));
    }
    hash ^= u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    hash = (hash ^ (hash >> 16)).wrapping_mul(0x85eb_ca6b);
    hash = (hash ^ (hash >> 13)).wrapping_mul(0xc2b2_ae35);
    hash ^ (hash >> 16)
}
