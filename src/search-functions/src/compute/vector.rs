// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! How far apart vectors are, in the precision that OpenSearch has.

use super::Space;

#[allow(clippy::as_conversions)]
pub fn single(n: f64) -> f32 {
    n as f32
}

pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(a, b)| a * b).sum()
}

/// The square of the distance.
pub fn l2(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(a, b)| (a - b) * (a - b)).sum()
}

pub fn l1(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(a, b)| (a - b).abs()).sum()
}

pub fn linf(a: &[f32], b: &[f32]) -> f32 {
    a.iter()
        .zip(b)
        .map(|(a, b)| (a - b).abs())
        .fold(0.0, f32::max)
}

/// The number of bits that differ if the numbers are bytes.
pub fn hamming(a: &[f32], b: &[f32]) -> u32 {
    #[allow(clippy::as_conversions)]
    let byte = |n: &f32| *n as i8;
    let different = a
        .iter()
        .zip(b)
        .map(|(a, b)| (byte(a) ^ byte(b)).count_ones());
    different.sum()
}

/// `norm` is the square of the length of `b`. 0 if either vector has no length.
pub fn cosine(a: &[f32], b: &[f32], norm: f32) -> f64 {
    let norms = f64::from(norm) * f64::from(dot(a, a));
    if norms == 0.0 {
        return 0.0;
    }
    f64::from(dot(a, b)) / norms.sqrt()
}

pub fn check(query: &[f32], space: Space) -> Result<(), String> {
    if query.is_empty() {
        return Err("the query vector is empty".to_owned());
    }
    if space == Space::Cosine && query.iter().all(|n| *n == 0.0) {
        return Err(
            "the query vector is zero, which cosine similarity does not support".to_owned(),
        );
    }
    Ok(())
}

/// 0 for a document without a vector.
pub fn score(query: &[f32], own: &[f64], space: Space) -> f64 {
    if own.is_empty() {
        return 0.0;
    }
    let own: Vec<f32> = own.iter().copied().map(single).collect();
    if own.len() != query.len() {
        return f64::NAN;
    }
    let closeness = |distance: f64| 1.0 / (1.0 + distance);
    let score = match space {
        Space::L2 => closeness(f64::from(l2(query, &own))),
        Space::L1 => closeness(f64::from(l1(query, &own))),
        Space::Linf => closeness(f64::from(linf(query, &own))),
        Space::Hamming => closeness(f64::from(hamming(query, &own))),
        Space::Cosine => (1.0 + cosine(query, &own, dot(&own, &own))) / 2.0,
        Space::InnerProduct => match f64::from(dot(query, &own)) {
            dot if dot >= 0.0 => 1.0 + dot,
            dot => closeness(-dot),
        },
    };
    f64::from(single(score))
}
