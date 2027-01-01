// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Quantiles of values that are sorted, distinct and have a count.
//!
//! They are what a t-digest gives as long as it keeps each value by itself. OpenSearch combines
//! values when there are many, and then is less exact than this.

use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

use serde::{Deserialize, Serialize};

use crate::cache::Cache;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Digest {
    /// Percents from 0 to 100.
    Percentiles(Vec<f64>),
    PercentileRanks(Vec<f64>),
    MedianAbsoluteDeviation,
    /// The least value, mean and greatest value of each of at most this many clusters.
    Clusters(usize),
}

fn total(values: &[(f64, i64)]) -> i64 {
    let counts = values.iter().map(|(_, count)| (*count).max(0));
    counts.fold(0, i64::saturating_add)
}

#[allow(clippy::as_conversions)]
fn float(n: i64) -> f64 {
    n as f64
}

/// The value at a rank from 0 to 1. NaN if there are no values.
fn quantile(values: &[(f64, i64)], rank: f64) -> f64 {
    let index = rank * float(total(values));
    let mut before = 0;
    let mut last = f64::NAN;
    for (value, count) in values.iter().filter(|(_, count)| *count > 0) {
        before = count.saturating_add(before);
        last = *value;
        if index < float(before) {
            break;
        }
    }
    last
}

pub fn percentiles(values: &[(f64, i64)], percents: &[f64]) -> Vec<f64> {
    let ranks = percents.iter().map(|percent| percent / 100.0);
    ranks.map(|rank| quantile(values, rank)).collect()
}

/// The percentage of values below each number, where a value that is equal counts half.
pub fn percentile_ranks(values: &[(f64, i64)], at: &[f64]) -> Vec<f64> {
    let total = float(total(values));
    let rank = |at: &f64| {
        let mut below = 0.0;
        for (value, count) in values.iter().filter(|(_, count)| *count > 0) {
            if value < at {
                below += float(*count);
            } else if value == at {
                below += float(*count) / 2.0;
            }
        }
        below / total * 100.0
    };
    at.iter().map(rank).collect()
}

pub fn median_absolute_deviation(values: &[(f64, i64)]) -> f64 {
    let median = quantile(values, 0.5);
    let mut deviations: Vec<_> = values
        .iter()
        .map(|(value, count)| ((median - value).abs(), *count))
        .collect();
    deviations.sort_by(|(a, _), (b, _)| a.total_cmp(b));
    quantile(&deviations, 0.5)
}

/// Merges the two neighbors whose means are closest until there are few enough.
pub fn clusters(values: &[(f64, i64)], most: usize) -> Vec<f64> {
    struct Cluster {
        low: f64,
        sum: f64,
        count: f64,
        high: f64,
        /// The positions of the clusters before and after this one.
        before: usize,
        after: usize,
        /// How often this changed, or nothing once it is part of another.
        version: Option<usize>,
    }
    let values: Vec<_> = values.iter().filter(|(_, count)| *count > 0).collect();
    let end = values.len();
    let clusters = values.iter().enumerate();
    let clusters = clusters.map(|(i, (value, count))| Cluster {
        low: *value,
        sum: value * float(*count),
        count: float(*count),
        high: *value,
        before: i.checked_sub(1).unwrap_or(end),
        after: i + 1,
        version: Some(0),
    });
    let mut clusters: Vec<_> = clusters.collect();
    let mean = |cluster: &Cluster| cluster.sum / cluster.count;
    // Positive floats have the same order as their bits.
    let gap = |a: &Cluster, b: &Cluster| (mean(b) - mean(a)).max(0.0).to_bits();
    let pair = |clusters: &[Cluster], a: usize| {
        let b = clusters[a].after;
        let versions = (clusters[a].version, clusters.get(b)?.version);
        Some(Reverse((gap(&clusters[a], &clusters[b]), a, versions)))
    };
    let mut pairs: BinaryHeap<_> = (0..end).filter_map(|a| pair(&clusters, a)).collect();
    let mut left = end;
    while left > most.max(1) {
        let Some(Reverse((_, a, versions))) = pairs.pop() else {
            break;
        };
        let b = clusters[a].after;
        if b >= end || clusters[a].version.is_none() {
            continue;
        }
        if versions != (clusters[a].version, clusters[b].version) {
            continue;
        }
        let (sum, count) = (clusters[b].sum, clusters[b].count);
        let (high, after) = (clusters[b].high, clusters[b].after);
        clusters[b].version = None;
        let merged = &mut clusters[a];
        merged.sum += sum;
        merged.count += count;
        merged.high = high;
        merged.after = after;
        merged.version = merged.version.map(|version| version + 1);
        let before = merged.before;
        if after < end {
            clusters[after].before = a;
        }
        pairs.extend(pair(&clusters, a));
        if before < end {
            pairs.extend(pair(&clusters, before));
        }
        left -= 1;
    }
    let clusters = clusters.iter().filter(|cluster| cluster.version.is_some());
    clusters
        .flat_map(|cluster| [cluster.low, mean(cluster), cluster.high])
        .collect()
}

thread_local! {
    static DIGESTS: RefCell<Cache<Option<Digest>>> = const { RefCell::new(Cache::new()) };
}

/// Evaluates a [`Digest`] as JSON. Empty if that is not valid.
pub fn digest(code: &[u8], values: &[(f64, i64)]) -> Vec<f64> {
    let digest = DIGESTS.with_borrow_mut(|digests| {
        digests.get(code, |code| (serde_json::from_slice(code).ok(), code.len()))
    });
    match &*digest {
        Some(Digest::Percentiles(percents)) => percentiles(values, percents),
        Some(Digest::PercentileRanks(at)) => percentile_ranks(values, at),
        Some(Digest::MedianAbsoluteDeviation) => vec![median_absolute_deviation(values)],
        Some(Digest::Clusters(most)) => clusters(values, *most),
        None => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn digests_have_the_values_of_opensearch() {
        let values = [(1.0, 2), (3.0, 1), (10.0, 1)];
        assert_eq!(
            percentiles(&values, &[0.0, 50.0, 75.0, 100.0]),
            [1.0, 3.0, 10.0, 10.0]
        );
        assert_eq!(
            percentile_ranks(&values, &[0.0, 1.0, 3.0, 99.0]),
            [0.0, 25.0, 62.5, 100.0]
        );
        assert_eq!(median_absolute_deviation(&values), 2.0);
        assert!(percentiles(&[], &[50.0]).iter().all(|n| n.is_nan()));
    }

    #[mz_ore::test]
    fn clusters_merge_what_is_closest() {
        let values = [(1.0, 1), (2.0, 1), (10.0, 1), (12.0, 1)];
        assert_eq!(clusters(&values, 2), [1.0, 1.5, 2.0, 10.0, 11.0, 12.0]);
        assert_eq!(digest(b"garbage", &values), [0.0; 0]);
    }
}
