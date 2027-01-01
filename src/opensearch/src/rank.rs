// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Measures of how good the hits of a search are, given what someone thinks of the documents.

use std::collections::BTreeMap;

use serde_json::{Map, Value as Json, json};

use crate::error::{Error, Result};
use crate::query::{Object, count, flag, known, object, single, text};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Measure {
    Precision { ignore_unrated: bool },
    Recall,
    ReciprocalRank,
    Gain { normalize: bool },
    ExpectedRank { greatest: u32 },
}

/// A measure of the first hits of a search.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Metric {
    measure: Measure,
    /// How many hits to look at.
    pub k: usize,
    /// From what rating on a document is relevant.
    relevant: u32,
    /// What to take documents without a rating for.
    unknown: Option<u32>,
}

/// Ratings by index and `_id`.
pub type Ratings = BTreeMap<(String, String), u32>;

fn rating(json: &Json, what: &str) -> Result<u32> {
    let rating = u32::try_from(count(json, what)?);
    rating.map_err(|_| Error::illegal(format!("[{what}] is too large")))
}

fn power(rating: u32) -> f64 {
    2f64.powi(i32::try_from(rating).unwrap_or(i32::MAX))
}

impl Metric {
    pub fn parse(json: &Json) -> Result<Self> {
        let (kind, body) = single(json, "metric")?;
        let options = object(body, kind)?;
        let keys: &[&str] = match kind {
            "precision" => &["k", "relevant_rating_threshold", "ignore_unlabeled"],
            "recall" | "mean_reciprocal_rank" => &["k", "relevant_rating_threshold"],
            "dcg" => &["k", "normalize", "unknown_doc_rating"],
            "expected_reciprocal_rank" => &["k", "maximum_relevance", "unknown_doc_rating"],
            _ => return Err(Error::parsing(format!("unknown metric [{kind}]"))),
        };
        known(options, kind, keys)?;
        let given = |key: &str| options.get(key).map(|x| rating(x, key)).transpose();
        let truth = |key: &str| options.get(key).map_or(Ok(false), |x| flag(x, key));
        let k = options.get("k").map_or(Ok(10), |k| count(k, "k"))?;
        if k == 0 {
            return Err(Error::illegal("[k] must be greater than 0"));
        }
        Ok(Metric {
            k,
            relevant: given("relevant_rating_threshold")?.unwrap_or(1),
            unknown: given("unknown_doc_rating")?,
            measure: match kind {
                "precision" => Measure::Precision {
                    ignore_unrated: truth("ignore_unlabeled")?,
                },
                "recall" => Measure::Recall,
                "mean_reciprocal_rank" => Measure::ReciprocalRank,
                "dcg" => Measure::Gain {
                    normalize: truth("normalize")?,
                },
                _ => Measure::ExpectedRank {
                    greatest: given("maximum_relevance")?
                        .ok_or_else(|| Error::parsing("[maximum_relevance] is required"))?,
                },
            },
        })
    }

    /// What this says about the hits of one search, and the result as a response has it.
    pub fn evaluate(&self, hits: &[Json], ratings: &Ratings) -> (f64, Json) {
        let key = |hit: &Json| {
            let part = |key: &str| hit[key].as_str().unwrap_or_default().to_string();
            (part("_index"), part("_id"))
        };
        let hits = &hits[..hits.len().min(self.k)];
        let found: Vec<_> = hits
            .iter()
            .map(|hit| ratings.get(&key(hit)).copied())
            .collect();
        let unrated = hits
            .iter()
            .zip(&found)
            .filter(|(_, rating)| rating.is_none());
        let unrated: Vec<_> = unrated
            .map(|(hit, _)| json!({"_index": hit["_index"], "_id": hit["_id"]}))
            .collect();
        #[allow(clippy::as_conversions)]
        let ratio = |a: usize, b: usize| if b == 0 { 0.0 } else { a as f64 / b as f64 };
        let relevant = |rating: &&Option<u32>| rating.is_some_and(|x| x >= self.relevant);
        let gains: Vec<_> = found.iter().map(|rating| rating.or(self.unknown)).collect();
        let (score, name, details) = match self.measure {
            Measure::Precision { ignore_unrated } => {
                let good = found.iter().filter(relevant).count();
                let all = match ignore_unrated {
                    true => found.iter().flatten().count(),
                    false => found.len(),
                };
                let details = json!({"relevant_docs_retrieved": good, "docs_retrieved": all});
                (ratio(good, all), "precision", details)
            }
            Measure::Recall => {
                let good = found.iter().filter(relevant).count();
                let all = ratings.values().filter(|x| **x >= self.relevant).count();
                let details = json!({"relevant_docs_retrieved": good, "relevant_docs": all});
                (ratio(good, all), "recall", details)
            }
            Measure::ReciprocalRank => {
                let first = found.iter().position(|rating| relevant(&rating));
                let first = first.map(|i| i + 1);
                let score = first.map_or(0.0, |first| ratio(1, first));
                let details = json!({"first_relevant": first.map_or(json!(-1), |x| json!(x))});
                (score, "mean_reciprocal_rank", details)
            }
            Measure::Gain { normalize } => {
                let gain = gain(gains.iter().copied());
                let mut details = json!({"dcg": gain});
                let mut score = gain;
                if normalize {
                    let mut best: Vec<_> = ratings.values().copied().collect();
                    best.sort_by(|a, b| b.cmp(a));
                    let best = best.into_iter().take(found.len()).map(Some);
                    let ideal = self::gain(best);
                    score = if ideal == 0.0 { 0.0 } else { gain / ideal };
                    details["ideal_dcg"] = json!(ideal);
                    details["normalized_dcg"] = json!(score);
                }
                details["unrated_docs"] = json!(unrated.len());
                (score, "dcg", details)
            }
            Measure::ExpectedRank { greatest } => {
                let mut going_on = 1.0;
                let mut score = 0.0;
                for (rank, rating) in (1u32..).zip(&gains) {
                    if let Some(rating) = rating {
                        let stops = (power(*rating) - 1.0) / power(greatest);
                        score += going_on * stops / f64::from(rank);
                        going_on *= 1.0 - stops;
                    }
                }
                let details = json!({"unrated_docs": unrated.len()});
                (score, "expected_reciprocal_rank", details)
            }
        };
        let rated = hits.iter().zip(&found).map(|(hit, rating)| {
            let mut hit = hit.clone();
            if let Some(hit) = hit.as_object_mut() {
                hit.retain(|key, _| {
                    ["_index", "_id", "_score", "fields", "sort"].contains(&key.as_str())
                });
            }
            json!({"hit": hit, "rating": rating})
        });
        let result = json!({
            "metric_score": score,
            "unrated_docs": unrated,
            "hits": rated.collect::<Vec<_>>(),
            "metric_details": {name: details},
        });
        (score, result)
    }
}

fn gain(ratings: impl Iterator<Item = Option<u32>>) -> f64 {
    let ranked = (1u32..).zip(ratings);
    let gains = ranked.map(|(rank, rating)| match rating {
        Some(rating) => (power(rating) - 1.0) / (f64::from(rank) + 1.0).log2(),
        None => 0.0,
    });
    gains.sum()
}

/// A search whose hits have ratings.
#[derive(Debug)]
pub struct Rated {
    pub id: String,
    pub body: Object,
    pub ratings: Ratings,
}

/// Reads the body of a request.
pub fn parse(body: &Object) -> Result<(Metric, Vec<Rated>)> {
    let keys = ["requests", "metric", "templates", "max_concurrent_searches"];
    known(body, "rank_eval", &keys)?;
    let metric = body.get("metric");
    let metric = metric.ok_or_else(|| Error::parsing("[rank_eval] needs a [metric]"))?;
    let metric = Metric::parse(metric)?;
    let list = |options: &Object, key: &str| {
        options
            .get(key)
            .map_or(vec![], |list| crate::query::many(list).to_vec())
    };
    let mut templates = BTreeMap::new();
    for json in list(body, "templates") {
        let options = object(&json, "templates")?;
        known(options, "templates", &["id", "template"])?;
        let id = text(options.get("id").unwrap_or(&Json::Null), "id")?;
        let template = options.get("template").cloned().unwrap_or(json!({}));
        templates.insert(id, template);
    }
    let mut requests = vec![];
    for json in list(body, "requests") {
        let options = object(&json, "requests")?;
        let keys = [
            "id",
            "request",
            "ratings",
            "template_id",
            "params",
            "summary_fields",
        ];
        known(options, "requests", &keys)?;
        if options.contains_key("summary_fields") {
            return Err(Error::unsupported("[summary_fields]"));
        }
        let id = text(options.get("id").unwrap_or(&Json::Null), "id")?;
        let mut body = match (options.get("request"), options.get("template_id")) {
            (Some(request), None) => object(request, "request")?.clone(),
            (None, Some(name)) => {
                let name = text(name, "template_id")?;
                let template = templates
                    .get(&name)
                    .ok_or_else(|| Error::illegal(format!("There is no template [{name}]")))?;
                let mut template = object(template, "template")?.clone();
                let params = options.get("params").cloned().unwrap_or(json!({}));
                template.insert("params".into(), params);
                object(&crate::template::render(&template)?, "template")?.clone()
            }
            _ => {
                return Err(Error::illegal(
                    "Either the request or a template id must be provided",
                ));
            }
        };
        for key in [
            "aggs",
            "aggregations",
            "suggest",
            "highlight",
            "explain",
            "profile",
        ] {
            if body.contains_key(key) {
                return Err(Error::illegal(format!(
                    "Query in rated requests should not contain [{key}]."
                )));
            }
        }
        body.insert("size".into(), json!(metric.k));
        let mut ratings = Ratings::new();
        for json in list(options, "ratings") {
            let options = object(&json, "ratings")?;
            known(options, "ratings", &["_index", "_id", "rating"])?;
            let get = |key: &str| text(options.get(key).unwrap_or(&Json::Null), key);
            let of = rating(options.get("rating").unwrap_or(&Json::Null), "rating")?;
            if ratings.insert((get("_index")?, get("_id")?), of).is_some() {
                return Err(Error::illegal("Found duplicate rated document key"));
            }
        }
        requests.push(Rated { id, body, ratings });
    }
    if requests.is_empty() {
        return Err(Error::illegal(
            "Cannot evaluate ranking if no search requests are provided.",
        ));
    }
    Ok((metric, requests))
}

/// The response for the results of each request.
pub fn respond(metric: &Metric, results: Vec<(Rated, Result<Vec<Json>>)>) -> Json {
    let mut details = Map::new();
    let mut failures = Map::new();
    let mut scores = vec![];
    for (rated, hits) in results {
        match hits {
            Ok(hits) => {
                let (score, result) = metric.evaluate(&hits, &rated.ratings);
                scores.push(score);
                details.insert(rated.id, result);
            }
            Err(e) => {
                failures.insert(rated.id, json!({"error": e.body()["error"]}));
            }
        }
    }
    #[allow(clippy::as_conversions)]
    let count = scores.len().max(1) as f64;
    json!({
        "metric_score": scores.iter().sum::<f64>() / count,
        "details": details,
        "failures": failures,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The scores are those of OpenSearch 3.10.1 for the same ratings.
    #[mz_ore::test]
    fn metrics_agree_with_opensearch() {
        let hits: Vec<_> = ["0", "1", "3"]
            .iter()
            .map(|id| json!({"_index": "x", "_id": id}))
            .collect();
        let ratings = [("0", 1), ("1", 3), ("5", 2)];
        let ratings = ratings.map(|(id, x)| (("x".to_string(), id.to_string()), x));
        let ratings = Ratings::from(ratings);
        for (metric, expected) in [
            (json!({"precision": {"k": 3}}), 0.6666666666666666),
            (json!({"recall": {"k": 3}}), 0.6666666666666666),
            (json!({"mean_reciprocal_rank": {}}), 1.0),
            (json!({"dcg": {"k": 4}}), 5.4165082750002025),
            (json!({"dcg": {"normalize": true}}), 0.5766666455144387),
            (
                json!({"expected_reciprocal_rank": {"maximum_relevance": 3}}),
                0.5078125,
            ),
        ] {
            let (score, _) = Metric::parse(&metric).unwrap().evaluate(&hits, &ratings);
            assert!((score - expected).abs() < 1e-12, "{metric}: {score}");
        }
    }
}
