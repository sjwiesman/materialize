// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What the operator of the gateway decides.
//!
//! None of this is required. Without a config every input of the runtime is an index of the same
//! name, whose mapping follows from the types of its columns.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Passwords by user name, for HTTP basic authentication.
    #[serde(default)]
    pub users: BTreeMap<String, String>,
    /// Serves whoever can reach the port. Without this there must be a user.
    #[serde(default)]
    pub allow_anonymous: bool,
    /// Changes to the index of each input, by input name.
    #[serde(default)]
    pub indexes: BTreeMap<String, IndexConfig>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexConfig {
    /// The name of the index, if not that of the input.
    pub name: Option<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
    /// The columns whose values, with colons between them, make the `_id` of a document. Together
    /// they must be unique. The default is the smallest key that Materialize knows of.
    pub id: Option<Vec<String>>,
    /// About how many documents there will be, which is a million by default. With many more than
    /// this, changes take longer to show up. With many fewer, searches are slower than they could be.
    pub expected_documents: Option<u64>,
    #[serde(default)]
    pub mappings: Mappings,
    #[serde(default)]
    pub settings: Settings,
}

/// The settings of an index that say how to read and score text.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// Analyzers, normalizers and what they consist of.
    pub analysis: Option<Json>,
    /// Similarities by name, of which `default` is for fields that name none.
    #[serde(default)]
    pub similarity: BTreeMap<String, Similarity>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Similarity {
    /// `BM25` or `boolean`.
    #[serde(rename = "type")]
    pub typ: String,
    pub k1: Option<f64>,
    pub b: Option<f64>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mappings {
    /// Whether columns without a property here get a type from their SQL type. Those that do not are
    /// only in `_source`.
    pub dynamic: Option<bool>,
    #[serde(default)]
    pub properties: BTreeMap<String, Property>,
}

/// A field as in a mapping of OpenSearch.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Property {
    #[serde(rename = "type")]
    pub typ: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, Property>,
    #[serde(default)]
    pub fields: BTreeMap<String, Property>,
    pub index: Option<bool>,
    pub analyzer: Option<String>,
    pub search_analyzer: Option<String>,
    pub search_quote_analyzer: Option<String>,
    pub normalizer: Option<String>,
    pub ignore_above: Option<usize>,
    /// With `freqs` or `docs`, a text field takes less memory and cannot match phrases.
    pub index_options: Option<String>,
    /// With positions and offsets, the `fvh` highlighter accepts a field. It reads the source.
    pub term_vector: Option<String>,
    pub position_increment_gap: Option<u32>,
    pub norms: Option<bool>,
    pub similarity: Option<String>,
    /// Whether one can aggregate by the words of a text field.
    pub fielddata: Option<bool>,
    pub doc_values: Option<bool>,
    /// Every field can be fetched, so this changes nothing.
    pub store: Option<bool>,
    pub null_value: Option<Json>,
    /// Other fields of the mapping that get the values of this one too.
    #[serde(default)]
    pub copy_to: Names,
    pub scaling_factor: Option<f64>,
    /// The field that an `alias` stands for.
    pub path: Option<String>,
    /// The value of a `constant_keyword`.
    pub value: Option<String>,
    /// The names of children by that of their parent, for a `join`.
    #[serde(default)]
    pub relations: BTreeMap<String, Names>,
    pub positive_score_impact: Option<bool>,
    pub max_shingle_size: Option<usize>,
    pub dimension: Option<usize>,
    pub space_type: Option<String>,
}

/// One name or a list of them.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(from = "OneOrMany", into = "OneOrMany")]
pub struct Names(pub Vec<String>);

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum OneOrMany {
    One(String),
    Many(Vec<String>),
}

impl From<OneOrMany> for Names {
    fn from(names: OneOrMany) -> Self {
        match names {
            OneOrMany::One(name) => Names(vec![name]),
            OneOrMany::Many(names) => Names(names),
        }
    }
}

impl From<Names> for OneOrMany {
    fn from(Names(mut names): Names) -> Self {
        match (names.pop(), names.is_empty()) {
            (Some(name), true) => OneOrMany::One(name),
            (last, _) => {
                names.extend(last);
                OneOrMany::Many(names)
            }
        }
    }
}
