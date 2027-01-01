// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! How the rows of a collection become documents.
//!
//! A document's `_source` is the whole row as JSON. This decides what else the index holds, which is
//! what one can search, filter, sort and aggregate by. The SQL type of a column says what it is for:
//!
//! | SQL | OpenSearch |
//! |---|---|
//! | `text` | `text`, to search for words, and a `keyword` below it for the exact value |
//! | `varchar`, `char`, `uuid`, `text` in the `_id`, and types without a counterpart | `keyword` |
//! | integers | `short`, `integer`, `long` |
//! | `real`, `double precision`, `numeric` | `float`, `double` |
//! | `boolean`, `date` and timestamps | `boolean`, `date` |
//! | `jsonb`, `map`, records | `flat_object`, whose every scalar is a keyword |
//! | arrays and lists | as their elements, since any field can have many values |
//! | `bytea` | nothing |
//!
//! So a view that casts a column to `varchar` makes it an attribute. A config can also give any
//! column, or any path into a `jsonb` one, a type of its own.

use std::collections::BTreeMap;

use anyhow::{Context, anyhow, bail};
use mz_ddir_client::{Bounds, Extract, InputDesc, Values};
use mz_text_analysis::{Analyzer, Definitions};
use serde_json::{Value as Json, json};

use crate::config::{IndexConfig, Names, Property, Settings, Similarity};

/// What OpenSearch gives the `keyword` below a `text` field that it finds by itself.
const DYNAMIC_IGNORE_ABOVE: usize = 256;

const EXPECTED_DOCUMENTS: u64 = 1_000_000;

/// The logarithm of the number of parts that a search divides the documents into.
pub const GROUP_BITS: u32 = 8;

/// The logarithm of a number of blocks with about 256 documents each.
///
/// A change to a document rewrites a block of each of its terms, so large blocks make changes slow.
/// Searches go over all blocks of a term, so small ones make searches slow.
fn block_bits(documents: u64) -> u32 {
    (documents / 256)
        .max(1)
        .next_power_of_two()
        .ilog2()
        .clamp(8, 16)
}

#[derive(Clone, Debug, PartialEq)]
pub enum FieldType {
    Text(Text),
    Keyword(Keyword),
    /// The name says which of the types with this representation it is.
    Long(&'static str),
    /// What is 2^63 less than the values.
    Unsigned,
    Double {
        name: &'static str,
        scale: Option<f64>,
    },
    Boolean,
    Date,
    FlatObject,
    Vector {
        dimension: usize,
        space: Space,
    },
    Range(Bounds, &'static str),
    /// Two numbers for each point, the latitude first unless it is cartesian.
    Point {
        cartesian: bool,
    },
    Shape {
        cartesian: bool,
    },
    /// Whether more is better.
    RankFeature(bool),
    /// The names of features. Their numbers are in another field.
    RankFeatures(bool),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Text {
    pub analyzer: Analyzer,
    /// For queries.
    pub search: Analyzer,
    /// For phrases in queries.
    pub quote: Analyzer,
    pub positions: bool,
    /// How far apart the words of two values are.
    pub gap: u32,
    pub scoring: Scoring,
    pub fielddata: bool,
    /// Whether the mapping asks for term vectors with positions and offsets.
    pub vectors: bool,
    /// Whether two tokens can have the same position.
    pub overlaps: bool,
}

impl Text {
    /// Whether the documents have exactly one token at each position, and a gap between values, so
    /// that the terms of a phrase come right after each other.
    pub fn is_simple(&self) -> bool {
        self.positions && !self.overlaps && self.gap > 0
    }
}

impl FieldType {
    pub fn normalizer(&self) -> Option<&Analyzer> {
        match self {
            FieldType::Keyword(keyword) => keyword.normalizer.as_ref(),
            _ => None,
        }
    }
}

/// How occurrences of a word become a score.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Scoring {
    Bm25 {
        k1: f64,
        b: f64,
        norms: bool,
    },
    /// Any occurrence counts the same.
    Boolean,
}

impl Default for Scoring {
    fn default() -> Self {
        Scoring::Bm25 {
            k1: 1.2,
            b: 0.75,
            norms: true,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Keyword {
    pub ignore_above: Option<usize>,
    pub normalizer: Option<Analyzer>,
    pub kind: KeywordKind,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum KeywordKind {
    #[default]
    Plain,
    Wildcard,
    /// Terms are 32 hexadecimal digits.
    Ip,
    /// Every document has this value.
    Constant(String),
    /// The name of a relation, with the names of the children by that of their parent.
    Join(BTreeMap<String, Vec<String>>),
    JoinParent,
    Completion,
}

impl KeywordKind {
    /// Whether OpenSearch scores terms by how rare they are, which it only does for some.
    pub fn is_scored(&self) -> bool {
        matches!(self, Self::Join(_) | Self::Completion)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Space {
    L2,
    Cosine,
    InnerProduct,
}

/// Something to search, filter, sort or aggregate by.
#[derive(Clone, Debug, PartialEq)]
pub struct Field {
    /// The path that queries use.
    pub name: String,
    /// Where its values are in the row. The first differs from the name for a field below another,
    /// and the rest are of fields that are copied to this one.
    pub paths: Vec<String>,
    pub typ: FieldType,
    /// The nested documents that have it, by their number plus one, or 0 for the document itself.
    pub scope: usize,
    pub null: Option<Json>,
    /// Counts the tokens of values that are text.
    pub counts: Option<Analyzer>,
    /// Whether queries can look for its values.
    pub indexed: bool,
    /// Whether one can sort and aggregate by it.
    pub doc_values: bool,
    /// Only for other fields to use, and not in the mapping.
    pub hidden: bool,
}

impl Field {
    /// Where its values are in the source of a document.
    pub fn path(&self) -> &str {
        &self.paths[0]
    }

    /// Whether the values are text, so that one can look for a part of it.
    pub fn has_terms(&self) -> bool {
        use FieldType::*;
        matches!(self.typ, Text(_) | Keyword(_) | FlatObject)
    }

    /// Whether the index has the documents with each value.
    pub fn has_postings(&self) -> bool {
        // OpenSearch scores these like words.
        let others = matches!(self.typ, FieldType::Boolean | FieldType::RankFeatures(_));
        self.indexed && (self.has_terms() || others)
    }

    /// Whether the index has the values of each document.
    pub fn has_column(&self) -> bool {
        match &self.typ {
            FieldType::FlatObject => false,
            FieldType::Text(text) => text.positions || text.fielddata,
            _ => true,
        }
    }

    /// Whether one can sort and aggregate by the field.
    pub fn has_doc_values(&self) -> bool {
        match &self.typ {
            FieldType::Text(text) => text.fielddata,
            FieldType::Vector { .. } | FieldType::Shape { .. } | FieldType::FlatObject => false,
            FieldType::RankFeature(_) | FieldType::RankFeatures(_) | FieldType::Range(..) => false,
            _ => self.doc_values,
        }
    }

    /// What the host makes of the values.
    pub fn extract(&self) -> Extract {
        let terms = |keyword: &Keyword| Values::Terms {
            normalizer: keyword.normalizer.as_ref().map(|n| n.definition()),
            limit: keyword.ignore_above,
            paths: false,
        };
        let values = match &self.typ {
            FieldType::Text(text) => Values::Tokens {
                analyzer: text.analyzer.definition(),
            },
            FieldType::Keyword(keyword) => match keyword.kind {
                KeywordKind::Ip => Values::Ips,
                KeywordKind::Join(_) => Values::JoinName,
                KeywordKind::Completion => Values::Completions {
                    analyzer: keyword.normalizer.as_ref().expect("has one").definition(),
                },
                KeywordKind::JoinParent => Values::JoinParent,
                _ => terms(keyword),
            },
            FieldType::FlatObject => Values::Terms {
                normalizer: None,
                limit: None,
                paths: true,
            },
            FieldType::Long(_) | FieldType::Boolean => match &self.counts {
                Some(analyzer) => Values::Counts {
                    analyzer: analyzer.definition(),
                },
                None => Values::Longs,
            },
            FieldType::Unsigned => Values::Unsigned,
            FieldType::Double { scale, .. } => Values::Doubles { scale: *scale },
            FieldType::Vector { .. } | FieldType::RankFeature(_) => Values::Doubles { scale: None },
            FieldType::Date => Values::Dates,
            FieldType::Range(bounds, _) => Values::Ranges(*bounds),
            FieldType::Point { cartesian } => Values::Points {
                cartesian: *cartesian,
            },
            FieldType::Shape { .. } => Values::Shapes,
            FieldType::RankFeatures(_) => Values::FeatureNames,
        };
        Extract {
            values,
            nested: None,
            null: self.null.clone(),
        }
    }

    /// The shape of the values in a program.
    pub fn shape(&self) -> &'static str {
        match self.typ {
            FieldType::Text(_)
            | FieldType::Keyword(_)
            | FieldType::FlatObject
            | FieldType::Shape { .. }
            | FieldType::RankFeatures(_)
            | FieldType::Range(Bounds::Ips, _) => "List(List(int))",
            FieldType::Long(_)
            | FieldType::Unsigned
            | FieldType::Boolean
            | FieldType::Date
            | FieldType::Range(Bounds::Longs | Bounds::Dates, _) => "List(int)",
            FieldType::Double { .. }
            | FieldType::Vector { .. }
            | FieldType::Point { .. }
            | FieldType::RankFeature(_)
            | FieldType::Range(Bounds::Doubles, _) => "List(float)",
        }
    }

    /// What OpenSearch calls the type.
    pub fn type_name(&self) -> &'static str {
        match &self.typ {
            FieldType::Text(_) => "text",
            FieldType::Keyword(keyword) => match keyword.kind {
                KeywordKind::Plain | KeywordKind::JoinParent => "keyword",
                KeywordKind::Wildcard => "wildcard",
                KeywordKind::Ip => "ip",
                KeywordKind::Constant(_) => "constant_keyword",
                KeywordKind::Join(_) => "join",
                KeywordKind::Completion => "completion",
            },
            FieldType::Long(name) | FieldType::Double { name, .. } | FieldType::Range(_, name) => {
                name
            }
            FieldType::Unsigned => "unsigned_long",
            FieldType::Boolean => "boolean",
            FieldType::Date => "date",
            FieldType::FlatObject => "flat_object",
            FieldType::Vector { .. } => "knn_vector",
            FieldType::Point { cartesian: false } => "geo_point",
            FieldType::Point { cartesian: true } => "xy_point",
            FieldType::Shape { cartesian: false } => "geo_shape",
            FieldType::Shape { cartesian: true } => "xy_shape",
            FieldType::RankFeature(_) => "rank_feature",
            FieldType::RankFeatures(_) => "rank_features",
        }
    }
}

/// Objects inside of documents that match on their own.
#[derive(Clone, Debug, PartialEq)]
pub struct Nested {
    pub path: String,
    /// The scope of the documents around these, as in [`Field::scope`].
    pub parent: usize,
}

/// An index and where its documents come from.
#[derive(Clone, Debug)]
pub struct Index {
    pub name: String,
    pub aliases: Vec<String>,
    /// The input of the runtime.
    pub input: String,
    /// The columns that make the `_id`.
    pub id: Vec<String>,
    pub fields: Vec<Field>,
    /// By path, so a nested document comes after the one around it.
    pub nested: Vec<Nested>,
    /// The names of fields by those that also stand for them.
    pub renamed: BTreeMap<String, String>,
    pub definitions: Definitions,
    mappings: Json,
    /// The columns whose text in `_source` is not yet in the format that OpenSearch has for dates.
    pub times: Vec<String>,
    /// The base two logarithm of the number of blocks that hold the documents.
    block_bits: u32,
}

impl Index {
    pub fn new(input: &str, desc: &InputDesc, config: &IndexConfig) -> Result<Self, anyhow::Error> {
        Self::build(input, desc, config).with_context(|| format!("index of input {input}"))
    }

    fn build(input: &str, desc: &InputDesc, config: &IndexConfig) -> Result<Self, anyhow::Error> {
        let name = config.name.clone().unwrap_or_else(|| input.to_string());
        for name in config.aliases.iter().chain([&name]) {
            let bad =
                |c: char| c.is_uppercase() || c.is_whitespace() || "\\/*?\"<>|,#:".contains(c);
            if name.is_empty() || name.starts_with(['-', '_', '+', '.']) || name.contains(bad) {
                bail!("[{name}] is not a valid name for an index");
            }
        }
        let known = |column: &String| desc.columns.iter().any(|c| c.name == *column);
        let id = match &config.id {
            Some(id) => id.clone(),
            None => {
                let key = desc.keys.iter().filter(|key| !key.is_empty());
                let key = key.min_by_key(|key| key.len()).ok_or_else(|| {
                    anyhow!(
                        "Materialize knows no unique key for it, so the config must say which \
                         columns make the _id"
                    )
                })?;
                let names = key.iter().map(|i| desc.columns[*i].name.clone());
                names.collect()
            }
        };
        if id.is_empty() {
            bail!("the _id needs at least one column");
        }
        if let Some(column) = id.iter().find(|column| !known(column)) {
            bail!("there is no column {column} for the _id");
        }

        let mut properties = BTreeMap::new();
        if config.mappings.dynamic.unwrap_or(true) {
            for column in &desc.columns {
                let in_id = id.contains(&column.name);
                let property = infer(&column.typ, in_id);
                properties.extend(property.map(|property| (column.name.clone(), property)));
            }
        }
        for (name, property) in &config.mappings.properties {
            let alias = matches!(property.typ.as_deref(), Some("alias" | "constant_keyword"));
            // Values that are copied to a field need no column of their own.
            let mut others = config.mappings.properties.values();
            let target = others.any(|property| copies_to(property, name));
            if !known(name) && !alias && !target {
                bail!("the mapping has {name}, which is not a column");
            }
            let column = desc.columns.iter().find(|column| column.name == *name);
            if let Some(column) = column
                && property.typ.as_deref() == Some("nested")
                && column.typ != "jsonb"
            {
                bail!("the nested field [{name}] needs a column of type jsonb");
            }
            properties.insert(name.clone(), property.clone());
        }
        let mut builder = Fields::new(&config.settings, |name| known(&name.to_string()))?;
        for (name, property) in &properties {
            builder.add(name, name, property, 0)?;
        }
        let mappings = json!({ "properties": compact(json!(properties)) });
        let Fields {
            mut fields,
            nested,
            renamed,
            definitions,
            copies,
            ..
        } = builder;
        for (path, target) in copies {
            let field = fields.iter_mut().find(|field| field.name == target);
            let field = field.ok_or_else(|| {
                anyhow!("[copy_to] of [{path}] names [{target}], which the mapping does not have")
            })?;
            field.paths.push(path);
        }
        fields.sort_by(|a, b| a.name.cmp(&b.name));
        if let Some((name, target)) = renamed
            .iter()
            .find(|(_, target)| !fields.iter().any(|field| field.name == **target))
        {
            bail!(
                "Invalid [path] value [{target}] for field alias [{name}]: an alias must refer to an existing field in the mappings."
            );
        }
        let is_time = |typ: &str| typ.starts_with("timestamp");
        let times = desc.columns.iter().filter(|column| is_time(&column.typ));
        Ok(Index {
            name,
            aliases: config.aliases.clone(),
            input: input.into(),
            id,
            fields,
            nested,
            renamed,
            definitions,
            mappings,
            times: times.map(|column| column.name.clone()).collect(),
            block_bits: block_bits(config.expected_documents.unwrap_or(EXPECTED_DOCUMENTS)),
        })
    }

    /// The function from a document to its block.
    pub fn block(&self) -> String {
        format!("shr_b64 {}", 64 - self.block_bits)
    }

    /// The function from a document to its group, which has whole blocks. Searches gather their
    /// hits by group, as only a few of the documents in a block match.
    pub fn group(&self) -> String {
        format!("shr_b64 {}", 64 - GROUP_BITS)
    }

    /// The function from a block to its group.
    pub fn group_of_block(&self) -> String {
        format!("shr_b64 {}", self.block_bits - GROUP_BITS)
    }

    pub fn field(&self, name: &str) -> Option<(usize, &Field)> {
        let name = self.renamed.get(name).map_or(name, |name| name);
        let i = self.fields.binary_search_by(|f| f.name.as_str().cmp(name));
        i.ok().map(|i| (i, &self.fields[i]))
    }

    /// The scope of the nested documents at a path.
    pub fn scope(&self, path: &str) -> Option<usize> {
        let i = self.nested.iter().position(|nested| nested.path == path)?;
        Some(i + 1)
    }

    /// The field with the names of relations between documents.
    pub fn join(&self) -> Option<(usize, &BTreeMap<String, Vec<String>>)> {
        self.fields
            .iter()
            .enumerate()
            .find_map(|(i, field)| match &field.typ {
                FieldType::Keyword(Keyword {
                    kind: KeywordKind::Join(relations),
                    ..
                }) => Some((i, relations)),
                _ => None,
            })
    }

    /// Whether the mapping has the field as one to store on its own.
    pub fn stores(&self, name: &str) -> bool {
        let mut at = &self.mappings;
        for (i, part) in name.split('.').enumerate() {
            let inside = if i == 0 { None } else { at.get("fields") };
            let found = inside.and_then(|fields| fields.get(part));
            let found = found.or_else(|| at.get("properties")?.get(part));
            let Some(found) = found else {
                return false;
            };
            at = found;
        }
        at.get("store") == Some(&json!(true))
    }

    /// The columns that the host makes for the program, as in [`mz_ddir_client::Manifest::inputs`]:
    /// those of the `_id`, the whole row, the parents of each kind of nested documents, and one for
    /// each path of each field that is not constant.
    pub fn columns(&self) -> Vec<(String, String)> {
        let spell = |extract: &Extract| json!(extract).to_string();
        let mut columns: Vec<_> = self
            .id
            .iter()
            .map(|column| (column.clone(), "terms".into()))
            .collect();
        columns.push(("*".to_string(), "json".to_string()));
        let depth = |scope: usize| {
            let i = scope.checked_sub(1)?;
            Some(self.nested[i].path.split('.').count())
        };
        for nested in &self.nested {
            let extract = Extract::new(Values::Parents(depth(nested.parent)));
            columns.push((nested.path.clone(), spell(&extract)));
        }
        for field in &self.fields {
            let extract = Extract {
                nested: depth(field.scope),
                ..field.extract()
            };
            for path in field.paths.iter().filter(|_| !field.is_constant()) {
                // The parts of a hidden field's values are in the object of the one it belongs to.
                columns.push((
                    path.clone(),
                    spell(&match field.name.ends_with("#values") {
                        true => Extract {
                            values: Values::FeatureValues,
                            ..extract.clone()
                        },
                        false => extract.clone(),
                    }),
                ));
            }
        }
        columns
    }

    /// The mapping as OpenSearch shows it.
    pub fn mappings(&self) -> Json {
        self.mappings.clone()
    }
}

impl Field {
    pub fn is_constant(&self) -> bool {
        matches!(
            &self.typ,
            FieldType::Keyword(Keyword {
                kind: KeywordKind::Constant(_),
                ..
            })
        )
    }
}

fn copies_to(property: &Property, name: &str) -> bool {
    let inside = property.properties.values();
    property.copy_to.0.iter().any(|target| target == name)
        || inside.into_iter().any(|property| copies_to(property, name))
}

/// Leaves out what is not set.
fn compact(json: Json) -> Json {
    match json {
        Json::Object(object) => {
            let kept = object.into_iter().filter(|(name, value)| match value {
                Json::Null => false,
                Json::Object(inner) => {
                    !inner.is_empty()
                        || !matches!(name.as_str(), "properties" | "fields" | "relations")
                }
                Json::Array(items) => !items.is_empty(),
                _ => true,
            });
            Json::Object(kept.map(|(name, value)| (name, compact(value))).collect())
        }
        json => json,
    }
}

fn infer(sql: &str, in_id: bool) -> Option<Property> {
    let of = |typ: &str| Property {
        typ: Some(typ.into()),
        ..Property::default()
    };
    Some(match sql.trim_end_matches("[]") {
        "text" if !in_id => {
            let below = Property {
                ignore_above: Some(DYNAMIC_IGNORE_ABOVE),
                ..of("keyword")
            };
            Property {
                fields: BTreeMap::from([("keyword".into(), below)]),
                ..of("text")
            }
        }
        "smallint" => of("short"),
        "integer" | "uint2" => of("integer"),
        "bigint" | "uint4" => of("long"),
        "uint8" => of("unsigned_long"),
        "real" => of("float"),
        "double precision" | "numeric" => of("double"),
        "boolean" => of("boolean"),
        "date" | "timestamp" | "timestamp with time zone" => of("date"),
        "jsonb" | "map" | "record" => of("flat_object"),
        "bytea" => return None,
        _ => of("keyword"),
    })
}

/// The fields of a mapping under construction.
struct Fields<'a> {
    settings: &'a Settings,
    definitions: Definitions,
    fields: Vec<Field>,
    nested: Vec<Nested>,
    renamed: BTreeMap<String, String>,
    /// Paths with the fields that they are copied to.
    copies: Vec<(String, String)>,
    is_column: Box<dyn Fn(&str) -> bool + 'a>,
}

impl<'a> Fields<'a> {
    fn new(
        settings: &'a Settings,
        is_column: impl Fn(&str) -> bool + 'a,
    ) -> Result<Self, anyhow::Error> {
        let empty = json!({});
        let analysis = settings.analysis.as_ref().unwrap_or(&empty);
        Ok(Fields {
            settings,
            definitions: Definitions::parse(analysis).map_err(|e| anyhow!("{e}"))?,
            fields: vec![],
            nested: vec![],
            renamed: BTreeMap::new(),
            copies: vec![],
            is_column: Box::new(is_column),
        })
    }

    /// Adds the fields of a property.
    fn add(
        &mut self,
        name: &str,
        path: &str,
        property: &Property,
        scope: usize,
    ) -> Result<(), anyhow::Error> {
        let context = || format!("field [{name}]");
        let typ = property.typ.as_deref();
        let inside = match typ {
            Some("nested") => {
                self.nested.push(Nested {
                    path: path.into(),
                    parent: scope,
                });
                self.nested.len()
            }
            _ => scope,
        };
        for (inner, property) in &property.properties {
            let name = format!("{name}.{inner}");
            self.add(&name, &name, property, inside)?;
        }
        for (inner, property) in &property.fields {
            self.add(&format!("{name}.{inner}"), path, property, scope)?;
        }
        for target in &property.copy_to.0 {
            if scope > 0 {
                bail!("[copy_to] is not supported in the nested field [{name}]");
            }
            self.copies.push((path.into(), target.clone()));
        }
        let typ = match typ {
            None if !property.properties.is_empty() => return Ok(()),
            Some("object" | "nested") => return Ok(()),
            None => return Err(anyhow!("No type specified")).with_context(context),
            Some("alias") => {
                let target = property.path.clone();
                let target = target
                    .ok_or_else(|| anyhow!("[path] must be specified for field alias [{name}]"))?;
                self.renamed.insert(name.into(), target);
                return Ok(());
            }
            Some(typ) => typ,
        };
        if property.index == Some(false) && property.doc_values == Some(false) {
            return Ok(());
        }
        let field = |suffix: &str, path: String, typ| Field {
            name: format!("{name}{suffix}"),
            paths: vec![path],
            typ,
            scope,
            null: None,
            counts: None,
            indexed: true,
            doc_values: true,
            hidden: true,
        };
        match typ {
            "search_as_you_type" => {
                let analyzer = |name: &Option<String>| {
                    let name = name.as_deref().unwrap_or("standard");
                    self.analyzer(name).with_context(context)
                };
                let base = analyzer(&property.analyzer)?;
                let search = match &property.search_analyzer {
                    None => base.clone(),
                    given => analyzer(given)?,
                };
                let most = property.max_shingle_size.unwrap_or(3);
                if !(2..=4).contains(&most) {
                    bail!("[max_shingle_size] must be at least [2] and at most [4], got [{most}]");
                }
                for n in 2..=most {
                    let text = Text {
                        search: search.shingles(n, false),
                        quote: search.shingles(n, false),
                        ..plain_text(base.shingles(n, false))
                    };
                    let typ = FieldType::Text(text);
                    self.fields
                        .push(field(&format!("._{n}gram"), path.into(), typ));
                }
                let text = Text {
                    search: search.shingles(most, false),
                    scoring: Scoring::Bm25 {
                        k1: 1.2,
                        b: 0.75,
                        norms: false,
                    },
                    ..plain_text(base.shingles(most, true))
                };
                let typ = FieldType::Text(text);
                self.fields.push(field("._index_prefix", path.into(), typ));
            }
            "join" => self.fields.push(field(
                "#parent",
                path.into(),
                FieldType::Keyword(Keyword {
                    kind: KeywordKind::JoinParent,
                    ..Keyword::default()
                }),
            )),
            "rank_features" => {
                let positive = property.positive_score_impact.unwrap_or(true);
                self.fields.push(field(
                    "#values",
                    path.into(),
                    FieldType::RankFeature(positive),
                ));
            }
            "completion" => {
                self.fields.push(field(
                    "#weight",
                    format!("{path}.weight"),
                    FieldType::Long("long"),
                ));
            }
            _ => (),
        }
        let mut paths = vec![path.to_string()];
        // Only what is copied to it has values.
        if !name.contains('.') && !(self.is_column)(name) {
            paths.clear();
        }
        let typ = self.field_type(typ, property).with_context(context)?;
        self.fields.push(Field {
            name: name.into(),
            paths,
            typ,
            scope,
            null: property.null_value.clone(),
            counts: match property.typ.as_deref() {
                Some("token_count") => {
                    let analyzer = property.analyzer.as_deref();
                    let analyzer = analyzer.ok_or_else(|| {
                        anyhow!("Analyzer must be set for field [{name}] but wasn't.")
                    })?;
                    Some(self.analyzer(analyzer)?)
                }
                _ => None,
            },
            indexed: property.index != Some(false),
            doc_values: property.doc_values != Some(false),
            hidden: false,
        });
        Ok(())
    }

    fn analyzer(&self, name: &str) -> Result<Analyzer, anyhow::Error> {
        self.definitions.analyzer(name).map_err(|e| anyhow!("{e}"))
    }

    fn scoring(&self, property: &Property) -> Result<Scoring, anyhow::Error> {
        let similarities = &self.settings.similarity;
        let given = match property.similarity.as_deref() {
            None => similarities.get("default").cloned(),
            Some(name) => Some(match similarities.get(name) {
                Some(similarity) => similarity.clone(),
                None => Similarity {
                    typ: name.into(),
                    ..Similarity::default()
                },
            }),
        };
        let given = given.unwrap_or_else(|| Similarity {
            typ: "BM25".into(),
            ..Similarity::default()
        });
        match given.typ.as_str() {
            "BM25" => Ok(Scoring::Bm25 {
                k1: given.k1.unwrap_or(1.2),
                b: given.b.unwrap_or(0.75),
                norms: property.norms != Some(false),
            }),
            "boolean" => Ok(Scoring::Boolean),
            other => bail!("Unknown Similarity type [{other}]"),
        }
    }

    fn field_type(&self, typ: &str, property: &Property) -> Result<FieldType, anyhow::Error> {
        let keyword = |kind| {
            let normalizer = property.normalizer.as_deref();
            let normalizer = normalizer.map(|name| {
                self.definitions
                    .normalizer(name)
                    .map_err(|e| anyhow!("{e}"))
            });
            Ok::<_, anyhow::Error>(FieldType::Keyword(Keyword {
                ignore_above: property.ignore_above,
                normalizer: normalizer.transpose()?,
                kind,
            }))
        };
        let double = |name| FieldType::Double { name, scale: None };
        let positive = property.positive_score_impact.unwrap_or(true);
        Ok(match typ {
            "text" | "match_only_text" | "search_as_you_type" => {
                // Searches use the default of the index only for fields without an analyzer.
                let own = property.analyzer.as_deref();
                let analyzer = match own {
                    Some(name) => self.analyzer(name)?,
                    None => self
                        .analyzer("default")
                        .or_else(|_| self.analyzer("standard"))?,
                };
                let search = match (property.search_analyzer.as_deref(), own) {
                    (Some(name), _) => self.analyzer(name)?,
                    (None, None) => self
                        .analyzer("default_search")
                        .unwrap_or_else(|_| analyzer.clone()),
                    (None, Some(_)) => analyzer.clone(),
                };
                let quote = property.search_quote_analyzer.as_deref();
                let quote = quote.map_or(Ok(search.clone()), |name| self.analyzer(name))?;
                let positions = match property.index_options.as_deref() {
                    None | Some("positions" | "offsets") => true,
                    // Without positions, phrases look at the source of this type.
                    Some("docs" | "freqs") => typ == "match_only_text",
                    Some(other) => bail!("Unknown value [{other}] for field [index_options]"),
                };
                let vectors = match property.term_vector.as_deref() {
                    Some("with_positions_offsets" | "with_positions_offsets_payloads") => true,
                    None
                    | Some(
                        "no"
                        | "yes"
                        | "with_positions"
                        | "with_offsets"
                        | "with_positions_payloads",
                    ) => false,
                    Some(other) => bail!("Unknown value [{other}] for field [term_vector]"),
                };
                FieldType::Text(Text {
                    vectors,
                    search,
                    quote,
                    positions,
                    gap: property.position_increment_gap.unwrap_or(100),
                    scoring: match typ {
                        "match_only_text" => Scoring::Boolean,
                        _ => self.scoring(property)?,
                    },
                    fielddata: property.fielddata == Some(true),
                    ..plain_text(analyzer)
                })
            }
            "keyword" => keyword(KeywordKind::Plain)?,
            "wildcard" => keyword(KeywordKind::Wildcard)?,
            "ip" => keyword(KeywordKind::Ip)?,
            "completion" => {
                let analyzer = property.analyzer.as_deref().unwrap_or("simple");
                if analyzer != "simple" {
                    bail!("[completion] is only supported with the analyzer [simple]");
                }
                FieldType::Keyword(Keyword {
                    ignore_above: None,
                    normalizer: Some(completion()?),
                    kind: KeywordKind::Completion,
                })
            }
            "constant_keyword" => {
                let value = property.value.clone();
                let value = value.ok_or_else(|| anyhow!("Field [value] is required"))?;
                keyword(KeywordKind::Constant(value))?
            }
            "join" => {
                let relations = property.relations.iter();
                let relations = relations.map(|(name, Names(names))| (name.clone(), names.clone()));
                keyword(KeywordKind::Join(relations.collect()))?
            }
            "long" => FieldType::Long("long"),
            "integer" => FieldType::Long("integer"),
            "short" => FieldType::Long("short"),
            "byte" => FieldType::Long("byte"),
            "token_count" => FieldType::Long("token_count"),
            "unsigned_long" => FieldType::Unsigned,
            "double" => double("double"),
            "float" => double("float"),
            "half_float" => double("half_float"),
            "scaled_float" => FieldType::Double {
                name: "scaled_float",
                scale: Some(
                    property
                        .scaling_factor
                        .filter(|x| *x > 0.0)
                        .ok_or_else(|| anyhow!("Field [scaling_factor] is required"))?,
                ),
            },
            "boolean" => FieldType::Boolean,
            "date" => FieldType::Date,
            "flat_object" => FieldType::FlatObject,
            "integer_range" => FieldType::Range(Bounds::Longs, "integer_range"),
            "long_range" => FieldType::Range(Bounds::Longs, "long_range"),
            "float_range" => FieldType::Range(Bounds::Doubles, "float_range"),
            "double_range" => FieldType::Range(Bounds::Doubles, "double_range"),
            "date_range" => FieldType::Range(Bounds::Dates, "date_range"),
            "ip_range" => FieldType::Range(Bounds::Ips, "ip_range"),
            "geo_point" => FieldType::Point { cartesian: false },
            "xy_point" => FieldType::Point { cartesian: true },
            "geo_shape" => FieldType::Shape { cartesian: false },
            "xy_shape" => FieldType::Shape { cartesian: true },
            "rank_feature" => FieldType::RankFeature(positive),
            "rank_features" => FieldType::RankFeatures(positive),
            "knn_vector" => FieldType::Vector {
                dimension: property
                    .dimension
                    .filter(|n| *n > 0)
                    .ok_or_else(|| anyhow!("Dimension value missing for vector"))?,
                space: match property.space_type.as_deref().unwrap_or("l2") {
                    "l2" => Space::L2,
                    "cosinesimil" => Space::Cosine,
                    "innerproduct" => Space::InnerProduct,
                    other => bail!("space type [{other}] is not supported"),
                },
            },
            other => bail!("No handler for type [{other}] declared"),
        })
    }
}

fn plain_text(analyzer: Analyzer) -> Text {
    Text {
        search: analyzer.clone(),
        quote: analyzer.clone(),
        positions: true,
        gap: 100,
        scoring: Scoring::default(),
        fielddata: false,
        vectors: false,
        // The definition of a built-in one is its name, and none of those has synonyms.
        overlaps: analyzer.definition().starts_with('{'),
        analyzer,
    }
}

/// An IP address as its terms spell it, or the least and greatest one of a network.
pub fn addresses(text: &str) -> Option<(String, String)> {
    let bits = |text: &str| {
        Some(match text.parse::<std::net::IpAddr>().ok()? {
            std::net::IpAddr::V4(ip) => (ip.to_ipv6_mapped().to_bits(), 96),
            std::net::IpAddr::V6(ip) => (ip.to_bits(), 0),
        })
    };
    let spell = |ip: u128| format!("{ip:032x}");
    match text.split_once('/') {
        None => bits(text).map(|(ip, _)| (spell(ip), spell(ip))),
        Some((base, length)) => {
            let (ip, mapped) = bits(base)?;
            let length = length.parse::<u32>().ok()?.checked_add(mapped)?;
            let rest = u128::MAX.checked_shr(length).unwrap_or(0);
            (length <= 128).then(|| (spell(ip & !rest), spell(ip | rest)))
        }
    }
}

/// The usual spelling of an IP address from its term.
pub fn address(term: &str) -> String {
    let Ok(bits) = u128::from_str_radix(term, 16) else {
        return term.into();
    };
    let ip = std::net::Ipv6Addr::from_bits(bits);
    match ip.to_ipv4_mapped() {
        Some(ip) => ip.to_string(),
        None => ip.to_string(),
    }
}

/// The indexes of a runtime, by name.
pub fn indexes(
    inputs: &BTreeMap<String, InputDesc>,
    configs: &BTreeMap<String, IndexConfig>,
) -> Result<Vec<Index>, anyhow::Error> {
    if let Some(name) = configs.keys().find(|name| !inputs.contains_key(*name)) {
        bail!("the config has input {name}, which the runtime does not");
    }
    let default = IndexConfig::default();
    let build = |(input, desc): (&String, _)| {
        let config = configs.get(input).unwrap_or(&default);
        Index::new(input, desc, config)
    };
    let indexes = inputs.iter().map(build).collect::<Result<Vec<_>, _>>()?;
    let mut names = std::collections::BTreeSet::new();
    if let Some(index) = indexes.iter().find(|index| !names.insert(&index.name)) {
        bail!("more than one index has the name {}", index.name);
    }
    let mut aliases = indexes.iter().flat_map(|index| &index.aliases);
    if let Some(alias) = aliases.find(|alias| names.contains(alias)) {
        bail!("the alias {alias} is also the name of an index");
    }
    Ok(indexes)
}

/// Makes one term of the words that the analyzer `simple` finds, with a space between them.
fn completion() -> Result<Analyzer, anyhow::Error> {
    let definitions = Definitions::parse(&json!({
        "char_filter": {"words": {
            "type": "pattern_replace",
            "pattern": "[^\\p{L}]+",
            "replacement": " ",
        }},
        "normalizer": {"completion": {
            "type": "custom",
            "char_filter": ["words"],
            "filter": ["lowercase", "trim"],
        }},
    }));
    let definitions = definitions.map_err(|e| anyhow!("{e}"))?;
    definitions
        .normalizer("completion")
        .map_err(|e| anyhow!("{e}"))
}

#[cfg(test)]
pub(crate) mod tests {
    use mz_ddir_client::InputColumn;

    use super::*;

    pub(crate) fn desc(columns: &[(&str, &str)], keys: &[&[usize]]) -> InputDesc {
        let columns = columns.iter().map(|(name, typ)| InputColumn {
            name: name.to_string(),
            typ: typ.to_string(),
            nullable: false,
        });
        InputDesc {
            columns: columns.collect(),
            keys: keys.iter().map(|key| key.to_vec()).collect(),
        }
    }

    pub(crate) fn config(json: Json) -> IndexConfig {
        serde_json::from_value(json).unwrap()
    }

    #[mz_ore::test]
    fn sql_types_say_what_is_text() {
        let desc = desc(
            &[
                ("id", "text"),
                ("title", "text"),
                ("status", "character varying"),
                ("tags", "text[]"),
                ("price", "numeric"),
                ("at", "timestamp with time zone"),
                ("extra", "jsonb"),
                ("photo", "bytea"),
            ],
            &[&[1, 2], &[0]],
        );
        let index = Index::new("products", &desc, &IndexConfig::default()).unwrap();
        assert_eq!(index.id, ["id"]);
        assert_eq!(index.times, ["at"]);
        let text = json!({"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}});
        assert_eq!(
            index.mappings(),
            json!({"properties": {
                "at": {"type": "date"},
                "extra": {"type": "flat_object"},
                "id": {"type": "keyword"},
                "price": {"type": "double"},
                "status": {"type": "keyword"},
                "tags": text,
                "title": text,
            }})
        );
        let columns = index.columns();
        assert_eq!(
            columns[..2],
            [("id".into(), "terms".into()), ("*".into(), "json".into())]
        );
        let extracts = |values: Json| {
            let extract = json!({ "values": values }).to_string();
            columns.contains(&("title".into(), extract))
        };
        let standard = Analyzer::default().definition();
        assert!(extracts(json!({"tokens": {"analyzer": standard}})));
        assert!(extracts(json!({"terms": {"limit": 256, "paths": false}})));
    }

    #[mz_ore::test]
    fn a_config_overrides_types_and_reaches_into_json() {
        let desc = desc(&[("a", "text"), ("b", "text"), ("doc", "jsonb")], &[]);
        let properties = json!({
            "a": {"type": "keyword", "normalizer": "lowercase", "fields": {"words": {"type": "text", "analyzer": "simple"}}},
            "doc": {"properties": {
                "size": {"type": "long"},
                "v": {"type": "knn_vector", "dimension": 3, "space_type": "cosinesimil"},
            }},
        });
        let given = config(json!({
            "name": "things", "id": ["a", "b"],
            "mappings": {"dynamic": false, "properties": properties},
        }));
        let index = Index::new("t", &desc, &given).unwrap();
        assert_eq!(index.name, "things");
        assert_eq!(index.mappings(), json!({ "properties": properties }));
        let (_, field) = index.field("a.words").unwrap();
        assert_eq!(field.path(), "a");
        assert!(
            index
                .columns()
                .contains(&("doc.size".into(), r#"{"values":"longs"}"#.into()))
        );
    }

    #[mz_ore::test]
    fn impossible_configs_are_errors() {
        let desc = desc(&[("a", "text")], &[]);
        for (given, expected) in [
            (json!({}), "no unique key"),
            (json!({"id": ["b"]}), "no column b"),
            (json!({"id": ["a"], "name": "Bad"}), "not a valid name"),
            (
                json!({"id": ["a"], "mappings": {"properties": {"b": {"type": "long"}}}}),
                "not a column",
            ),
            (
                json!({"id": ["a"], "mappings": {"properties": {"a": {"type": "nested"}}}}),
                "needs a column of type jsonb",
            ),
            (
                json!({"id": ["a"], "mappings": {"properties": {"a": {"type": "text", "analyzer": "nope"}}}}),
                "[nope]",
            ),
        ] {
            let error = Index::new("t", &desc, &config(given)).unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
    }
}
