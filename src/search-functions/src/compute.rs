// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Values computed from the fields of one document.

mod shape;
pub(crate) mod vector;

use std::cell::RefCell;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::cache::Cache;
use crate::geo;
use crate::script::{Compiled, Env, Script, Val};
use shape::Area;

/// Each variant says which lists of the entry points it reads. Points are pairs of doubles, the
/// latitude first unless they are cartesian.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Compute {
    Script(Script, Vec<Column>),
    /// Reads the first list of longs if there is one, else the first list of doubles.
    Decay {
        kind: DecayKind,
        origin: Origin,
        scale: f64,
        offset: f64,
        decay: f64,
        mode: Mode,
    },
    /// In meters. Infinite for a document without points.
    GeoDistance {
        lat: f64,
        lon: f64,
        plane: bool,
        mode: Mode,
    },
    /// 1 if any point of the first list of doubles is in the shape.
    PointIn {
        shape: Shape,
        cartesian: bool,
    },
    /// 1 if the shapes in the first list of texts, together, have the relation.
    ShapeRelation {
        shape: Shape,
        relation: Relation,
        cartesian: bool,
    },
    GeoTile {
        precision: u32,
    },
    /// The x and y of tiles with leading zeros, which sort like the numbers.
    GeoTileKey {
        precision: u32,
    },
    GeoHash {
        precision: u32,
    },
    /// The value next to the name in the first list of doubles, whose names are the first list of
    /// texts. The first value if there is no name to look for. 0 if there is none.
    Feature {
        name: Option<String>,
    },
    /// The score of the vector in the first list of doubles, as `knn_score` has it for a field of
    /// floats. For a field of bytes, OpenSearch has twice this score with [`Space::Cosine`]. 0 for
    /// a document without a vector.
    VectorScore {
        query: Vec<f64>,
        space: Space,
    },
}

/// [`Space::Hamming`] compares the bits of bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Space {
    L2,
    Cosine,
    InnerProduct,
    L1,
    Linf,
    Hamming,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DecayKind {
    Gauss,
    Exp,
    Linear,
}

/// A date is a number of milliseconds. With a point, scale and offset are meters.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum Origin {
    Number(f64),
    Point { lat: f64, lon: f64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Mode {
    Min,
    Max,
    Avg,
    Sum,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Relation {
    Intersects,
    Disjoint,
    Within,
    Contains,
}

/// A field that a script reads. The fields of a class are in the order of their lists.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub class: Class,
    pub kind: Kind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Class {
    Longs,
    Doubles,
    Texts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Long,
    Double,
    Bool,
    Date,
    Text,
    Point,
}

/// Coordinates are x and y, which are longitude and latitude unless a query is cartesian.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Shape {
    Point(f64, f64),
    Line(Vec<(f64, f64)>),
    /// The outer ring and then the holes.
    Polygon(Vec<Vec<(f64, f64)>>),
    /// A box whose left is greater than its right crosses the date line.
    Box {
        top: f64,
        left: f64,
        bottom: f64,
        right: f64,
    },
    /// The radius is in meters, or in units of the plane if cartesian.
    Circle {
        x: f64,
        y: f64,
        radius: f64,
    },
    Many(Vec<Shape>),
}

impl Shape {
    /// Reads GeoJSON or, from a string, WKT.
    pub fn parse(value: &Value) -> Result<Shape, String> {
        shape::parse(value, 0)
    }
}

impl Compute {
    pub fn check(&self) -> Result<(), String> {
        Ready::new(self.clone()).map(|_| ())
    }
}

/// Reads a point in any form that a document may have it, as latitude and longitude.
pub fn parse_point(value: &Value) -> Option<(f64, f64)> {
    let number = |value: &Value| match value {
        Value::String(text) => text.trim().parse().ok().filter(|n: &f64| n.is_finite()),
        value => value.as_f64(),
    };
    match value {
        Value::String(text) => geo::parse_point(text),
        Value::Array(list) => match &list[..] {
            [lon, lat] | [lon, lat, _] => Some((lat.as_f64()?, lon.as_f64()?)),
            _ => None,
        },
        Value::Object(object) => {
            if let Some(hash) = object.get("geohash").filter(|_| object.len() == 1) {
                return geo::parse_point(hash.as_str()?);
            }
            if object.len() != 2 {
                return None;
            }
            if let Some(coordinates) = object.get("coordinates") {
                let typ = object.get("type")?.as_str()?;
                let is_point = typ.eq_ignore_ascii_case("point") && coordinates.is_array();
                return is_point.then(|| parse_point(coordinates))?;
            }
            Some((number(object.get("lat")?)?, number(object.get("lon")?)?))
        }
        _ => None,
    }
}

/// A [`Compute`] that is ready to evaluate.
enum Ready {
    Script(Compiled, Vec<Column>),
    Decay {
        kind: DecayKind,
        origin: Origin,
        /// What the curve is computed with, made from the scale and the decay.
        factor: f64,
        offset: f64,
        mode: Mode,
    },
    GeoDistance {
        from: (f64, f64),
        plane: bool,
        mode: Mode,
    },
    PointIn {
        area: Area,
        cartesian: bool,
    },
    ShapeRelation {
        area: Area,
        relation: Relation,
        cartesian: bool,
    },
    GeoTile(u32),
    GeoTileKey(u32),
    GeoHash(u32),
    Feature(Option<String>),
    VectorScore(Vec<f32>, Space),
}

/// The lists of values that an entry point gets.
struct Lists<'a> {
    longs: &'a [&'a [i64]],
    doubles: &'a [&'a [f64]],
    texts: &'a [&'a [&'a [u8]]],
}

fn precision(precision: u32, least: u32, most: u32, name: &str) -> Result<u32, String> {
    if !(least..=most).contains(&precision) {
        return Err(format!(
            "Invalid {name} precision of {precision}. Must be between {least} and {most}."
        ));
    }
    Ok(precision)
}

impl Ready {
    fn new(compute: Compute) -> Result<Ready, String> {
        Ok(match compute {
            Compute::Script(script, columns) => Ready::Script(script.compile()?, columns),
            Compute::Decay {
                kind,
                origin,
                scale,
                offset,
                decay,
                mode,
            } => {
                if !(scale > 0.0) {
                    return Err("function_score : scale must be > 0.0.".to_owned());
                }
                if !(decay > 0.0 && decay < 1.0) {
                    return Err("function_score : decay must be in the range [0..1].".to_owned());
                }
                if !(offset >= 0.0) {
                    return Err("function_score : offset must be > 0.0".to_owned());
                }
                if let Origin::Point { lat, lon } = origin {
                    geo::check(lat, lon)?;
                }
                Ready::Decay {
                    kind,
                    origin,
                    factor: kind.factor(scale, decay),
                    offset,
                    mode,
                }
            }
            Compute::GeoDistance {
                lat,
                lon,
                plane,
                mode,
            } => Ready::GeoDistance {
                from: geo::check(lat, lon)?,
                plane,
                mode,
            },
            Compute::PointIn { shape, cartesian } => {
                shape::check(&shape, cartesian)?;
                Ready::PointIn {
                    area: Area::new(&shape, cartesian, false),
                    cartesian,
                }
            }
            Compute::ShapeRelation {
                shape,
                relation,
                cartesian,
            } => {
                shape::check(&shape, cartesian)?;
                if relation == Relation::Within && !cartesian && shape::has_line(&shape) {
                    return Err(
                        "LatLonShapeQuery does not support WITHIN queries with line geometries"
                            .to_owned(),
                    );
                }
                Ready::ShapeRelation {
                    area: Area::new(&shape, cartesian, false),
                    relation,
                    cartesian,
                }
            }
            Compute::GeoTile { precision: zoom } => {
                Ready::GeoTile(precision(zoom, 0, 29, "geotile_grid")?)
            }
            Compute::GeoTileKey { precision: zoom } => {
                Ready::GeoTileKey(precision(zoom, 0, 29, "geotile_grid")?)
            }
            Compute::GeoHash { precision: length } => {
                Ready::GeoHash(precision(length, 1, 12, "geohash_grid")?)
            }
            Compute::Feature { name } => Ready::Feature(name),
            Compute::VectorScore { query, space } => {
                let query: Vec<f32> = query.into_iter().map(vector::single).collect();
                vector::check(&query, space)?;
                Ready::VectorScore(query, space)
            }
        })
    }

    fn number(&self, score: f64, lists: &Lists) -> f64 {
        match self {
            Ready::Script(script, columns) => {
                let (value, emitted) = match run(script, columns, score, lists) {
                    Ok(result) => result,
                    Err(_) => return f64::NAN,
                };
                // A script that ends without a result has the result 0.
                let value = emitted.into_iter().next().or(value);
                match value.unwrap_or(Val::Long(0)) {
                    Val::Bool(value) => f64::from(u8::from(value)),
                    #[allow(clippy::as_conversions)]
                    Val::Long(value) => value as f64,
                    Val::Double(value) => value,
                    _ => f64::NAN,
                }
            }
            Ready::Decay {
                kind,
                origin,
                factor,
                offset,
                mode,
            } => {
                let distances: Vec<f64> = match origin {
                    Origin::Point { lat, lon } => {
                        let distance = |p: (f64, f64)| geo::arc_distance((*lat, *lon), p);
                        points(lists).map(geo::stored).map(distance).collect()
                    }
                    Origin::Number(origin) => match lists.longs.first() {
                        #[allow(clippy::as_conversions)]
                        Some(longs) => longs.iter().map(|n| (*n as f64 - origin).abs()).collect(),
                        None => {
                            let doubles = lists.doubles.first().copied().unwrap_or_default();
                            doubles.iter().map(|n| (n - origin).abs()).collect()
                        }
                    },
                };
                let beyond = distances.into_iter().map(|n| (n - offset).max(0.0));
                // A document without a value is as good as one at the origin.
                kind.at(mode.of(beyond).unwrap_or(0.0), *factor)
            }
            Ready::GeoDistance { from, plane, mode } => {
                let distance = match plane {
                    true => geo::plane_distance,
                    false => geo::arc_distance,
                };
                let distances = points(lists).map(|to| distance(*from, geo::stored(to)));
                mode.of(distances).unwrap_or(f64::INFINITY)
            }
            Ready::PointIn { area, cartesian } => {
                let mut points = points(lists).map(|(a, b)| match cartesian {
                    true => (a, b),
                    false => (b, a),
                });
                let found = points.any(|point| area.has(shape::stored(point, *cartesian)));
                f64::from(u8::from(found))
            }
            Ready::ShapeRelation {
                area,
                relation,
                cartesian,
            } => {
                let texts = lists.texts.first().copied().unwrap_or_default();
                let mut shapes = Vec::new();
                for text in texts {
                    let value = match text.iter().find(|b| !b.is_ascii_whitespace()) {
                        Some(b'{') => serde_json::from_slice(text).ok(),
                        _ => str::from_utf8(text).ok().map(Value::from),
                    };
                    match value.map(|value| Shape::parse(&value)) {
                        Some(Ok(shape)) => shapes.push(shape),
                        _ => return f64::NAN,
                    }
                }
                if shapes.is_empty() {
                    return 0.0;
                }
                let own = Area::new(&Shape::Many(shapes), *cartesian, true);
                f64::from(u8::from(own.relates(*relation, area)))
            }
            Ready::Feature(name) => {
                let values = lists.doubles.first().copied().unwrap_or_default();
                let value = match name {
                    None => values.first(),
                    Some(name) => {
                        let names = lists.texts.first().copied().unwrap_or_default();
                        let mut pairs = names.iter().zip(values);
                        let found = pairs.find(|(own, _)| **own == name.as_bytes());
                        found.map(|(_, value)| value)
                    }
                };
                // Lucene keeps a feature in the bits of a frequency, which has no room for more.
                let bits = value.map_or(0, |value| vector::single(*value).to_bits());
                f64::from(f32::from_bits(bits >> 15 << 15))
            }
            Ready::VectorScore(query, space) => {
                let own = lists.doubles.first().copied().unwrap_or_default();
                vector::score(query, own, *space)
            }
            Ready::GeoTile(_) | Ready::GeoTileKey(_) | Ready::GeoHash(_) => f64::NAN,
        }
    }

    fn texts(&self, score: f64, lists: &Lists) -> Vec<Vec<u8>> {
        let mut cells: Vec<String> = match self {
            Ready::Script(script, columns) => {
                let Ok((value, emitted)) = run(script, columns, score, lists) else {
                    return Vec::new();
                };
                let values = match emitted.is_empty() {
                    true => value.into_iter().collect(),
                    false => emitted,
                };
                let mut texts = Vec::new();
                for value in values {
                    match value {
                        Val::Null => {}
                        Val::List(values) => {
                            let values = values.iter().filter(|value| **value != Val::Null);
                            texts.extend(values.map(Val::to_string));
                        }
                        value => texts.push(value.to_string()),
                    }
                }
                return texts.into_iter().map(String::into_bytes).collect();
            }
            Ready::GeoTile(zoom) => {
                let points = points(lists).map(geo::stored);
                points.map(|point| geo::tile(point, *zoom)).collect()
            }
            Ready::GeoTileKey(zoom) => {
                let tiles = points(lists).map(geo::stored).map(|p| geo::tile(p, *zoom));
                let keys = tiles.map(|tile| {
                    let parts = tile.split('/').skip(1).map(|part| format!("{part:0>9}"));
                    parts.collect::<Vec<_>>().join("/")
                });
                keys.collect()
            }
            Ready::GeoHash(length) => points(lists)
                .map(|point| geo::geohash(point, *length))
                .collect(),
            _ => return Vec::new(),
        };
        cells.sort();
        cells.dedup();
        cells.into_iter().map(String::into_bytes).collect()
    }

    fn weight(&self) -> usize {
        match self {
            Ready::Script(script, _) => script.weight(),
            Ready::PointIn { area, .. } | Ready::ShapeRelation { area, .. } => area.weight(),
            _ => 128,
        }
    }
}

fn points(lists: &Lists) -> impl Iterator<Item = (f64, f64)> {
    let doubles = lists.doubles.first().copied().unwrap_or_default();
    doubles.chunks_exact(2).map(|pair| (pair[0], pair[1]))
}

impl DecayKind {
    pub(crate) fn factor(self, scale: f64, decay: f64) -> f64 {
        match self {
            DecayKind::Gauss => 0.5 * (scale * scale) / decay.ln(),
            DecayKind::Exp => decay.ln() / scale,
            DecayKind::Linear => scale / (1.0 - decay),
        }
    }

    pub(crate) fn at(self, distance: f64, factor: f64) -> f64 {
        match self {
            DecayKind::Gauss => (0.5 * (distance * distance) / factor).exp(),
            DecayKind::Exp => (factor * distance).exp(),
            DecayKind::Linear => ((factor - distance) / factor).max(0.0),
        }
    }
}

impl Mode {
    /// None if there are no values.
    fn of(self, values: impl Iterator<Item = f64>) -> Option<f64> {
        let mut values: Vec<_> = values.collect();
        values.sort_by(f64::total_cmp);
        let sum = || values.iter().sum::<f64>();
        let (first, last) = (*values.first()?, *values.last()?);
        #[allow(clippy::as_conversions)]
        let count = values.len() as f64;
        Some(match self {
            Mode::Min => first,
            Mode::Max => last,
            Mode::Avg => sum() / count,
            Mode::Sum => sum(),
        })
    }
}

/// What a script returned, if it did, and what it emitted.
fn run(
    script: &Compiled,
    columns: &[Column],
    score: f64,
    lists: &Lists,
) -> Result<(Option<Val>, Vec<Val>), String> {
    let (mut long, mut double, mut text) =
        (lists.longs.iter(), lists.doubles.iter(), lists.texts.iter());
    let mut fields = Vec::new();
    for column in columns {
        let values: Vec<Val> = match column.class {
            Class::Longs => {
                let mut longs = long.next().copied().unwrap_or_default().to_vec();
                if !script.takes_vector(&column.name) {
                    longs.sort_unstable();
                }
                longs.into_iter().map(|n| column.kind.of_long(n)).collect()
            }
            Class::Doubles if column.kind == Kind::Point => {
                let doubles = double.next().copied().unwrap_or_default();
                let points = doubles.chunks_exact(2).map(|p| geo::stored((p[0], p[1])));
                points.map(|(lat, lon)| Val::Point(lat, lon)).collect()
            }
            Class::Doubles => {
                let mut doubles = double.next().copied().unwrap_or_default().to_vec();
                if !script.takes_vector(&column.name) {
                    doubles.sort_by(f64::total_cmp);
                }
                doubles
                    .into_iter()
                    .map(|n| column.kind.of_double(n))
                    .collect()
            }
            Class::Texts => {
                let texts = text.next().copied().unwrap_or_default();
                let mut texts: Vec<_> = texts.iter().map(|t| String::from_utf8_lossy(t)).collect();
                // The doc values of a keyword are a set.
                texts.sort();
                texts.dedup();
                texts
                    .into_iter()
                    .map(|t| Val::Text(t.into_owned()))
                    .collect()
            }
        };
        fields.push((&*column.name, values));
    }
    let env = Env {
        score,
        fields: fields
            .iter()
            .map(|(name, values)| (*name, &values[..]))
            .collect(),
        ..Env::default()
    };
    let value = script.result(&env)?;
    Ok((value, env.emitted.into_inner()))
}

impl Kind {
    #[allow(clippy::as_conversions)]
    fn of_long(self, value: i64) -> Val {
        match self {
            Kind::Bool => Val::Bool(value != 0),
            Kind::Date => Val::Date(value),
            Kind::Double => Val::Double(value as f64),
            _ => Val::Long(value),
        }
    }

    #[allow(clippy::as_conversions)]
    fn of_double(self, value: f64) -> Val {
        match self {
            Kind::Long => Val::Long(value as i64),
            Kind::Date => Val::Date(value as i64),
            Kind::Bool => Val::Bool(value != 0.0),
            _ => Val::Double(value),
        }
    }
}

thread_local! {
    static READY: RefCell<Cache<Option<Ready>>> = const { RefCell::new(Cache::new()) };
}

fn evaluate<T>(code: &[u8], none: T, of: impl FnOnce(&Ready) -> T) -> T {
    let ready = READY.with_borrow_mut(|cache| {
        cache.get(code, |code| {
            let compute = serde_json::from_slice::<Compute>(code).ok();
            let ready = compute.and_then(|compute| Ready::new(compute).ok());
            let weight = ready.as_ref().map_or(0, Ready::weight);
            (ready, weight)
        })
    });
    match &*ready {
        Some(ready) => of(ready),
        None => none,
    }
}

/// Evaluates a [`Compute`] as JSON whose result is a number, where true is 1 and false is 0. NaN if
/// that fails. If a script emits values, the first is the result.
pub fn number(
    code: &[u8],
    score: f64,
    longs: &[&[i64]],
    doubles: &[&[f64]],
    texts: &[&[&[u8]]],
) -> f64 {
    let lists = Lists {
        longs,
        doubles,
        texts,
    };
    evaluate(code, f64::NAN, |ready| ready.number(score, &lists))
}

/// Evaluates a [`Compute`] as JSON whose results are texts. Empty if that fails. The values that a
/// script emits are the results, else the value it returns or those of the list it returns.
pub fn texts(
    code: &[u8],
    score: f64,
    longs: &[&[i64]],
    doubles: &[&[f64]],
    texts: &[&[&[u8]]],
) -> Vec<Vec<u8>> {
    let lists = Lists {
        longs,
        doubles,
        texts,
    };
    evaluate(code, Vec::new(), |ready| ready.texts(score, &lists))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::script::Lang;

    fn decay(kind: DecayKind, origin: Origin, mode: Mode) -> Compute {
        Compute::Decay {
            kind,
            origin,
            scale: 5.0,
            offset: 1.0,
            decay: 0.5,
            mode,
        }
    }

    fn doubles(compute: &Compute, values: &[f64]) -> f64 {
        let code = serde_json::to_vec(compute).unwrap();
        number(&code, 0.0, &[], &[values], &[])
    }

    fn near(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-9 * b.abs()
    }

    #[mz_ore::test]
    fn decays() {
        let origin = Origin::Number(10.0);
        for kind in [DecayKind::Gauss, DecayKind::Exp, DecayKind::Linear] {
            let min = decay(kind, origin, Mode::Min);
            assert!(near(doubles(&min, &[16.0, 100.0]), 0.5));
            assert_eq!(doubles(&min, &[10.5]), 1.0);
            // A document without the field is not less relevant.
            assert_eq!(doubles(&min, &[]), 1.0);
        }
    }

    #[mz_ore::test]
    fn distances_and_shapes() {
        let distance = Compute::GeoDistance {
            lat: 52.52,
            lon: 13.405,
            plane: false,
            mode: Mode::Min,
        };
        let paris = [48.8566, 2.3522];
        assert!((doubles(&distance, &paris) - 877_463.0).abs() < 10.0);
        assert_eq!(doubles(&distance, &[]), f64::INFINITY);
        let shape = Shape::parse(&json!("POLYGON ((0 40, 10 40, 10 50, 0 50, 0 40))")).unwrap();
        let point = Compute::PointIn {
            shape: shape.clone(),
            cartesian: false,
        };
        assert_eq!(doubles(&point, &paris), 1.0);
        assert_eq!(doubles(&point, &[52.52, 13.405]), 0.0);
        let own = br#"{"type":"envelope","coordinates":[[1,42],[2,41]]}"#;
        for (relation, expected) in [
            (Relation::Intersects, 1.0),
            (Relation::Within, 1.0),
            (Relation::Contains, 0.0),
            (Relation::Disjoint, 0.0),
        ] {
            let code = serde_json::to_vec(&Compute::ShapeRelation {
                shape: shape.clone(),
                relation,
                cartesian: false,
            });
            let result = number(&code.unwrap(), 0.0, &[], &[], &[&[own]]);
            assert_eq!(result, expected, "{relation:?}");
        }
    }

    #[mz_ore::test]
    fn grids() {
        let keys = |compute: Compute| {
            let code = serde_json::to_vec(&compute).unwrap();
            let found = texts(&code, 0.0, &[], &[&[48.8566, 2.3522]], &[]);
            found
                .into_iter()
                .map(|key| String::from_utf8(key).unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(keys(Compute::GeoTile { precision: 8 }), ["8/129/88"]);
        assert_eq!(keys(Compute::GeoHash { precision: 5 }), ["u09tv"]);
    }

    #[mz_ore::test]
    fn scripts() {
        let compute = |source: &str| {
            let script = Script {
                lang: Lang::Painless,
                source: source.to_owned(),
                params: json!({"q": [1.0, 0.0]}),
            };
            let column = |name: &str, class, kind| Column {
                name: name.to_owned(),
                class,
                kind,
            };
            let columns = vec![
                column("t", Class::Longs, Kind::Date),
                column("v", Class::Doubles, Kind::Double),
                column("k", Class::Texts, Kind::Text),
            ];
            serde_json::to_vec(&Compute::Script(script, columns)).unwrap()
        };
        let run = |source: &str| {
            let code = compute(source);
            let (longs, doubles, own) = (&[0][..], &[2.0, 1.0][..], &[&b"x"[..], b"a"][..]);
            let all = texts(&code, 2.0, &[longs], &[doubles], &[own]);
            let all: Vec<_> = all
                .iter()
                .map(|text| String::from_utf8_lossy(text))
                .collect();
            (
                number(&code, 2.0, &[longs], &[doubles], &[own]),
                all.join("|"),
            )
        };
        assert_eq!(run("_score + doc['v'].value"), (3.0, "3.0".to_owned()));
        assert_eq!(run("doc['k']").1, "a|x");
        assert_eq!(run("doc['t'].value.year").0, 1970.0);
        assert_eq!(run("emit('a'); emit('b')").1, "a|b");
        // A vector keeps its order.
        assert_eq!(run("dotProduct(params.q, doc['v'])").0, 2.0);
        assert_eq!(
            run("def x = 1; if (x > 1) { return 5 }"),
            (0.0, String::new())
        );
        assert!(run("def x = null; x.foo").0.is_nan());
        assert!(run("doc['v'].value > 0 ? null : 1").0.is_nan());
    }

    #[mz_ore::test]
    fn features_lose_their_low_bits() {
        let feature = |name: Option<&str>, values: &[f64]| {
            let name = name.map(str::to_owned);
            let code = serde_json::to_vec(&Compute::Feature { name }).unwrap();
            number(&code, 0.0, &[], &[values], &[&[b"a", b"b"]])
        };
        assert_eq!(feature(None, &[0.1, 5.0]), 0.099853515625);
        assert_eq!(feature(Some("b"), &[0.1, 5.0]), 5.0);
        assert_eq!(feature(Some("c"), &[0.1, 5.0]), 0.0);
        assert_eq!(feature(None, &[]), 0.0);
    }

    #[mz_ore::test]
    fn vectors_have_the_scores_of_opensearch() {
        let score = |space, own: &[f64]| {
            let query = vec![1.0, 2.0];
            doubles(&Compute::VectorScore { query, space }, own)
        };
        for (space, expected) in [
            (Space::L2, 0.1),
            (Space::L1, 0.25),
            (Space::Linf, 0.25),
            (Space::Hamming, 1.0 / 3.0),
            (Space::InnerProduct, 9.0),
            (Space::Cosine, 0.9),
        ] {
            assert!((score(space, &[4.0, 2.0]) - expected).abs() < 1e-6);
            assert_eq!(score(space, &[]), 0.0);
            assert!(score(space, &[1.0]).is_nan());
        }
        assert_eq!(score(Space::InnerProduct, &[-1.0, -1.0]), 0.25);
        assert_eq!(score(Space::Cosine, &[0.0, 0.0]), 0.5);
    }
}
