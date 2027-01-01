// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Distances and cells on the sphere with the arithmetic that Lucene uses, so that results agree
//! to the last digit that anybody looks at.

use std::f64::consts::{FRAC_PI_2, PI};
use std::sync::LazyLock;

/// In meters.
const EARTH_MEAN_RADIUS: f64 = 6_371_008.7714;

const TURN: usize = 1 << 11;
const ASIN_STEPS: usize = 1 << 13;

/// `SloppyMath`'s tables for the cosine and the arc sine.
struct Tables {
    /// Sine and cosine.
    turn: Vec<(f64, f64)>,
    /// The arc sine and its derivatives over the factorials.
    asin: Vec<[f64; 5]>,
    asin_step: f64,
}

const PIO2_HI: f64 = f64::from_bits(0x3FF9_21FB_5440_0000);
const PIO2_LO: f64 = f64::from_bits(0x3DD0_B461_1A62_6331);

#[allow(clippy::as_conversions)]
const TURN_HI: f64 = 4.0 * PIO2_HI / TURN as f64;
#[allow(clippy::as_conversions)]
const TURN_LO: f64 = 4.0 * PIO2_LO / TURN as f64;

#[allow(clippy::as_conversions)]
static TABLES: LazyLock<Tables> = LazyLock::new(|| {
    let turn = (0..=TURN).map(|i| {
        let angle = i as f64 * TURN_HI + i as f64 * TURN_LO;
        let sin = if i % (TURN / 2) == 0 {
            0.0
        } else {
            angle.sin()
        };
        let cos = if i % (TURN / 2) == TURN / 4 {
            0.0
        } else {
            angle.cos()
        };
        (sin, cos)
    });
    let asin_step = 73f64.to_radians().sin() / ASIN_STEPS as f64;
    let asin = (0..=ASIN_STEPS).map(|i| {
        let x = i as f64 * asin_step;
        let inverse = 1.0 / (1.0 - x * x);
        let half = inverse.sqrt();
        let d2 = half * inverse;
        let d3 = d2 * inverse;
        let d4 = d3 * inverse;
        [
            x.asin(),
            half,
            x * d2 * (1.0 / 2.0),
            (1.0 + 2.0 * x * x) * d3 * (1.0 / 6.0),
            (5.0 + 2.0 * x * (2.0 + x * (5.0 - 2.0 * x))) * d4 * (1.0 / 24.0),
        ]
    });
    Tables {
        turn: turn.collect(),
        asin: asin.collect(),
        asin_step,
    }
});

#[allow(clippy::as_conversions)]
fn cos(a: f64) -> f64 {
    let a = a.abs();
    // Lucene's bound is lower, but no angle here is above a few turns.
    if !(a < 1000.0) {
        return a.cos();
    }
    let index = (a * (1.0 / (TURN_HI + TURN_LO)) + 0.5) as usize;
    let delta = (a - index as f64 * TURN_HI) - index as f64 * TURN_LO;
    let (sin, cos) = TABLES.turn[index & (TURN - 1)];
    cos + delta
        * (-sin
            + delta
                * (-cos * (1.0 / 2.0) + delta * (sin * (1.0 / 6.0) + delta * cos * (1.0 / 24.0))))
}

#[allow(clippy::as_conversions)]
fn asin(a: f64) -> f64 {
    let index = (a * (1.0 / TABLES.asin_step) + 0.5) as usize;
    match TABLES.asin.get(index) {
        Some([value, d1, d2, d3, d4]) if a >= 0.0 && index < ASIN_STEPS => {
            let delta = a - index as f64 * TABLES.asin_step;
            value + delta * (d1 + delta * (d2 + delta * (d3 + delta * d4)))
        }
        _ => a.asin(),
    }
}

/// Refuses coordinates that are not on the earth.
pub fn check(lat: f64, lon: f64) -> Result<(f64, f64), String> {
    if !(-90.0..=90.0).contains(&lat) {
        return Err(format!(
            "invalid latitude {lat:?}; must be between -90.0 and 90.0"
        ));
    }
    if !(-180.0..=180.0).contains(&lon) {
        return Err(format!(
            "invalid longitude {lon:?}; must be between -180.0 and 180.0"
        ));
    }
    Ok((lat, lon))
}

/// Continues over the poles and around the earth, as OpenSearch does for a point in a shape.
pub fn normalized((mut lat, mut lon): (f64, f64)) -> (f64, f64) {
    let turned = |n: f64| match n % 360.0 {
        n if n > 180.0 => n - 360.0,
        n if n <= -180.0 => n + 360.0,
        n => n,
    };
    if check(lat, lon).is_ok() {
        return (lat, lon);
    }
    lat = turned(lat);
    if lat.abs() > 90.0 {
        lat = 180f64.copysign(lat) - lat;
        lon += 180.0;
    }
    (lat, turned(lon))
}

/// The distance over the sphere in meters. Points are latitude and longitude.
pub fn arc_distance((lat1, lon1): (f64, f64), (lat2, lon2): (f64, f64)) -> f64 {
    let x1 = lat1.to_radians();
    let x2 = lat2.to_radians();
    let h1 = 1.0 - cos(x1 - x2);
    let h2 = 1.0 - cos((lon1 - lon2).to_radians());
    let h = h1 + cos(x1) * cos(x2) * h2;
    let h = f64::from_bits(h.to_bits() & !7);
    EARTH_MEAN_RADIUS * 2.0 * asin((h * 0.5).sqrt().min(1.0))
}

/// The distance as if the surroundings of the points were flat, in meters.
pub fn plane_distance((lat1, lon1): (f64, f64), (lat2, lon2): (f64, f64)) -> f64 {
    let x = (lon2 - lon1).to_radians() * ((lat2 + lat1) / 2.0).to_radians().cos();
    let y = (lat2 - lat1).to_radians();
    (x * x + y * y).sqrt() * EARTH_MEAN_RADIUS
}

const CELLS: f64 = 4_294_967_296.0;

/// The number of the cell that Lucene stores for a coordinate from `-half` to `half`.
#[allow(clippy::as_conversions)]
fn encode(value: f64, half: f64) -> i32 {
    // The conversion saturates, which is what is needed at `half`.
    (value / (2.0 * half / CELLS)).floor() as i32
}

/// A point with the precision that an index keeps, as latitude and longitude.
pub fn stored((lat, lon): (f64, f64)) -> (f64, f64) {
    let decode = |value: f64, half: f64| f64::from(encode(value, half)) * (2.0 * half / CELLS);
    (decode(lat, 90.0), decode(lon, 180.0))
}

/// The cell of a point on a web map, as zoom, column and row.
#[allow(clippy::as_conversions)]
pub fn tile((lat, lon): (f64, f64), zoom: u32) -> String {
    let tiles = f64::from(1u32 << zoom.min(29));
    let x = ((lon + 180.0) / 360.0 * tiles).floor();
    let sin = cos(FRAC_PI_2 - lat.to_radians());
    let y = ((0.5 - ((1.0 + sin) / (1.0 - sin)).ln() / (4.0 * PI)) * tiles).floor();
    let bound = |n: f64| n.clamp(0.0, tiles - 1.0) as i64;
    format!("{zoom}/{}/{}", bound(x), bound(y))
}

const BASE_32: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";

pub fn geohash((lat, lon): (f64, f64), length: u32) -> String {
    // Moves the sign so that the cells count from the smallest coordinate.
    let bits = |value: f64, half: f64| encode(value, half).cast_unsigned() ^ (1 << 31);
    let (lat, lon) = (bits(lat, 90.0), bits(lon, 180.0));
    let bit = |i: u32| {
        let from = if i % 2 == 0 { lon } else { lat };
        (from >> (31 - i / 2)) & 1
    };
    let cell = |c: u32| (0..5).fold(0, |cell, i| cell << 1 | bit(5 * c + i));
    let digit = |cell: u32| char::from(BASE_32[usize::try_from(cell).unwrap_or(0)]);
    (0..length.min(12)).map(|c| digit(cell(c))).collect()
}

/// The south west corner of the cell of a geohash.
pub fn parse_geohash(hash: &str) -> Option<(f64, f64)> {
    if hash.is_empty() || hash.len() > 12 {
        return None;
    }
    let (mut lat, mut lon) = ((-90.0, 90.0), (-180.0, 180.0));
    let mut even = true;
    for c in hash.bytes() {
        let digit = BASE_32.iter().position(|digit| *digit == c)?;
        for shift in (0..5).rev() {
            let range: &mut (f64, f64) = if even { &mut lon } else { &mut lat };
            let middle = (range.0 + range.1) / 2.0;
            if digit >> shift & 1 == 1 {
                range.0 = middle;
            } else {
                range.1 = middle;
            }
            even = !even;
        }
    }
    Some((lat.0, lon.0))
}

/// Reads `lat,lon`, a point as WKT or a geohash.
pub fn parse_point(text: &str) -> Option<(f64, f64)> {
    let text = text.trim();
    let number = |text: &str| text.trim().parse().ok().filter(|n: &f64| n.is_finite());
    let prefix = text.get(..5).unwrap_or("");
    if prefix.eq_ignore_ascii_case("point") {
        let inner = text[5..].trim().strip_prefix('(')?.strip_suffix(')')?;
        let mut parts = inner.split_whitespace();
        let (lon, lat) = (number(parts.next()?)?, number(parts.next()?)?);
        // A third number is a height, which nothing uses.
        return (parts.count() < 2).then_some((lat, lon));
    }
    if let Some((lat, lon)) = text.split_once(',') {
        let lon = lon.split_once(',').map_or(lon, |(lon, _)| lon);
        return Some((number(lat)?, number(lon)?));
    }
    parse_geohash(text)
}

/// Reads a distance like `12km`, in meters unless it says otherwise.
pub fn parse_distance(text: &str) -> Option<f64> {
    let text = text.trim();
    let units: &[(&str, f64)] = &[
        ("nauticalmiles", 1852.0),
        ("kilometers", 1000.0),
        ("centimeters", 0.01),
        ("millimeters", 0.001),
        ("meters", 1.0),
        ("miles", 1609.344),
        ("yards", 0.9144),
        ("inch", 0.0254),
        ("feet", 0.3048),
        ("nmi", 1852.0),
        ("NM", 1852.0),
        ("km", 1000.0),
        ("cm", 0.01),
        ("mm", 0.001),
        ("mi", 1609.344),
        ("yd", 0.9144),
        ("in", 0.0254),
        ("ft", 0.3048),
        ("m", 1.0),
    ];
    let (number, unit) = units
        .iter()
        .find_map(|(name, meters)| Some((text.strip_suffix(name)?, *meters)))
        .unwrap_or((text, 1.0));
    let number: f64 = number.trim().parse().ok()?;
    number.is_finite().then_some(number * unit)
}
