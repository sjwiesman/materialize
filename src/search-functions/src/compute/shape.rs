// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Shapes, how to read them, and how two of them lie to each other.
//!
//! Lines between points are straight in longitude and latitude, as Lucene has them.

use serde_json::Value;

use super::{Relation, Shape};
use crate::geo;

type Point = (f64, f64);

const MAX_DEPTH: usize = 32;

/// Reads GeoJSON or WKT.
pub fn parse(value: &Value, depth: usize) -> Result<Shape, String> {
    if depth > MAX_DEPTH {
        return Err(format!("a shape has more than {MAX_DEPTH} levels"));
    }
    let object = match value {
        Value::String(text) => return Wkt { rest: text }.shape(0),
        Value::Object(object) => object,
        _ => return Err("shape must be an object consisting of type and coordinates".to_owned()),
    };
    let typ = object.get("type").and_then(Value::as_str);
    let typ = typ.ok_or("shape type not included")?;
    let coordinates = || {
        let coordinates = object.get("coordinates");
        coordinates.ok_or_else(|| "shape coordinates not included".to_owned())
    };
    let many = |read: fn(&Value) -> Result<Shape, String>| {
        let shapes = list(coordinates()?)?.iter().map(read);
        Ok(Shape::Many(shapes.collect::<Result<_, String>>()?))
    };
    match typ.to_ascii_lowercase().as_str() {
        "point" => read_point(coordinates()?),
        "linestring" => read_line(coordinates()?),
        "polygon" => {
            let mut polygon = read_polygon(coordinates()?)?;
            let orientation = object.get("orientation").and_then(Value::as_str);
            let left = ["left", "cw", "clockwise"];
            if orientation.is_some_and(|o| left.contains(&&*o.to_ascii_lowercase())) {
                if let Shape::Polygon(rings) = &mut polygon {
                    // Without it, the other direction says the same.
                    rings[0].reverse();
                }
            }
            Ok(polygon)
        }
        "multipoint" => many(read_point),
        "multilinestring" => many(read_line),
        "multipolygon" => many(read_polygon),
        "envelope" => match &points(coordinates()?)?[..] {
            [(left, top), (right, bottom)] => rectangle(*left, *right, *top, *bottom),
            corners => Err(format!(
                "invalid number of points [{}] provided for geo_shape [envelope] when expecting \
                 an array of 2 coordinates",
                corners.len()
            )),
        },
        "circle" => {
            let (x, y) = point(coordinates()?)?;
            let radius = match object.get("radius") {
                Some(Value::String(text)) => geo::parse_distance(text),
                Some(radius) => radius.as_f64(),
                None => return Err("field [radius] is missing".to_owned()),
            };
            circle(x, y, radius.ok_or("failed to parse [radius]")?)
        }
        "geometrycollection" => {
            let shapes = object.get("geometries").ok_or("geometries not included")?;
            let shapes = list(shapes)?.iter().map(|shape| parse(shape, depth + 1));
            Ok(Shape::Many(shapes.collect::<Result<_, _>>()?))
        }
        _ => Err(format!("unknown geo_shape [{typ}]")),
    }
}

fn list(value: &Value) -> Result<&Vec<Value>, String> {
    value
        .as_array()
        .ok_or_else(|| "coordinates must be an array".to_owned())
}

fn point(value: &Value) -> Result<Point, String> {
    match &list(value)?[..] {
        // The third is a height, which nothing uses.
        [x, y] | [x, y, _] => match (x.as_f64(), y.as_f64()) {
            (Some(x), Some(y)) => Ok((x, y)),
            _ => Err("geo coordinates must be numbers".to_owned()),
        },
        _ => Err("a point needs two coordinates".to_owned()),
    }
}

fn points(value: &Value) -> Result<Vec<Point>, String> {
    list(value)?.iter().map(point).collect()
}

fn read_point(value: &Value) -> Result<Shape, String> {
    point(value).map(|(x, y)| Shape::Point(x, y))
}

fn read_line(value: &Value) -> Result<Shape, String> {
    line(points(value)?)
}

fn read_polygon(value: &Value) -> Result<Shape, String> {
    let rings = list(value)?.iter().map(points);
    polygon(rings.collect::<Result<_, _>>()?)
}

fn line(points: Vec<Point>) -> Result<Shape, String> {
    if points.len() < 2 {
        return Err(format!(
            "invalid number of points in LineString (found [{}] - must be >= 2)",
            points.len()
        ));
    }
    Ok(Shape::Line(points))
}

fn polygon(rings: Vec<Vec<Point>>) -> Result<Shape, String> {
    if rings.is_empty() {
        return Err("a polygon needs a ring".to_owned());
    }
    for ring in &rings {
        if ring.len() < 4 {
            return Err(format!(
                "invalid number of points in LinearRing (found [{}] - must be >= 4)",
                ring.len()
            ));
        }
        if ring.first() != ring.last() {
            return Err("invalid LinearRing found (coordinates are not closed)".to_owned());
        }
    }
    Ok(Shape::Polygon(rings))
}

fn rectangle(left: f64, right: f64, top: f64, bottom: f64) -> Result<Shape, String> {
    if bottom > top {
        return Err(format!("max y cannot be less than min y: {top} < {bottom}"));
    }
    Ok(Shape::Box {
        top,
        left,
        bottom,
        right,
    })
}

fn circle(x: f64, y: f64, radius: f64) -> Result<Shape, String> {
    if !(radius >= 0.0) {
        return Err(format!("Circle radius [{radius}] cannot be negative"));
    }
    Ok(Shape::Circle { x, y, radius })
}

struct Wkt<'a> {
    rest: &'a str,
}

impl<'a> Wkt<'a> {
    /// A parenthesis, a comma, or anything between those and spaces.
    fn token(&mut self) -> Option<&'a str> {
        let text = self.rest.trim_start();
        let first = text.chars().next()?;
        let end = if "(),".contains(first) {
            1
        } else {
            let end = text.find(|c: char| c.is_whitespace() || "(),".contains(c));
            end.unwrap_or(text.len())
        };
        let (token, rest) = text.split_at(end);
        self.rest = rest;
        Some(token)
    }

    fn eat(&mut self, token: &str) -> bool {
        let before = self.rest;
        let found = self.token() == Some(token);
        if !found {
            self.rest = before;
        }
        found
    }

    fn expect(&mut self, token: &str) -> Result<(), String> {
        let found = self.token().unwrap_or("END-OF-STREAM");
        if found == token {
            return Ok(());
        }
        Err(format!("expected [{token}] but found [{found}]"))
    }

    fn number(&mut self) -> Result<f64, String> {
        let token = self.token().unwrap_or("END-OF-STREAM");
        let number = token.parse().ok().filter(|n: &f64| n.is_finite());
        number.ok_or_else(|| format!("expected number but found [{token}]"))
    }

    fn point(&mut self) -> Result<Point, String> {
        let point = (self.number()?, self.number()?);
        let before = self.rest;
        // A third is a height, which nothing uses.
        if self.token().is_some_and(|token| "(),".contains(token)) || self.rest == before {
            self.rest = before;
        } else {
            self.rest = before;
            self.number()?;
        }
        Ok(point)
    }

    /// A list in parentheses.
    fn list<T>(
        &mut self,
        mut read: impl FnMut(&mut Self) -> Result<T, String>,
    ) -> Result<Vec<T>, String> {
        self.expect("(")?;
        let mut list = vec![read(self)?];
        while self.eat(",") {
            list.push(read(self)?);
        }
        self.expect(")")?;
        Ok(list)
    }

    fn shape(&mut self, depth: usize) -> Result<Shape, String> {
        if depth > MAX_DEPTH {
            return Err(format!("a shape has more than {MAX_DEPTH} levels"));
        }
        let typ = self.token().unwrap_or("").to_ascii_lowercase();
        let known = [
            "point",
            "linestring",
            "polygon",
            "multipoint",
            "multilinestring",
            "multipolygon",
            "envelope",
            "bbox",
            "circle",
            "geometrycollection",
        ];
        if !known.contains(&&*typ) {
            return Err(format!("Unknown geometry type: {typ}"));
        }
        let before = self.rest;
        if self
            .token()
            .is_some_and(|t| t.eq_ignore_ascii_case("empty"))
        {
            return Ok(Shape::Many(Vec::new()));
        }
        self.rest = before;
        let many = |shapes: Vec<Shape>| Ok(Shape::Many(shapes));
        match typ.as_str() {
            "point" => match self.list(Self::point)?[..] {
                [(x, y)] => Ok(Shape::Point(x, y)),
                _ => Err("a point needs two coordinates".to_owned()),
            },
            "linestring" => line(self.list(Self::point)?),
            "polygon" => polygon(self.list(|own| own.list(Self::point))?),
            "multipoint" => many(self.list(|own| {
                let nested = own.eat("(");
                let (x, y) = own.point()?;
                if nested {
                    own.expect(")")?;
                }
                Ok(Shape::Point(x, y))
            })?),
            "multilinestring" => many(self.list(|own| line(own.list(Self::point)?))?),
            "multipolygon" => {
                many(self.list(|own| polygon(own.list(|own| own.list(Self::point))?))?)
            }
            "circle" => {
                self.expect("(")?;
                let (x, y) = self.point()?;
                let radius = self.number()?;
                self.expect(")")?;
                circle(x, y, radius)
            }
            "geometrycollection" => many(self.list(|own| own.shape(depth + 1))?),
            _ => match self.list(Self::number)?[..] {
                [left, right, top, bottom] => rectangle(left, right, top, bottom),
                _ => Err("an envelope needs four numbers".to_owned()),
            },
        }
    }
}

/// A shape without other shapes in it that does not cross the date line.
#[derive(Clone, Debug)]
enum Part {
    Point(Point),
    Line(Vec<Point>),
    /// The outer ring and then the holes, all closed.
    Polygon(Vec<Vec<Point>>),
    Circle(Point, f64),
}

/// A shape that is ready to compare.
#[derive(Clone, Debug)]
pub struct Area {
    parts: Vec<Part>,
    cartesian: bool,
}

impl Area {
    /// A shape of a document has the precision that an index keeps. Of a query on the sphere, only
    /// points do.
    pub fn new(shape: &Shape, cartesian: bool, indexed: bool) -> Area {
        let mut parts = Vec::new();
        collect(shape, cartesian, &mut parts);
        for part in &mut parts {
            match part {
                Part::Point(point) => *point = stored(*point, cartesian),
                Part::Circle(center, radius) if cartesian => {
                    *center = stored(*center, true);
                    *radius = stored((*radius, 0.0), true).0;
                }
                Part::Line(points) if indexed || cartesian => {
                    points.iter_mut().for_each(|p| *p = stored(*p, cartesian));
                }
                Part::Polygon(rings) if indexed || cartesian => {
                    let points = rings.iter_mut().flatten();
                    points.for_each(|p| *p = stored(*p, cartesian));
                }
                _ => {}
            }
        }
        Area { parts, cartesian }
    }

    /// About how many bytes this takes.
    pub fn weight(&self) -> usize {
        let points = self.parts.iter().map(|part| match part {
            Part::Point(_) | Part::Circle(..) => 1,
            Part::Line(points) => points.len(),
            Part::Polygon(rings) => rings.iter().map(Vec::len).sum(),
        });
        128 + 64 * points.sum::<usize>()
    }

    pub fn has(&self, point: Point) -> bool {
        self.parts
            .iter()
            .any(|part| self.touch(part, &Part::Point(point)))
    }

    /// Whether this, of a document, has the relation to the shape of a query.
    pub fn relates(&self, relation: Relation, query: &Area) -> bool {
        match relation {
            Relation::Intersects => self.intersects(query),
            Relation::Disjoint => !self.intersects(query),
            Relation::Within => self.within(query),
            Relation::Contains => query.within(self),
        }
    }

    fn intersects(&self, other: &Area) -> bool {
        let mut parts = self.parts.iter();
        parts.any(|a| other.parts.iter().any(|b| self.touch(a, b)))
    }

    fn within(&self, other: &Area) -> bool {
        let inside = |a: &Part| other.parts.iter().any(|b| self.covers(b, a));
        !self.parts.is_empty() && self.parts.iter().all(inside)
    }

    fn distance(&self, (x1, y1): Point, (x2, y2): Point) -> f64 {
        if self.cartesian {
            (x1 - x2).hypot(y1 - y2)
        } else {
            geo::arc_distance((y1, x1), (y2, x2))
        }
    }

    fn touch(&self, a: &Part, b: &Part) -> bool {
        match (a, b) {
            (Part::Point(a), Part::Point(b)) => a == b,
            (Part::Point(p), Part::Line(line)) | (Part::Line(line), Part::Point(p)) => {
                line.windows(2).any(|s| on(s[0], s[1], *p))
            }
            (Part::Point(p), Part::Polygon(rings)) | (Part::Polygon(rings), Part::Point(p)) => {
                polygon_has(rings, *p)
            }
            (Part::Line(a), Part::Line(b)) => meet(a, b),
            (Part::Line(line), Part::Polygon(rings)) | (Part::Polygon(rings), Part::Line(line)) => {
                line.iter().any(|p| polygon_has(rings, *p))
                    || rings.iter().any(|ring| meet(ring, line))
            }
            (Part::Polygon(a), Part::Polygon(b)) => {
                a[0].iter().any(|p| polygon_has(b, *p))
                    || b[0].iter().any(|p| polygon_has(a, *p))
                    || a.iter().any(|a| b.iter().any(|b| meet(a, b)))
            }
            (Part::Circle(center, radius), other) | (other, Part::Circle(center, radius)) => {
                let near = |points: &[Point]| {
                    points
                        .windows(2)
                        .any(|s| self.distance(*center, closest(s[0], s[1], *center)) <= *radius)
                };
                match other {
                    Part::Point(p) => self.distance(*center, *p) <= *radius,
                    Part::Line(line) => near(line),
                    Part::Polygon(rings) => {
                        polygon_has(rings, *center) || rings.iter().any(|ring| near(ring))
                    }
                    Part::Circle(other, more) => self.distance(*center, *other) <= radius + more,
                }
            }
        }
    }

    /// Whether `inner` is completely in `outer`.
    fn covers(&self, outer: &Part, inner: &Part) -> bool {
        if let Part::Point(_) = inner {
            return self.touch(outer, inner);
        }
        match (outer, inner) {
            (Part::Polygon(rings), Part::Line(line)) => path_in(rings, line),
            (Part::Polygon(rings), Part::Polygon(inner_rings)) => {
                let apart = |hole: &Vec<Point>| {
                    let hole = Part::Polygon(vec![hole.clone()]);
                    !self.touch(&hole, inner)
                };
                path_in(&rings[..1], &inner_rings[0]) && rings[1..].iter().all(apart)
            }
            (Part::Polygon(rings), Part::Circle(center, radius)) => {
                polygon_has(rings, *center)
                    && rings.iter().all(|ring| {
                        ring.windows(2).all(|s| {
                            self.distance(*center, closest(s[0], s[1], *center)) >= *radius
                        })
                    })
            }
            (Part::Circle(center, radius), Part::Line(points)) => {
                points.iter().all(|p| self.distance(*center, *p) <= *radius)
            }
            (Part::Circle(center, radius), Part::Polygon(rings)) => rings[0]
                .iter()
                .all(|p| self.distance(*center, *p) <= *radius),
            (Part::Circle(center, radius), Part::Circle(other, less)) => {
                self.distance(*center, *other) + less <= *radius
            }
            _ => false,
        }
    }
}

/// Refuses what cannot be the shape of a query.
pub fn check(shape: &Shape, cartesian: bool) -> Result<(), String> {
    match shape {
        Shape::Point(x, y) | Shape::Circle { x, y, .. } if !cartesian => {
            geo::check(*y, *x).map(|_| ())
        }
        Shape::Box {
            top,
            left,
            bottom,
            right,
        } => {
            if !cartesian {
                geo::check(*top, *left)?;
                geo::check(*bottom, *right)?;
            } else if left > right {
                return Err(format!(
                    "minX must be lower than maxX, got {left:?} > {right:?}"
                ));
            }
            Ok(())
        }
        Shape::Line(points) if !cartesian => points
            .iter()
            .try_for_each(|(_, y)| geo::check(*y, 0.0).map(|_| ())),
        Shape::Polygon(rings) if !cartesian => {
            let mut points = rings.iter().flatten();
            points.try_for_each(|(_, y)| geo::check(*y, 0.0).map(|_| ()))
        }
        Shape::Many(shapes) => shapes.iter().try_for_each(|shape| check(shape, cartesian)),
        _ => Ok(()),
    }
}

pub fn has_line(shape: &Shape) -> bool {
    match shape {
        Shape::Line(_) => true,
        Shape::Many(shapes) => shapes.iter().any(has_line),
        _ => false,
    }
}

/// A coordinate pair of x and y as an index keeps it.
pub fn stored((x, y): Point, cartesian: bool) -> Point {
    if cartesian {
        #[allow(clippy::as_conversions)]
        let single = |n: f64| f64::from(n as f32);
        (single(x), single(y))
    } else {
        let (lat, lon) = geo::stored((y, x));
        (lon, lat)
    }
}

fn collect(shape: &Shape, cartesian: bool, parts: &mut Vec<Part>) {
    match shape {
        Shape::Point(x, y) if cartesian => parts.push(Part::Point((*x, *y))),
        Shape::Point(x, y) => {
            let (lat, lon) = geo::normalized((*y, *x));
            parts.push(Part::Point((lon, lat)));
        }
        Shape::Line(points) if cartesian => parts.push(Part::Line(points.clone())),
        Shape::Line(points) => {
            parts.extend(cut_line(points).into_iter().map(Part::Line));
        }
        Shape::Polygon(rings) if rings.iter().any(Vec::is_empty) || rings.is_empty() => {}
        Shape::Polygon(rings) if cartesian => parts.push(Part::Polygon(rings.clone())),
        Shape::Polygon(rings) => {
            let mut rings = rings.clone();
            let (least, most) = range(&rings[0]);
            if clockwise(&rings[0]) && most - least > 180.0 && most - least != 360.0 {
                // OpenSearch takes this for a polygon that goes over the date line.
                for point in rings.iter_mut().flatten().filter(|point| point.0 < 0.0) {
                    point.0 += 360.0;
                }
            }
            for turn in turns(&rings[0]) {
                let mut kept = rings.iter().map(|ring| {
                    let moved: Vec<_> = ring.iter().map(|(x, y)| (x + turn, *y)).collect();
                    clipped(&clipped(&moved, 1.0), -1.0)
                });
                let outer = kept.next().filter(|ring| {
                    let (least, most) = range(ring);
                    ring.len() >= 4 && least < most
                });
                let Some(outer) = outer else {
                    continue;
                };
                let holes = kept.filter(|ring| ring.len() >= 4);
                parts.push(Part::Polygon([outer].into_iter().chain(holes).collect()));
            }
        }
        Shape::Box {
            top,
            left,
            bottom,
            right,
        } => {
            let mut push = |left: f64, right: f64| {
                let corners = [
                    (left, *bottom),
                    (right, *bottom),
                    (right, *top),
                    (left, *top),
                    (left, *bottom),
                ];
                parts.push(Part::Polygon(vec![corners.to_vec()]));
            };
            if left > right && !cartesian {
                push(*left, 180.0);
                push(-180.0, *right);
            } else {
                push(left.min(*right), left.max(*right));
            }
        }
        Shape::Circle { x, y, radius } => parts.push(Part::Circle((*x, *y), *radius)),
        Shape::Many(shapes) => {
            for shape in shapes {
                collect(shape, cartesian, parts);
            }
        }
    }
}

/// The least and the largest x.
fn range(points: &[Point]) -> (f64, f64) {
    let xs = || points.iter().map(|(x, _)| *x);
    let least = xs().fold(f64::INFINITY, f64::min);
    (least, xs().fold(f64::NEG_INFINITY, f64::max))
}

fn clockwise(ring: &[Point]) -> bool {
    let twice_the_area = ring.windows(2).map(|s| s[0].0 * s[1].1 - s[1].0 * s[0].1);
    twice_the_area.sum::<f64>() < 0.0
}

/// What to add to longitudes so that each part of a path comes to lie between -180 and 180 once.
fn turns(points: &[Point]) -> impl Iterator<Item = f64> + use<> {
    // More is no use, since then the path covers all longitudes.
    const MAX_TURNS: u8 = 8;
    let (least, most) = range(points);
    let turn = |x: f64| ((x + 180.0) / 360.0).floor();
    let (first, last) = (turn(least), turn(most));
    let offsets = (0..=MAX_TURNS).map(f64::from);
    offsets
        .take_while(move |offset| first + offset <= last)
        .map(move |offset| (first + offset) * -360.0)
}

/// Where an edge is at a longitude.
fn at((x1, y1): Point, (x2, y2): Point, x: f64) -> Point {
    (x, y1 + (y2 - y1) * (x - x1) / (x2 - x1))
}

/// What of a ring is not beyond the date line, on the side that `sign` says.
fn clipped(ring: &[Point], sign: f64) -> Vec<Point> {
    let inside = |p: &Point| p.0 * sign <= 180.0;
    let mut result = Vec::new();
    for edge in ring.windows(2) {
        let (a, b) = (edge[0], edge[1]);
        if inside(&a) {
            result.push(a);
        }
        if inside(&a) != inside(&b) {
            result.push(at(a, b, 180.0 * sign));
        }
    }
    if let Some(first) = result.first() {
        result.push(*first);
    }
    result
}

fn cut_line(points: &[Point]) -> Vec<Vec<Point>> {
    let mut lines = Vec::new();
    for turn in turns(points) {
        let mut line: Vec<Point> = Vec::new();
        for edge in points.windows(2) {
            let (mut a, mut b) = ((edge[0].0 + turn, edge[0].1), (edge[1].0 + turn, edge[1].1));
            let mut kept = true;
            for limit in [180.0, -180.0] {
                let beyond = |p: Point| p.0 * f64::signum(limit) > 180.0;
                match (beyond(a), beyond(b)) {
                    (true, true) => kept = false,
                    (true, false) => a = at(a, b, limit),
                    (false, true) => b = at(a, b, limit),
                    (false, false) => {}
                }
            }
            if !kept {
                continue;
            }
            if line.last() != Some(&a) {
                if line.len() > 1 {
                    lines.push(std::mem::take(&mut line));
                }
                line = vec![a];
            }
            line.push(b);
        }
        // Lines that only touch the date line from the other side are nothing.
        if line.len() > 1 && !(turn != 0.0 && line.windows(2).all(|s| s[0].0 == s[1].0)) {
            lines.push(line);
        }
    }
    lines
}

/// Which side of a line a point is on.
fn side((x1, y1): Point, (x2, y2): Point, (x, y): Point) -> f64 {
    let side = (x2 - x1) * (y - y1) - (x - x1) * (y2 - y1);
    if side > 0.0 {
        1.0
    } else if side < 0.0 {
        -1.0
    } else {
        0.0
    }
}

fn between(a: Point, b: Point, p: Point) -> bool {
    p.0 >= a.0.min(b.0) && p.0 <= a.0.max(b.0) && p.1 >= a.1.min(b.1) && p.1 <= a.1.max(b.1)
}

fn on(a: Point, b: Point, p: Point) -> bool {
    between(a, b, p) && side(a, b, p) == 0.0
}

/// Whether two edges go through each other, not only touch.
fn cross(a: Point, b: Point, c: Point, d: Point) -> bool {
    side(a, b, c) * side(a, b, d) < 0.0 && side(c, d, a) * side(c, d, b) < 0.0
}

/// Whether two paths have a point in common.
fn meet(a: &[Point], b: &[Point]) -> bool {
    a.windows(2).any(|s| {
        b.windows(2).any(|t| {
            cross(s[0], s[1], t[0], t[1])
                || on(s[0], s[1], t[0])
                || on(s[0], s[1], t[1])
                || on(t[0], t[1], s[0])
                || on(t[0], t[1], s[1])
        })
    })
}

/// Whether a point is in a ring or on it.
fn ring_has(ring: &[Point], p: Point) -> bool {
    let mut inside = false;
    for edge in ring.windows(2) {
        let (a, b) = (edge[0], edge[1]);
        if on(a, b, p) {
            return true;
        }
        if (a.1 > p.1) != (b.1 > p.1) && p.0 < (b.0 - a.0) * (p.1 - a.1) / (b.1 - a.1) + a.0 {
            inside = !inside;
        }
    }
    inside
}

/// The edge of a hole is part of the hole.
fn polygon_has(rings: &[Vec<Point>], p: Point) -> bool {
    ring_has(&rings[0], p) && !rings[1..].iter().any(|hole| ring_has(hole, p))
}

/// Whether all of a path is in a polygon.
fn path_in(rings: &[Vec<Point>], path: &[Point]) -> bool {
    path.iter().all(|p| polygon_has(rings, *p))
        && path.windows(2).all(|s| {
            let middle = ((s[0].0 + s[1].0) / 2.0, (s[0].1 + s[1].1) / 2.0);
            let mut edges = rings.iter().flat_map(|ring| ring.windows(2));
            polygon_has(rings, middle) && !edges.any(|t| cross(s[0], s[1], t[0], t[1]))
        })
}

/// The point of an edge that is closest, measured in the plane.
fn closest(a: Point, b: Point, p: Point) -> Point {
    let (dx, dy) = (b.0 - a.0, b.1 - a.1);
    let length = dx * dx + dy * dy;
    if length == 0.0 {
        return a;
    }
    let along = (((p.0 - a.0) * dx + (p.1 - a.1) * dy) / length).clamp(0.0, 1.0);
    (a.0 + along * dx, a.1 + along * dy)
}
