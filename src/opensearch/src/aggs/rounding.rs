// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The buckets of histograms.

use crate::date_format::Zone;
use crate::dates::Unit;
use crate::value;

pub const DAY: i64 = 86_400_000;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Interval {
    Number(f64),
    /// In milliseconds.
    Fixed(i64),
    Calendar(Unit),
}

/// Puts values in buckets, which have increasing keys.
///
/// Keys are consecutive numbers, but for intervals below a day in a zone that changes its offset. A
/// local time can be there twice then, so those keys are when the bucket starts.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rounding {
    pub interval: Interval,
    pub zone: Zone,
    /// How much later than usual buckets start.
    pub shift: f64,
}

impl Interval {
    /// The length of an interval of time, unless it depends on the calendar.
    fn length(self) -> Option<i64> {
        match self {
            Interval::Fixed(length) => Some(length),
            Interval::Calendar(Unit::Second) => Some(1000),
            Interval::Calendar(Unit::Minute) => Some(60_000),
            Interval::Calendar(Unit::Hour) => Some(3_600_000),
            _ => None,
        }
    }

    /// The expression for the number of the interval with a local time.
    fn index(self, local: &str) -> String {
        if let Some(length) = self.length() {
            return floor_div(local, length);
        }
        let days = floor_div(local, DAY);
        let Interval::Calendar(unit) = self else {
            unreachable!("all others have a length");
        };
        match unit {
            // The epoch was a Thursday.
            Unit::Week => floor_div(&format!("({days}, 3) add"), 7),
            Unit::Month => month(&days),
            Unit::Quarter => floor_div(&month(&days), 3),
            Unit::Year => floor_div(&month(&days), 12),
            _ => days,
        }
    }

    /// The number of the interval with a local time.
    fn index_of(self, local: i64) -> i64 {
        if let Some(length) = self.length() {
            return local.div_euclid(length);
        }
        let month = || {
            use chrono::Datelike;
            let time = chrono::DateTime::from_timestamp_millis(local).unwrap_or_default();
            i64::from(time.year()) * 12 + i64::from(time.month0())
        };
        match self {
            Interval::Calendar(Unit::Week) => (local.div_euclid(DAY) + 3).div_euclid(7),
            Interval::Calendar(Unit::Month) => month(),
            Interval::Calendar(Unit::Quarter) => month().div_euclid(3),
            Interval::Calendar(Unit::Year) => month().div_euclid(12),
            _ => local.div_euclid(DAY),
        }
    }

    /// The local time when an interval starts.
    fn start(self, index: i64) -> i64 {
        if let Some(length) = self.length() {
            return index.saturating_mul(length);
        }
        match self {
            Interval::Calendar(Unit::Week) => (index * 7 - 3) * DAY,
            Interval::Calendar(Unit::Month) => month_start(index),
            Interval::Calendar(Unit::Quarter) => month_start(index * 3),
            Interval::Calendar(Unit::Year) => month_start(index * 12),
            _ => index * DAY,
        }
    }
}

impl Rounding {
    /// The length of intervals whose keys are times.
    fn timed(&self) -> Option<i64> {
        match self.zone {
            Zone::Fixed(_) => None,
            Zone::Named(_) => self.interval.length(),
        }
    }

    pub fn is_consecutive(&self) -> bool {
        self.timed().is_none()
    }

    /// The expression for the key of `v`, which is a float for a [`Interval::Number`] and otherwise
    /// an integer.
    pub fn key(&self) -> String {
        if let Interval::Number(interval) = self.interval {
            return format!(
                "((v, {}) sub, {}) div call ffloor call fint",
                value::float(self.shift),
                value::float(interval)
            );
        }
        let shift = integer(self.shift);
        let time = if shift == 0 {
            "v".into()
        } else {
            format!("(v, {shift}) sub")
        };
        let (first, changes) = self.zone.changes();
        if changes.is_empty() {
            let local = match first {
                0 => time,
                first => format!("({time}, {first}) add"),
            };
            return self.interval.index(&local);
        }
        let offset = |time: &str| {
            let changes = changes.iter();
            let mut terms: Vec<_> = changes
                .map(|(from, by)| format!("(({time}, {from}) ge, {by}) mul"))
                .collect();
            // A deep nest of expressions would be too much for the parser.
            while terms.len() > 1 {
                let pairs = terms.chunks(2).map(|pair| match pair {
                    [a, b] => format!("({a}, {b}) add"),
                    rest => rest[0].clone(),
                });
                terms = pairs.collect();
            }
            format!("({first}, {}) add", terms[0])
        };
        let local = format!("let u = {time} in let o = {} in ", offset("u"));
        match self.timed() {
            None => format!("{local}{}", self.interval.index("(u, o) add")),
            Some(length) => format!(
                "{local}let r = ({}, {length}) mul in let s = (r, o) sub in \
                 let b = {} in (r, b) sub",
                floor_div("(u, o) add", length),
                // If the offset changed since the bucket started, the one before applies.
                offset("s")
            ),
        }
    }

    /// The key of a value.
    pub fn key_of(&self, x: f64) -> i64 {
        if let Interval::Number(interval) = self.interval {
            return integer(((x - self.shift) / interval).floor());
        }
        let time = integer(x - self.shift);
        let offset = self.zone.offset(time);
        match self.timed() {
            None => self.interval.index_of(time.saturating_add(offset)),
            Some(length) => {
                let local = (time + offset).div_euclid(length) * length;
                local - self.zone.offset(local - offset)
            }
        }
    }

    /// Where a bucket starts.
    pub fn start(&self, key: i64) -> f64 {
        if let Interval::Number(interval) = self.interval {
            return float(key) * interval + self.shift;
        }
        let start = match self.timed() {
            None => self.zone.utc(self.interval.start(key)),
            Some(length) => {
                let local = key + self.zone.offset(key);
                if local.rem_euclid(length) == 0 {
                    key
                } else {
                    // Clocks skipped the start.
                    let (_, changes) = self.zone.changes();
                    let last = changes.iter().rev().find(|(at, _)| *at <= key);
                    last.map_or(key, |(at, _)| *at)
                }
            }
        };
        float(start) + self.shift
    }

    /// The key after another.
    pub fn next(&self, key: i64) -> i64 {
        match (self.timed(), self.interval) {
            (None, _) => key + 1,
            (Some(length), Interval::Calendar(_)) => key + length,
            (Some(length), _) => {
                let next = self.zone.utc(key + self.zone.offset(key) + length);
                next.max(key + 1)
            }
        }
    }

    /// The keys of the buckets that start at a value or later, and before another.
    pub fn within(&self, from: Option<f64>, to: Option<f64>) -> (Option<i64>, Option<i64>) {
        // OpenSearch does not consider the offset of numbers here, and includes the end.
        if let Interval::Number(interval) = self.interval {
            let from = from.map(|x| integer((x / interval).ceil()));
            return (from, to.map(|x| integer((x / interval).floor()) + 1));
        }
        let first = |x: f64| {
            let key = self.key_of(x);
            if self.start(key) < x {
                self.next(key)
            } else {
                key
            }
        };
        (from.map(first), to.map(first))
    }
}

/// The intervals that `auto_date_histogram` chooses from, with how many of them a bucket can have.
pub const LEVELS: [(Unit, &[i64], &str); 6] = [
    (Unit::Second, &[1, 5, 10, 30], "s"),
    (Unit::Minute, &[1, 5, 10, 30], "m"),
    (Unit::Hour, &[1, 3, 12], "h"),
    (Unit::Day, &[1, 7], "d"),
    (Unit::Month, &[1, 3], "M"),
    (Unit::Year, &[1, 5, 10, 20, 50, 100], "y"),
];

/// The rounding of one of the [`LEVELS`].
pub fn level(i: usize, zone: Zone) -> Rounding {
    let unit = LEVELS[i].0;
    let interval = Interval::Calendar(unit);
    let zone = match (zone, interval.length()) {
        // Zones only change by whole hours nearly always, and keys must be consecutive.
        (Zone::Named(_), Some(length)) => Zone::Fixed(zone.offset(0).rem_euclid(length)),
        _ => zone,
    };
    Rounding {
        interval,
        zone,
        shift: 0.0,
    }
}

/// The closest float.
#[allow(clippy::as_conversions)]
pub fn float(x: i64) -> f64 {
    x as f64
}

#[allow(clippy::as_conversions)]
pub fn integer(x: f64) -> i64 {
    x as i64
}

/// Integer division that rounds down.
pub fn floor_div(a: &str, b: i64) -> String {
    format!("let a = {a} in ((a, {b}) div, ((a, {b}) rem, 0) lt) sub")
}

/// The month since year 0 of a day since the epoch, in the proleptic Gregorian calendar. This counts
/// days from the first of March of year 0, so that leap days come last.
fn month(days: &str) -> String {
    format!(
        "let z = ({days}, 719468) add in \
         let era = {} in \
         let doe = (z, (era, 146097) mul) sub in \
         let yoe = ((((doe, (doe, 1460) div) sub, (doe, 36524) div) add, (doe, 146096) div) sub, \
         365) div in \
         let doy = (doe, (((yoe, 365) mul, (yoe, 4) div) add, (yoe, 100) div) sub) sub in \
         let mp = (((doy, 5) mul, 2) add, 153) div in \
         ((((era, 400) mul, yoe) add, 12) mul, (mp, 2) add) add",
        floor_div("z", 146_097)
    )
}

/// The first day of a month since year 0, in milliseconds since the epoch.
fn month_start(month: i64) -> i64 {
    let year = i32::try_from(month.div_euclid(12)).unwrap_or(i32::MAX);
    let month = u32::try_from(month.rem_euclid(12) + 1).expect("in range");
    let day = chrono::NaiveDate::from_ymd_opt(year, month, 1).unwrap_or_default();
    let start = day.and_time(chrono::NaiveTime::MIN);
    start.and_utc().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dates;

    #[mz_ore::test]
    fn buckets_start_where_opensearch_says() {
        let at = |text: &str| dates::parse(text, 0, false, 0).unwrap();
        let york = Zone::parse("America/New_York").unwrap();
        let (day, month) = (
            Interval::Calendar(Unit::Day),
            Interval::Calendar(Unit::Month),
        );
        let fixed = |minutes: i64| Interval::Fixed(minutes * 60_000);
        for (interval, shift, time, start) in [
            (day, 0, "2024-03-10T07:30:00Z", "2024-03-10T05:00:00Z"),
            (day, 0, "2024-03-11T12:00:00Z", "2024-03-11T04:00:00Z"),
            (month, 6, "2024-04-10T00:00:00Z", "2024-04-01T10:00:00Z"),
            (month, -24, "2024-01-31T12:00:00Z", "2024-01-31T05:00:00Z"),
            (fixed(60), 0, "2024-11-03T05:30:00Z", "2024-11-03T05:00:00Z"),
            (fixed(60), 0, "2024-11-03T06:30:00Z", "2024-11-03T06:00:00Z"),
            (
                fixed(120),
                0,
                "2024-11-03T06:30:00Z",
                "2024-11-03T04:00:00Z",
            ),
            (
                fixed(120),
                0,
                "2024-11-03T07:10:00Z",
                "2024-11-03T07:00:00Z",
            ),
            (
                fixed(720),
                0,
                "2024-03-10T07:30:00Z",
                "2024-03-10T05:00:00Z",
            ),
            (fixed(90), 0, "2024-11-03T07:10:00Z", "2024-11-03T06:30:00Z"),
            // This would start at a time that clocks skipped.
            (
                fixed(150),
                0,
                "2024-03-10T07:10:00Z",
                "2024-03-10T07:00:00Z",
            ),
        ] {
            let rounding = Rounding {
                interval,
                zone: york,
                shift: float(shift * 3_600_000),
            };
            let key = rounding.key_of(float(at(time)));
            let found = dates::format(integer(rounding.start(key)));
            assert_eq!(found, dates::format(at(start)), "{interval:?} {time}");
        }
    }
}
