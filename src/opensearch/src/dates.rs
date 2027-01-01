// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Dates and calendar intervals.

use chrono::{DateTime, Datelike, Days, FixedOffset, Months, NaiveDate, NaiveDateTime, NaiveTime};
use chrono::{TimeDelta, Timelike};

use crate::date_format::Zone;
use crate::error::{Error, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unit {
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl Unit {
    /// Rounds down to where the unit starts.
    fn floor(self, time: NaiveDateTime) -> Option<NaiveDateTime> {
        let day = time.date();
        let first = |month| NaiveDate::from_ymd_opt(day.year(), month, 1);
        let day = match self {
            Unit::Second => return time.with_nanosecond(0),
            Unit::Minute => return Unit::Second.floor(time)?.with_second(0),
            Unit::Hour => return Unit::Minute.floor(time)?.with_minute(0),
            Unit::Day => day,
            Unit::Week => {
                let monday = u64::from(day.weekday().num_days_from_monday());
                day.checked_sub_days(Days::new(monday))?
            }
            Unit::Month => first(day.month())?,
            Unit::Quarter => first((day.month0() / 3) * 3 + 1)?,
            Unit::Year => first(1)?,
        };
        Some(day.and_time(NaiveTime::MIN))
    }

    pub fn add(self, time: NaiveDateTime, n: i64) -> Option<NaiveDateTime> {
        let months = |per: i64| {
            let n = n.checked_mul(per)?;
            let count = Months::new(u32::try_from(n.unsigned_abs()).ok()?);
            if n < 0 {
                time.checked_sub_months(count)
            } else {
                time.checked_add_months(count)
            }
        };
        let span = match self {
            Unit::Second => TimeDelta::try_seconds(n)?,
            Unit::Minute => TimeDelta::try_minutes(n)?,
            Unit::Hour => TimeDelta::try_hours(n)?,
            Unit::Day => TimeDelta::try_days(n)?,
            Unit::Week => TimeDelta::try_weeks(n)?,
            Unit::Month => return months(1),
            Unit::Quarter => return months(3),
            Unit::Year => return months(12),
        };
        time.checked_add_signed(span)
    }

    /// The start of the bucket after the one that starts at `millis`.
    pub fn next(self, millis: i64) -> Option<i64> {
        let time = DateTime::from_timestamp_millis(millis)?.naive_utc();
        Some(self.add(time, 1)?.and_utc().timestamp_millis())
    }

    /// Reads the name of a calendar interval.
    pub fn calendar(name: &str) -> Option<Self> {
        Some(match name {
            "second" | "1s" => Unit::Second,
            "minute" | "1m" => Unit::Minute,
            "hour" | "1h" => Unit::Hour,
            "day" | "1d" => Unit::Day,
            "week" | "1w" => Unit::Week,
            "month" | "1M" => Unit::Month,
            "quarter" | "1q" => Unit::Quarter,
            "year" | "1y" => Unit::Year,
            _ => return None,
        })
    }

    fn math(name: char) -> Option<Self> {
        Some(match name {
            's' => Unit::Second,
            'm' => Unit::Minute,
            'h' | 'H' => Unit::Hour,
            'd' => Unit::Day,
            'w' => Unit::Week,
            'M' => Unit::Month,
            'y' => Unit::Year,
            _ => return None,
        })
    }
}

/// Reads a duration such as `90m` in milliseconds.
pub fn duration(text: &str) -> Option<i64> {
    let digits = text.find(|c: char| !c.is_ascii_digit())?;
    let (count, unit) = text.split_at(digits);
    let unit = match unit {
        "ms" => 1,
        "s" => 1000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    let millis = count.parse::<i64>().ok()?.checked_mul(unit)?;
    (millis > 0).then_some(millis)
}

/// Reads an offset from UTC in milliseconds.
pub fn offset(zone: &str) -> Result<i64> {
    if matches!(zone, "UTC" | "Z" | "GMT") {
        return Ok(0);
    }
    let offset: FixedOffset = zone
        .parse()
        .map_err(|_| Error::unsupported(format!("the time zone [{zone}], which is no offset,")))?;
    Ok(i64::from(offset.local_minus_utc()) * 1000)
}

/// Reads a date, possibly with arithmetic such as `now-1d/d`, in milliseconds since the epoch.
///
/// With `up`, the time that a text leaves out is the end of the day, and arithmetic rounds to the end
/// of a unit. This is what a range needs for a bound that says where it ends. A month or day that is
/// not there is the first one either way.
pub fn parse(text: &str, now: i64, up: bool, offset: i64) -> Result<i64> {
    let zone = Zone::Fixed(offset);
    let found = resolve(text, now, up, zone, &|text, up| absolute(text, up, zone));
    found.ok_or_else(|| {
        Error::parsing(format!(
            "failed to parse date field [{text}] with format \
             [strict_date_optional_time||epoch_millis]"
        ))
    })
}

/// Works out the arithmetic of a date, and lets `read` do the rest.
pub fn resolve(
    text: &str,
    now: i64,
    up: bool,
    zone: Zone,
    read: &dyn Fn(&str, bool) -> Option<i64>,
) -> Option<i64> {
    let (anchor, mut math) = match text.strip_prefix("now") {
        Some("") => return Some(now),
        Some(math) => (now, math),
        None => match text.split_once("||") {
            Some((date, math)) => (read(date, false)?, math),
            None => return read(text, up),
        },
    };
    let local = DateTime::from_timestamp_millis(anchor.checked_add(zone.offset(anchor))?)?;
    let mut time = local.naive_utc();
    while let Some(op) = math.chars().next() {
        math = math.strip_prefix(op)?;
        let digits = math.find(|c: char| !c.is_ascii_digit())?;
        let (count, rest) = math.split_at(digits);
        let unit = rest.chars().next()?;
        math = rest.strip_prefix(unit)?;
        let unit = Unit::math(unit)?;
        let count = match count {
            "" => 1,
            count => count.parse().ok()?,
        };
        time = match op {
            '+' => unit.add(time, count)?,
            '-' => unit.add(time, -count)?,
            '/' if count == 1 && up => unit.add(unit.floor(time)?, 1)? - TimeDelta::milliseconds(1),
            '/' if count == 1 => unit.floor(time)?,
            _ => return None,
        };
    }
    Some(zone.utc(time.and_utc().timestamp_millis()))
}

/// Reads a date as `strict_date_optional_time||epoch_millis` does.
pub fn absolute(text: &str, up: bool, zone: Zone) -> Option<i64> {
    if let Ok(time) = DateTime::parse_from_rfc3339(text) {
        return Some(time.timestamp_millis());
    }
    let digits = text.trim_start_matches('-');
    // Four digits are a year.
    if digits.len() != 4 && !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        return text.parse().ok();
    }
    let (text, zone) = match text.strip_suffix('Z') {
        Some(text) => (text, Zone::default()),
        None => (text, zone),
    };
    let (date, time) = text.split_once(['T', ' ']).unwrap_or((text, ""));
    let mut parts = date.split('-');
    let year = parts.next().filter(|year| year.len() == 4)?.parse().ok()?;
    let mut unit = Unit::Year;
    let mut part = |smaller| match parts.next() {
        Some(text) if text.len() == 2 => {
            unit = smaller;
            text.parse().ok()
        }
        Some(_) => None,
        None => Some(1),
    };
    let (month, day) = (part(Unit::Month)?, part(Unit::Day)?);
    if parts.next().is_some() || (!time.is_empty() && unit != Unit::Day) {
        return None;
    }
    let day = NaiveDate::from_ymd_opt(year, month, day)?;
    let (time, unit) = match time.len() {
        0 => (NaiveTime::MIN, Some(unit)),
        2 => {
            let hour = time.parse().ok()?;
            (NaiveTime::from_hms_opt(hour, 0, 0)?, Some(Unit::Hour))
        }
        5 => {
            let time = NaiveTime::parse_from_str(time, "%H:%M").ok()?;
            (time, Some(Unit::Minute))
        }
        8 => (time.parse().ok()?, Some(Unit::Second)),
        _ => (time.parse().ok()?, None),
    };
    let mut time = day.and_time(time);
    if let Some(unit) = unit.filter(|_| up) {
        let unit = match unit {
            Unit::Year | Unit::Month => Unit::Day,
            unit => unit,
        };
        time = unit.add(time, 1)? - TimeDelta::milliseconds(1);
    }
    Some(zone.utc(time.and_utc().timestamp_millis()))
}

/// Writes a date as OpenSearch does by default.
pub fn format(millis: i64) -> String {
    match DateTime::from_timestamp_millis(millis) {
        Some(time) => time.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
        None => millis.to_string(),
    }
}

/// Gives the text of an SQL timestamp the format that OpenSearch has for dates.
pub fn from_sql(text: &str) -> Option<String> {
    let (day, time) = text.split_once(' ')?;
    let time = match time.strip_suffix("+00") {
        Some(time) => format!("{time}Z"),
        None => time.into(),
    };
    Some(format!("{day}T{time}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn dates_round_as_a_bound_needs() {
        let now = parse("2024-02-29T10:20:30.500Z", 0, false, 0).unwrap();
        for (text, down, up) in [
            (
                "now",
                "2024-02-29T10:20:30.500Z",
                "2024-02-29T10:20:30.500Z",
            ),
            (
                "now/d",
                "2024-02-29T00:00:00.000Z",
                "2024-02-29T23:59:59.999Z",
            ),
            (
                "now-1y/M",
                "2023-02-01T00:00:00.000Z",
                "2023-02-28T23:59:59.999Z",
            ),
            (
                "now/w",
                "2024-02-26T00:00:00.000Z",
                "2024-03-03T23:59:59.999Z",
            ),
            (
                "2024-01-31||+1M",
                "2024-02-29T00:00:00.000Z",
                "2024-02-29T00:00:00.000Z",
            ),
            (
                "2024",
                "2024-01-01T00:00:00.000Z",
                "2024-01-01T23:59:59.999Z",
            ),
            (
                "2024-03",
                "2024-03-01T00:00:00.000Z",
                "2024-03-01T23:59:59.999Z",
            ),
            (
                "2024-03-05T07:08",
                "2024-03-05T07:08:00.000Z",
                "2024-03-05T07:08:59.999Z",
            ),
            (
                "2024-03-05T07:08:09+02:00",
                "2024-03-05T05:08:09.000Z",
                "2024-03-05T05:08:09.000Z",
            ),
            (
                "1700000000000",
                "2023-11-14T22:13:20.000Z",
                "2023-11-14T22:13:20.000Z",
            ),
        ] {
            assert_eq!(format(parse(text, now, false, 0).unwrap()), down, "{text}");
            assert_eq!(format(parse(text, now, true, 0).unwrap()), up, "{text}");
        }
        for bad in [
            "",
            "tomorrow",
            "now-1x",
            "2024-13-01",
            "2024-1-1",
            "now/2d",
            "now-",
        ] {
            assert!(parse(bad, now, false, 0).is_err(), "{bad}");
        }
        let day = parse("2024-03-05", now, false, offset("+02:00").unwrap());
        assert_eq!(format(day.unwrap()), "2024-03-04T22:00:00.000Z");
    }

    #[mz_ore::test]
    fn sql_timestamps_become_iso() {
        let iso = |text| from_sql(text).unwrap();
        assert_eq!(iso("2024-01-02 03:04:05+00"), "2024-01-02T03:04:05Z");
        assert_eq!(iso("2024-01-02 03:04:05.6"), "2024-01-02T03:04:05.6");
    }
}
