// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Time zones, and the formats that a request can ask for.
//!
//! A format is a pattern of letters as in Java, or the name of one. Texts are those of the root
//! locale, which abbreviates all names of months and days.

use std::fmt::Write;

use chrono::{DateTime, Datelike, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, Offset};
use chrono::{TimeDelta, TimeZone, Timelike, Weekday};
use chrono_tz::Tz;

use crate::dates::{self, Unit};
use crate::error::{Error, Result};

/// The time zone of a request.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Zone {
    /// This many milliseconds ahead of UTC.
    Fixed(i64),
    Named(Tz),
}

impl Default for Zone {
    fn default() -> Self {
        Zone::Fixed(0)
    }
}

impl Zone {
    pub fn parse(name: &str) -> Result<Self> {
        let hours = name.len() == 3 && name.starts_with(['+', '-']);
        let full = if hours {
            format!("{name}:00")
        } else {
            name.into()
        };
        if let Ok(offset) = dates::offset(&full) {
            return Ok(Zone::Fixed(offset));
        }
        let zone = name.parse().map(Zone::Named);
        zone.map_err(|_| Error::illegal(format!("Unknown time-zone ID: {name}")))
    }

    /// How far local time is ahead of UTC at a time.
    pub fn offset(self, millis: i64) -> i64 {
        match self {
            Zone::Fixed(offset) => offset,
            Zone::Named(zone) => {
                let time = DateTime::from_timestamp_millis(millis).unwrap_or_default();
                let offset = zone.offset_from_utc_datetime(&time.naive_utc()).fix();
                i64::from(offset.local_minus_utc()) * 1000
            }
        }
    }

    /// The time when clocks show a local time. The first one if there are two, and as much later as
    /// clocks skipped if there is none.
    pub fn utc(self, local: i64) -> i64 {
        let Zone::Named(zone) = self else {
            return local - self.offset(0);
        };
        let time = DateTime::from_timestamp_millis(local).unwrap_or_default();
        match zone.offset_from_local_datetime(&time.naive_utc()) {
            LocalResult::Single(offset) | LocalResult::Ambiguous(offset, _) => {
                local - i64::from(offset.fix().local_minus_utc()) * 1000
            }
            // The offset of the day before still applies.
            LocalResult::None => local - self.offset(local - 86_400_000),
        }
    }

    /// The offset of early times, and when it changed by how much.
    pub fn changes(self) -> (i64, Vec<(i64, i64)>) {
        const WEEK: i64 = 7 * 86_400_000;
        const START: i64 = -2_208_988_800_000;
        const END: i64 = 4_102_444_800_000;
        let first = self.offset(START);
        let mut changes = vec![];
        if let Zone::Fixed(_) = self {
            return (first, changes);
        }
        let (mut from, mut offset) = (START, first);
        while from < END {
            let to = from + WEEK;
            let next = self.offset(to);
            if next != offset {
                let (mut before, mut after) = (from, to);
                while after - before > 1 {
                    let middle = before + (after - before) / 2;
                    match self.offset(middle) == offset {
                        true => before = middle,
                        false => after = middle,
                    }
                }
                changes.push((after, next - offset));
                offset = next;
            }
            from = to;
        }
        (first, changes)
    }
}

/// How to read and write dates.
#[derive(Clone, Debug, PartialEq)]
pub struct Format {
    /// Reading tries them in this order, and writing uses the first.
    alternatives: Vec<One>,
}

#[derive(Clone, Debug, PartialEq)]
enum One {
    Iso,
    Millis,
    Seconds,
    Pattern(Vec<Item>),
}

#[derive(Clone, Debug, PartialEq)]
enum Item {
    Text(String),
    Letters(char, usize),
    /// Written always and read if it is there.
    Optional(Vec<Item>),
}

impl Default for Format {
    fn default() -> Self {
        Format {
            alternatives: vec![One::Iso, One::Millis],
        }
    }
}

/// The pattern that a name stands for.
fn named(name: &str) -> Option<&'static str> {
    Some(match name.strip_prefix("strict_").unwrap_or(name) {
        "basic_date" => "yyyyMMdd",
        "basic_date_time" => "yyyyMMdd'T'HHmmss.SSSXXX",
        "basic_date_time_no_millis" => "yyyyMMdd'T'HHmmssXXX",
        "basic_ordinal_date" => "yyyyDDD",
        "basic_ordinal_date_time" => "yyyyDDD'T'HHmmss.SSSXXX",
        "basic_ordinal_date_time_no_millis" => "yyyyDDD'T'HHmmssXXX",
        "basic_time" => "HHmmss.SSSXXX",
        "basic_time_no_millis" => "HHmmssXXX",
        "basic_t_time" => "'T'HHmmss.SSSXXX",
        "basic_t_time_no_millis" => "'T'HHmmssXXX",
        "basic_week_date" => "YYYY'W'wwe",
        "basic_week_date_time" => "YYYY'W'wwe'T'HHmmss.SSSX",
        "basic_week_date_time_no_millis" => "YYYY'W'wwe'T'HHmmssX",
        "date" | "year_month_day" => "yyyy-MM-dd",
        "date_hour" => "yyyy-MM-dd'T'HH",
        "date_hour_minute" => "yyyy-MM-dd'T'HH:mm",
        "date_hour_minute_second" => "yyyy-MM-dd'T'HH:mm:ss",
        "date_hour_minute_second_fraction" | "date_hour_minute_second_millis" => {
            "yyyy-MM-dd'T'HH:mm:ss.SSS"
        }
        "date_time" => "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
        // This has the name of the zone, if it has one.
        "date_time_no_millis" => "yyyy-MM-dd'T'HH:mm:ssVV",
        "hour" => "HH",
        "hour_minute" => "HH:mm",
        "hour_minute_second" => "HH:mm:ss",
        "hour_minute_second_fraction" | "hour_minute_second_millis" => "HH:mm:ss.SSS",
        "ordinal_date" => "yyyy-DDD",
        "ordinal_date_time" => "yyyy-DDD'T'HH:mm:ss.SSSXXX",
        "ordinal_date_time_no_millis" => "yyyy-DDD'T'HH:mm:ssXXX",
        "time" => "HH:mm:ss.SSSXXX",
        "time_no_millis" => "HH:mm:ssXXX",
        "t_time" => "'T'HH:mm:ss.SSSXXX",
        "t_time_no_millis" => "'T'HH:mm:ssXXX",
        "week_date" | "weekyear_week_day" => "YYYY-'W'ww-e",
        "week_date_time" => "YYYY-'W'ww-e'T'HH:mm:ss.SSSXXX",
        "week_date_time_no_millis" => "YYYY-'W'ww-e'T'HH:mm:ssXXX",
        "week_year" | "weekyear" => "YYYY",
        "weekyear_week" => "YYYY-'W'ww",
        "year" => "yyyy",
        "year_month" => "yyyy-MM",
        _ => return None,
    })
}

impl Format {
    pub fn parse(text: &str) -> Result<Self> {
        let alternatives = text.split("||").map(|one| {
            let one = one.trim();
            // Names can be in camel case too.
            let mut name = String::new();
            for c in one.chars() {
                if c.is_ascii_uppercase() {
                    name.push('_');
                }
                name.push(c.to_ascii_lowercase());
            }
            let known = ["epoch_millis", "epoch_second", "iso8601", "rfc3339_lenient"];
            let snake = known.contains(&&*name)
                || name
                    .trim_start_matches("strict_")
                    .starts_with("date_optional_time")
                || named(&name).is_some();
            let name = if snake { &name } else { one };
            Ok(match name {
                "epoch_millis" => One::Millis,
                "epoch_second" => One::Seconds,
                "iso8601"
                | "rfc3339_lenient"
                | "date_optional_time"
                | "strict_date_optional_time"
                | "strict_date_optional_time_nanos" => One::Iso,
                name => {
                    let bad = |reason: String| {
                        Error::illegal(format!("Invalid format: [{text}]: {reason}"))
                    };
                    let mut rest = named(name).unwrap_or(name);
                    let items = items(&mut rest, false).map_err(bad)?;
                    One::Pattern(items)
                }
            })
        });
        Ok(Format {
            alternatives: alternatives.collect::<Result<_>>()?,
        })
    }

    /// Writes a time.
    pub fn show(&self, millis: i64, zone: Zone) -> String {
        let offset = zone.offset(millis);
        let local = millis.saturating_add(offset);
        let time = match self.alternatives.first() {
            Some(One::Millis) => return millis.to_string(),
            Some(One::Seconds) => {
                let (seconds, rest) = (millis.div_euclid(1000), millis.rem_euclid(1000));
                return match rest {
                    0 => seconds.to_string(),
                    rest => format!("{seconds}.{rest:03}").trim_end_matches('0').into(),
                };
            }
            _ => DateTime::from_timestamp_millis(local).map(|time| time.naive_utc()),
        };
        let Some(time) = time else {
            return millis.to_string();
        };
        let mut out = String::new();
        match &self.alternatives[0] {
            One::Pattern(items) => write(&mut out, items, time, offset, zone),
            _ => {
                letters(&mut out, 'y', 4, time, offset, zone);
                write!(out, "{}", time.format("-%m-%dT%H:%M:%S%.3f")).expect("infallible");
                letters(&mut out, 'X', 3, time, offset, zone);
            }
        }
        out
    }

    /// Reads a time, possibly with arithmetic such as `now-1d/d`. What `up` means is in
    /// [`dates::parse`].
    pub fn read(&self, text: &str, now: i64, up: bool, zone: Zone) -> Result<i64> {
        let found = dates::resolve(text, now, up, zone, &|text, up| {
            let mut alternatives = self.alternatives.iter();
            alternatives.find_map(|one| one.read(text, up, zone))
        });
        found.ok_or_else(|| Error::parsing(format!("failed to parse date field [{text}]")))
    }
}

impl One {
    fn read(&self, text: &str, up: bool, zone: Zone) -> Option<i64> {
        match self {
            One::Iso => dates::absolute(text, up, zone),
            One::Millis => text.parse().ok(),
            One::Seconds => {
                let seconds: f64 = text.parse().ok()?;
                #[allow(clippy::as_conversions)]
                let millis = (seconds * 1000.0).round() as i64;
                Some(millis)
            }
            One::Pattern(items) => {
                let mut parts = Parts::default();
                let mut rest = text;
                parts.read(&mut rest, items)?;
                if !rest.is_empty() {
                    return None;
                }
                parts.time(up, zone)
            }
        }
    }
}

fn items(rest: &mut &str, inside: bool) -> std::result::Result<Vec<Item>, String> {
    let mut items = vec![];
    while let Some(c) = rest.chars().next() {
        *rest = &rest[c.len_utf8()..];
        match c {
            '\'' => {
                // Two quotes are one, inside of others as well.
                let mut text = String::new();
                if let Some(after) = rest.strip_prefix('\'') {
                    *rest = after;
                    items.push(Item::Text("'".into()));
                    continue;
                }
                loop {
                    let end = rest.find('\'');
                    let end = end.ok_or("Pattern ends with an incomplete string literal")?;
                    text.push_str(&rest[..end]);
                    *rest = &rest[end + 1..];
                    match rest.strip_prefix('\'') {
                        Some(after) => {
                            text.push('\'');
                            *rest = after;
                        }
                        None => break,
                    }
                }
                items.push(Item::Text(text));
            }
            '[' => items.push(Item::Optional(self::items(rest, true)?)),
            ']' if inside => return Ok(items),
            ']' => return Err("Pattern invalid as it contains ] without previous [".into()),
            '{' | '}' | '#' => {
                return Err(format!("Pattern includes reserved character: '{c}'"));
            }
            c if c.is_ascii_alphabetic() => {
                let more = rest.find(|x| x != c).unwrap_or(rest.len());
                *rest = &rest[more..];
                let count = more + 1;
                let most = match c {
                    'y' | 'u' | 'Y' => 19,
                    'M' | 'L' | 'Q' | 'q' | 'E' | 'G' => 5,
                    'e' | 'c' => 2,
                    'D' => 3,
                    'd' | 'H' | 'h' | 'k' | 'K' | 'm' | 's' | 'w' => 2,
                    'a' | 'W' => 1,
                    'B' if count == 1 || count >= 4 => 5,
                    'B' => return Err("Pattern letter count must be 1, 4 or 5: B".into()),
                    'S' => 9,
                    'A' | 'n' | 'N' => 19,
                    'X' | 'x' | 'Z' => 5,
                    'V' if count == 2 => 2,
                    'O' if count == 1 || count == 4 => 4,
                    'z' => 4,
                    'V' => return Err("Pattern letter count must be 2: V".into()),
                    'O' => return Err("Pattern letter count must be 1 or 4: O".into()),
                    'F' | 'g' | 'p' | 'v' => {
                        return Err(format!("the pattern letter {c} is not supported"));
                    }
                    c => return Err(format!("Unknown pattern letter: {c}")),
                };
                if count > most {
                    return Err(format!("Too many pattern letters: {c}"));
                }
                items.push(Item::Letters(c, count));
            }
            c => items.push(Item::Text(c.into())),
        }
    }
    match inside {
        true => Err("Pattern ends with an incomplete optional section".into()),
        false => Ok(items),
    }
}

const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const DAYS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

fn write(out: &mut String, items: &[Item], time: NaiveDateTime, offset: i64, zone: Zone) {
    for item in items {
        match item {
            Item::Text(text) => out.push_str(text),
            Item::Letters(c, count) => letters(out, *c, *count, time, offset, zone),
            Item::Optional(items) => write(out, items, time, offset, zone),
        }
    }
}

fn letters(
    out: &mut String,
    letter: char,
    count: usize,
    time: NaiveDateTime,
    offset: i64,
    zone: Zone,
) {
    let mut number = |x: i64| write!(out, "{x:0count$}").expect("infallible");
    let week = time.iso_week();
    let from_monday = i64::from(time.weekday().number_from_monday());
    let index = |i: u32| usize::try_from(i).expect("small");
    let midnight = time.date().and_time(NaiveTime::MIN);
    let since = time - midnight;
    let hour = i64::from(time.hour());
    match letter {
        'y' | 'u' | 'Y' => {
            let year = i64::from(if letter == 'Y' {
                week.year()
            } else {
                time.year()
            });
            match count {
                2 => number(year.rem_euclid(100)),
                _ if count >= 4 && year > 9999 => write!(out, "+{year}").expect("infallible"),
                _ => number(year),
            }
        }
        'M' | 'L' if count == 3 || count == 4 => out.push_str(MONTHS[index(time.month0())]),
        'M' | 'L' if count == 5 => write!(out, "{}", time.month()).expect("infallible"),
        'M' | 'L' => number(i64::from(time.month())),
        'd' => number(i64::from(time.day())),
        'D' => number(i64::from(time.ordinal())),
        'Q' | 'q' => {
            let quarter = i64::from(time.month0() / 3 + 1);
            match count {
                3 | 4 => write!(out, "Q{quarter}").expect("infallible"),
                5 => write!(out, "{quarter}").expect("infallible"),
                _ => number(quarter),
            }
        }
        'w' => number(i64::from(week.week())),
        'W' => {
            // Weeks belong to a month if they have at least four of its days.
            let day = i64::from(time.day());
            let start = (day - from_monday).rem_euclid(7);
            let start = if start > 3 { 7 - start } else { -start };
            number((6 + start + day) / 7)
        }
        'E' => {
            let day = DAYS[index(time.weekday().num_days_from_monday())];
            out.push_str(if count == 5 { &day[..1] } else { day });
        }
        'e' | 'c' => number(from_monday),
        'a' | 'B' => out.push_str(if hour < 12 { "AM" } else { "PM" }),
        'G' => out.push_str("CE"),
        'H' => number(hour),
        'k' => number(if hour == 0 { 24 } else { hour }),
        'K' => number(hour % 12),
        'h' => number((hour + 11) % 12 + 1),
        'm' => number(i64::from(time.minute())),
        's' => number(i64::from(time.second())),
        'S' => {
            let nanos = format!("{:09}", time.nanosecond());
            out.push_str(&nanos[..count]);
        }
        'n' => number(i64::from(time.nanosecond())),
        'A' => number(since.num_milliseconds()),
        'N' => number(since.num_nanoseconds().unwrap_or_default()),
        _ => zone_letters(out, letter, count, offset, zone),
    }
}

fn zone_letters(out: &mut String, letter: char, count: usize, offset: i64, zone: Zone) {
    let sign = if offset < 0 { '-' } else { '+' };
    let minutes = offset.abs() / 60_000;
    let (hour, minute) = (minutes / 60, minutes % 60);
    let text = match (letter, count) {
        ('X', _) | ('Z', 5) if offset == 0 => "Z".into(),
        ('X' | 'x', 1) if minute == 0 => format!("{sign}{hour:02}"),
        ('X' | 'x', 1 | 2 | 4) | ('Z', 1..=3) => format!("{sign}{hour:02}{minute:02}"),
        ('X' | 'x', _) | ('Z', 5) => format!("{sign}{hour:02}:{minute:02}"),
        ('O' | 'Z', _) if offset == 0 => "GMT".into(),
        ('O', 1) if minute == 0 => format!("GMT{sign}{hour}"),
        ('O', 1) => format!("GMT{sign}{hour}:{minute:02}"),
        ('O' | 'Z', _) => format!("GMT{sign}{hour:02}:{minute:02}"),
        // The names of zones.
        (letter, _) => match zone {
            Zone::Fixed(0) => "Z".into(),
            Zone::Named(name) if letter == 'V' => name.name().into(),
            Zone::Named(_) => format!("GMT{sign}{hour:02}:{minute:02}"),
            Zone::Fixed(_) => format!("{sign}{hour:02}:{minute:02}"),
        },
    };
    out.push_str(&text);
}

/// Takes the first bytes of a text.
fn take<'a>(rest: &mut &'a str, n: usize) -> Option<&'a str> {
    let part = rest.get(..n)?;
    *rest = &rest[n..];
    Some(part)
}

/// What a text says about a time.
#[derive(Debug, Default)]
struct Parts {
    year: Option<i32>,
    month: Option<u32>,
    day: Option<u32>,
    ordinal: Option<u32>,
    week_year: Option<i32>,
    week: Option<u32>,
    weekday: Option<u32>,
    afternoon: Option<bool>,
    hour: Option<u32>,
    /// From 0 to 11.
    half: Option<u32>,
    minute: Option<u32>,
    second: Option<u32>,
    millis: Option<u32>,
    offset: Option<i64>,
}

impl Parts {
    fn read(&mut self, rest: &mut &str, items: &[Item]) -> Option<()> {
        for (i, item) in items.iter().enumerate() {
            match item {
                Item::Text(text) => *rest = rest.strip_prefix(text.as_str())?,
                Item::Optional(items) => {
                    let mut after = *rest;
                    let mut parts = Parts { ..*self };
                    if parts.read(&mut after, items).is_some() {
                        *self = parts;
                        *rest = after;
                    }
                }
                Item::Letters(c, count) => {
                    // A number ends where the next one starts.
                    let adjacent = matches!(items.get(i + 1), Some(Item::Letters(c, _))
                        if !"EaXxZzVOG".contains(*c));
                    self.letters(rest, *c, *count, adjacent)?;
                }
            }
        }
        Some(())
    }

    fn letters(&mut self, rest: &mut &str, c: char, count: usize, adjacent: bool) -> Option<()> {
        match c {
            'M' | 'L' if count >= 3 => {
                let name = take(rest, 3)?;
                let month = MONTHS.iter().position(|month| *month == name)?;
                self.month = u32::try_from(month + 1).ok();
                return Some(());
            }
            'E' => {
                let name = take(rest, 3)?;
                return DAYS.contains(&name).then_some(());
            }
            'a' | 'B' => {
                self.afternoon = Some(match take(rest, 2)? {
                    "AM" => false,
                    "PM" => true,
                    _ => return None,
                });
                return Some(());
            }
            'X' | 'x' | 'Z' | 'z' | 'V' | 'O' => {
                let end = rest.find(|c: char| !(c.is_ascii_alphanumeric() || "+-:/_".contains(c)));
                let end = end.unwrap_or(rest.len());
                let zone = take(rest, end)?;
                let zone = zone
                    .strip_prefix("GMT")
                    .filter(|x| !x.is_empty())
                    .unwrap_or(zone);
                let Ok(Zone::Fixed(offset)) = Zone::parse(zone) else {
                    return None;
                };
                self.offset = Some(offset);
                return Some(());
            }
            _ => (),
        }
        let digits = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        let exact = count > 1 || adjacent;
        let year = matches!(c, 'y' | 'u' | 'Y');
        let length = match exact {
            true if year && count >= 4 && !adjacent => digits,
            true => count,
            false => digits,
        };
        if length < count || length > digits || length > 9 {
            return None;
        }
        let part = take(rest, length)?;
        if c == 'S' {
            self.millis = format!("{part:0<3}")[..3].parse().ok();
            return self.millis.map(|_| ());
        }
        let x: u32 = part.parse().ok()?;
        let signed = |x: u32| i32::try_from(if count == 2 { x + 2000 } else { x }).ok();
        match c {
            'y' | 'u' => self.year = signed(x),
            'Y' => self.week_year = signed(x),
            'M' | 'L' => self.month = Some(x),
            'd' => self.day = Some(x),
            'D' => self.ordinal = Some(x),
            'w' => self.week = Some(x),
            'e' | 'c' => self.weekday = Some(x),
            'H' => self.hour = Some(x),
            'k' => self.hour = Some(x % 24),
            'h' => self.half = Some(x % 12),
            'K' => self.half = Some(x),
            'm' => self.minute = Some(x),
            's' => self.second = Some(x),
            _ => return None,
        }
        Some(())
    }

    fn time(&self, up: bool, zone: Zone) -> Option<i64> {
        let day = if let Some(year) = self.week_year {
            let day = match self.weekday.unwrap_or(1) {
                day @ 1..=7 => Weekday::try_from(u8::try_from(day - 1).ok()?).ok()?,
                _ => return None,
            };
            NaiveDate::from_isoywd_opt(year, self.week.unwrap_or(1), day)?
        } else {
            let year = self.year.unwrap_or(1970);
            match self.ordinal {
                Some(day) => NaiveDate::from_yo_opt(year, day)?,
                None => {
                    let (month, day) = (self.month.unwrap_or(1), self.day.unwrap_or(1));
                    NaiveDate::from_ymd_opt(year, month, day)?
                }
            }
        };
        let half = self.half.map(|half| {
            let afternoon = self.afternoon.unwrap_or(false);
            half + if afternoon { 12 } else { 0 }
        });
        let hour = self.hour.or(half);
        let time = NaiveTime::from_hms_milli_opt(
            hour.unwrap_or(0),
            self.minute.unwrap_or(0),
            self.second.unwrap_or(0),
            self.millis.unwrap_or(0),
        )?;
        let mut time = day.and_time(time);
        if up && self.millis.is_none() {
            let unit = match (hour, self.minute, self.second) {
                (_, _, Some(_)) => Unit::Second,
                (_, Some(_), _) => Unit::Minute,
                (Some(_), _, _) => Unit::Hour,
                _ => Unit::Day,
            };
            time = unit.add(time, 1)? - TimeDelta::milliseconds(1);
        }
        let local = time.and_utc().timestamp_millis();
        Some(match self.offset {
            Some(offset) => local.checked_sub(offset)?,
            None => zone.utc(local),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What OpenSearch 3.10.1 writes for 2025-01-01 and 2025-01-31T05:15:03.
    #[mz_ore::test]
    fn dates_are_written_as_opensearch_does() {
        let east = Zone::parse("-05:00").unwrap();
        let york = Zone::parse("America/New_York").unwrap();
        for (format, start, utc) in [
            (
                "basic_date_time",
                "20250101T000000.000-05:00",
                "20250131T051503.000Z",
            ),
            ("basic_ordinal_date", "2025001", "2025031"),
            (
                "basic_week_date_time",
                "2025W013T000000.000-05",
                "2025W055T051503.000Z",
            ),
            (
                "strictDateOptionalTime",
                "2025-01-01T00:00:00.000-05:00",
                "2025-01-31T05:15:03.000Z",
            ),
            ("epoch_second", "1735707600", "1738300503"),
            ("t_time_no_millis", "T00:00:00-05:00", "T05:15:03Z"),
            ("week_date", "2025-W01-3", "2025-W05-5"),
            ("yy-M-d", "25-1-1", "25-1-31"),
            (
                "EEEE MMMM EEEEE MMMMM LLL",
                "Wed Jan W 1 Jan",
                "Fri Jan F 1 Jan",
            ),
            ("Q QQQ k K h a", "1 Q1 24 0 12 AM", "1 Q1 5 5 5 AM"),
            ("S SS SSSSSS", "0 00 000000", "0 00 000000"),
            (
                "XXX XX X xx x",
                "-05:00 -0500 -05 -0500 -05",
                "Z Z Z +0000 +00",
            ),
            ("ZZZZ ZZZZZ Z", "GMT-05:00 -05:00 -0500", "GMT Z +0000"),
            ("O OOOO G", "GMT-5 GMT-05:00 CE", "GMT GMT CE"),
            ("w W A n", "1 1 0 0", "5 5 18903000 0"),
            (
                "'it''s' yyyy[-MM] H:m:s",
                "it's 2025-01 0:0:0",
                "it's 2025-01 5:15:3",
            ),
        ] {
            let format = Format::parse(format).unwrap();
            assert_eq!(format.show(1_735_707_600_000, east), start, "{format:?}");
            assert_eq!(format.show(1_735_707_600_000, york), start, "{format:?}");
            assert_eq!(
                format.show(1_738_300_503_000, Zone::default()),
                utc,
                "{format:?}"
            );
        }
        let names = Format::parse("zzz VV").unwrap();
        assert_eq!(names.show(1_735_707_600_000, east), "-05:00 -05:00");
        assert_eq!(
            names.show(1_735_707_600_000, york),
            "GMT-05:00 America/New_York"
        );
        for bad in ["nope", "aa", "I", "yyyy[", "yyyy]", "'x", "V", "O{"] {
            assert!(Format::parse(bad).is_err(), "{bad}");
        }
    }

    #[mz_ore::test]
    fn dates_are_read_in_their_format() {
        let zone = Zone::parse("America/New_York").unwrap();
        for (format, text, up, expected) in [
            (
                "yyyy/MM/dd",
                "2024/03/01",
                false,
                "2024-03-01T05:00:00.000Z",
            ),
            ("yyyy/MM/dd", "2024/03/01", true, "2024-03-02T04:59:59.999Z"),
            (
                "yyyy/MM/dd",
                "2024/03/01||+1d",
                false,
                "2024-03-02T05:00:00.000Z",
            ),
            (
                "yyyyMMddHHmm",
                "202403010830",
                false,
                "2024-03-01T13:30:00.000Z",
            ),
            (
                "d MMM yyyy h:mm a",
                "3 Jul 2024 1:05 PM",
                false,
                "2024-07-03T17:05:00.000Z",
            ),
            (
                "yyyy-MM-dd[ HH:mm]",
                "2024-07-03",
                false,
                "2024-07-03T04:00:00.000Z",
            ),
            (
                "yyyy-MM-dd[ HH:mm]",
                "2024-07-03 10:00",
                false,
                "2024-07-03T14:00:00.000Z",
            ),
            (
                "yyyy-MM-dd HH:mmXXX",
                "2024-07-03 10:00+02:00",
                false,
                "2024-07-03T08:00:00.000Z",
            ),
            ("week_date", "2025-W01-3", false, "2025-01-01T05:00:00.000Z"),
            (
                "yyyy||epoch_second",
                "1720000000.5",
                false,
                "2024-07-03T09:46:40.500Z",
            ),
            (
                "ordinal_date",
                "2024-060",
                false,
                "2024-02-29T05:00:00.000Z",
            ),
        ] {
            let read = Format::parse(format)
                .unwrap()
                .read(text, 0, up, zone)
                .unwrap();
            assert_eq!(dates::format(read), expected, "{format} {text}");
        }
        let format = Format::parse("yyyy-MM-dd").unwrap();
        for bad in ["2024-3-1", "2024-03-01T00", "2024-13-01", "24-03-01", ""] {
            assert!(format.read(bad, 0, false, zone).is_err(), "{bad}");
        }
    }

    #[mz_ore::test]
    fn zones_change_their_offset() {
        let zone = Zone::parse("America/New_York").unwrap();
        let at = |text| dates::parse(text, 0, false, 0).unwrap();
        let hour = 3_600_000;
        assert_eq!(zone.offset(at("2024-03-10T06:59:59Z")), -5 * hour);
        assert_eq!(zone.offset(at("2024-03-10T07:00:00Z")), -4 * hour);
        // A local time that is not there, and one that is there twice.
        assert_eq!(
            zone.utc(at("2024-03-10T02:30:00Z")),
            at("2024-03-10T07:30:00Z")
        );
        assert_eq!(
            zone.utc(at("2024-11-03T01:30:00Z")),
            at("2024-11-03T05:30:00Z")
        );
        let (first, changes) = zone.changes();
        for time in [
            "1950-07-01",
            "1999-12-31",
            "2024-03-10T07:00:00Z",
            "2024-11-03T05:59:59Z",
        ] {
            let since = changes.iter().filter(|(from, _)| *from <= at(time));
            let offset = first + since.map(|(_, by)| by).sum::<i64>();
            assert_eq!(offset, zone.offset(at(time)), "{time}");
        }
        assert_eq!(Zone::parse("+01").unwrap(), Zone::Fixed(hour));
        assert!(Zone::parse("PST").is_err());
    }
}
