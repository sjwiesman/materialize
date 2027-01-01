// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The parts of `java.time` that scripts use.

use chrono::{
    DateTime, Datelike, Days, Months, NaiveDate, NaiveDateTime, Offset, TimeDelta, TimeZone,
};
use chrono::{FixedOffset, Timelike, Utc};
use chrono_tz::Tz;

use super::value::{ARGUMENT, DATE_TIME, Result, UNSUPPORTED, Unit, fail};

pub const NANOS: i128 = 1_000_000_000;

/// Nanoseconds since 1970 in UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Moment(pub i128);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Zone {
    /// In seconds to the east.
    Fixed(i32),
    Named(Tz),
}

pub const UTC: Zone = Zone::Fixed(0);

pub const MONTHS: [&str; 12] = [
    "JANUARY",
    "FEBRUARY",
    "MARCH",
    "APRIL",
    "MAY",
    "JUNE",
    "JULY",
    "AUGUST",
    "SEPTEMBER",
    "OCTOBER",
    "NOVEMBER",
    "DECEMBER",
];

pub const WEEKDAYS: [&str; 7] = [
    "MONDAY",
    "TUESDAY",
    "WEDNESDAY",
    "THURSDAY",
    "FRIDAY",
    "SATURDAY",
    "SUNDAY",
];

const UNITS: [(Unit, &str, &str, i128); 13] = [
    (Unit::Nanos, "NANOS", "Nanos", 1),
    (Unit::Micros, "MICROS", "Micros", 1_000),
    (Unit::Millis, "MILLIS", "Millis", 1_000_000),
    (Unit::Seconds, "SECONDS", "Seconds", NANOS),
    (Unit::Minutes, "MINUTES", "Minutes", 60 * NANOS),
    (Unit::Hours, "HOURS", "Hours", 3_600 * NANOS),
    (Unit::HalfDays, "HALF_DAYS", "HalfDays", 43_200 * NANOS),
    (Unit::Days, "DAYS", "Days", DAY),
    (Unit::Weeks, "WEEKS", "Weeks", 7 * DAY),
    (Unit::Months, "MONTHS", "Months", 0),
    (Unit::Years, "YEARS", "Years", 0),
    (Unit::Decades, "DECADES", "Decades", 0),
    (Unit::Centuries, "CENTURIES", "Centuries", 0),
];

const DAY: i128 = 86_400 * NANOS;

impl Unit {
    pub fn named(name: &str) -> Option<Unit> {
        let found = UNITS.iter().find(|(_, constant, _, _)| *constant == name);
        found.map(|(unit, ..)| *unit)
    }

    pub fn text(self) -> &'static str {
        let found = UNITS.iter().find(|(unit, ..)| *unit == self);
        found.map_or("", |(_, _, text, _)| text)
    }

    /// Zero if it is not always as long.
    pub fn nanos(self) -> i128 {
        let found = UNITS.iter().find(|(unit, ..)| *unit == self);
        found.map_or(0, |(.., nanos)| *nanos)
    }

    fn months(self) -> i64 {
        match self {
            Unit::Months => 1,
            Unit::Years => 12,
            Unit::Decades => 120,
            Unit::Centuries => 1200,
            _ => 0,
        }
    }
}

fn beyond<T>() -> Result<T> {
    fail(DATE_TIME, "the date is out of range")
}

fn some<T>(value: Option<T>) -> Result<T> {
    value.map_or_else(beyond, Ok)
}

impl Zone {
    pub fn named(name: &str) -> Result<Zone> {
        if name == "Z" {
            return Ok(UTC);
        }
        if name.starts_with(['+', '-']) {
            if let Some(seconds) = offset(name) {
                return Ok(Zone::Fixed(seconds));
            }
        }
        match name.parse() {
            Ok(zone) => Ok(Zone::Named(zone)),
            Err(_) => fail(DATE_TIME, format!("Unknown time-zone ID: {name}")),
        }
    }

    pub fn text(self) -> String {
        match self {
            Zone::Fixed(seconds) => offset_text(seconds),
            Zone::Named(zone) => zone.name().to_owned(),
        }
    }
}

fn offset_text(seconds: i32) -> String {
    if seconds == 0 {
        return "Z".to_owned();
    }
    let sign = if seconds < 0 { '-' } else { '+' };
    let seconds = seconds.abs();
    let mut text = format!("{sign}{:02}:{:02}", seconds / 3600, seconds / 60 % 60);
    if seconds % 60 != 0 {
        text += &format!(":{:02}", seconds % 60);
    }
    text
}

/// Reads an offset like `+02:00`, `+0200` or `+2`.
fn offset(text: &str) -> Option<i32> {
    if text == "Z" || text == "z" {
        return Some(0);
    }
    let sign = match text.chars().next()? {
        '+' => 1,
        '-' => -1,
        _ => return None,
    };
    let digits: String = text[1..].chars().filter(|c| *c != ':').collect();
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let (hours, minutes) = match digits.len() {
        1 | 2 => (digits.parse::<i32>().ok()?, 0),
        4 => (digits[..2].parse().ok()?, digits[2..].parse().ok()?),
        _ => return None,
    };
    (hours <= 18 && minutes < 60).then_some(sign * (hours * 3600 + minutes * 60))
}

impl Moment {
    pub fn from_millis(millis: i64) -> Moment {
        Moment(i128::from(millis) * 1_000_000)
    }

    pub fn millis(self) -> Result<i64> {
        some(i64::try_from(self.0.div_euclid(1_000_000)).ok())
    }

    pub fn seconds(self) -> i64 {
        i64::try_from(self.0.div_euclid(NANOS)).unwrap_or(i64::MAX)
    }

    pub fn nano(self) -> i32 {
        i32::try_from(self.0.rem_euclid(NANOS)).unwrap_or(0)
    }

    fn utc(self) -> Result<DateTime<Utc>> {
        let nanos = u32::try_from(self.nano()).unwrap_or(0);
        some(DateTime::from_timestamp(self.seconds(), nanos))
    }

    /// The date and time in a zone, and the offset there in seconds.
    pub fn local(self, zone: Zone) -> Result<(NaiveDateTime, i32)> {
        let utc = self.utc()?;
        let seconds = match zone {
            Zone::Fixed(seconds) => seconds,
            Zone::Named(zone) => zone
                .offset_from_utc_datetime(&utc.naive_utc())
                .fix()
                .local_minus_utc(),
        };
        let offset = TimeDelta::seconds(i64::from(seconds));
        let local = utc.naive_utc().checked_add_signed(offset);
        Ok((some(local)?, seconds))
    }

    /// The moment of a date and time in a zone. Where the clock goes back it is the first, and what
    /// it leaves out is as much later.
    pub fn from_local(local: NaiveDateTime, zone: Zone, preferred: Option<i32>) -> Result<Moment> {
        let utc = |seconds: i32| {
            let nanos = i128::from(local.and_utc().timestamp()) * NANOS;
            let own = i128::from(local.and_utc().timestamp_subsec_nanos());
            Moment(nanos + own - i128::from(seconds) * NANOS)
        };
        let zone = match zone {
            Zone::Fixed(seconds) => return Ok(utc(seconds)),
            Zone::Named(zone) => zone,
        };
        let seconds = |offset: &<Tz as TimeZone>::Offset| offset.fix().local_minus_utc();
        Ok(match zone.offset_from_local_datetime(&local) {
            chrono::LocalResult::Single(offset) => utc(seconds(&offset)),
            chrono::LocalResult::Ambiguous(first, second) => {
                let (first, second) = (seconds(&first), seconds(&second));
                utc(if preferred == Some(second) {
                    second
                } else {
                    first
                })
            }
            chrono::LocalResult::None => {
                let day_before = some(local.checked_sub_signed(TimeDelta::days(1)))?;
                utc(zone
                    .offset_from_utc_datetime(&day_before)
                    .fix()
                    .local_minus_utc())
            }
        })
    }

    /// Changes the date and time in a zone.
    pub fn with(
        self,
        zone: Zone,
        change: impl FnOnce(NaiveDateTime) -> Option<NaiveDateTime>,
    ) -> Result<Moment> {
        let (local, offset) = self.local(zone)?;
        Moment::from_local(some(change(local))?, zone, Some(offset))
    }

    pub fn plus(self, amount: i64, unit: Unit, zone: Zone) -> Result<Moment> {
        let moment = match unit.months() {
            0 if unit < Unit::Days => {
                let nanos = i128::from(amount) * unit.nanos();
                Moment(self.0 + nanos)
            }
            0 => {
                let days = some(amount.checked_mul(if unit == Unit::Weeks { 7 } else { 1 }))?;
                self.with(zone, |local| match days {
                    0.. => local.checked_add_days(Days::new(days.unsigned_abs())),
                    _ => local.checked_sub_days(Days::new(days.unsigned_abs())),
                })?
            }
            months => {
                let months = some(amount.checked_mul(months))?;
                let count = Months::new(some(u32::try_from(months.unsigned_abs()).ok())?);
                self.with(zone, |local| match months {
                    0.. => local.checked_add_months(count),
                    _ => local.checked_sub_months(count),
                })?
            }
        };
        // Refuses what is out of range now and not when something reads it.
        moment.utc()?;
        Ok(moment)
    }

    /// How many whole units there are until another moment.
    pub fn until(self, other: Moment, unit: Unit, zone: Zone) -> Result<i64> {
        let count = if unit < Unit::Days {
            (other.0 - self.0) / unit.nanos()
        } else {
            let (from, to) = (self.local(zone)?.0, other.local(zone)?.0);
            match unit.months() {
                0 => {
                    let nanos = |local: NaiveDateTime| {
                        let own = i128::from(local.and_utc().timestamp_subsec_nanos());
                        i128::from(local.and_utc().timestamp()) * NANOS + own
                    };
                    (nanos(to) - nanos(from)) / unit.nanos()
                }
                each => {
                    let month = |local: NaiveDateTime| {
                        i64::from(local.year()) * 12 + i64::from(local.month0())
                    };
                    let mut months = month(to) - month(from);
                    let (a, b) = ((from.day(), from.time()), (to.day(), to.time()));
                    if months > 0 && b < a {
                        months -= 1;
                    } else if months < 0 && b > a {
                        months += 1;
                    }
                    i128::from(months / each)
                }
            }
        };
        some(i64::try_from(count).ok())
    }

    pub fn truncated(self, unit: Unit, zone: Zone) -> Result<Moment> {
        if unit > Unit::Days {
            return fail(UNSUPPORTED, "Unit is too large to be used for truncation");
        }
        self.with(zone, |local| {
            let time = local.time();
            let own = i128::from(time.num_seconds_from_midnight()) * NANOS
                + i128::from(time.nanosecond());
            let kept = own - own % unit.nanos();
            let start = local.date().and_hms_opt(0, 0, 0)?;
            start.checked_add_signed(TimeDelta::nanoseconds(i64::try_from(kept).ok()?))
        })
    }
}

fn fraction(nanos: u32) -> String {
    match nanos {
        0 => String::new(),
        n if n % 1_000_000 == 0 => format!(".{:03}", n / 1_000_000),
        n if n % 1_000 == 0 => format!(".{:06}", n / 1_000),
        n => format!(".{n:09}"),
    }
}

fn year_text(year: i32) -> String {
    match year {
        0..=9999 => format!("{year:04}"),
        10_000.. => format!("+{year}"),
        _ => format!("-{:04}", year.unsigned_abs()),
    }
}

fn date_text(local: NaiveDateTime) -> String {
    let year = year_text(local.year());
    format!("{year}-{:02}-{:02}", local.month(), local.day())
}

/// `ZonedDateTime.toString`
pub fn zoned_text(moment: Moment, zone: Zone) -> Result<String> {
    let (local, offset) = moment.local(zone)?;
    let mut text = format!(
        "{}T{:02}:{:02}",
        date_text(local),
        local.hour(),
        local.minute()
    );
    if local.second() != 0 || local.nanosecond() != 0 {
        text += &format!(":{:02}{}", local.second(), fraction(local.nanosecond()));
    }
    text += &offset_text(offset);
    if let Zone::Named(zone) = zone {
        text += &format!("[{}]", zone.name());
    }
    Ok(text)
}

/// `Instant.toString`
pub fn instant_text(moment: Moment) -> Result<String> {
    let (local, _) = moment.local(UTC)?;
    let (hour, minute, second) = (local.hour(), local.minute(), local.second());
    let fraction = fraction(local.nanosecond());
    Ok(format!(
        "{}T{hour:02}:{minute:02}:{second:02}{fraction}Z",
        date_text(local)
    ))
}

/// `Duration.toString`
pub fn duration_text(nanos: i128) -> String {
    if nanos == 0 {
        return "PT0S".to_owned();
    }
    let seconds = nanos / NANOS;
    let (hours, minutes, rest) = (seconds / 3600, seconds / 60 % 60, nanos % (60 * NANOS));
    let mut text = "PT".to_owned();
    if hours != 0 {
        text += &format!("{hours}H");
    }
    if minutes != 0 {
        text += &format!("{minutes}M");
    }
    if rest != 0 {
        let sign = if rest < 0 { "-" } else { "" };
        let (whole, part) = (rest.abs() / NANOS, rest.abs() % NANOS);
        let part = match part {
            0 => String::new(),
            part => format!(".{part:09}").trim_end_matches('0').to_owned(),
        };
        text += &format!("{sign}{whole}{part}S");
    }
    text
}

/// Reads a date with or without a time, and an offset and zone if there are any.
pub fn parse(text: &str) -> Option<(NaiveDateTime, Option<i32>, Option<Zone>)> {
    let (text, zone) = match text.split_once('[') {
        Some((text, zone)) => (text, Some(Zone::named(zone.strip_suffix(']')?).ok()?)),
        None => (text, None),
    };
    let (date, time) = match text.split_once(['T', 't']) {
        Some((date, time)) => (date, Some(time)),
        None => (text, None),
    };
    let mut parts = date.split('-');
    let mut part = |width: usize, absent: u32| match parts.next() {
        Some(text) if text.len() == width && text.bytes().all(|b| b.is_ascii_digit()) => {
            text.parse().ok()
        }
        Some(_) => None,
        None => Some(absent),
    };
    let (year, month, day) = (part(4, 0)?, part(2, 1)?, part(2, 1)?);
    if parts.next().is_some() {
        return None;
    }
    let date = NaiveDate::from_ymd_opt(i32::try_from(year).ok()?, month, day)?;
    let Some(time) = time else {
        return Some((date.and_hms_opt(0, 0, 0)?, None, zone));
    };
    let end = time.find(['Z', 'z', '+', '-']).unwrap_or(time.len());
    let (time, own) = time.split_at(end);
    let own = match own {
        "" => None,
        own => Some(offset(own)?),
    };
    let (time, nanos) = match time.split_once(['.', ',']) {
        Some((time, digits)) => {
            let ok = (1..=9).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit());
            let digits = ok.then(|| format!("{digits:0<9}"))?;
            (time, digits.parse().ok()?)
        }
        None => (time, 0),
    };
    let mut parts = [0; 3];
    let given: Vec<&str> = time.split(':').collect();
    if given.len() > 3 {
        return None;
    }
    for (part, text) in parts.iter_mut().zip(given) {
        if text.len() != 2 || !text.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        *part = text.parse().ok()?;
    }
    let local = date.and_hms_nano_opt(parts[0], parts[1], parts[2], nanos)?;
    Some((local, own, zone))
}

fn unparsed<T>(text: &str) -> Result<T> {
    fail(
        "DateTimeParseException",
        format!("Text '{text}' could not be parsed"),
    )
}

/// `ZonedDateTime.parse`
pub fn parse_zoned(text: &str) -> Result<(Moment, Zone)> {
    match parse(text) {
        Some((local, Some(offset), zone)) => {
            let zone = zone.unwrap_or(Zone::Fixed(offset));
            // The zone can have another offset then, which changes the local time.
            let moment = Moment::from_local(local, Zone::Fixed(offset), None)?;
            Ok((moment, zone))
        }
        _ => unparsed(text),
    }
}

/// `Instant.parse`
pub fn parse_instant(text: &str) -> Result<Moment> {
    match parse(text) {
        Some((local, Some(offset), None)) => Moment::from_local(local, Zone::Fixed(offset), None),
        _ => unparsed(text),
    }
}

/// Refuses patterns that [`format`] does not know.
pub fn check_pattern(pattern: &str) -> Result<()> {
    pieces(pattern).map(|_| ())
}

enum Piece {
    Text(String),
    Letter(char, usize),
}

fn pieces(pattern: &str) -> Result<Vec<Piece>> {
    let mut pieces = Vec::new();
    let mut rest = pattern.chars().peekable();
    while let Some(c) = rest.next() {
        if c == '\'' {
            let mut text = String::new();
            loop {
                match rest.next() {
                    Some('\'') if rest.peek() == Some(&'\'') => {
                        rest.next();
                        text.push('\'');
                    }
                    Some('\'') => break,
                    Some(c) => text.push(c),
                    None => {
                        return fail(
                            ARGUMENT,
                            format!("Pattern ends with an incomplete string literal: {pattern}"),
                        );
                    }
                }
            }
            pieces.push(Piece::Text(if text.is_empty() {
                "'".to_owned()
            } else {
                text
            }));
        } else if c.is_ascii_alphabetic() {
            let mut count = 1;
            while rest.next_if_eq(&c).is_some() {
                count += 1;
            }
            let ok = match c {
                'y' | 'u' => count <= 4,
                'M' | 'L' | 'E' => count <= 4,
                'd' | 'H' | 'h' | 'k' | 'm' | 's' => count <= 2,
                'D' => count <= 3,
                'Q' => count <= 2,
                'S' => count <= 9,
                'X' | 'x' => count <= 3,
                'a' | 'e' => count == 1,
                'Z' => count <= 3,
                'V' => count == 2,
                _ => false,
            };
            if !ok {
                let letters = c.to_string().repeat(count);
                return fail(
                    ARGUMENT,
                    format!("the pattern [{letters}] is not supported"),
                );
            }
            pieces.push(Piece::Letter(c, count));
        } else {
            pieces.push(Piece::Text(c.to_string()));
        }
    }
    Ok(pieces)
}

/// `format` with a `DateTimeFormatter` of a pattern, or of a constant like `ISO_INSTANT`.
pub fn format(moment: Moment, zone: Zone, pattern: &str) -> Result<String> {
    let (local, offset) = moment.local(zone)?;
    let time = || {
        let fraction = match local.nanosecond() {
            0 => String::new(),
            n => format!(".{n:09}").trim_end_matches('0').to_owned(),
        };
        let (hour, minute, second) = (local.hour(), local.minute(), local.second());
        format!("{hour:02}:{minute:02}:{second:02}{fraction}")
    };
    match pattern {
        "ISO_LOCAL_DATE" => return Ok(date_text(local)),
        "ISO_LOCAL_TIME" => return Ok(time()),
        "ISO_LOCAL_DATE_TIME" => return Ok(format!("{}T{}", date_text(local), time())),
        "ISO_DATE" => return Ok(format!("{}{}", date_text(local), offset_text(offset))),
        "ISO_OFFSET_DATE_TIME" | "ISO_DATE_TIME" | "ISO_ZONED_DATE_TIME" => {
            let mut text = format!("{}T{}{}", date_text(local), time(), offset_text(offset));
            if let (Zone::Named(zone), true) = (zone, pattern != "ISO_OFFSET_DATE_TIME") {
                text += &format!("[{}]", zone.name());
            }
            return Ok(text);
        }
        "ISO_INSTANT" => return instant_text(moment),
        _ => {}
    }
    let name = |names: &[&str], index: u32, whole: bool| {
        let name = names[usize::try_from(index).unwrap_or(0)];
        let name = format!("{}{}", &name[..1], name[1..].to_lowercase());
        if whole { name } else { name[..3].to_owned() }
    };
    let mut text = String::new();
    for piece in pieces(pattern)? {
        let (letter, count) = match piece {
            Piece::Text(own) => {
                text += &own;
                continue;
            }
            Piece::Letter(letter, count) => (letter, count),
        };
        let number = match letter {
            'y' | 'u' if count == 2 => local.year().rem_euclid(100).cast_unsigned(),
            'y' if local.year() <= 0 => (1 - local.year()).cast_unsigned(),
            'y' | 'u' => {
                let sign = if local.year() < 0 { "-" } else { "" };
                let year = local.year().unsigned_abs();
                // From four digits on, more need a sign.
                let sign = if year > 9999 && count == 4 && sign.is_empty() {
                    "+"
                } else {
                    sign
                };
                text += &format!("{sign}{year:0count$}");
                continue;
            }
            'M' | 'L' if count > 2 => {
                text += &name(&MONTHS, local.month0(), count == 4);
                continue;
            }
            'M' | 'L' => local.month(),
            'E' => {
                text += &name(
                    &WEEKDAYS,
                    local.weekday().num_days_from_monday(),
                    count == 4,
                );
                continue;
            }
            'e' => local.weekday().number_from_sunday(),
            'd' => local.day(),
            'D' => local.ordinal(),
            'Q' => local.month0() / 3 + 1,
            'H' => local.hour(),
            'k' if local.hour() == 0 => 24,
            'k' => local.hour(),
            'h' => local.hour12().1,
            'm' => local.minute(),
            's' => local.second(),
            'S' => {
                text += &format!("{:09}", local.nanosecond())[..count];
                continue;
            }
            'a' => {
                text += if local.hour12().0 { "PM" } else { "AM" };
                continue;
            }
            'V' => {
                text += &zone.text();
                continue;
            }
            _ => {
                let own = offset_text(offset);
                let zero = if letter == 'X' { "Z" } else { "+00:00" };
                let own = if own == "Z" { zero } else { &own };
                text += &match (letter, count) {
                    ('X' | 'x', 1) => own.trim_end_matches(":00").replace(':', ""),
                    ('X' | 'x', 3) => own.to_owned(),
                    _ => own.replace(':', ""),
                };
                continue;
            }
        };
        text += &format!("{number:0count$}");
    }
    Ok(text)
}

/// One of `ChronoField`.
pub fn part(moment: Moment, zone: Zone, name: &str) -> Result<i64> {
    let (local, offset) = moment.local(zone)?;
    let second = i64::from(local.num_seconds_from_midnight());
    let nano = i64::from(local.nanosecond());
    Ok(match name {
        "NANO_OF_SECOND" => nano,
        "NANO_OF_DAY" => second * 1_000_000_000 + nano,
        "MICRO_OF_SECOND" => nano / 1_000,
        "MICRO_OF_DAY" => second * 1_000_000 + nano / 1_000,
        "MILLI_OF_SECOND" => nano / 1_000_000,
        "MILLI_OF_DAY" => second * 1_000 + nano / 1_000_000,
        "SECOND_OF_MINUTE" => second % 60,
        "SECOND_OF_DAY" => second,
        "MINUTE_OF_HOUR" => second / 60 % 60,
        "MINUTE_OF_DAY" => second / 60,
        "HOUR_OF_AMPM" => second / 3600 % 12,
        "CLOCK_HOUR_OF_AMPM" => i64::from(local.hour12().1),
        "HOUR_OF_DAY" => second / 3600,
        "CLOCK_HOUR_OF_DAY" => (second / 3600 + 23) % 24 + 1,
        "AMPM_OF_DAY" => second / 43_200,
        "DAY_OF_WEEK" => i64::from(local.weekday().number_from_monday()),
        "ALIGNED_DAY_OF_WEEK_IN_MONTH" => i64::from(local.day0() % 7 + 1),
        "ALIGNED_DAY_OF_WEEK_IN_YEAR" => i64::from(local.ordinal0() % 7 + 1),
        "DAY_OF_MONTH" => i64::from(local.day()),
        "DAY_OF_YEAR" => i64::from(local.ordinal()),
        "EPOCH_DAY" => local.and_utc().timestamp().div_euclid(86_400),
        "ALIGNED_WEEK_OF_MONTH" => i64::from(local.day0() / 7 + 1),
        "ALIGNED_WEEK_OF_YEAR" => i64::from(local.ordinal0() / 7 + 1),
        "MONTH_OF_YEAR" => i64::from(local.month()),
        "PROLEPTIC_MONTH" => i64::from(local.year()) * 12 + i64::from(local.month0()),
        "YEAR" => i64::from(local.year()),
        "INSTANT_SECONDS" => moment.seconds(),
        "OFFSET_SECONDS" => i64::from(offset),
        _ => return fail(UNSUPPORTED, format!("Unsupported field: {name}")),
    })
}

pub const PARTS: &[&str] = &[
    "NANO_OF_SECOND",
    "NANO_OF_DAY",
    "MICRO_OF_SECOND",
    "MICRO_OF_DAY",
    "MILLI_OF_SECOND",
    "MILLI_OF_DAY",
    "SECOND_OF_MINUTE",
    "SECOND_OF_DAY",
    "MINUTE_OF_HOUR",
    "MINUTE_OF_DAY",
    "HOUR_OF_AMPM",
    "CLOCK_HOUR_OF_AMPM",
    "HOUR_OF_DAY",
    "CLOCK_HOUR_OF_DAY",
    "AMPM_OF_DAY",
    "DAY_OF_WEEK",
    "ALIGNED_DAY_OF_WEEK_IN_MONTH",
    "ALIGNED_DAY_OF_WEEK_IN_YEAR",
    "DAY_OF_MONTH",
    "DAY_OF_YEAR",
    "EPOCH_DAY",
    "ALIGNED_WEEK_OF_MONTH",
    "ALIGNED_WEEK_OF_YEAR",
    "MONTH_OF_YEAR",
    "PROLEPTIC_MONTH",
    "YEAR",
    "INSTANT_SECONDS",
    "OFFSET_SECONDS",
];

/// Milliseconds of a date in the form that decay functions take their origin.
pub fn parse_origin(text: &str) -> Result<i64> {
    if let Some((local, offset, None)) = parse(text) {
        let zone = Zone::Fixed(offset.unwrap_or(0));
        return Moment::from_local(local, zone, None)?.millis();
    }
    match text.parse() {
        Ok(millis) => Ok(millis),
        Err(_) => fail(
            ARGUMENT,
            format!("failed to parse date [{text}], where date math is not supported"),
        ),
    }
}

/// Milliseconds of a time like `5d`.
pub fn parse_duration(text: &str) -> Result<i64> {
    let text = text.trim();
    let units: [(&str, f64); 7] = [
        ("nanos", 1e-6),
        ("micros", 1e-3),
        ("ms", 1.0),
        ("s", 1e3),
        ("m", 6e4),
        ("h", 3.6e6),
        ("d", 8.64e7),
    ];
    let mut found = units
        .iter()
        .filter_map(|(name, millis)| Some((text.strip_suffix(name)?, millis)));
    let millis = found.find_map(|(number, millis)| {
        #[allow(clippy::as_conversions)]
        let number = number.trim().parse::<u64>().ok()? as f64;
        Some(number * millis)
    });
    match millis {
        #[allow(clippy::as_conversions)]
        Some(millis) => Ok(millis as i64),
        None if text == "0" => Ok(0),
        None => fail(
            ARGUMENT,
            format!("failed to parse [{text}] as a time value: unit is missing or unrecognized"),
        ),
    }
}

/// An offset that chrono accepts.
pub fn fixed(seconds: i64) -> Result<Zone> {
    let seconds = i32::try_from(seconds).ok();
    let seconds = seconds.filter(|s| s.abs() <= 18 * 3600 && FixedOffset::east_opt(*s).is_some());
    match seconds {
        Some(seconds) => Ok(Zone::Fixed(seconds)),
        None => fail(
            DATE_TIME,
            "Zone offset not in valid range: -18:00 to +18:00",
        ),
    }
}
