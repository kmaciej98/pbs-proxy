// SPDX-License-Identifier: Apache-2.0

//! Times at which something runs by itself.

use anyhow::{Context, Result, ensure};
use jiff::civil::{Time, Weekday};
use jiff::{ToSpan, ZonedDateTime};
use serde::{Deserialize, Deserializer, de};
use serde_json::Value;

static DAYS: [(&str, Weekday); 7] = [
    ("mon", Weekday::Monday),
    ("tue", Weekday::Tuesday),
    ("wed", Weekday::Wednesday),
    ("thu", Weekday::Thursday),
    ("fri", Weekday::Friday),
    ("sat", Weekday::Saturday),
    ("sun", Weekday::Sunday),
];

/// One time of day, on some days of the week.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    days: Vec<Weekday>,
    time: Time,
}

impl Schedule {
    /// Reads `daily 14:00`, `sun 14:00` or `mon,thu 14:00`.
    pub fn parse(text: &str) -> Result<Self> {
        Self::try_parse(text).with_context(|| {
            format!("{text:?} is not a time such as \"daily 14:00\" or \"mon,thu 14:00\"")
        })
    }

    fn try_parse(text: &str) -> Result<Self> {
        let (days, time) = text.trim().split_once(' ').context("no time")?;
        let days = match days {
            "daily" => DAYS.iter().map(|(_, day)| *day).collect(),
            days => days
                .split(',')
                .map(|name| {
                    let day = DAYS.iter().find(|(other, _)| *other == name);
                    day.map(|(_, day)| *day).context("unknown day")
                })
                .collect::<Result<_>>()?,
        };
        let (hour, minute) = time.trim().split_once(':').context("no minutes")?;
        ensure!(minute.len() == 2, "minutes need two digits");
        let is_number = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
        ensure!(is_number(hour) && is_number(minute), "not a number");
        let time = Time::new(hour.parse()?, minute.parse()?, 0, 0)?;
        Ok(Self { days, time })
    }

    /// The first time after `now`, in the same time zone. If the clock skips it
    /// that day, it is an hour later.
    pub fn next(&self, now: &ZonedDateTime) -> ZonedDateTime {
        (0..=7)
            .filter_map(|days: i64| now.date().checked_add(days.days()).ok())
            .filter(|date| self.days.contains(&date.weekday()))
            .filter_map(|date| {
                let time = date.to_datetime(self.time);
                time.to_zoned_datetime(now.time_zone().clone()).ok()
            })
            .find(|time| time > now)
            .expect("there is one within a week")
    }
}

/// For settings that are either a schedule or `off`.
pub fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Schedule>, D::Error> {
    match Value::deserialize(deserializer)? {
        // Some versions of YAML read `off` as `false`.
        Value::Bool(false) => Ok(None),
        Value::String(text) if text == "off" => Ok(None),
        Value::String(text) => Schedule::parse(&text)
            .map(Some)
            .map_err(|err| de::Error::custom(format!("{err:#}"))),
        _ => Err(de::Error::custom(
            "expected a time such as \"daily 14:00\", or \"off\"",
        )),
    }
}

#[cfg(test)]
mod tests {
    use jiff::civil::DateTime;
    use jiff::tz::TimeZone;

    use super::*;

    fn next(schedule: &str, now: &str) -> String {
        let zone = TimeZone::get("Europe/Berlin").unwrap();
        let now: DateTime = now.parse().unwrap();
        let now = now.to_zoned_datetime(zone).unwrap();
        let next = Schedule::parse(schedule).unwrap().next(&now);
        next.strftime("%a %Y-%m-%d %H:%M").to_string()
    }

    #[test]
    fn next_time() {
        // A Tuesday.
        for (schedule, now, expected) in [
            ("daily 05:00", "2026-12-29T04:59:59", "Tue 2026-12-29 05:00"),
            ("daily 05:00", "2026-12-29T05:00:00", "Wed 2026-12-30 05:00"),
            ("daily 0:30", "2026-12-31T12:00:00", "Fri 2027-01-01 00:30"),
            ("tue 05:00", "2026-12-29T04:00:00", "Tue 2026-12-29 05:00"),
            ("tue 05:00", "2026-12-29T06:00:00", "Tue 2027-01-05 05:00"),
            (
                "sun,thu 23:59",
                "2026-12-29T06:00:00",
                "Thu 2026-12-31 23:59",
            ),
            // The clock goes from 02:00 to 03:00.
            ("daily 02:30", "2026-03-29T00:00:00", "Sun 2026-03-29 03:30"),
            ("daily 02:30", "2026-03-29T04:00:00", "Mon 2026-03-30 02:30"),
            // It goes from 03:00 back to 02:00. The first 02:30 counts.
            ("daily 02:30", "2026-10-25T00:00:00", "Sun 2026-10-25 02:30"),
            ("daily 02:30", "2026-10-25T02:30:00", "Mon 2026-10-26 02:30"),
        ] {
            assert_eq!(next(schedule, now), expected, "{schedule} after {now}");
        }
    }

    #[test]
    fn refuses_nonsense() {
        for text in [
            "",
            "daily",
            "05:00",
            "daily 5",
            "daily 05:0",
            "daily 24:00",
            "daily +5:00",
            "daily 05:+5",
            "daily 05:60",
            "daily 05:00:00",
            "monday 05:00",
            "mon, thu 05:00",
            "Mon 05:00",
            ", 05:00",
        ] {
            assert!(Schedule::parse(text).is_err(), "{text:?}");
        }
    }
}
