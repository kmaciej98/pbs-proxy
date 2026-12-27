// SPDX-License-Identifier: Apache-2.0

//! Retention: which backups of a group to keep.
//!
//! Proxmox VE leaves this to the server, so the result has to be the same as
//! with Proxmox Backup Server and its prune simulator.

use std::collections::HashSet;

use anyhow::{Context, Result, ensure};
use jiff::Timestamp;
use jiff::tz::TimeZone;

use crate::http::{Params, number};

/// Parameter and the period of which it keeps the latest backup, in the order in
/// which they apply.
const RULES: [(&str, &str); 6] = [
    ("keep-last", "%s"),
    ("keep-hourly", "%Y-%m-%d %H"),
    ("keep-daily", "%Y-%m-%d"),
    // Weeks have a year of their own.
    ("keep-weekly", "%G-%V"),
    ("keep-monthly", "%Y-%m"),
    ("keep-yearly", "%Y"),
];

/// How many periods to cover with each rule.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Keep([usize; RULES.len()]);

impl Keep {
    pub fn from_params(params: &Params) -> Result<Self> {
        let mut keep = Self::default();
        for name in params.keys().filter(|name| name.starts_with("keep-")) {
            // Ignoring a rule would delete too much.
            let rule = RULES.iter().position(|(known, _)| known == name);
            let rule = rule.with_context(|| format!("{name} is not supported"))?;
            keep.0[rule] = number(params, name)?;
        }
        Ok(keep)
    }
}

/// Decides for each backup whether it stays. `backups` holds times and whether
/// they are protected, oldest first.
pub fn select(
    backups: &[(i64, bool)],
    keep: &Keep,
    now: i64,
    zone: &TimeZone,
) -> Result<Vec<bool>> {
    ensure!(
        backups.is_sorted_by_key(|(time, _)| time),
        "backups are not sorted"
    );
    if *keep == Keep::default() {
        return Ok(vec![true; backups.len()]);
    }
    // `None` until a rule applies.
    let mut decisions: Vec<Option<bool>> = backups
        .iter()
        // A wrong clock is no reason to delete anything.
        .map(|(time, protected)| (*protected || *time > now).then_some(true))
        .collect();
    let mut chosen = vec![false; backups.len()];

    for ((_, format), limit) in RULES.iter().zip(keep.0) {
        let periods = backups
            .iter()
            .map(|(time, _)| {
                let time = Timestamp::from_second(*time)?.to_zoned_datetime(zone.clone());
                Ok(time.strftime(format).to_string())
            })
            .collect::<Result<Vec<_>>>()?;
        // Periods that an earlier rule covers do not count towards the limit.
        let covered: HashSet<&String> = (periods.iter().zip(&chosen))
            .filter_map(|(period, chosen)| chosen.then_some(period))
            .collect();
        let mut selected = HashSet::new();
        for (position, period) in periods.iter().enumerate().rev() {
            if decisions[position].is_some() || covered.contains(period) {
                continue;
            }
            if selected.contains(period) {
                // An older backup of a period that has one already. Later rules
                // must not pick it either.
                decisions[position] = Some(false);
            } else if selected.len() < limit {
                selected.insert(period);
                decisions[position] = Some(true);
                chosen[position] = true;
            } else {
                break;
            }
        }
    }
    Ok(decisions
        .into_iter()
        .map(|keep| keep.unwrap_or(false))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 2_000_000_000;

    fn keep(rules: &[(&str, &str)]) -> Result<Keep> {
        let rules = rules.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        Keep::from_params(&rules.collect())
    }

    /// Returns the kept ones of these local times.
    fn kept(times: &[&str], rules: &[(&str, &str)], zone: &TimeZone) -> Vec<String> {
        let backups: Vec<(i64, bool)> = times
            .iter()
            .map(|time| {
                let time: jiff::civil::DateTime = time.parse().unwrap();
                let time = time.to_zoned_datetime(zone.clone()).unwrap();
                (time.timestamp().as_second(), false)
            })
            .collect();
        let result = select(&backups, &keep(rules).unwrap(), NOW, zone).unwrap();
        times
            .iter()
            .zip(result)
            .filter_map(|(time, keep)| keep.then_some(time.to_string()))
            .collect()
    }

    #[test]
    fn rules_add_up() {
        let times = [
            "2024-12-30T01:00",
            "2025-01-31T01:00",
            "2025-02-01T01:00",
            "2025-02-02T01:00",
            "2025-02-03T01:00",
            "2025-02-03T13:00",
            "2025-02-03T13:30",
        ];
        let kept = |rules: &[_]| kept(&times, rules, &TimeZone::UTC);
        assert_eq!(kept(&[]), times);
        assert_eq!(kept(&[("keep-last", "0")]), times);
        assert_eq!(kept(&[("keep-last", "2")]), times[5..]);
        assert_eq!(kept(&[("keep-hourly", "2")]), [times[4], times[6]]);
        assert_eq!(kept(&[("keep-daily", "2")]), [times[3], times[6]]);
        // February 1 and 2 belong to the same week as January 31.
        assert_eq!(kept(&[("keep-weekly", "2")]), [times[3], times[6]]);
        assert_eq!(kept(&[("keep-monthly", "2")]), [times[1], times[6]]);
        assert_eq!(kept(&[("keep-yearly", "5")]), [times[0], times[6]]);
        // The day of the last backup is covered already.
        assert_eq!(
            kept(&[("keep-last", "1"), ("keep-daily", "1")]),
            [times[3], times[6]]
        );
        // The weekly rule rejects January 31, so January loses its last one.
        assert_eq!(
            kept(&[("keep-weekly", "2"), ("keep-monthly", "1")]),
            [times[0], times[3], times[6]]
        );
    }

    #[test]
    fn days_are_local() {
        let times = ["2025-06-01T23:30", "2025-06-02T00:30", "2025-06-02T01:30"];
        let rules = [("keep-daily", "5")];
        let zone = TimeZone::posix("CET-1CEST,M3.5.0,M10.5.0/3").unwrap();
        assert_eq!(kept(&times, &rules, &zone), [times[0], times[2]]);
        let backups: Vec<_> = times
            .iter()
            .map(|time| {
                let time: jiff::civil::DateTime = time.parse().unwrap();
                let time = time.to_zoned_datetime(zone.clone()).unwrap();
                (time.timestamp().as_second(), false)
            })
            .collect();
        // In UTC all three are on June 1.
        let result = select(&backups, &keep(&rules).unwrap(), NOW, &TimeZone::UTC).unwrap();
        assert_eq!(result, [false, false, true]);
    }

    #[test]
    fn never_deletes_protected_or_future_backups() {
        let backups = [(1, true), (2, false), (3, false), (NOW + 1, false)];
        let result = select(
            &backups,
            &keep(&[("keep-last", "1")]).unwrap(),
            NOW,
            &TimeZone::UTC,
        );
        // They do not count as the last one either.
        assert_eq!(result.unwrap(), [true, false, true, true]);
    }

    #[test]
    fn refuses_unknown_rules() {
        assert!(keep(&[("keep-minutely", "1")]).is_err());
        assert!(keep(&[("keep-last", "-1")]).is_err());
        assert!(keep(&[("keep-last", "x")]).is_err());
        assert_eq!(keep(&[("dry-run", "1")]).unwrap(), Keep::default());
    }
}
