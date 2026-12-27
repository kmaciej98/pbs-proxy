// SPDX-License-Identifier: Apache-2.0

//! Names of backup groups and snapshots.

use std::collections::HashMap;
use std::fmt;

use anyhow::{Context, Result, bail, ensure};

/// `vm/100`: all backups of one guest.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Group {
    pub kind: String,
    pub id: String,
}

/// `vm/100/2026-01-31T12:00:00Z`: one backup.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Snapshot {
    pub group: Group,
    pub time: i64,
}

impl Group {
    pub fn new(kind: &str, id: &str) -> Result<Self> {
        ensure!(
            matches!(kind, "vm" | "ct" | "host"),
            "invalid backup type {kind:?}"
        );
        ensure!(is_safe_name(id), "invalid backup ID {id:?}");
        Ok(Self {
            kind: kind.to_string(),
            id: id.to_string(),
        })
    }
}

impl Snapshot {
    /// Reads `backup-type`, `backup-id` and `backup-time`.
    pub fn from_params(params: &HashMap<String, String>) -> Result<Self> {
        let get = |name: &str| {
            params
                .get(name)
                .with_context(|| format!("missing parameter {name:?}"))
        };
        let time: i64 = get("backup-time")?.parse().context("backup-time")?;
        // Keeps the year at four digits.
        ensure!(
            (1..253_402_300_800).contains(&time),
            "backup-time out of range"
        );
        Ok(Self {
            group: Group::new(get("backup-type")?, get("backup-id")?)?,
            time,
        })
    }
}

impl Group {
    /// The backup in the directory `name`, unless that is something else.
    pub fn snapshot(&self, name: &str) -> Option<Snapshot> {
        let time = name.parse::<jiff::Timestamp>().ok()?.as_second();
        (time > 0 && rfc3339(time) == name).then(|| Snapshot {
            group: self.clone(),
            time,
        })
    }
}

impl fmt::Display for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.kind, self.id)
    }
}

impl fmt::Display for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.group, rfc3339(self.time))
    }
}

/// Only letters, digits, `.`, `_` and `-`, and no leading `.` or `-`. Such a
/// name cannot leave its directory.
pub fn is_safe_name(name: &str) -> bool {
    name.len() <= 128
        && name.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Checks a file name inside a snapshot.
pub fn check_file_name(name: &str) -> Result<()> {
    if is_safe_name(name)
        && [".blob", ".fidx", ".didx"]
            .iter()
            .any(|e| name.ends_with(e))
    {
        return Ok(());
    }
    bail!("invalid file name {name:?}")
}

/// UTC time as used in directory names, e.g. `2026-01-31T12:00:00Z`.
fn rfc3339(time: i64) -> String {
    let (days, secs) = (time.div_euclid(86_400), time.rem_euclid(86_400));
    // Days to date in the proleptic Gregorian calendar. Years are counted from
    // March, so the leap day comes last.
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = (shifted_month + 2) % 12 + 1;
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_times() {
        for (time, text) in [
            (0, "1970-01-01T00:00:00Z"),
            (951_782_399, "2000-02-28T23:59:59Z"),
            (951_782_400, "2000-02-29T00:00:00Z"),
            (951_868_800, "2000-03-01T00:00:00Z"),
            (1_735_689_599, "2024-12-31T23:59:59Z"),
            (4_107_542_400, "2100-03-01T00:00:00Z"),
            (253_402_300_799, "9999-12-31T23:59:59Z"),
        ] {
            assert_eq!(rfc3339(time), text);
            let group = Group::new("vm", "100").unwrap();
            let snapshot = group.snapshot(text);
            let valid = (1..253_402_207_200).contains(&time); // what jiff supports
            assert_eq!(snapshot.map(|s| s.time), valid.then_some(time));
        }
        let group = Group::new("vm", "100").unwrap();
        for name in [
            "owner",
            "2026-01-31T12:00:00",
            "2026-01-31T12:00:00+00:00",
            "2026-01-31T12:00:00.5Z",
            "2026-02-31T12:00:00Z",
            "2026-01-31T12:00:00Z.old",
        ] {
            assert_eq!(group.snapshot(name), None, "{name}");
        }
    }

    #[test]
    fn refuses_unsafe_names() {
        for name in ["", ".", "..", ".x", "-x", "a/b", "a b", "a\0", "ż"] {
            assert!(!is_safe_name(name), "{name:?}");
        }
        assert!(is_safe_name("100"));
        assert!(check_file_name("drive-scsi0.img.fidx").is_ok());
        assert!(check_file_name("../x.blob").is_err());
        assert!(check_file_name("owner").is_err());
        assert!(Group::new("vm", "../..").is_err());
        assert!(Group::new(".chunks", "100").is_err());
    }
}
