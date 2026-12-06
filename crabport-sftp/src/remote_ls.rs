//! Parser for human-oriented `ls -lA` output.
//!
//! Used by the shell-based remote filesystem fallback when a server has no
//! SFTP subsystem. It lives in this crate (rather than the SSH crate) so the
//! parser is testable without linking a GUI stack, and because it produces
//! the same [`FileEntry`] shape as the SFTP backend.
//!
//! Supported date layouts:
//! - GNU `--time-style=+%s` → epoch seconds (one token);
//! - GNU/BSD long-iso → `YYYY-MM-DD HH:MM`;
//! - GNU/busybox default → `Mon DD HH:MM` or `Mon DD  YYYY`.
//!
//! Parsing `ls` output is intentionally a fallback: filenames containing
//! newlines are not supported, and owner/group columns are ignored.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::FileEntry;

/// Parse one line of `ls -lA` output. Returns `None` for headers (`total …`)
/// and anything that doesn't look like a listing row.
pub fn parse_ls_line(raw: &str) -> Option<FileEntry> {
    let line = raw.trim_end_matches('\r');
    if line.is_empty() || line.starts_with("total ") || line.starts_with("total\t") {
        return None;
    }
    let tokens = token_spans(line);
    if tokens.len() < 6 {
        return None;
    }

    let perms = &line[tokens[0].0..tokens[0].1];
    // 10 chars: type + rwx triplets. ACL/SELinux markers add a trailing
    // character, which we ignore.
    if perms.len() < 10 {
        return None;
    }
    let kind = perms.as_bytes()[0];
    if !matches!(kind, b'-' | b'd' | b'l' | b'c' | b'b' | b'p' | b's') {
        return None;
    }

    let size = line[tokens[4].0..tokens[4].1].parse::<u64>().ok();
    let modified;
    let mut idx = 5;

    let first = &line[tokens[idx].0..tokens[idx].1];
    if first.len() >= 9 && first.bytes().all(|b| b.is_ascii_digit()) {
        // GNU `--time-style=+%s`: a plain epoch-seconds column.
        modified = first.parse::<i64>().ok();
        idx += 1;
    } else if looks_like_iso_date(first) {
        let time = tokens.get(idx + 1).map(|(s, e)| &line[*s..*e])?;
        modified = parse_iso_datetime(first, time);
        idx += 2;
    } else if month_number(first).is_some() {
        let day = tokens.get(idx + 1).map(|(s, e)| &line[*s..*e])?;
        let third = tokens.get(idx + 2).map(|(s, e)| &line[*s..*e])?;
        modified = parse_month_datetime(first, day, third);
        idx += 3;
    } else {
        return None;
    }

    let name_start = tokens.get(idx)?.0;
    let mut name = line[name_start..].trim_end().to_string();
    if name.is_empty() {
        return None;
    }
    // Symlink rows render as `name -> target`; the entry is the link itself.
    if kind == b'l' {
        if let Some((link, _target)) = name.split_once(" -> ") {
            name = link.to_string();
        }
    }

    Some(FileEntry {
        name,
        is_dir: kind == b'd',
        size,
        permissions: Some(perms[1..10.min(perms.len())].to_string()),
        modified,
    })
}

/// Byte spans of whitespace-separated tokens. Byte offsets are safe to slice
/// with because separators are single-byte ASCII.
fn token_spans(line: &str) -> Vec<(usize, usize)> {
    let bytes = line.as_bytes();
    let mut spans = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t') {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let start = i;
        while i < bytes.len() && bytes[i] != b' ' && bytes[i] != b'\t' {
            i += 1;
        }
        spans.push((start, i));
    }
    spans
}

fn looks_like_iso_date(s: &str) -> bool {
    let bytes = s.as_bytes();
    bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..].iter().all(u8::is_ascii_digit)
}

fn parse_iso_datetime(date: &str, time: &str) -> Option<i64> {
    let year = date[0..4].parse::<i64>().ok()?;
    let month = date[5..7].parse::<u32>().ok()?;
    let day = date[8..10].parse::<u32>().ok()?;
    let (hour, minute, second) = parse_clock(time)?;
    Some(timestamp(year, month, day, hour, minute, second))
}

fn parse_month_datetime(month: &str, day: &str, third: &str) -> Option<i64> {
    let month = month_number(month)?;
    let day = day.parse::<u32>().ok()?;
    if third.contains(':') {
        // `Mon DD HH:MM` — the year is omitted, which `ls` only does for
        // timestamps within the last six months. Use the current UTC year.
        let (hour, minute, second) = parse_clock(third)?;
        Some(timestamp(
            current_utc_year(),
            month,
            day,
            hour,
            minute,
            second,
        ))
    } else {
        let year = third.parse::<i64>().ok()?;
        Some(timestamp(year, month, day, 0, 0, 0))
    }
}

fn parse_clock(s: &str) -> Option<(u32, u32, u32)> {
    let mut parts = s.split(':');
    let hour = parts.next()?.parse::<u32>().ok()?;
    let minute = parts.next()?.parse::<u32>().ok()?;
    let second = parts
        .next()
        .map(|v| v.parse::<u32>())
        .transpose()
        .ok()?
        .unwrap_or(0);
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    Some((hour, minute, second))
}

fn month_number(s: &str) -> Option<u32> {
    let m = match s.to_ascii_lowercase().as_str() {
        "jan" => 1,
        "feb" => 2,
        "mar" => 3,
        "apr" => 4,
        "may" => 5,
        "jun" => 6,
        "jul" => 7,
        "aug" => 8,
        "sep" => 9,
        "oct" => 10,
        "nov" => 11,
        "dec" => 12,
        _ => return None,
    };
    Some(m)
}

fn current_utc_year() -> i64 {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    civil_from_days(secs / 86400).0
}

/// Days since 1970-01-01 → `(year, month, day)`. Howard Hinnant's algorithm.
pub(crate) fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m as u32, d as u32)
}

/// `(year, month, day)` → days since 1970-01-01. Inverse of
/// [`civil_from_days`].
pub(crate) fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 } as i64;
    let doy = (153 * mp + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn timestamp(year: i64, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> i64 {
    days_from_civil(year, month, day) * 86_400
        + (hour as i64) * 3_600
        + (minute as i64) * 60
        + second as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(line: &str) -> FileEntry {
        parse_ls_line(line).unwrap_or_else(|| panic!("failed to parse: {line}"))
    }

    #[test]
    fn parses_gnu_epoch_rows() {
        let entry = parse("-rw-r--r-- 1 deploy deploy 1234 1765000000 report final.pdf");
        assert_eq!(entry.name, "report final.pdf");
        assert!(!entry.is_dir);
        assert_eq!(entry.size, Some(1234));
        assert_eq!(entry.permissions.as_deref(), Some("rw-r--r--"));
        assert_eq!(entry.modified, Some(1_765_000_000));
    }

    #[test]
    fn parses_gnu_month_rows() {
        // `ls -l` default, current-year form.
        let entry = parse("drwxr-xr-x 2 root root 4096 Dec  6 11:36 src");
        assert_eq!(entry.name, "src");
        assert!(entry.is_dir);
        assert_eq!(entry.size, Some(4096));
        // Dec 6 11:36 UTC of the current year.
        let expected = timestamp(current_utc_year(), 12, 6, 11, 36, 0);
        assert_eq!(entry.modified, Some(expected));

        let entry = parse("-rw-r--r-- 1 root root 77 Jan  2  2024 old.log");
        assert_eq!(entry.name, "old.log");
        assert_eq!(entry.modified, Some(timestamp(2024, 1, 2, 0, 0, 0)));
    }

    #[test]
    fn parses_long_iso_rows() {
        let entry = parse("-rw-r--r-- 1 root root 42 2025-12-06 11:36 a.txt");
        assert_eq!(entry.name, "a.txt");
        assert_eq!(entry.modified, Some(timestamp(2025, 12, 6, 11, 36, 0)));
    }

    #[test]
    fn strips_symlink_target_and_acl_marker() {
        let entry = parse("lrwxrwxrwx 1 root root 6 Dec  6 11:36 latest -> v2.1");
        assert_eq!(entry.name, "latest");
        assert!(!entry.is_dir);

        let entry = parse("drwxr-xr-x+ 2 root root 4096 Dec  6 11:36 locked");
        assert_eq!(entry.permissions.as_deref(), Some("rwxr-xr-x"));
    }

    #[test]
    fn ignores_total_and_garbage() {
        assert!(parse_ls_line("total 12").is_none());
        assert!(parse_ls_line("").is_none());
        assert!(parse_ls_line("Permission denied").is_none());
    }

    #[test]
    fn parses_busybox_socket_and_old_year_rows() {
        // Captured from an OpenWrt 18.06 / BusyBox 1.25 box.
        let entry = parse("srwxr-xr-x    1 root     root             0 Nov 14 07:16 syslog-ng.ctl");
        assert_eq!(entry.name, "syslog-ng.ctl");
        assert!(!entry.is_dir);
        assert_eq!(entry.size, Some(0));

        let entry = parse("-rw-rw-r--    1 1000     1000        195433 Feb 11  2019 oui");
        assert_eq!(entry.name, "oui");
        assert_eq!(entry.modified, Some(timestamp(2019, 2, 11, 0, 0, 0)));
    }

    #[test]
    fn civil_conversion_roundtrips() {
        for (y, m, d) in [(1970, 1, 1), (2024, 2, 29), (2025, 12, 6), (2038, 1, 1)] {
            assert_eq!(civil_from_days(days_from_civil(y, m, d)), (y, m, d));
        }
    }
}
