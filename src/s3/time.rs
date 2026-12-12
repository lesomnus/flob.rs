//! The times S3 speaks: SigV4's `20060102T150405Z`, `Last-Modified`'s HTTP
//! date and a listing's RFC 3339.

use std::time::{Duration, UNIX_EPOCH};

use crate::SystemTime;

/// Seconds since the epoch, negative before it.
fn unix(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_secs() as i64,
        Err(e) => -(e.duration().as_secs_f64().ceil() as i64),
    }
}

/// The civil date of a day count since 1970-01-01 (Howard Hinnant's
/// `civil_from_days`).
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// The day count since 1970-01-01 of a civil date (`days_from_civil`).
fn days(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn fields(t: SystemTime) -> (i64, u32, u32, i64, i64, i64) {
    let s = unix(t);
    let (y, m, d) = civil(s.div_euclid(86400));
    let r = s.rem_euclid(86400);
    (y, m, d, r / 3600, r / 60 % 60, r % 60)
}

/// `20060102T150405Z`, in UTC.
pub(crate) fn amz_date(t: SystemTime) -> String {
    let (y, m, d, hh, mm, ss) = fields(t);
    format!("{y:04}{m:02}{d:02}T{hh:02}{mm:02}{ss:02}Z")
}

/// `20060102`, in UTC.
pub(crate) fn date_stamp(t: SystemTime) -> String {
    let (y, m, d, ..) = fields(t);
    format!("{y:04}{m:02}{d:02}")
}

/// RFC 3339 in UTC, whole seconds, as Go's `time.RFC3339` formats a UTC time.
pub(crate) fn rfc3339(t: SystemTime) -> String {
    let (y, m, d, hh, mm, ss) = fields(t);
    format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}Z")
}

/// An HTTP date (`Last-Modified`), in any of the three forms Go's
/// `http.ParseTime` takes.
pub(crate) fn parse_http_date(s: &str) -> Option<SystemTime> {
    httpdate::parse_http_date(s).ok()
}

/// An RFC 3339 time, as Go's `time.Time.UnmarshalText` reads a listing's
/// `LastModified`: `2006-01-02T15:04:05`, an optional fraction, then `Z` or
/// `±hh:mm`.
pub(crate) fn parse_rfc3339(s: &str) -> Option<SystemTime> {
    let b = s.as_bytes();
    let num = |r: core::ops::Range<usize>| -> Option<i64> {
        let part = b.get(r)?;
        if part.is_empty() || !part.iter().all(u8::is_ascii_digit) {
            return None;
        }
        core::str::from_utf8(part).ok()?.parse().ok()
    };
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't') {
        return None;
    }
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (y, mo, d) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let (hh, mm, ss) = (num(11..13)?, num(14..16)?, num(17..19)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || hh > 23 || mm > 59 || ss > 59 {
        return None;
    }
    let mut i = 19;
    let mut nanos = 0u32;
    if b[i] == b'.' {
        let start = i + 1;
        i = start;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return None;
        }
        let digits = &s[start..i.min(start + 9)];
        nanos = digits.parse::<u32>().ok()? * 10u32.pow(9 - digits.len() as u32);
    }
    let offset = match b.get(i..)? {
        [b'Z' | b'z'] => 0,
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2]
            if [h1, h2, m1, m2].iter().all(|c| c.is_ascii_digit()) =>
        {
            let h = i64::from((h1 - b'0') * 10 + (h2 - b'0'));
            let m = i64::from((m1 - b'0') * 10 + (m2 - b'0'));
            if h > 23 || m > 59 {
                return None;
            }
            let o = h * 3600 + m * 60;
            if *sign == b'+' { o } else { -o }
        }
        _ => return None,
    };
    let secs = days(y, mo as u32, d as u32) * 86400 + hh * 3600 + mm * 60 + ss - offset;
    let t = if secs >= 0 {
        UNIX_EPOCH + Duration::from_secs(secs as u64)
    } else {
        UNIX_EPOCH - Duration::from_secs(secs.unsigned_abs())
    };
    Some(t + Duration::from_nanos(u64::from(nanos)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        let t = UNIX_EPOCH + Duration::from_secs(1_369_353_600 + 3600 + 61);
        assert_eq!(amz_date(t), "20130524T010101Z");
        assert_eq!(date_stamp(t), "20130524");
        assert_eq!(rfc3339(t), "2013-05-24T01:01:01Z");
        assert_eq!(
            amz_date(UNIX_EPOCH + Duration::from_secs(951_782_400)),
            "20000229T000000Z"
        );
    }

    #[test]
    fn parses() {
        let base = UNIX_EPOCH + Duration::from_secs(1_757_937_600); // 2025-09-15T12:00:00Z
        assert_eq!(parse_rfc3339("2025-09-15T12:00:00Z"), Some(base));
        assert_eq!(
            parse_rfc3339("2025-09-15T12:00:00.123Z"),
            Some(base + Duration::from_millis(123))
        );
        assert_eq!(parse_rfc3339("2025-09-15T14:00:00+02:00"), Some(base));
        assert_eq!(parse_rfc3339("2025-09-15 12:00:00Z"), None);
        assert_eq!(parse_rfc3339("2025-09-15T12:00:00"), None);
        assert_eq!(parse_rfc3339(""), None);
        assert_eq!(parse_http_date("Mon, 15 Sep 2025 12:00:00 GMT"), Some(base));
    }
}
