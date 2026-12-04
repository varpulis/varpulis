//! Helper functions for parsing literals in LALRPOP grammar

/// Parse a duration string like "5s", "100ms", "1h" into nanoseconds.
///
/// Returns `Err` if the numeric value overflows `u64` when converted to
/// nanoseconds, or goes past `i64::MAX` nanoseconds (292 years), where a
/// duration has no value.
pub fn parse_duration(s: &str) -> Result<u64, String> {
    let len = s.len();
    let (num_str, unit) = if s.ends_with("ns") {
        (&s[..len - 2], "ns")
    } else if s.ends_with("us") {
        (&s[..len - 2], "us")
    } else if s.ends_with("ms") {
        (&s[..len - 2], "ms")
    } else if s.ends_with('s') && !s.ends_with("ns") && !s.ends_with("us") && !s.ends_with("ms") {
        (&s[..len - 1], "s")
    } else if s.ends_with('m') {
        (&s[..len - 1], "m")
    } else if s.ends_with('h') {
        (&s[..len - 1], "h")
    } else if s.ends_with('d') {
        (&s[..len - 1], "d")
    } else {
        return Ok(0);
    };

    let num: u64 = num_str
        .parse()
        .map_err(|_| format!("invalid numeric value in duration: {s}"))?;
    let mul = |a: u64, b: u64| {
        a.checked_mul(b)
            .ok_or_else(|| format!("duration overflows u64 nanoseconds: {s}"))
    };
    let nanos = match unit {
        "ns" => Ok(num),
        "us" => mul(num, 1_000),
        "ms" => mul(num, 1_000_000),
        "s" => mul(num, 1_000_000_000),
        "m" => mul(num, 60_000_000_000),
        "h" => mul(num, 3_600_000_000_000),
        "d" => mul(num, 86_400_000_000_000),
        _ => Ok(0),
    }?;
    // The literal alone had a value there, while `106752d + 0s` is refused
    // for having none (L27).
    if nanos > i64::MAX as u64 {
        return Err(format!(
            "`{s}` is past 292 years, where a duration has no value"
        ));
    }
    Ok(nanos)
}

/// A timestamp literal (`@2024-01-15`, `@2024-01-15T10:30:00Z`,
/// `@2024-01-15T10:30:00+05:30`) in nanoseconds since the epoch, or why it
/// is not a time.
///
/// A time with no `Z` and no offset is UTC. A date that does not exist, a
/// time past 23:59:59, an offset past 23:59 and a time outside what
/// nanoseconds since 1970 hold in 64 bits (from 1677-09-21T00:12:44Z to
/// 2262-04-11T23:47:16Z, at a whole second) are refused.
/// [`parse_timestamp`] moved them: `@2026-02-31` was 3 March, `@2026-13-01`
/// December, and `+05:30` was five hours.
pub fn timestamp_literal(s: &str) -> Result<i64, String> {
    let text = s.strip_prefix('@').unwrap_or(s);
    let number = |part: &str| {
        part.parse::<i64>()
            .map_err(|_| format!("`{part}` is not a number"))
    };
    let (date, time) = match text.split_once('T') {
        Some((date, time)) => (date, Some(time)),
        None => (text, None),
    };
    let mut parts = date.splitn(3, '-');
    let (year, month, day) = match (parts.next(), parts.next(), parts.next()) {
        (Some(y), Some(m), Some(d)) => (number(y)?, number(m)?, number(d)?),
        _ => return Err("a date is written YYYY-MM-DD".to_string()),
    };
    if !(1..=12).contains(&month) {
        return Err(format!("month {month} is not one of the 12"));
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days_in_month = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if !(1..=days_in_month).contains(&day) {
        return Err(format!("{year:04}-{month:02} has {days_in_month} days"));
    }
    // Days from 1970-01-01 to the date (the civil-from-days inverse, for the
    // proleptic Gregorian calendar).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let year_of_era = y - era * 400;
    let month_from_march = (month + 9) % 12;
    let day_of_year = (153 * month_from_march + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;

    let mut seconds = days * 86_400;
    if let Some(time) = time {
        let (clock, offset) = if let Some(clock) = time.strip_suffix('Z') {
            (clock, 0)
        } else if let Some(at) = time.rfind(['+', '-']) {
            let sign = if time[at..].starts_with('-') { -1 } else { 1 };
            let (hours, minutes) = time[at + 1..]
                .split_once(':')
                .ok_or_else(|| "an offset is written +HH:MM".to_string())?;
            let (hours, minutes) = (number(hours)?, number(minutes)?);
            if hours > 23 || minutes > 59 {
                return Err(format!("the offset {} is not one", &time[at..]));
            }
            (&time[..at], sign * (hours * 3_600 + minutes * 60))
        } else {
            (time, 0)
        };
        let mut fields = clock.splitn(3, ':');
        let (hours, minutes, secs) = match (fields.next(), fields.next(), fields.next()) {
            (Some(h), Some(m), Some(s)) => (number(h)?, number(m)?, number(s)?),
            _ => return Err("a time is written HH:MM:SS".to_string()),
        };
        if hours > 23 || minutes > 59 || secs > 59 {
            return Err(format!("{clock} is not a time of day"));
        }
        // The offset is how far the local time is ahead of UTC.
        seconds += hours * 3_600 + minutes * 60 + secs - offset;
    }
    seconds.checked_mul(1_000_000_000).ok_or_else(|| {
        "the engine holds times from 1677-09-21T00:12:44Z to 2262-04-11T23:47:16Z".to_string()
    })
}

/// Parse an ISO8601 timestamp like "@2024-01-15" or "@2024-01-15T10:30:00Z" into nanoseconds since epoch
///
/// What is not a time is moved to one: an out-of-range month or day is
/// clamped, an offset keeps its hours only, and a year past what the
/// engine holds saturates. The parser reads literals with
/// [`timestamp_literal`], which refuses them.
pub fn parse_timestamp(s: &str) -> i64 {
    // Remove @ prefix
    let s = s.strip_prefix('@').unwrap_or(s);

    // Parse ISO8601: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS(Z|+HH:MM|-HH:MM)
    let (date_part, time_part) = if let Some(idx) = s.find('T') {
        (&s[..idx], Some(&s[idx + 1..]))
    } else {
        (s, None)
    };

    // Parse date: YYYY-MM-DD
    let parts: Vec<&str> = date_part.split('-').collect();
    if parts.len() != 3 {
        return 0;
    }

    let year: i32 = parts[0].parse().unwrap_or(1970);
    // The grammar accepts any two digits, so an out-of-range month or day
    // reaches here from user input. `month` indexes a 12-entry table and
    // `day - 1` underflows at 0, so both are clamped rather than trusted.
    let month: u32 = parts[1].parse().unwrap_or(1).clamp(1, 12);
    let day: u32 = parts[2].parse().unwrap_or(1).clamp(1, 31);

    // Calculate days since epoch (1970-01-01)
    let mut days: i64 = 0;

    // Years
    for y in 1970..year {
        days += if is_leap_year(y) { 366 } else { 365 };
    }
    for y in (year..1970).rev() {
        days -= if is_leap_year(y) { 366 } else { 365 };
    }

    // Months
    let days_in_month = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    for m in 1..month {
        days += days_in_month[(m - 1) as usize] as i64;
        if m == 2 && is_leap_year(year) {
            days += 1;
        }
    }

    // Days
    days += (day - 1) as i64;

    // Saturating throughout: an out-of-range year (the grammar allows up to
    // 9999, whose nanosecond value exceeds i64) must not panic the parser on
    // user input — it clamps instead.
    let mut seconds = days.saturating_mul(86400);

    // Parse time if present
    if let Some(time_str) = time_part {
        // Strip timezone suffix and parse HH:MM:SS
        let time_only = time_str
            .trim_end_matches('Z')
            .split('+')
            .next()
            .unwrap_or(time_str)
            .split('-')
            .next()
            .unwrap_or(time_str);

        let time_parts: Vec<&str> = time_only.split(':').collect();
        if time_parts.len() >= 2 {
            let hours: i64 = time_parts[0].parse().unwrap_or(0);
            let minutes: i64 = time_parts[1].parse().unwrap_or(0);
            let secs: i64 = if time_parts.len() >= 3 {
                time_parts[2].parse().unwrap_or(0)
            } else {
                0
            };
            seconds = seconds.saturating_add(
                hours
                    .saturating_mul(3600)
                    .saturating_add(minutes.saturating_mul(60))
                    .saturating_add(secs),
            );
        }

        // Handle timezone offset (simplified - just adjust hours)
        if let Some(tz_idx) = time_str.find('+') {
            let tz = &time_str[tz_idx + 1..];
            if let Some(colon_idx) = tz.find(':') {
                let tz_hours: i64 = tz[..colon_idx].parse().unwrap_or(0);
                seconds = seconds.saturating_sub(tz_hours.saturating_mul(3600));
            }
        } else if let Some(tz_idx) = time_str[1..].find('-') {
            let tz = &time_str[tz_idx + 2..];
            if let Some(colon_idx) = tz.find(':') {
                let tz_hours: i64 = tz[..colon_idx].parse().unwrap_or(0);
                seconds = seconds.saturating_add(tz_hours.saturating_mul(3600));
            }
        }
    }

    // Convert to nanoseconds
    seconds.saturating_mul(1_000_000_000)
}

const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_timestamp_extreme_year_does_not_panic() {
        // The grammar allows 4-digit years; a year whose nanosecond value
        // exceeds i64 (≥ ~2263) previously overflowed and panicked the parser
        // on user input. It now saturates instead of panicking.
        let ns = parse_timestamp("9999-12-31T23:59:59Z");
        assert_eq!(ns, i64::MAX, "out-of-range timestamp saturates");
        // A representable timestamp is unaffected.
        assert!(parse_timestamp("2020-01-01T00:00:00Z") > 0);
    }

    /// M8: a literal that is not a time is refused, where it was moved to
    /// one.
    #[test]
    fn a_timestamp_literal_is_a_time_or_refused() {
        const S: i64 = 1_000_000_000;
        const BOUNDS: &str = "from 1677-09-21T00:12:44Z to 2262-04-11T23:47:16Z";
        // Every literal is tried, and every one read wrong is listed.
        let mut failures = Vec::new();
        for (literal, want) in [
            ("@1970-01-01", 0),
            ("@1970-01-01T01:00:00Z", 3_600 * S),
            ("@2026-01-23T10:00:00Z", 1_769_162_400 * S),
            // An offset keeps its minutes: 10:00 at +05:30 is 04:30 UTC.
            ("@2026-01-23T10:00:00+05:30", 1_769_142_600 * S),
            (
                "@2026-01-23T10:00:00-02:15",
                (1_769_162_400 + 2 * 3_600 + 15 * 60) * S,
            ),
            ("@2024-02-29", 1_709_164_800 * S),
            ("@1969-12-31T23:59:59Z", -S),
            // A time with no zone is UTC.
            ("@2026-01-23T10:00:00", 1_769_162_400 * S),
            // 2000 is a leap year, as every fourth century is; 2100 is not.
            ("@2000-02-29", 951_782_400 * S),
            // The bounds, at a whole second: what nanoseconds hold in an i64.
            ("@1677-09-21T00:12:44Z", -9_223_372_036 * S),
            ("@2262-04-11T23:47:16Z", 9_223_372_036 * S),
        ] {
            let got = timestamp_literal(literal);
            if got != Ok(want) {
                failures.push(format!("{literal}: {got:?}, not {want}"));
            }
        }
        for (bad, why) in [
            ("@2026-02-31", "has 28 days"),
            ("@2025-02-29", "has 28 days"),
            ("@2026-13-01", "not one of the 12"),
            ("@2026-00-10", "not one of the 12"),
            ("@2026-04-31", "has 30 days"),
            ("@2026-01-01T24:00:00Z", "not a time of day"),
            ("@2026-01-01T10:60:00Z", "not a time of day"),
            ("@2026-01-01T10:00:60Z", "not a time of day"),
            ("@2026-01-01T10:00:00+24:00", "offset"),
            ("@2026-01-01T10:00:00+05:60", "offset"),
            ("@2100-02-29", "has 28 days"),
            ("@2263-01-01", BOUNDS),
            ("@1677-01-01", BOUNDS),
            ("@1677-09-21T00:12:43Z", BOUNDS),
            ("@2262-04-11T23:47:17Z", BOUNDS),
        ] {
            match timestamp_literal(bad) {
                Err(err) if err.contains(why) => {}
                other => failures.push(format!("{bad}: {other:?}, not an error that says `{why}`")),
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn test_parse_duration_seconds() {
        assert_eq!(parse_duration("5s").unwrap(), 5_000_000_000);
        assert_eq!(parse_duration("1s").unwrap(), 1_000_000_000);
    }

    #[test]
    fn test_parse_duration_milliseconds() {
        assert_eq!(parse_duration("100ms").unwrap(), 100_000_000);
        assert_eq!(parse_duration("1ms").unwrap(), 1_000_000);
    }

    #[test]
    fn test_parse_duration_minutes() {
        assert_eq!(parse_duration("1m").unwrap(), 60_000_000_000);
        assert_eq!(parse_duration("5m").unwrap(), 300_000_000_000);
    }

    #[test]
    fn test_parse_duration_hours() {
        assert_eq!(parse_duration("1h").unwrap(), 3_600_000_000_000);
    }

    #[test]
    fn test_parse_duration_days() {
        assert_eq!(parse_duration("1d").unwrap(), 86_400_000_000_000);
    }

    #[test]
    fn test_parse_duration_overflow() {
        assert!(parse_duration("999999999999d").is_err());
        assert!(parse_duration("99999999999999999999h").is_err());
        assert!(parse_duration("18446744073709551616ns").is_err()); // u64::MAX + 1
    }

    #[test]
    fn a_duration_past_292_years_has_no_value() {
        assert_eq!(
            parse_duration("9223372036854775807ns").unwrap(),
            i64::MAX as u64
        );
        assert!(parse_duration("9223372036854775808ns").is_err());
        assert!(parse_duration("106751d").is_ok());
        assert!(parse_duration("106752d").is_err());
    }

    #[test]
    fn test_parse_timestamp_epoch() {
        assert_eq!(parse_timestamp("@1970-01-01"), 0);
    }

    #[test]
    fn test_parse_timestamp_with_time() {
        let ns = parse_timestamp("@1970-01-01T01:00:00Z");
        assert_eq!(ns, 3_600_000_000_000); // 1 hour in nanoseconds
    }

    #[test]
    fn test_is_leap_year() {
        assert!(is_leap_year(2000));
        assert!(is_leap_year(2024));
        assert!(!is_leap_year(1900));
        assert!(!is_leap_year(2023));
    }
}
