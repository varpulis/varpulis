//! The range of the engine's clocks, and time arithmetic held to it.
//!
//! The clocks count nanoseconds since the epoch in an `i64`: from
//! [`FIRST`], 1677-09-21T00:12:43.145224192Z, to [`LAST`],
//! 2262-04-11T23:47:16.854775807Z. An event's time is read only inside that
//! range ([`crate::event_time::event_time`]).
//!
//! A time the engine computes from another, such as a deadline, the end of
//! a window or a watermark, is held to the range by the functions here,
//! which give a time for every input. Past [`LAST`], a time is [`LAST`], and
//! no time read is after it, so a deadline held there never expires. Before
//! [`FIRST`], a time is [`FIRST`].

use std::time::Duration;

use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, Timelike, Utc};

/// The first instant the clocks hold: 1677-09-21T00:12:43.145224192Z.
pub const FIRST: DateTime<Utc> = DateTime::from_timestamp_nanos(i64::MIN);

/// The last instant the clocks hold: 2262-04-11T23:47:16.854775807Z.
pub const LAST: DateTime<Utc> = DateTime::from_timestamp_nanos(i64::MAX);

/// The day [`FIRST`] falls on: the clocks hold the days after it whole.
const FIRST_DAY: NaiveDate = FIRST.naive_utc().date();

/// The day [`LAST`] falls on: the clocks hold the days before it whole.
const LAST_DAY: NaiveDate = LAST.naive_utc().date();

/// The millisecond [`FIRST`] falls in, as a time kept in milliseconds holds it.
const FIRST_MS: i64 = i64::MIN.div_euclid(1_000_000);

/// The millisecond [`LAST`] falls in, as a time kept in milliseconds holds it.
const LAST_MS: i64 = i64::MAX.div_euclid(1_000_000);

/// Whether the clocks hold `t`.
#[inline]
#[must_use]
pub fn holds(t: DateTime<Utc>) -> bool {
    t.timestamp_nanos_opt().is_some()
}

/// `t`, held to the clocks' range.
#[inline]
#[must_use]
pub fn clamp(t: DateTime<Utc>) -> DateTime<Utc> {
    t.clamp(FIRST, LAST)
}

/// `t + d`, held to the clocks' range.
#[inline]
#[must_use]
pub fn add(t: DateTime<Utc>, d: TimeDelta) -> DateTime<Utc> {
    match t.checked_add_signed(d) {
        Some(sum) => clamp(sum),
        None if d < TimeDelta::zero() => FIRST,
        None => LAST,
    }
}

/// `t - d`, held to the clocks' range.
#[inline]
#[must_use]
pub fn sub(t: DateTime<Utc>, d: TimeDelta) -> DateTime<Utc> {
    match t.checked_sub_signed(d) {
        Some(difference) => clamp(difference),
        None if d < TimeDelta::zero() => LAST,
        None => FIRST,
    }
}

/// `t` less one nanosecond, held to the clocks' range, as [`sub`] gives it.
///
/// On a day the clocks hold whole, it is worked out on the time of day, a
/// few instructions where [`sub`] goes through the calendar. A leap second,
/// midnight and a time on the day of either end of the range go through
/// [`sub`].
#[inline]
#[must_use]
pub fn just_before(t: DateTime<Utc>) -> DateTime<Utc> {
    let naive = t.naive_utc();
    let date = naive.date();
    if date > FIRST_DAY && date < LAST_DAY {
        let time = naive.time();
        let (secs, nano) = (time.num_seconds_from_midnight(), time.nanosecond());
        let before = match nano {
            1..=999_999_999 => NaiveTime::from_num_seconds_from_midnight_opt(secs, nano - 1),
            0 if secs > 0 => NaiveTime::from_num_seconds_from_midnight_opt(secs - 1, 999_999_999),
            _ => None,
        };
        if let Some(before) = before {
            return date.and_time(before).and_utc();
        }
    }
    sub(t, TimeDelta::nanoseconds(1))
}

/// `d` as a [`TimeDelta`]: one longer than a [`TimeDelta`] holds is
/// [`TimeDelta::MAX`], which takes any time it is added to past [`LAST`].
#[inline]
#[must_use]
pub fn delta(d: Duration) -> TimeDelta {
    TimeDelta::from_std(d).unwrap_or(TimeDelta::MAX)
}

/// `t + d`, held to the clocks' range.
#[inline]
#[must_use]
pub fn add_std(t: DateTime<Utc>, d: Duration) -> DateTime<Utc> {
    add(t, delta(d))
}

/// `t - d`, held to the clocks' range.
#[inline]
#[must_use]
pub fn sub_std(t: DateTime<Utc>, d: Duration) -> DateTime<Utc> {
    sub(t, delta(d))
}

/// The nanoseconds since the epoch of `t`, held to the clocks' range.
#[inline]
#[must_use]
pub fn nanos(t: DateTime<Utc>) -> i64 {
    match t.timestamp_nanos_opt() {
        Some(ns) => ns,
        None if t < FIRST => i64::MIN,
        None => i64::MAX,
    }
}

/// The instant `ms` milliseconds after the epoch, held to the clocks'
/// range: how a time kept in milliseconds, as a snapshot keeps deadlines and
/// clocks, comes back.
///
/// [`LAST`] is kept as the millisecond it falls in, and that millisecond
/// comes back as [`LAST`]: a deadline held there still never expires. A time
/// in the same millisecond before [`LAST`] comes back less than a
/// millisecond later, never earlier. [`FIRST`] comes back the same way.
#[must_use]
pub fn from_millis(ms: i64) -> DateTime<Utc> {
    if ms >= LAST_MS {
        LAST
    } else if ms <= FIRST_MS {
        FIRST
    } else {
        // Strictly between the two, so the product is in range.
        DateTime::from_timestamp_nanos(ms.saturating_mul(1_000_000))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn nano() -> TimeDelta {
        TimeDelta::nanoseconds(1)
    }

    #[test]
    fn the_range_is_what_nanoseconds_in_an_i64_hold() {
        assert_eq!(FIRST.to_rfc3339(), "1677-09-21T00:12:43.145224192+00:00");
        assert_eq!(LAST.to_rfc3339(), "2262-04-11T23:47:16.854775807+00:00");
        assert!(holds(FIRST) && holds(LAST));
        assert!(!holds(FIRST - nano()) && !holds(LAST + nano()));
        assert!(!holds(DateTime::<Utc>::MIN_UTC) && !holds(DateTime::<Utc>::MAX_UTC));
        assert_eq!(FIRST.timestamp_millis(), FIRST_MS);
        assert_eq!(LAST.timestamp_millis(), LAST_MS);
    }

    #[test]
    fn arithmetic_stops_at_the_ends_of_the_range() {
        let day = TimeDelta::days(1);
        let mid = DateTime::from_timestamp_millis(1_000).unwrap();
        assert_eq!(add(mid, day), mid + day);
        assert_eq!(sub(mid, day), mid - day);
        assert_eq!(add(LAST - day, day), LAST);
        assert_eq!(add(LAST, nano()), LAST);
        assert_eq!(add(LAST, TimeDelta::MAX), LAST);
        assert_eq!(add(DateTime::<Utc>::MAX_UTC, day), LAST);
        assert_eq!(add(FIRST, TimeDelta::MIN), FIRST);
        assert_eq!(sub(FIRST, nano()), FIRST);
        assert_eq!(sub(FIRST, TimeDelta::MAX), FIRST);
        assert_eq!(sub(DateTime::<Utc>::MIN_UTC, day), FIRST);
        assert_eq!(sub(LAST, TimeDelta::MIN), LAST);
        assert_eq!(add_std(mid, Duration::MAX), LAST);
        assert_eq!(sub_std(mid, Duration::MAX), FIRST);
        assert_eq!(
            add_std(mid, Duration::from_secs(1)),
            mid + TimeDelta::seconds(1)
        );
        assert_eq!(delta(Duration::MAX), TimeDelta::MAX);
    }

    /// `just_before` is `sub` of a nanosecond for every time: inside the
    /// range, at a whole second, at midnight, in a leap second, at either
    /// end of the range and past it.
    #[test]
    fn just_before_is_a_nanosecond_less_held_to_the_range() {
        let leap = chrono::NaiveDate::from_ymd_opt(2016, 12, 31)
            .unwrap()
            .and_hms_nano_opt(23, 59, 59, 1_000_000_000)
            .unwrap()
            .and_utc();
        let midnight = DateTime::from_timestamp(86_400 * 20_000, 0).unwrap();
        let mut times = vec![
            FIRST,
            FIRST + nano(),
            FIRST + TimeDelta::seconds(1),
            LAST,
            LAST - nano(),
            DateTime::<Utc>::MIN_UTC,
            DateTime::<Utc>::MAX_UTC,
            DateTime::UNIX_EPOCH,
            midnight,
            midnight + nano(),
            midnight - nano(),
            leap,
            leap + TimeDelta::milliseconds(500),
            leap + TimeDelta::seconds(1),
        ];
        // The first and the last day held whole, and the ends' own days.
        for day in [FIRST_DAY, LAST_DAY] {
            for day in [day.pred_opt().unwrap(), day, day.succ_opt().unwrap()] {
                let midnight = day.and_hms_opt(0, 0, 0).unwrap().and_utc();
                let last = day
                    .and_hms_nano_opt(23, 59, 59, 999_999_999)
                    .unwrap()
                    .and_utc();
                times.extend([midnight, midnight + nano(), last, last - nano()]);
            }
        }
        // Times all over the range, from an odd step in nanoseconds.
        let mut n = i64::MIN;
        while let Some(next) = n.checked_add(9_223_372_036_854_775 + 7) {
            n = next;
            let t = DateTime::from_timestamp_nanos(n);
            times.extend([t, t.with_nanosecond(0).unwrap(), t + nano()]);
        }
        assert!(times.len() > 5000);
        for t in times {
            assert_eq!(just_before(t), sub(t, nano()), "{t:?}");
        }
    }

    #[test]
    fn nanoseconds_stop_at_the_ends_of_an_i64() {
        assert_eq!(nanos(FIRST), i64::MIN);
        assert_eq!(nanos(LAST), i64::MAX);
        assert_eq!(nanos(DateTime::<Utc>::MIN_UTC), i64::MIN);
        assert_eq!(nanos(DateTime::<Utc>::MAX_UTC), i64::MAX);
        assert_eq!(nanos(DateTime::UNIX_EPOCH), 0);
    }

    #[test]
    fn a_time_kept_in_milliseconds_comes_back_in_the_range() {
        for t in [FIRST, LAST] {
            assert_eq!(from_millis(t.timestamp_millis()), t);
        }
        let mid = DateTime::from_timestamp_millis(1_234).unwrap();
        assert_eq!(from_millis(1_234), mid);
        assert_eq!(
            from_millis(-1_234),
            DateTime::from_timestamp_millis(-1_234).unwrap()
        );
        assert_eq!(from_millis(i64::MAX), LAST);
        assert_eq!(from_millis(i64::MIN), FIRST);
        // The millisecond before the last one comes back as itself.
        assert_eq!(
            from_millis(LAST_MS - 1),
            DateTime::from_timestamp_millis(LAST_MS - 1).unwrap()
        );
        assert_eq!(
            from_millis(FIRST_MS + 1),
            DateTime::from_timestamp_millis(FIRST_MS + 1).unwrap()
        );
    }
}
