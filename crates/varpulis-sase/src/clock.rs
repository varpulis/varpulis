//! Portable clock abstraction that works in both native and WASM environments.
//!
//! `std::time::Instant` panics in WASM because no monotonic clock is available.
//! This module provides a drop-in replacement using `chrono::Utc::now()` which
//! works everywhere (uses `Date.now()` in WASM via js-sys).

#[cfg(any(test, feature = "test-clock"))]
use std::cell::Cell;
use std::time::Duration;

use chrono::{DateTime, Utc};

#[cfg(any(test, feature = "test-clock"))]
thread_local! {
    /// The time [`Timestamp::now`] reads on this thread, when set.
    static SET_NOW: Cell<Option<DateTime<Utc>>> = const { Cell::new(None) };
}

/// Make [`Timestamp::now`] read `at` on this thread.
///
/// `None` gives the wall clock back. A test of processing time gives every
/// engine on the thread the same instant for an event. Only with the
/// `test-clock` feature, which this crate's tests turn on: a build that
/// serves events reads the wall clock.
#[cfg(any(test, feature = "test-clock"))]
pub fn set_now(at: Option<DateTime<Utc>>) {
    SET_NOW.with(|c| c.set(at));
}

/// A portable timestamp that works in both native and WASM.
///
/// Wraps `chrono::DateTime<Utc>` to provide `Instant`-like API for
/// elapsed duration calculations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timestamp(DateTime<Utc>);

impl Timestamp {
    /// Capture the current time: the wall clock, or, with the `test-clock`
    /// feature, the time `set_now` set on this thread.
    pub fn now() -> Self {
        #[cfg(any(test, feature = "test-clock"))]
        if let Some(at) = SET_NOW.with(Cell::get) {
            return Self(at);
        }
        Self(Utc::now())
    }

    /// Returns the duration elapsed since this timestamp was created.
    pub fn elapsed(&self) -> Duration {
        let elapsed = Self::now().0 - self.0;
        elapsed.to_std().unwrap_or(Duration::ZERO)
    }

    /// Returns the duration between two timestamps.
    pub fn duration_since(&self, earlier: Timestamp) -> Duration {
        let d = self.0 - earlier.0;
        d.to_std().unwrap_or(Duration::ZERO)
    }

    /// Returns the underlying `DateTime<Utc>` for interop.
    pub fn as_datetime(&self) -> DateTime<Utc> {
        self.0
    }

    /// Rebuild a timestamp from a wall-clock instant.
    ///
    /// `Timestamp` is wall-clock, not monotonic, so a processing-time deadline
    /// survives a checkpoint/restore round trip as an absolute instant.
    pub fn from_datetime(dt: DateTime<Utc>) -> Self {
        Self(dt)
    }

    /// Returns nanoseconds since epoch (for snapshot export), held to what
    /// an `i64` holds ([`varpulis_core::time_range::nanos`]).
    pub fn as_nanos_since_epoch(&self) -> i64 {
        varpulis_core::time_range::nanos(self.0)
    }
}

impl std::ops::Add<Duration> for Timestamp {
    type Output = Timestamp;

    /// Held to the range of the engine's clocks: past their last instant,
    /// that instant ([`varpulis_core::time_range::add_std`]).
    fn add(self, rhs: Duration) -> Timestamp {
        Timestamp(varpulis_core::time_range::add_std(self.0, rhs))
    }
}

impl std::ops::Sub<Timestamp> for Timestamp {
    type Output = Duration;

    fn sub(self, rhs: Timestamp) -> Duration {
        self.duration_since(rhs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thread_reads_the_time_it_set() {
        let at = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).expect("a time");
        set_now(Some(at));
        let then = Timestamp::now();
        assert_eq!(then.as_datetime(), at);
        set_now(Some(at + chrono::TimeDelta::seconds(3)));
        assert_eq!(then.elapsed(), Duration::from_secs(3));
        // Another thread reads the wall clock.
        let elsewhere = std::thread::spawn(|| Timestamp::now().as_datetime())
            .join()
            .expect("a thread");
        assert!(elsewhere > at + chrono::TimeDelta::days(365));
        set_now(None);
        assert!(Timestamp::now().as_datetime() > at + chrono::TimeDelta::days(365));
    }
}
