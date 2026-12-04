//! A sliding window must file events by timestamp, not by position in
//! arrival order.
//!
//! `SlidingWindow` used to store events in the order they arrived and evict
//! by draining the prefix up to the first in-window event. One out-of-order
//! arrival put an old event *behind* a newer one, the prefix scan stopped at
//! the newer one, and the old event was never evicted again: the window kept
//! it forever, over-counting every aggregate computed over it and growing
//! without bound. The window now holds its events sorted by time.
//!
//! Both of the documented headline examples use a window/slide ratio that
//! selects this window type: `.window(5m, sliding: 1m)` in
//! `docs/language/syntax.md` and `docs/reference/windows-aggregations.md`.

use std::sync::Arc;

use chrono::{DateTime, Duration, TimeZone, Utc};
use varpulis_core::{Event, Value};
use varpulis_runtime::window::SlidingWindow;

fn at(secs: i64, n: i64) -> Arc<Event> {
    let mut e = Event::new("Tick");
    e.timestamp = Utc.timestamp_opt(secs, 0).unwrap();
    e.data.insert("n".into(), Value::Int(n));
    Arc::new(e)
}

/// Each window as (number of events, sum of `n`).
fn sums(windows: Vec<Vec<Arc<Event>>>) -> Vec<(usize, i64)> {
    windows
        .iter()
        .map(|w| {
            let sum = w
                .iter()
                .map(|e| match e.data.get("n") {
                    Some(Value::Int(v)) => v,
                    other => panic!("unexpected payload: {other:?}"),
                })
                .sum();
            (w.len(), sum)
        })
        .collect()
}

/// Fail-before: the 60 s event stayed in the 5-minute window at t=780 s,
/// twelve minutes after it happened, so the window reported 4 events
/// summing to 1014 instead of 3 summing to 1013.
#[test]
fn one_late_arrival_does_not_poison_eviction() {
    // 5-minute window, 1-minute slide — the ratio in the shipped docs.
    let mut w = SlidingWindow::new(Duration::minutes(5), Duration::minutes(1));

    w.add_shared(at(0, 1)); //   t=0
    w.add_shared(at(600, 1000)); // t=600
    w.add_shared(at(60, 999)); //  t=60, arrives after t=600
    w.add_shared(at(660, 10)); //  t=660
    w.add_shared(at(780, 3)); //  t=780

    // [0, 300) holds t=0 and t=60, [60, 360) holds t=60; nothing falls in
    // the windows after that until t=600 opens a new series, whose windows
    // [600, 900), [660, 960), [720, 1020) and [780, 1080) hold what is left.
    assert_eq!(
        sums(w.close_through(DateTime::<Utc>::MAX_UTC)),
        vec![(2, 1000), (1, 999), (3, 1013), (2, 13), (1, 3), (1, 3)],
        "the t=60 event is filed by its time and never reaches the window at t=780"
    );
}

/// The same property when the clock closes the windows.
#[test]
fn late_arrival_is_evicted_on_the_clock() {
    let mut w = SlidingWindow::new(Duration::minutes(5), Duration::minutes(1));

    w.add_shared(at(600, 1000));
    w.add_shared(at(60, 999)); // out of order, sorted before t=600

    // The clock at t=780 closes [60, 360) only.
    assert_eq!(
        sums(w.close_through(Utc.timestamp_opt(780, 0).unwrap())),
        vec![(1, 999)]
    );
    // t=600 is in a window of its own.
    assert_eq!(
        sums(w.close_through(DateTime::<Utc>::MAX_UTC)),
        vec![(1, 1000)],
        "only t=600 is within 5 minutes of t=780"
    );
}
