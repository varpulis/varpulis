//! Additional coverage tests for window.rs
//!
//! Targets uncovered paths in:
//! - PartitionedTumblingWindow: partition key extraction, multiple partitions, the clock
//! - PartitionedSlidingWindow: overlapping windows, the clock, checkpoint/restore
//! - PartitionedSessionWindow: session timeout per partition, cleanup, checkpoint/restore
//! - IncrementalSlidingWindow: incremental aggregation, add/remove, boundary conditions
//! - DelayBuffer: delay and release events, flush
//! - PartitionedDelayBuffer: per-partition delay buffers
//! - PreviousValueTracker: partitioned variant
//! - SlidingCountWindow: count-based sliding windows
//! - Edge cases: single-event windows, empty partitions, the clock at the exact boundary
//!
//! Time windows hold their events by event time and close only when told
//! the clock has passed their end (`close_through`); adding never closes.

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use varpulis_core::{PartitionKey, Value};
use varpulis_runtime::event::Event;
use varpulis_runtime::persistence::{shared_events, EventList};
use varpulis_runtime::window::*;

// ============================================================================
// HELPERS
// ============================================================================

fn base_time() -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000, 0).unwrap()
}

fn at(secs: i64) -> DateTime<Utc> {
    base_time() + Duration::seconds(secs)
}

fn make_event(event_type: &str, ts_offset_sec: i64, fields: Vec<(&str, Value)>) -> Event {
    let mut e = Event::new(event_type).with_timestamp(at(ts_offset_sec));
    for (k, v) in fields {
        e = e.with_field(k, v);
    }
    e
}

fn shared(event: Event) -> Arc<Event> {
    Arc::new(event)
}

fn keyed(field: &str, key: &str, ts_offset_sec: i64) -> Arc<Event> {
    shared(make_event(
        "T",
        ts_offset_sec,
        vec![(field, Value::Str(key.into()))],
    ))
}

/// What a close gave, as (key, number of events), sorted by key.
/// Each closed window's key, as text, and its size.
fn sizes(closed: Vec<(PartitionKey, Vec<Arc<Event>>)>) -> Vec<(String, usize)> {
    let mut out: Vec<(String, usize)> = closed
        .into_iter()
        .map(|(k, e)| (k.to_string(), e.len()))
        .collect();
    out.sort();
    out
}

fn end_of_input() -> DateTime<Utc> {
    DateTime::<Utc>::MAX_UTC
}

// ============================================================================
// 1. PartitionedTumblingWindow Tests
// ============================================================================

#[test]
fn partitioned_tumbling_multiple_partitions_independent_windows() {
    // Each partition opens its window with its own first event.
    let mut w = PartitionedTumblingWindow::new("symbol".to_string(), Duration::seconds(5));

    assert!(w.add_shared(keyed("symbol", "AAPL", 0)));
    assert!(w.add_shared(keyed("symbol", "GOOG", 1)));
    assert!(w.add_shared(keyed("symbol", "AAPL", 2)));
    // Adding past the end closes nothing: only the clock does.
    assert!(w.add_shared(keyed("symbol", "AAPL", 6)));
    assert!(w.close_through(at(4)).is_empty());

    // AAPL's window [0, 5) closes at 5; GOOG's [1, 6) is still open.
    assert_eq!(sizes(w.close_through(at(5))), vec![("AAPL".to_string(), 2)]);

    // GOOG at t=3 is still within GOOG's window.
    assert!(w.add_shared(keyed("symbol", "GOOG", 3)));
    assert_eq!(sizes(w.close_through(at(6))), vec![("GOOG".to_string(), 2)]);
}

/// H10: an event without the key field joined a `"default"` partition, with
/// the events whose key was the string `"default"`.
#[test]
fn an_event_without_the_key_joins_no_window_and_is_counted() {
    let mut w = PartitionedTumblingWindow::new("region".to_string(), Duration::seconds(5));

    assert!(!w.add_shared(shared(make_event("T", 0, vec![("other", Value::Int(1))]))));
    assert!(w.add_shared(keyed("region", "default", 1)));
    assert!(!w.add_shared(shared(make_event("T", 6, vec![("other", Value::Int(2))]))));
    assert_eq!(w.events_without_key(), 2);
    assert_eq!(w.late_events(), 0);
    assert_eq!(
        sizes(w.close_through(at(6))),
        vec![("default".to_string(), 1)]
    );
}

/// H10: keys were compared as text, so `7` and `"7"` shared a window, as did
/// `true` and `"true"`. Two keys are one when `==` calls them equal.
#[test]
fn two_keys_share_a_window_when_double_equals_holds_between_them() {
    let mut w = PartitionedTumblingWindow::new("k".to_string(), Duration::seconds(5));
    let at_second = |k: Value, secs| shared(make_event("T", secs, vec![("k", k)]));
    for (k, secs) in [
        (Value::Int(7), 0),
        (Value::str("7"), 1),
        (Value::Float(7.0), 2),
        (Value::Bool(true), 3),
        (Value::str("true"), 4),
    ] {
        assert!(w.add_shared(at_second(k, secs)));
    }
    let mut closed = w.close_through(end_of_input());
    closed.sort_by(|a, b| a.0.cmp(&b.0));
    let closed: Vec<(Value, usize)> = closed
        .into_iter()
        .map(|(k, e)| (k.into_value(), e.len()))
        .collect();
    assert_eq!(
        closed,
        vec![
            (Value::Bool(true), 1),
            (Value::Int(7), 2),
            (Value::str("7"), 1),
            (Value::str("true"), 1),
        ]
    );
}

#[test]
fn partitioned_tumbling_end_of_input_closes_every_partition() {
    let mut w = PartitionedTumblingWindow::new("region".to_string(), Duration::seconds(10));

    w.add_shared(keyed("region", "east", 0));
    w.add_shared(keyed("region", "west", 1));
    w.add_shared(keyed("region", "east", 2));

    assert_eq!(
        sizes(w.close_through(end_of_input())),
        vec![("east".to_string(), 2), ("west".to_string(), 1)]
    );
}

#[test]
fn partitioned_tumbling_checkpoint_restore() {
    let mut w = PartitionedTumblingWindow::new("region".to_string(), Duration::seconds(5));

    w.add_shared(keyed("region", "east", 0));
    w.add_shared(keyed("region", "west", 1));

    let mut list = EventList::default();
    let cp = w.checkpoint(&mut list);
    let events = shared_events(list.into_events());

    let mut restored = PartitionedTumblingWindow::new("region".to_string(), Duration::seconds(5));
    restored.restore(&cp, &events);

    // east's window [0, 5) closes on the clock as it would have.
    restored.add_shared(keyed("region", "east", 6));
    assert_eq!(
        sizes(restored.close_through(at(5))),
        vec![("east".to_string(), 1)]
    );
}

#[test]
fn partitioned_tumbling_closes_on_the_clock() {
    let mut w = PartitionedTumblingWindow::new("region".to_string(), Duration::seconds(5));

    w.add_shared(keyed("region", "east", 0));
    w.add_shared(keyed("region", "west", 1));

    // The clock at t=6 closes both windows.
    assert_eq!(
        sizes(w.close_through(at(6))),
        vec![("east".to_string(), 1), ("west".to_string(), 1)]
    );
}

// ============================================================================
// 2. PartitionedSlidingWindow Tests
// ============================================================================

#[test]
fn partitioned_sliding_overlapping_windows_per_partition() {
    let mut w = PartitionedSlidingWindow::new(
        "region".to_string(),
        Duration::seconds(10),
        Duration::seconds(3),
    );

    w.add_shared(keyed("region", "east", 0));
    w.add_shared(keyed("region", "east", 1));
    w.add_shared(keyed("region", "east", 4));
    // Nothing closes before the first window's end.
    assert!(w.close_through(at(9)).is_empty());

    // [0, 10) holds all three; [3, 13) holds 4 only.
    assert_eq!(
        sizes(w.close_through(at(10))),
        vec![("east".to_string(), 3)]
    );
    assert_eq!(
        sizes(w.close_through(at(13))),
        vec![("east".to_string(), 1)]
    );
    assert!(w.close_through(end_of_input()).is_empty());
}

#[test]
fn partitioned_sliding_checkpoint_restore() {
    let mut w = PartitionedSlidingWindow::new(
        "region".to_string(),
        Duration::seconds(10),
        Duration::seconds(2),
    );

    w.add_shared(keyed("region", "east", 0));
    w.add_shared(keyed("region", "west", 1));

    let mut list = EventList::default();
    let cp = w.checkpoint(&mut list);
    let events = shared_events(list.into_events());

    let mut restored = PartitionedSlidingWindow::new(
        "region".to_string(),
        Duration::seconds(10),
        Duration::seconds(2),
    );
    restored.restore(&cp, &events);

    assert_eq!(
        sizes(restored.close_through(at(11))),
        vec![("east".to_string(), 1), ("west".to_string(), 1)]
    );
}

#[test]
fn partitioned_sliding_closes_on_the_clock() {
    let mut w = PartitionedSlidingWindow::new(
        "region".to_string(),
        Duration::seconds(5),
        Duration::seconds(2),
    );

    w.add_shared(keyed("region", "east", 0));
    w.add_shared(keyed("region", "west", 1));

    // A window closes at its end, not after its slide.
    assert!(w.close_through(at(3)).is_empty());
    assert_eq!(sizes(w.close_through(at(5))), vec![("east".to_string(), 1)]);
    assert_eq!(sizes(w.close_through(at(6))), vec![("west".to_string(), 1)]);
}

// ============================================================================
// 3. PartitionedSessionWindow Tests
// ============================================================================

#[test]
fn partitioned_session_independent_timeouts() {
    let mut w = PartitionedSessionWindow::new("user".to_string(), Duration::seconds(5));

    w.add_shared(keyed("user", "A", 0));
    w.add_shared(keyed("user", "B", 3));

    // At t=6: A's session (last at 0, gap 5) is over; B's (last at 3) is not.
    let expired = w.close_through(at(6));
    assert_eq!(sizes(expired), vec![("A".to_string(), 1)]);
}

#[test]
fn partitioned_session_end_of_input_closes_every_session() {
    let mut w = PartitionedSessionWindow::new("user".to_string(), Duration::seconds(10));

    w.add_shared(keyed("user", "A", 0));
    w.add_shared(keyed("user", "B", 1));
    w.add_shared(keyed("user", "A", 2));

    assert_eq!(
        sizes(w.close_through(end_of_input())),
        vec![("A".to_string(), 2), ("B".to_string(), 1)]
    );
}

#[test]
fn partitioned_session_checkpoint_restore() {
    let mut w = PartitionedSessionWindow::new("user".to_string(), Duration::seconds(5));

    w.add_shared(keyed("user", "A", 0));
    w.add_shared(keyed("user", "B", 1));

    let mut list = EventList::default();
    let cp = w.checkpoint(&mut list);
    let events = shared_events(list.into_events());

    let mut restored = PartitionedSessionWindow::new("user".to_string(), Duration::seconds(5));
    restored.restore(&cp, &events);

    // A's next event comes after the gap: A's first session closes on the
    // clock, the new event opens a second one.
    restored.add_shared(keyed("user", "A", 7));
    assert_eq!(
        sizes(restored.close_through(at(5) + Duration::milliseconds(1))),
        vec![("A".to_string(), 1)]
    );
}

#[test]
fn partitioned_session_closes_on_the_clock() {
    let mut w = PartitionedSessionWindow::new("user".to_string(), Duration::seconds(3));

    w.add_shared(keyed("user", "A", 0));
    w.add_shared(keyed("user", "B", 1));

    // The clock at t=5 is past both gaps (3 and 4).
    assert_eq!(
        sizes(w.close_through(at(5))),
        vec![("A".to_string(), 1), ("B".to_string(), 1)]
    );
}

#[test]
fn partitioned_session_close_removes_partitions() {
    let mut w = PartitionedSessionWindow::new("user".to_string(), Duration::seconds(3));

    w.add_shared(keyed("user", "A", 0));

    let expired = w.close_through(at(5));
    assert_eq!(expired.len(), 1);

    // Nothing left to expire.
    assert!(w.close_through(at(10)).is_empty());
}

// ============================================================================
// 4. IncrementalSlidingWindow Tests
// ============================================================================

#[test]
fn incremental_sliding_add_and_remove_buckets() {
    let mut w = IncrementalSlidingWindow::new(Duration::seconds(3), Duration::seconds(1), "value");
    let base_time = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();

    // Add events at t=0, t=1, t=2 with values 10, 20, 30
    for i in 0..3 {
        let e = Event::new("M")
            .with_timestamp(base_time + Duration::seconds(i))
            .with_field("value", Value::Float(10.0 * (i + 1) as f64));
        w.add(Arc::new(e));
    }

    let agg = w.current_aggregates();
    assert_eq!(agg.count, 3);
    assert!((agg.sum - 60.0).abs() < 0.001);
    assert_eq!(agg.min, Some(10.0));
    assert_eq!(agg.max, Some(30.0));

    // Add event at t=4 -> t=0 (value=10) should expire
    let e = Event::new("M")
        .with_timestamp(base_time + Duration::seconds(4))
        .with_field("value", Value::Float(40.0));
    w.add(Arc::new(e));

    let agg = w.current_aggregates();
    assert_eq!(agg.count, 3); // t=1,2,4
    assert!((agg.sum - 90.0).abs() < 0.001); // 20+30+40
    assert_eq!(agg.min, Some(20.0));
    assert_eq!(agg.max, Some(40.0));
}

#[test]
fn incremental_sliding_nan_values_ignored() {
    let mut w = IncrementalSlidingWindow::new(Duration::seconds(10), Duration::seconds(1), "value");
    let base_time = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();

    let e = Event::new("M")
        .with_timestamp(base_time)
        .with_field("value", Value::Float(f64::NAN));
    w.add(Arc::new(e));

    let agg = w.current_aggregates();
    assert_eq!(agg.count, 0, "NaN values should not be counted");
    assert!(agg.avg.is_none());
}

#[test]
fn incremental_sliding_missing_field() {
    let mut w = IncrementalSlidingWindow::new(Duration::seconds(10), Duration::seconds(1), "value");
    let base_time = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();

    // Event without "value" field
    let e = Event::new("M")
        .with_timestamp(base_time)
        .with_field("other", Value::Float(100.0));
    w.add(Arc::new(e));

    let agg = w.current_aggregates();
    assert_eq!(agg.count, 0, "Missing field should not be counted");
    assert_eq!(agg.event_count, 1, "But event should be in window");
}

#[test]
fn incremental_sliding_reset() {
    let mut w = IncrementalSlidingWindow::new(Duration::seconds(10), Duration::seconds(1), "value");
    let base_time = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();

    let e = Event::new("M")
        .with_timestamp(base_time)
        .with_field("value", Value::Float(100.0));
    w.add(Arc::new(e));

    w.reset();

    let agg = w.current_aggregates();
    assert_eq!(agg.count, 0);
    assert_eq!(agg.event_count, 0);
    assert!((agg.sum - 0.0).abs() < 0.001);
}

#[test]
fn incremental_sliding_events_iterator() {
    let mut w = IncrementalSlidingWindow::new(Duration::seconds(10), Duration::seconds(1), "value");
    let base_time = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();

    for i in 0..5 {
        let e = Event::new("M")
            .with_timestamp(base_time + Duration::seconds(i))
            .with_field("value", Value::Float(i as f64));
        w.add(Arc::new(e));
    }

    let event_count = w.events().count();
    assert_eq!(event_count, 5);
}

#[test]
fn incremental_sliding_boundary_exact_window_edge() {
    // Event exactly at window boundary should be included
    let mut w = IncrementalSlidingWindow::new(Duration::seconds(5), Duration::seconds(1), "value");
    let base_time = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();

    let e0 = Event::new("M")
        .with_timestamp(base_time)
        .with_field("value", Value::Float(10.0));
    w.add(Arc::new(e0));

    // At t=5, cutoff is t=0, so t=0 event is NOT expired (cutoff = t5 - 5s = t0, and t0 >= t0 is true)
    let e5 = Event::new("M")
        .with_timestamp(base_time + Duration::seconds(5))
        .with_field("value", Value::Float(20.0));
    w.add(Arc::new(e5));

    let agg = w.current_aggregates();
    assert_eq!(agg.count, 2, "Event at exact boundary should be included");
}

// ============================================================================
// 5. DelayBuffer Tests
// ============================================================================

#[test]
fn delay_buffer_minimum_delay_enforced() {
    // Delay of 0 should be clamped to 1
    let mut delay: DelayBuffer<i32> = DelayBuffer::new(0);

    assert_eq!(delay.push(10), None);
    assert_eq!(delay.push(20), Some(10));
}

#[test]
fn delay_buffer_large_delay() {
    let mut delay: DelayBuffer<i32> = DelayBuffer::new(5);

    for i in 0..5 {
        assert_eq!(delay.push(i), None, "Buffer should be filling");
    }
    assert_eq!(delay.len(), 5);
    assert!(delay.is_ready());

    assert_eq!(delay.push(5), Some(0));
    assert_eq!(delay.push(6), Some(1));
}

#[test]
fn delay_buffer_oldest() {
    let mut delay: DelayBuffer<i32> = DelayBuffer::new(3);

    delay.push(10);
    assert_eq!(delay.oldest(), Some(&10));

    delay.push(20);
    assert_eq!(delay.oldest(), Some(&10));

    delay.push(30);
    assert_eq!(delay.oldest(), Some(&10));

    // After push that pops, oldest changes
    delay.push(40);
    assert_eq!(delay.oldest(), Some(&20));
}

#[test]
fn delay_buffer_previous_with_single_item() {
    let mut delay: DelayBuffer<i32> = DelayBuffer::new(1);
    delay.push(10);
    assert!(
        delay.previous().is_none(),
        "Single item should have no previous"
    );
}

#[test]
fn delay_buffer_empty_flush() {
    let mut delay: DelayBuffer<i32> = DelayBuffer::new(1);
    let flushed = delay.flush();
    assert!(flushed.is_empty());
}

// ============================================================================
// 6. PartitionedDelayBuffer Tests
// ============================================================================

#[test]
fn partitioned_delay_buffer_many_partitions() {
    let mut buffer: PartitionedDelayBuffer<f64> = PartitionedDelayBuffer::new(1);

    for i in 0..10 {
        let key = format!("p{i}");
        assert_eq!(buffer.push(&key, i as f64), None);
    }

    // Each partition has 1 item, not ready yet (delay=1 means need >= 1 item)
    assert!(buffer.is_ready("p0"));

    // Push second item to p0
    assert_eq!(buffer.push("p0", 100.0), Some(0.0));
    assert_eq!(buffer.current("p0"), Some(&100.0));
}

#[test]
fn partitioned_delay_buffer_nonexistent_partition_queries() {
    let buffer: PartitionedDelayBuffer<i32> = PartitionedDelayBuffer::new(1);

    assert!(buffer.current("nonexistent").is_none());
    assert!(buffer.previous("nonexistent").is_none());
    assert!(!buffer.is_ready("nonexistent"));
}

// ============================================================================
// 7. PreviousValueTracker Tests
// ============================================================================

#[test]
fn previous_value_tracker_with_string_values() {
    let mut tracker: PreviousValueTracker<String> = PreviousValueTracker::new();

    tracker.update("first".to_string());
    assert_eq!(tracker.current(), Some(&"first".to_string()));
    assert!(tracker.previous().is_none());

    tracker.update("second".to_string());
    assert_eq!(tracker.current(), Some(&"second".to_string()));
    assert_eq!(tracker.previous(), Some(&"first".to_string()));
}

#[test]
fn previous_value_tracker_default_trait() {
    let tracker: PreviousValueTracker<f64> = PreviousValueTracker::default();
    assert!(tracker.current().is_none());
    assert!(tracker.previous().is_none());
    assert!(!tracker.has_both());
}

// ============================================================================
// 8. PartitionedPreviousValueTracker Tests
// ============================================================================

#[test]
fn partitioned_previous_tracker_default_trait() {
    let tracker: PartitionedPreviousValueTracker<f64> = PartitionedPreviousValueTracker::default();
    assert!(!tracker.has_both("any"));
    assert!(tracker.current("any").is_none());
    assert!(tracker.previous("any").is_none());
    assert!(tracker.get_pair("any").is_none());
}

#[test]
fn partitioned_previous_tracker_many_partitions() {
    let mut tracker: PartitionedPreviousValueTracker<i32> = PartitionedPreviousValueTracker::new();

    for i in 0..20 {
        let key = format!("partition_{i}");
        tracker.update(&key, i * 10);
        tracker.update(&key, i * 10 + 1);
    }

    for i in 0..20 {
        let key = format!("partition_{i}");
        assert!(tracker.has_both(&key));
        let (curr, prev) = tracker.get_pair(&key).unwrap();
        assert_eq!(*curr, i * 10 + 1);
        assert_eq!(*prev, i * 10);
    }
}

#[test]
fn partitioned_previous_tracker_single_update() {
    let mut tracker: PartitionedPreviousValueTracker<f64> = PartitionedPreviousValueTracker::new();

    tracker.update("x", 1.0);
    assert!(!tracker.has_both("x"));
    assert_eq!(tracker.current("x"), Some(&1.0));
    assert!(tracker.previous("x").is_none());
}

// ============================================================================
// 9. SlidingCountWindow Tests
// ============================================================================

#[test]
fn sliding_count_window_slide_equals_window() {
    // slide_size == window_size => non-overlapping (tumbling behavior)
    let mut w = SlidingCountWindow::new(3, 3);

    for i in 0..3 {
        let e = Event::new("T").with_field("v", i as i64);
        let r = w.add(e);
        if i < 2 {
            assert!(r.is_none());
        } else {
            assert!(r.is_some());
            assert_eq!(r.unwrap().len(), 3);
        }
    }

    // Next batch
    for i in 3..6 {
        let e = Event::new("T").with_field("v", i as i64);
        let r = w.add(e);
        if i < 5 {
            assert!(r.is_none());
        } else {
            assert!(r.is_some());
            assert_eq!(r.unwrap().len(), 3);
        }
    }
}

#[test]
fn sliding_count_window_slide_one() {
    // slide_size = 1 means emit on every event once window is full
    let mut w = SlidingCountWindow::new(3, 1);

    // Fill window
    let r = w.add(Event::new("T").with_field("v", 1i64));
    assert!(r.is_none());
    let r = w.add(Event::new("T").with_field("v", 2i64));
    assert!(r.is_none());
    let r = w.add(Event::new("T").with_field("v", 3i64));
    assert!(r.is_some());
    assert_eq!(r.unwrap().len(), 3);

    // Next event should also emit (slide=1)
    let r = w.add(Event::new("T").with_field("v", 4i64));
    assert!(r.is_some());
    let events = r.unwrap();
    assert_eq!(events.len(), 3);
}

#[test]
fn sliding_count_window_current_count() {
    let mut w = SlidingCountWindow::new(5, 2);

    for i in 0..3 {
        w.add(Event::new("T").with_field("v", i as i64));
    }

    assert_eq!(w.current_count(), 3);
}

#[test]
fn sliding_count_window_checkpoint_restore_keeps_its_count() {
    let mut w = SlidingCountWindow::new(4, 2);

    // Add 3 events: the window is not yet full.
    for i in 0..3 {
        w.add(Event::new("T").with_field("v", i as i64));
    }

    let mut list = EventList::default();
    let cp = w.checkpoint(&mut list);
    let events = shared_events(list.into_events());

    let mut restored = SlidingCountWindow::new(4, 2);
    restored.restore(&cp, &events);

    // The fourth event fills the window and, three events after the start,
    // is past the slide of 2: it emits as it would have without a restore.
    let r = restored.add(Event::new("T").with_field("v", 3i64));
    assert_eq!(r.map(|e| e.len()), Some(4));

    let r = restored.add(Event::new("T").with_field("v", 4i64));
    assert!(r.is_none());
    let r = restored.add(Event::new("T").with_field("v", 5i64));
    assert_eq!(r.map(|e| e.len()), Some(4));
}

// ============================================================================
// 10. Edge Cases
// ============================================================================

#[test]
fn tumbling_window_single_event_then_clock() {
    let mut w = TumblingWindow::new(Duration::seconds(1));

    assert!(w.add(Event::new("T").with_timestamp(at(0))));
    assert_eq!(w.len(), 1);
    assert!(!w.is_empty());

    assert!(w.add(Event::new("T").with_timestamp(at(2))));
    let closed = w.close_through(at(2));
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].len(), 1);
    assert_eq!(w.len(), 1, "the event at t=2 waits for its own window");
}

#[test]
fn tumbling_window_end_of_input_closes_what_is_open() {
    let mut w = TumblingWindow::new(Duration::seconds(10));

    w.add(Event::new("T").with_timestamp(at(0)));
    w.add(Event::new("T").with_timestamp(at(1)));

    let closed = w.close_through(end_of_input());
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].len(), 2);
    assert!(w.is_empty());
}

#[test]
fn session_window_end_of_input_closes_what_is_open() {
    let mut w = SessionWindow::new(Duration::seconds(5));

    w.add(Event::new("T").with_timestamp(at(0)));
    w.add(Event::new("T").with_timestamp(at(1)));

    assert_eq!(w.flush_shared().len(), 2);
    // After the flush, nothing is left.
    assert_eq!(w.flush_shared().len(), 0);
    assert!(!w.has_open_sessions());
}

#[test]
fn sliding_window_checkpoint_restore() {
    let mut w = SlidingWindow::new(Duration::seconds(10), Duration::seconds(2));

    w.add(Event::new("T").with_timestamp(at(0)));
    w.add(Event::new("T").with_timestamp(at(1)));

    let mut list = EventList::default();
    let cp = w.checkpoint(&mut list);
    let events = shared_events(list.into_events());

    let mut restored = SlidingWindow::new(Duration::seconds(10), Duration::seconds(2));
    restored.restore(&cp, &events);

    assert_eq!(restored.current_shared().len(), 2);
}

#[test]
fn sliding_window_clock_with_no_events() {
    let mut w = SlidingWindow::new(Duration::seconds(5), Duration::seconds(1));
    assert!(
        w.close_through(at(0)).is_empty(),
        "an empty window gives nothing"
    );
}

#[test]
fn sliding_window_clock_with_events() {
    let mut w = SlidingWindow::new(Duration::seconds(5), Duration::seconds(2));

    w.add(Event::new("T").with_timestamp(at(0)));
    w.add(Event::new("T").with_timestamp(at(1)));

    // The slide alone does not close a window: its end does.
    assert!(w.close_through(at(3)).is_empty());
    let closed = w.close_through(at(5));
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].len(), 2);
}

#[test]
fn tumbling_window_clock_with_no_events() {
    let mut w = TumblingWindow::new(Duration::seconds(5));
    assert!(w.close_through(at(10)).is_empty());
}

#[test]
fn tumbling_window_clock_not_yet_at_the_end() {
    let mut w = TumblingWindow::new(Duration::seconds(5));
    w.add(Event::new("T").with_timestamp(at(0)));
    assert!(
        w.close_through(at(3)).is_empty(),
        "a clock before the window's end closes nothing"
    );
    assert!(
        w.close_through(at(5) - Duration::milliseconds(1))
            .is_empty(),
        "nor a millisecond before"
    );
    assert_eq!(w.close_through(at(5)).len(), 1, "the end itself closes it");
}

#[test]
fn session_window_clock_with_no_events() {
    let mut w = SessionWindow::new(Duration::seconds(5));
    assert!(w.close_through(at(0)).is_empty());
}

#[test]
fn session_window_clock_within_the_gap() {
    let mut w = SessionWindow::new(Duration::seconds(5));
    w.add(Event::new("T").with_timestamp(at(0)));
    assert!(w.close_through(at(3)).is_empty());
    assert!(
        w.close_through(at(5)).is_empty(),
        "an event exactly one gap later would still join the session"
    );
    assert_eq!(w.close_through(at(5) + Duration::milliseconds(1)).len(), 1);
}

#[test]
fn partitioned_session_clock_closes_only_the_quiet_partitions() {
    let mut w = PartitionedSessionWindow::new("user".to_string(), Duration::seconds(5));

    w.add_shared(keyed("user", "A", 0));
    w.add_shared(keyed("user", "B", 4));

    // At t=6, A's session (0 + 5) is over and B's (4 + 5) is not.
    assert_eq!(sizes(w.close_through(at(6))), vec![("A".to_string(), 1)]);
    assert_eq!(
        sizes(w.close_through(end_of_input())),
        vec![("B".to_string(), 1)],
        "B is still open"
    );
}

#[test]
fn count_window_single_event_window() {
    let mut w = CountWindow::new(1);

    let r = w.add(Event::new("T").with_field("v", 1i64));
    assert!(r.is_some());
    assert_eq!(r.unwrap().len(), 1);

    let r = w.add(Event::new("T").with_field("v", 2i64));
    assert!(r.is_some());
    assert_eq!(r.unwrap().len(), 1);
}

// ============================================================================
// Idle-partition eviction (unbounded-growth guard)
// ============================================================================

/// A high-cardinality `partition_by` (user id / IP / session) must not grow the
/// per-partition window map without bound: once a partition's window has
/// closed, is empty and can no longer tell a late event from an early one,
/// the entry is dropped.
#[test]
fn partitioned_tumbling_evicts_empty_partitions_on_the_clock() {
    let mut w = PartitionedTumblingWindow::new("key".to_string(), Duration::seconds(5));

    for i in 0..100 {
        w.add_shared(shared(make_event("E", 0, vec![("key", Value::Int(i))])));
    }
    assert_eq!(
        w.partition_count(),
        100,
        "100 distinct keys → 100 live partitions"
    );

    // Far past every 5s window: they all close and empty.
    w.close_through(at(100));

    assert_eq!(
        w.partition_count(),
        0,
        "empty, closed partition windows must be dropped as the clock moves"
    );
}

/// Same guard for the partitioned sliding window: once every event has slid out
/// of a partition's window it must be dropped, not retained forever.
#[test]
fn partitioned_sliding_evicts_empty_partitions_on_the_clock() {
    let mut w = PartitionedSlidingWindow::new(
        "key".to_string(),
        Duration::seconds(5),
        Duration::seconds(1),
    );

    for i in 0..100 {
        w.add_shared(shared(make_event("E", 0, vec![("key", Value::Int(i))])));
    }
    assert_eq!(w.partition_count(), 100);

    w.close_through(at(100));

    assert_eq!(
        w.partition_count(),
        0,
        "fully slid-out partition windows must be dropped as the clock moves"
    );
}

/// And the session one.
#[test]
fn partitioned_session_evicts_empty_partitions_on_the_clock() {
    let mut w = PartitionedSessionWindow::new("key".to_string(), Duration::seconds(5));

    for i in 0..100 {
        w.add_shared(shared(make_event("E", 0, vec![("key", Value::Int(i))])));
    }
    assert_eq!(w.partition_count(), 100);

    w.close_through(at(100));

    assert_eq!(w.partition_count(), 0);
}
