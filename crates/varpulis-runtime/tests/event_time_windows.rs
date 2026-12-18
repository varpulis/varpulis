//! Audit C2b — full event-time windowing matrix.
//!
//! Covers, per the C2b design: (b) late-within-lateness admission,
//! (c) beyond-lateness drop / side-output routing, (f) end-of-input drain
//! and idle-source heartbeat, (g) no double-emit, (h) multi-source
//! min-watermark, (i) checkpoint/restore of binned mode, plus the sliding /
//! session / partitioned window variants and (j) a property test asserting
//! order-independence of emissions for events within `out_of_order`.
//!
//! (The fail-before/pass-after core cases (a)/(d)/(e) live in
//! `event_time_core.rs`, which compiles against pre-C2b code.)

use chrono::{DateTime, Utc};
use proptest::prelude::*;
use tokio::sync::mpsc;
use varpulis_parser::parse;
use varpulis_runtime::{Engine, Event};

/// Epoch-aligned event-time base (multiple of 1s and 10s window grids).
const BASE_MS: i64 = 1_700_000_000_000;

fn ts(offset_ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(BASE_MS + offset_ms).unwrap()
}

fn ev(offset_ms: i64, value: i64) -> Event {
    Event::new("SensorEvent")
        .with_field("value", value)
        .with_timestamp(ts(offset_ms))
}

fn engine_with(code: &str) -> (Engine, mpsc::Receiver<Event>) {
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel::<Event>(1000);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    (engine, rx)
}

fn num(event: &Event, field: &str) -> i64 {
    match event.data.get(field) {
        Some(varpulis_core::Value::Int(i)) => *i,
        Some(varpulis_core::Value::Float(f)) => *f as i64,
        other => panic!("missing numeric field {field}: {other:?}"),
    }
}

fn drain_n_s(rx: &mut mpsc::Receiver<Event>) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push((num(&e, "n"), num(&e, "s")));
    }
    out
}

// =============================================================================
// (b) Late-within-lateness: admitted to the resident bin, never re-emitted
// =============================================================================

#[test]
fn late_within_lateness_admitted_but_window_not_reemitted() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .allowed_lateness(2s)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );

    // Watermark reaches 2s: window [0s,1s) graduates with two events.
    engine
        .process_batch_sync(vec![ev(0, 1), ev(500, 2), ev(2_000, 3)])
        .expect("process");
    assert_eq!(drain_n_s(&mut rx), vec![(2, 3)]);

    // ts=0.7s is behind the watermark (2s) but within allowed_lateness (2s):
    // it passes the late-data gate and is admitted into the resident bin.
    // v1 semantics: the already-graduated window is NOT re-emitted.
    engine
        .process_batch_sync(vec![ev(700, 50)])
        .expect("process");
    assert_eq!(
        drain_n_s(&mut rx),
        Vec::<(i64, i64)>::new(),
        "graduated windows never re-emit (v1: accumulate, emit once)"
    );

    // Later windows must not contain the late event either.
    engine
        .process_batch_sync(vec![ev(3_500, 4)])
        .expect("process");
    engine.flush_final_watermark_sync().expect("drain");
    assert_eq!(
        drain_n_s(&mut rx),
        vec![(1, 3), (1, 4)],
        "the admitted-late value 50 must not leak into any later window"
    );
}

// =============================================================================
// (c) Beyond-lateness: dropped, or routed to the configured side-output
// =============================================================================

#[test]
fn beyond_lateness_routed_to_side_output_within_lateness_admitted() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .allowed_lateness(1s)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    // VPL cannot set the side-output stream yet (tracked follow-up) —
    // configure it through the engine API, as the C2b design prescribes.
    engine.set_late_data_side_output("W", "LateEvents");

    engine
        .process_batch_sync(vec![ev(0, 1), ev(2_000, 2)])
        .expect("process");
    assert_eq!(drain_n_s(&mut rx), vec![(1, 1)]);

    // ts=0.5s < watermark(2s) − lateness(1s): beyond lateness → side-output.
    engine
        .process_batch_sync(vec![ev(500, 77)])
        .expect("process");
    let side: Vec<Event> = {
        let mut out = Vec::new();
        while let Ok(e) = rx.try_recv() {
            out.push(e);
        }
        out
    };
    assert_eq!(
        side.len(),
        1,
        "beyond-lateness event must reach the side-output"
    );
    assert_eq!(&*side[0].event_type, "LateEvents");
    assert_eq!(num(&side[0], "value"), 77);
    // Sent to the side output, so not lost.
    assert_eq!(engine.loss_counters().late_events, 0);

    // ts=1.5s ≥ watermark − lateness: within lateness → admitted. No window
    // that has given its result holds it, and the clock (2 s) has not passed
    // the end of the window it opens, [1.5 s, 2.5 s), with the event at 2 s.
    engine
        .process_batch_sync(vec![ev(1_500, 3)])
        .expect("process");
    assert!(
        rx.try_recv().is_err(),
        "within-lateness event must not side-output"
    );
    assert_eq!(engine.loss_counters().late_events, 0);

    // The final drain shows the side-output event contaminated no window.
    engine.flush_final_watermark_sync().expect("drain");
    assert_eq!(drain_n_s(&mut rx), vec![(2, 5)]);
}

// =============================================================================
// (c2) Late drops are counted in `late_events`
// =============================================================================

/// A stream's `.allowed_lateness()` drops a late event for that stream
/// only, and counts it once: a stream of the same type without one reads
/// it. In a batch, as one by one. An event on time does not count.
#[test]
fn a_streams_lateness_drops_an_event_for_that_stream_only() {
    const PROGRAM: &str = r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .allowed_lateness(0s)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)

        stream V = SensorEvent
            .where(value > 0)
            .emit(v: value)
        ";
    for batched in [false, true] {
        let (mut engine, mut rx) = engine_with(PROGRAM);
        let events = vec![ev(0, 1), ev(2_000, 2), ev(500, 3)];
        if batched {
            engine.process_batch_sync(events).expect("process");
        } else {
            for event in events {
                engine.process_batch_sync(vec![event]).expect("process");
            }
        }
        // 0.5 s, behind W's clock (2 s), no lateness allowed: W drops it,
        // V reads it.
        assert_eq!(engine.loss_counters().late_events, 1, "batched: {batched}");
        engine
            .process_batch_sync(vec![ev(2_500, 4)])
            .expect("process");
        assert_eq!(engine.loss_counters().late_events, 1, "batched: {batched}");
        engine.flush_final_watermark_sync().expect("drain");
        let (mut read_by_v, mut windows) = (Vec::new(), Vec::new());
        while let Ok(e) = rx.try_recv() {
            if e.data.contains_key("v") {
                read_by_v.push(num(&e, "v"));
            } else {
                windows.push((num(&e, "n"), num(&e, "s")));
            }
        }
        assert_eq!(read_by_v, vec![1, 2, 3, 4], "batched: {batched}");
        assert_eq!(windows, vec![(1, 1), (2, 6)], "batched: {batched}");
    }
}

/// A stream's lateness is measured on its own clock: a type it does not
/// read moves nothing it judges, and the event is late only on the clock
/// of the types feeding it.
#[test]
fn a_streams_lateness_is_judged_on_the_types_feeding_it() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = Reading
            .watermark(out_of_order: 0s)
            .allowed_lateness(1s)
            .emit(r: value)

        stream V = SensorEvent
            .where(value > 0)
            .emit(v: value)
        ",
    );
    let reading = |offset_ms: i64, value: i64| {
        Event::new("Reading")
            .with_field("value", value)
            .with_timestamp(ts(offset_ms))
    };
    engine
        .process_batch_sync(vec![ev(10_000, 1), reading(2_000, 2)])
        .expect("process");
    // Before, a SensorEvent at 10 s made the Reading at 2 s late.
    engine
        .process_batch_sync(vec![
            reading(5_000, 3),
            reading(4_500, 4),
            reading(3_000, 5),
        ])
        .expect("process");
    let mut read = Vec::new();
    while let Ok(e) = rx.try_recv() {
        if e.data.contains_key("r") {
            read.push(num(&e, "r"));
        }
    }
    // 4.5 s is within the second W allows behind 5 s; 3 s is not.
    assert_eq!(read, vec![2, 3, 4]);
    assert_eq!(engine.loss_counters().late_events, 1);
}

/// Each stream that drops a late event counts it. An event that every
/// stream of its type drops reaches none of them.
#[test]
fn each_stream_that_drops_a_late_event_counts_it() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W1 = SensorEvent
            .watermark(out_of_order: 0s)
            .allowed_lateness(0s)
            .emit(a: value)

        stream W2 = SensorEvent
            .watermark(out_of_order: 0s)
            .allowed_lateness(1s)
            .emit(b: value)
        ",
    );
    engine
        .process_batch_sync(vec![ev(2_000, 1), ev(1_500, 2), ev(500, 3)])
        .expect("process");
    let mut read = Vec::new();
    while let Ok(e) = rx.try_recv() {
        for field in ["a", "b"] {
            if e.data.contains_key(field) {
                read.push((field, num(&e, field)));
            }
        }
    }
    // 1.5 s: late for W1 only. 0.5 s: late for both.
    assert_eq!(read, vec![("a", 1), ("b", 1), ("b", 2)]);
    assert_eq!(engine.loss_counters().late_events, 3);
}

/// The asynchronous paths drop a late event for the streams it is late
/// for only, as the synchronous one.
#[tokio::test]
async fn the_async_paths_drop_a_late_event_for_its_streams_only() {
    const PROGRAM: &str = r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .allowed_lateness(0s)
            .emit(w: value)

        stream V = SensorEvent
            .where(value > 0)
            .emit(v: value)
        ";
    let fields = |rx: &mut mpsc::Receiver<Event>| -> Vec<(String, i64)> {
        let mut out = Vec::new();
        while let Ok(e) = rx.try_recv() {
            for field in ["w", "v"] {
                if e.data.contains_key(field) {
                    out.push((field.to_string(), num(&e, field)));
                }
            }
        }
        out.sort();
        out
    };
    let expected: Vec<(String, i64)> = vec![
        ("v".into(), 1),
        ("v".into(), 2),
        ("v".into(), 3),
        ("w".into(), 1),
        ("w".into(), 2),
    ];
    for way in [
        "process",
        "process_shared",
        "process_batch",
        "process_batch_shared",
    ] {
        let (mut engine, mut rx) = engine_with(PROGRAM);
        let events = vec![ev(0, 1), ev(2_000, 2), ev(500, 3)];
        match way {
            "process" => {
                for event in events {
                    engine.process(event).await.expect("process");
                }
            }
            "process_shared" => {
                for event in events {
                    engine
                        .process_shared(std::sync::Arc::new(event))
                        .await
                        .expect("process");
                }
            }
            "process_batch" => engine.process_batch(events).await.expect("process"),
            _ => engine
                .process_batch_shared(events.into_iter().map(std::sync::Arc::new).collect())
                .await
                .expect("process"),
        }
        assert_eq!(fields(&mut rx), expected, "{way}");
        assert_eq!(engine.loss_counters().late_events, 1, "{way}");
    }
}

/// A `.window().aggregate()` without `.watermark()` drops an event whose
/// bin it has already given, and counts it; an event for an open bin does
/// not count. Unpartitioned and partitioned.
#[test]
fn a_window_drops_and_counts_an_event_for_a_bin_it_gave() {
    for partition in ["", ".partition_by(zone)"] {
        let (mut engine, mut rx) = engine_with(&format!(
            r"
            stream W = SensorEvent
                {partition}
                .window(1s)
                .aggregate(n: count(), s: sum(value))
                .emit(n: n, s: s)
            "
        ));
        let ev = |offset_ms: i64, value: i64| ev(offset_ms, value).with_field("zone", "a");
        engine
            .process_batch_sync(vec![ev(0, 1), ev(2_000, 2)])
            .expect("process");
        assert_eq!(drain_n_s(&mut rx), vec![(1, 1)], "{partition}");
        engine
            .process_batch_sync(vec![ev(500, 3)])
            .expect("process");
        assert_eq!(engine.loss_counters().late_events, 1, "{partition}");
        engine
            .process_batch_sync(vec![ev(2_500, 4)])
            .expect("process");
        assert_eq!(engine.loss_counters().late_events, 1, "{partition}");
    }
}

/// A partitioned `.watermark()` window counts, over its keys, an event
/// within the lateness whose window has given its result.
#[test]
fn a_partitioned_watermark_window_counts_a_late_event_it_keeps() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .partition_by(zone)
            .allowed_lateness(2s)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    let ev = |offset_ms: i64, value: i64| ev(offset_ms, value).with_field("zone", "a");
    engine
        .process_batch_sync(vec![ev(0, 1), ev(2_000, 2)])
        .expect("process");
    assert_eq!(drain_n_s(&mut rx), vec![(1, 1)]);
    assert_eq!(engine.loss_counters().late_events, 0);
    // 0.5 s: within the lateness, its window [0 s, 1 s) already given.
    engine
        .process_batch_sync(vec![ev(500, 3)])
        .expect("process");
    assert_eq!(engine.loss_counters().late_events, 1);
}

/// A sliding window of ten slides or more without `.watermark()` keeps
/// every event, two in one slide included, and counts none as late.
#[test]
fn a_sliding_window_without_watermark_counts_no_late_event() {
    let (mut engine, _rx) = engine_with(
        r"
        stream W = SensorEvent
            .window(10s, sliding: 1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    let events = (0..6)
        .flat_map(|i| [ev(i * 1_000, 1), ev(i * 1_000 + 500, 1)])
        .collect();
    engine.process_batch_sync(events).expect("process");
    assert_eq!(engine.loss_counters().late_events, 0);
}

// =============================================================================
// (f) Bounded-stream drain and idle-source heartbeat
// =============================================================================

#[test]
fn final_drain_graduates_open_windows_sync() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 2s)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    engine
        .process_batch_sync(vec![ev(0, 1), ev(500, 2)])
        .expect("process");
    assert_eq!(drain_n_s(&mut rx), Vec::<(i64, i64)>::new());

    engine.flush_final_watermark_sync().expect("drain");
    assert_eq!(
        drain_n_s(&mut rx),
        vec![(2, 3)],
        "end-of-input drain must graduate the still-open window"
    );

    // Idempotent: nothing left to drain.
    engine.flush_final_watermark_sync().expect("drain");
    assert_eq!(drain_n_s(&mut rx), Vec::<(i64, i64)>::new());
}

#[tokio::test]
async fn final_drain_graduates_open_windows_async() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 2s)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    engine
        .process_batch(vec![ev(0, 1), ev(500, 2)])
        .await
        .expect("process");
    assert_eq!(drain_n_s(&mut rx), Vec::<(i64, i64)>::new());

    engine.flush_final_watermark().await.expect("drain");
    assert_eq!(drain_n_s(&mut rx), vec![(2, 3)]);
}

/// An idle-source heartbeat (external watermark advance) must close a
/// stalled window with no further events — the G4 case.
#[tokio::test]
async fn external_heartbeat_closes_stalled_window() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    engine
        .process_batch(vec![ev(0, 1), ev(500, 2)])
        .await
        .expect("process");
    assert_eq!(drain_n_s(&mut rx), Vec::<(i64, i64)>::new());

    engine
        .advance_external_watermark("SensorEvent", BASE_MS + 5_000)
        .await
        .expect("heartbeat");
    assert_eq!(
        drain_n_s(&mut rx),
        vec![(2, 3)],
        "idle-source heartbeat must graduate the stalled window"
    );
}

// =============================================================================
// (g) No double-emit across the arrival/watermark/final-drain drivers
// =============================================================================

#[test]
fn no_double_emit_across_flush_drivers() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    engine
        .process_batch_sync(vec![ev(0, 1), ev(1_000, 2)])
        .expect("process");
    // Redundant explicit flushes must not re-emit (monotonic gate).
    engine.flush_watermark_sync().expect("flush");
    engine.flush_watermark_sync().expect("flush");
    assert_eq!(
        drain_n_s(&mut rx),
        vec![(1, 1)],
        "[0s,1s) emits exactly once"
    );

    engine.flush_final_watermark_sync().expect("drain");
    engine.flush_final_watermark_sync().expect("drain");
    assert_eq!(
        drain_n_s(&mut rx),
        vec![(1, 2)],
        "[1s,2s) emits exactly once"
    );
}

// =============================================================================
// (h) Several sources: a window waits for the sources that feed it
// =============================================================================

fn collect_counts(rx: &mut mpsc::Receiver<Event>, fields: &[&str]) -> Vec<(String, i64)> {
    let mut got: Vec<(String, i64)> = Vec::new();
    while let Ok(e) = rx.try_recv() {
        for field in fields {
            if let Some(v) = e.data.get(*field) {
                got.push((field.to_string(), v.as_int().unwrap_or(-1)));
            }
        }
    }
    got.sort();
    got
}

/// A window closes on the clocks of the sources that feed it. A fast source
/// must not prematurely close a window a slow source still feeds; it no
/// longer holds back a window the slow source does not feed. (The effective
/// watermark used to be the minimum over every watermarked source of the
/// program, so one source that fell behind or went quiet stopped every
/// window from closing.)
#[test]
fn a_window_waits_for_the_sources_that_feed_it_and_no_other() {
    let program = parse(
        r"
        stream A = EvA
            .watermark(out_of_order: 0s)
            .window(1s)
            .aggregate(na: count())
            .emit(na: na)

        stream B = EvB
            .watermark(out_of_order: 0s)
            .window(1s)
            .aggregate(nb: count())
            .emit(nb: nb)

        stream Both = merge(EvA, EvB)
            .watermark(out_of_order: 0s)
            .window(1s)
            .aggregate(nab: count())
            .emit(nab: nab)
        ",
    )
    .expect("parse");
    let (tx, mut rx) = mpsc::channel::<Event>(1000);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let eva = |off: i64| {
        Event::new("EvA")
            .with_field("value", 1i64)
            .with_timestamp(ts(off))
    };
    let evb = |off: i64| {
        Event::new("EvB")
            .with_field("value", 1i64)
            .with_timestamp(ts(off))
    };

    // EvA races ahead to 5s, EvB sits at 0.5s. A is fed by EvA alone: its
    // [0s,1s) window closes. B, and the window fed by both, wait for EvB.
    engine
        .process_batch_sync(vec![evb(500), eva(200), eva(800), eva(5_000)])
        .expect("process");
    assert_eq!(
        collect_counts(&mut rx, &["na", "nb", "nab"]),
        vec![("na".to_string(), 2)],
        "only the window EvB does not feed may close"
    );

    // EvB advances to 2s: B's [0s,1s) window closes, and so does the window
    // fed by both, holding EvB's 0.5s and EvA's 0.2s and 0.8s.
    engine
        .process_batch_sync(vec![evb(2_000)])
        .expect("process");
    assert_eq!(
        collect_counts(&mut rx, &["na", "nb", "nab"]),
        vec![("nab".to_string(), 3), ("nb".to_string(), 1)],
        "EvB's passage closes the windows it feeds"
    );
}

// =============================================================================
// (i) Checkpoint/restore of binned event-time state
// =============================================================================

#[test]
fn checkpoint_restore_mid_window_preserves_event_time_state() {
    let code = r"
        stream W = SensorEvent
            .watermark(out_of_order: 2s)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
    ";
    let (mut engine1, mut rx1) = engine_with(code);
    engine1
        .process_batch_sync(vec![ev(0, 1), ev(1_000, 2)])
        .expect("process");
    assert_eq!(
        drain_n_s(&mut rx1),
        Vec::<(i64, i64)>::new(),
        "nothing graduated yet"
    );

    // Snapshot mid-window, restore into a fresh engine.
    let cp = engine1.create_checkpoint();
    let (mut engine2, mut rx2) = engine_with(code);
    engine2.restore_checkpoint(&cp).expect("restore");

    // Feed the remainder to both engines; outputs must be identical.
    for engine in [&mut engine1, &mut engine2] {
        engine
            .process_batch_sync(vec![ev(3_500, 3)])
            .expect("process");
        engine.flush_final_watermark_sync().expect("drain");
    }
    let out1 = drain_n_s(&mut rx1);
    let out2 = drain_n_s(&mut rx2);
    assert_eq!(out1, out2, "restored engine must emit identically");
    assert_eq!(
        out1,
        vec![(1, 1), (1, 2), (1, 3)],
        "each 1s window holds exactly its own event across the restore"
    );
}

// =============================================================================
// Sliding / session / partitioned event-time variants
// =============================================================================

/// Overlapping 2s windows a slide of 1s apart, from the first event.
#[test]
fn sliding_event_time_windows_overlap_correctly() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .window(2s, sliding: 1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    engine
        .process_batch_sync(vec![ev(500, 1), ev(1_500, 2), ev(3_500, 3)])
        .expect("process");
    // wm=3.5s → [0.5s,2.5s) and [1.5s,3.5s) close. The event at 3.5s is
    // after both: it opens a new series.
    assert_eq!(drain_n_s(&mut rx), vec![(2, 3), (1, 2)]);

    engine.flush_final_watermark_sync().expect("drain");
    // [3.5s,5.5s) holds it; the next window, [4.5s,6.5s), holds nothing.
    assert_eq!(drain_n_s(&mut rx), vec![(1, 3)]);
}

/// Event-time sessions: out-of-order arrivals build the correct session set
/// (the arrival-driven session would mis-split and mis-merge these).
#[test]
fn session_event_time_out_of_order_sessions() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 10s)
            .window(session: 1500ms)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    // Arrival order 0s, 5s, 1s, 3s — event-time sessions with gap 1.5s are
    // {0s,1s}, {3s}, {5s}. out_of_order=10s keeps the watermark behind, so
    // everything graduates on the final drain, in session-start order.
    engine
        .process_batch_sync(vec![ev(0, 1), ev(5_000, 2), ev(1_000, 3), ev(3_000, 4)])
        .expect("process");
    assert_eq!(drain_n_s(&mut rx), Vec::<(i64, i64)>::new());

    engine.flush_final_watermark_sync().expect("drain");
    assert_eq!(
        drain_n_s(&mut rx),
        vec![(2, 4), (1, 4), (1, 2)],
        "sessions must be {{0,1}}, {{3}}, {{5}} regardless of arrival order"
    );
}

/// Event-time sessions close when the watermark passes end+gap, not on the
/// arrival of a later event.
#[test]
fn session_event_time_closes_on_watermark() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 1s)
            .window(session: 2s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    // ts=10s does NOT close session {0,1} on arrival; watermark is 9s which
    // does pass 1s+2s → the session graduates in the same batch's flush.
    engine
        .process_batch_sync(vec![ev(0, 1), ev(1_000, 2)])
        .expect("process");
    assert_eq!(drain_n_s(&mut rx), Vec::<(i64, i64)>::new());

    engine
        .process_batch_sync(vec![ev(10_000, 3)])
        .expect("process");
    assert_eq!(drain_n_s(&mut rx), vec![(2, 3)]);

    engine.flush_final_watermark_sync().expect("drain");
    assert_eq!(drain_n_s(&mut rx), vec![(1, 3)]);
}

/// Partitioned event-time tumbling: per-key windows graduate separately and
/// deterministically (window start, then key).
#[test]
fn partitioned_event_time_windows_graduate_per_key() {
    let program = parse(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .partition_by(dev)
            .window(1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    )
    .expect("parse");
    let (tx, mut rx) = mpsc::channel::<Event>(1000);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let pev = |off: i64, v: i64, dev: &str| {
        Event::new("SensorEvent")
            .with_field("value", v)
            .with_field("dev", varpulis_core::Value::Str(dev.into()))
            .with_timestamp(ts(off))
    };
    // Key "a" gets an out-of-order event: 0.6s arrives after a's 5s.
    engine
        .process_batch_sync(vec![
            pev(0, 1, "a"),
            pev(300, 2, "b"),
            pev(5_000, 99, "a"),
            pev(600, 3, "a"),
        ])
        .expect("process");
    // wm=5s → [0s,1s)×a and [0s,1s)×b graduate after a's 5s, ordered
    // (window, key); a's 0.6s, after it, is late, as one event at a time.
    assert_eq!(
        drain_n_s(&mut rx),
        vec![(1, 1), (1, 2)],
        "per-key windows must graduate separately, keyed by event time"
    );
    assert_eq!(engine.loss_counters().late_events, 1);

    engine.flush_final_watermark_sync().expect("drain");
    assert_eq!(drain_n_s(&mut rx), vec![(1, 99)]);
}

/// Partitioned event-time sessions.
#[test]
fn partitioned_event_time_sessions() {
    let program = parse(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 10s)
            .partition_by(dev)
            .window(session: 1s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    )
    .expect("parse");
    let (tx, mut rx) = mpsc::channel::<Event>(1000);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let pev = |off: i64, v: i64, dev: &str| {
        Event::new("SensorEvent")
            .with_field("value", v)
            .with_field("dev", varpulis_core::Value::Str(dev.into()))
            .with_timestamp(ts(off))
    };
    // a: {0, 0.5}, {3}; b: {0.2} — interleaved arrival, one out-of-order.
    engine
        .process_batch_sync(vec![
            pev(0, 1, "a"),
            pev(200, 2, "b"),
            pev(3_000, 3, "a"),
            pev(500, 4, "a"),
        ])
        .expect("process");
    engine.flush_final_watermark_sync().expect("drain");
    assert_eq!(
        drain_n_s(&mut rx),
        vec![(1, 2), (2, 5), (1, 3)],
        "sessions in the order they close: b@0.2s+1s, a@0.5s+1s, a@3s+1s"
    );
}

/// High-ratio sliding (≥10 slides per window): the windows start at the
/// first event, a slide apart, and only those that hold an event give a
/// result.
#[test]
fn high_ratio_sliding_event_time_grid() {
    let (mut engine, mut rx) = engine_with(
        r"
        stream W = SensorEvent
            .watermark(out_of_order: 0s)
            .window(20s, sliding: 2s)
            .aggregate(n: count(), s: sum(value))
            .emit(n: n, s: s)
        ",
    );
    engine
        .process_batch_sync(vec![ev(1_000, 1), ev(21_000, 2)])
        .expect("process");
    // wm=21s → [1s,21s) closes with the event at 1s. The next window,
    // [3s,23s), would hold only the event at 21s, after every window given:
    // that event opens a new series.
    assert_eq!(drain_n_s(&mut rx), vec![(1, 1)]);

    engine.flush_final_watermark_sync().expect("drain");
    // [21s,41s) holds it (the events are exactly 20s apart, so no half-open
    // 20s window holds both).
    assert_eq!(drain_n_s(&mut rx), vec![(1, 2)]);
}

// =============================================================================
// (j) Property: emissions are order-independent within out_of_order
// =============================================================================

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// For any event set whose arrival displacement is bounded by
    /// `out_of_order`, the final window emissions equal those of the fully
    /// sorted feed — the defining correctness property of event-time
    /// windowing.
    #[test]
    fn emissions_are_arrival_order_independent(
        base in proptest::collection::vec(0i64..10_000, 4..24),
        deltas in proptest::collection::vec(-1_000i64..=1_000, 24),
    ) {
        // Sorted base arrival order, each timestamp perturbed by ±1s: the
        // displacement vs. fully-sorted order is < 2s = out_of_order, so no
        // event is ever late and no window may lose events.
        let mut base = base;
        base.sort_unstable();
        let arrival: Vec<i64> = base
            .iter()
            .zip(&deltas)
            .map(|(b, d)| b + d + 1_000)
            .collect();
        let mut sorted = arrival.clone();
        sorted.sort_unstable();

        let code = r"
            stream W = SensorEvent
                .watermark(out_of_order: 2s)
                .window(1s)
                .aggregate(n: count(), s: sum(value))
                .emit(n: n, s: s)
        ";
        let run = |feed: &[i64]| -> Vec<(i64, i64)> {
            let (mut engine, mut rx) = engine_with(code);
            let events: Vec<Event> = feed.iter().map(|&off| ev(off, off)).collect();
            engine.process_batch_sync(events).expect("process");
            engine.flush_final_watermark_sync().expect("drain");
            drain_n_s(&mut rx)
        };

        prop_assert_eq!(run(&arrival), run(&sorted));
    }
}
