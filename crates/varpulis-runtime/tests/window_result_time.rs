//! The time a window's result carries, on the asynchronous engine: each
//! close path dates the result of an `.aggregate()` over a time window at
//! the window's last instant, as a `Program` does (varpulis-engine's
//! `window_close.rs`), and a join below two partitioned windows drops
//! nothing as late while its input runs.

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_parser::parse;
use varpulis_runtime::{Engine, Event};

/// A second, in nanoseconds.
const S_NS: i64 = 1_000_000_000;

fn engine_with(code: &str) -> (Engine, mpsc::Receiver<Event>) {
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel::<Event>(4096);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    (engine, rx)
}

fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(secs, 0).unwrap()
}

fn text(event: &Event, field: &str) -> String {
    match event.data.get(field) {
        Some(varpulis_core::Value::Str(s)) => s.to_string(),
        other => panic!("{field}: {other:?}"),
    }
}

/// What came out: each result as `(stream, its key, nanoseconds)`, sorted.
fn keyed(rx: &mut mpsc::Receiver<Event>) -> Vec<(String, String, i64)> {
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        let ns = e.timestamp.timestamp_nanos_opt().unwrap();
        out.push((e.event_type.to_string(), text(&e, "u"), ns));
    }
    out.sort();
    out
}

/// varpulis-engine's `CLOSE_PATHS`: a minute per key, and a session of a
/// minute per key.
const CLOSE_PATHS: &str = "stream T = A.partition_by(u).window(1m)\n    \
    .aggregate(n: count())\n    .emit(u: u, n: n)\n\
    stream S = A.partition_by(u).window(session: 1m)\n    \
    .aggregate(n: count())\n    .emit(u: u, n: n)\n";

fn a(u: &str, secs: i64) -> Event {
    Event::new("A").with_field("u", u).with_timestamp(at(secs))
}

/// Every close path of the asynchronous engine dates a result at its
/// window's last instant, as a `Program` does: the clock the input moves,
/// the end of the input, and the sweep of a live host, which closes the
/// sessions the wall clock has expired.
#[tokio::test]
async fn every_close_path_of_the_engine_dates_a_result_at_its_last_instant() {
    let give = |stream: &str, u: &str, ns: i64| (stream.to_string(), u.to_string(), ns);
    let minutes = [give("T", "a", 60 * S_NS - 1), give("T", "b", 80 * S_NS - 1)];
    let sessions = [give("S", "a", 100 * S_NS), give("S", "b", 80 * S_NS)];
    let all: Vec<_> = sessions.iter().chain(&minutes).cloned().collect();
    let started = || [a("a", 0), a("b", 20), a("a", 40)];

    let (mut engine, mut rx) = engine_with(CLOSE_PATHS);
    for event in started() {
        engine.process(event).await.unwrap();
    }
    assert!(keyed(&mut rx).is_empty());
    engine.process(a("c", 1000)).await.unwrap();
    assert_eq!(keyed(&mut rx), all, "the clock");

    let (mut engine, mut rx) = engine_with(CLOSE_PATHS);
    engine.process_batch(started().to_vec()).await.unwrap();
    engine.flush_end_of_input().await.unwrap();
    assert_eq!(keyed(&mut rx), all, "the end of the input");

    let (mut engine, mut rx) = engine_with(CLOSE_PATHS);
    for event in started() {
        engine.process(event).await.unwrap();
    }
    engine.flush_expired_sessions().await.unwrap();
    assert_eq!(keyed(&mut rx), sessions, "the sweep");
}

/// The sweep dates a session whose events a `.where()` drops at its last
/// instant, also when the one event left is early in it, and a session
/// with no event left gives nothing: no result carries the wall clock.
#[tokio::test]
async fn the_sweep_dates_a_filtered_session_at_its_last_instant_or_gives_nothing() {
    let (mut engine, mut rx) = engine_with(
        "stream W = A.partition_by(u).window(session: 30s).where(x > 100)\n    \
         .aggregate(n: count())\n    .emit(u: u, n: n)\n",
    );
    for (u, secs, x) in [("a", 0, 1), ("a", 20, 200), ("b", 10, 1)] {
        let event = a(u, secs).with_field("x", x);
        engine.process(event).await.unwrap();
    }
    engine.flush_expired_sessions().await.unwrap();
    assert_eq!(
        keyed(&mut rx),
        [("W".to_string(), "a".to_string(), 50 * S_NS)]
    );
}

/// The hvac shape: a join below two partitioned windows, each zone's
/// temperatures and humidities 10 s apart, fed one event at a time in time
/// order for 20 minutes. Each window's result carries its last instant,
/// which the clock has just passed, so the join drops nothing as late
/// while the input runs, and pairs the 5-minute windows of each zone that
/// have closed. The end of the input closes the last window of each zone.
#[tokio::test]
async fn a_join_below_two_partitioned_windows_drops_nothing_while_the_input_runs() {
    let (mut engine, mut rx) = engine_with(
        "stream Temps = Temp.partition_by(zone).window(5m)\n    \
         .aggregate(zone: last(zone), t: avg(value), n: count())\n\
         stream Hums = Hum.partition_by(zone).window(5m)\n    \
         .aggregate(zone: last(zone), h: avg(value), n: count())\n\
         stream Comfort = join(Temps, Hums)\n    .on(Temps.zone == Hums.zone)\n    \
         .window(1m)\n    \
         .emit(zone: Temps.zone, t: Temps.t, h: Hums.h, tn: Temps.n, hn: Hums.n)\n",
    );
    let reading = |ty: &str, zone: &str, secs: i64, value: i64| {
        Event::new(ty)
            .with_field("zone", zone)
            .with_field("value", value as f64)
            .with_timestamp(at(secs))
    };
    for minute in 0..20 {
        for (zone, offset) in [("a", 0), ("b", 20), ("c", 40)] {
            let secs = minute * 60 + offset;
            engine
                .process(reading("Temp", zone, secs, minute))
                .await
                .unwrap();
            engine
                .process(reading("Hum", zone, secs + 10, minute))
                .await
                .unwrap();
        }
    }
    assert_eq!(engine.loss_counters().late_events, 0);
    let pairs = |rx: &mut mpsc::Receiver<Event>| {
        let mut out = Vec::new();
        while let Ok(e) = rx.try_recv() {
            if &*e.event_type == "Comfort" {
                let avg = |field: &str| match e.data.get(field) {
                    Some(varpulis_core::Value::Float(f)) => *f,
                    other => panic!("{field}: {other:?}"),
                };
                out.push(format!(
                    "{} {} {} {}",
                    e.timestamp.timestamp_nanos_opt().unwrap() / S_NS,
                    text(&e, "zone"),
                    avg("t"),
                    avg("h"),
                ));
            }
        }
        out
    };
    // Each pair comes once its humidity window closes, 10 s after its
    // temperature window, and carries that window's last instant; the
    // averages are of minutes 0 to 4, 5 to 9 and 10 to 14.
    assert_eq!(
        pairs(&mut rx),
        [
            "309 a 2 2",
            "329 b 2 2",
            "349 c 2 2",
            "609 a 7 7",
            "629 b 7 7",
            "649 c 7 7",
            "909 a 12 12",
            "929 b 12 12",
            "949 c 12 12",
        ]
    );
    engine.flush_end_of_input().await.unwrap();
    assert_eq!(
        pairs(&mut rx),
        ["1209 a 17 17", "1229 b 17 17", "1249 c 17 17"]
    );
    assert_eq!(engine.loss_counters().late_events, 0);
}
