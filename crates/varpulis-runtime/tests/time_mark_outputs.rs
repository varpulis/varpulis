//! An event leaving the engine says whether its time fields gave a usable
//! time: the output channel and a sink receive `@time_unreadable: true` for
//! an event that had none, only then. An event that comes in with that
//! field set to `true` has none either.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::mpsc;
use varpulis_core::event_time::{stamp, EventTime, TIME_UNREADABLE_FIELD};
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;
use varpulis_runtime::sink::{Sink, SinkError};

#[derive(Debug, Default)]
struct Capture(Mutex<Vec<Event>>);

#[async_trait]
impl Sink for Capture {
    fn name(&self) -> &str {
        "capture"
    }

    async fn send(&self, event: &Event) -> Result<(), SinkError> {
        self.0.lock().unwrap().push(event.clone());
        Ok(())
    }

    async fn flush(&self) -> Result<(), SinkError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), SinkError> {
        Ok(())
    }
}

#[tokio::test]
async fn the_output_channel_and_a_sink_get_the_output_field() {
    let program = parse(
        "
connector Out = console()

event Input:
    x: int

stream P = Input
    .where(x > 0)
    .to(Out)
",
    )
    .expect("parse");
    let (tx, mut rx) = mpsc::channel(16);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    let sink = Arc::new(Capture::default());
    engine.inject_sink("Out", sink.clone() as Arc<dyn Sink>);

    // No usable time as the engine reads it; none as another engine read
    // it; and a usable one, with another value in the reserved field.
    let mut unreadable = Event::new("Input").with_field("x", 1i64);
    stamp(&mut unreadable, EventTime::Unreadable);
    let flagged = Event::new("Input")
        .with_field("x", 2i64)
        .with_field(TIME_UNREADABLE_FIELD, true);
    let readable = Event::new("Input")
        .with_field("x", 3i64)
        .with_field(TIME_UNREADABLE_FIELD, "yes");
    engine.process(unreadable).await.unwrap();
    engine.process(flagged).await.unwrap();
    engine.process(readable).await.unwrap();

    let channel = [
        rx.try_recv().expect("an output"),
        rx.try_recv().expect("an output"),
        rx.try_recv().expect("an output"),
    ];
    let sent = sink.0.lock().unwrap().clone();
    assert_eq!(sent.len(), 3);
    for outputs in [&channel[..], &sent[..]] {
        for out in &outputs[..2] {
            assert_eq!(
                out.data.get(TIME_UNREADABLE_FIELD),
                Some(&Value::Bool(true)),
                "{out:?}"
            );
        }
        assert!(
            !outputs[2].data.contains_key(TIME_UNREADABLE_FIELD),
            "{:?}",
            outputs[2]
        );
    }
    assert_eq!(engine.loss_counters().times_unreadable, 2);
}

/// Two event types, each passed on by a stream of its own.
const A_AND_B: &str = "
event A:
    k: str

event B:
    k: str

stream SA = A
    .emit(k: k)

stream SB = B
    .emit(k: k)
";

fn at(rfc3339: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(rfc3339)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

fn read(event_type: &str, k: &str, time: &str) -> Event {
    Event::new(event_type)
        .with_field("k", k)
        .with_timestamp(at(time))
}

fn no_time(event_type: &str, k: &str) -> Event {
    let mut event = Event::new(event_type).with_field("k", k);
    stamp(&mut event, EventTime::Unreadable);
    event
}

/// The time the output of the input `k` was placed at.
fn placed(rx: &mut mpsc::Receiver<Event>, k: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    let mut found = None;
    while let Ok(out) = rx.try_recv() {
        if out.get_str("k") == Some(k) {
            found = Some(out.timestamp);
        }
    }
    found
}

/// Every way into the engine places an event with no usable time at the
/// latest time read of its own type, not at the later time of another.
#[tokio::test]
async fn every_way_in_places_an_unreadable_time_at_its_types_time() {
    let program = parse(A_AND_B).expect("parse");
    let events = || {
        vec![
            read("B", "b", "2026-11-29T10:00:00Z"),
            read("A", "a", "2026-11-29T12:00:00Z"),
            no_time("B", "u"),
        ]
    };
    for way in [
        "process",
        "process_shared",
        "process_batch",
        "process_batch_shared",
        "process_batch_sync",
    ] {
        let (tx, mut rx) = mpsc::channel(16);
        let mut engine = Engine::new(tx);
        engine.load(&program).expect("load");
        match way {
            "process" => {
                for event in events() {
                    engine.process(event).await.unwrap();
                }
            }
            "process_shared" => {
                for event in events() {
                    engine.process_shared(Arc::new(event)).await.unwrap();
                }
            }
            "process_batch" => engine.process_batch(events()).await.unwrap(),
            "process_batch_shared" => engine
                .process_batch_shared(events().into_iter().map(Arc::new).collect())
                .await
                .unwrap(),
            _ => engine.process_batch_sync(events()).unwrap(),
        }
        assert_eq!(
            placed(&mut rx, "u"),
            Some(at("2026-11-29T10:00:00Z")),
            "{way}"
        );
        assert_eq!(engine.loss_counters().times_unreadable, 1, "{way}");
    }
}

/// An event with no usable time moves no clock, on every way in. Placed at
/// another type's later time, it would close its own type's windows there,
/// and its type's next events would come too late for theirs.
#[tokio::test]
async fn every_way_in_files_an_unreadable_time_without_moving_a_clock() {
    let program = parse(
        "
event A:
    k: str

event B:
    k: str

stream SA = A
    .emit(k: k)

stream WB = B
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)
",
    )
    .expect("parse");
    let events = || {
        vec![
            read("A", "a", "2026-11-29T12:00:00Z"),
            // No B read yet: placed at A's 12:00.
            no_time("B", "u"),
            read("B", "b1", "2026-11-29T10:00:00Z"),
            read("B", "b2", "2026-11-29T10:00:30Z"),
            read("B", "b3", "2026-11-29T10:02:00Z"),
        ]
    };
    for way in [
        "process",
        "process_shared",
        "process_batch",
        "process_batch_shared",
        "process_batch_sync",
    ] {
        let (tx, mut rx) = mpsc::channel(16);
        let mut engine = Engine::new(tx);
        engine.load(&program).expect("load");
        match way {
            "process" => {
                for event in events() {
                    engine.process(event).await.unwrap();
                }
            }
            "process_shared" => {
                for event in events() {
                    engine.process_shared(Arc::new(event)).await.unwrap();
                }
            }
            "process_batch" => engine.process_batch(events()).await.unwrap(),
            "process_batch_shared" => engine
                .process_batch_shared(events().into_iter().map(Arc::new).collect())
                .await
                .unwrap(),
            _ => engine.process_batch_sync(events()).unwrap(),
        }
        // B's clock reached 10:02: the minute from 10:00 gave its two
        // events. The B at 12:00 waits for B's clock.
        let mut counts = Vec::new();
        while let Ok(out) = rx.try_recv() {
            if let Some(n) = out.get("n").and_then(Value::as_int) {
                counts.push(n);
            }
        }
        assert_eq!(counts, vec![2], "{way}");
        assert_eq!(engine.loss_counters().late_events, 0, "{way}");
    }
}

/// A type the program no longer reads, after a reload or in a snapshot
/// taken before one, gives it no time: an event of that type stamped
/// hours ahead would set where an event with no usable time goes.
#[test]
fn a_type_the_program_stops_reading_gives_no_time() {
    let only_a = "
event A:
    k: str

event B:
    k: str

stream SA = A
    .emit(k: k)
";
    let (tx, mut rx) = mpsc::channel(16);
    let mut engine = Engine::new(tx);
    engine.load(&parse(A_AND_B).expect("parse")).expect("load");
    engine
        .process_batch_sync(vec![read("B", "b", "2026-11-29T10:00:00Z")])
        .unwrap();
    let snapshot = engine.create_checkpoint();

    // Reloaded.
    engine
        .reload(&parse(only_a).expect("parse"))
        .expect("reload");
    engine
        .process_batch_sync(vec![
            read("B", "late", "2026-11-29T23:00:00Z"),
            no_time("A", "u"),
        ])
        .unwrap();
    assert_eq!(placed(&mut rx, "u"), Some(at("2026-11-29T10:00:00Z")));

    // Restored.
    let (tx, mut rx) = mpsc::channel(16);
    let mut engine = Engine::new(tx);
    engine.load(&parse(only_a).expect("parse")).expect("load");
    engine.restore_checkpoint(&snapshot).unwrap();
    engine
        .process_batch_sync(vec![
            read("B", "late", "2026-11-29T23:00:00Z"),
            no_time("A", "u"),
        ])
        .unwrap();
    assert_eq!(placed(&mut rx, "u"), Some(at("2026-11-29T10:00:00Z")));
}

/// The outputs of `program` over `events`, fed one batch each.
fn outputs(program: &str, events: Vec<Event>) -> Vec<Event> {
    let (tx, mut rx) = mpsc::channel(64);
    let mut engine = Engine::new(tx);
    engine.load(&parse(program).expect("parse")).expect("load");
    for event in events {
        engine.process_batch_sync(vec![event]).unwrap();
    }
    let mut out = Vec::new();
    while let Ok(event) = rx.try_recv() {
        out.push(event);
    }
    out
}

fn marked(event: &Event) -> bool {
    event.data.get(TIME_UNREADABLE_FIELD) == Some(&Value::Bool(true))
}

/// A match is at the latest of the time that completed it and its events'
/// times, so never before an event it holds. A B with no usable time goes
/// at B's time, 10:00, behind the A at 10:00:30 it completes: the match is
/// at 10:00:30, and marked, for its `within` judged the B on a guess.
#[test]
fn a_match_is_never_dated_before_its_events_and_says_it_holds_a_guess() {
    let out = outputs(
        "
event A:
    k: str

event B:
    k: str

stream Pair = A as a -> B as b
    .within(1h)
    .emit(a: a.k, b: b.k)
",
        vec![
            read("B", "b0", "2026-11-29T10:00:00Z"),
            read("A", "x", "2026-11-29T10:00:30Z"),
            no_time("B", "u"),
        ],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].timestamp, at("2026-11-29T10:00:30Z"), "{out:?}");
    assert!(marked(&out[0]), "{out:?}");
}

/// An absence started by an event with no usable time is judged on the
/// time that event was given: the alert says so.
#[test]
fn an_absence_on_a_guessed_time_is_marked() {
    let program = "
event A:
    k: str

event B:
    k: str

pattern Unanswered =
    A as a
    -> NOT B where k == a.k
    within 30m
    partition by k

stream Alerts = Unanswered
    .emit(a: a.k)
";
    let events = |first: Event| {
        vec![
            read("B", "p", "2026-11-29T10:00:00Z"),
            read("A", "a0", "2026-11-29T10:01:00Z"),
            first,
            read("B", "q", "2026-11-29T10:45:00Z"),
            read("A", "a1", "2026-11-29T10:45:00Z"),
        ]
    };
    let out = outputs(program, events(no_time("A", "au")));
    let alert = |out: &[Event], k: &str| out.iter().find(|e| e.get_str("a") == Some(k)).cloned();
    let guessed = alert(&out, "au").expect("the absence of the unreadable A");
    assert!(marked(&guessed), "{out:?}");
    let read_one = alert(&out, "a0").expect("the absence of the A at 10:01");
    assert!(!marked(&read_one), "{out:?}");
}
