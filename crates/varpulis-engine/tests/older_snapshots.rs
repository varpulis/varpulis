//! A snapshot written before the snapshot kept where an event with no
//! usable time goes. Restored, it takes those times from its source clocks,
//! and the run goes on as the run that never stopped, save for a type whose
//! events all came too late before the snapshot (see the test).
//!
//! The snapshots in `fixtures/snapshots_without_placement_times.txt` were
//! written by `Program::snapshot` at 87bf2462, from the programs below, after
//! 0 to 4 events of [`feed`], in a build of `varpulis-engine` alone.

use varpulis_engine::{CompileOptions, Program, TimerClock};

/// The programs the snapshots were taken from: name, source, and whether
/// the timers run on event time.
const PROGRAMS: [(&str, &str, bool); 5] = [
    (
        "pairs",
        "
event A:
    k: str

event B:
    k: str

stream S = A
    .emit(k: k)

stream T = B
    .emit(k: k)

stream Pair = A as first -> A as second
    .within(1h)
    .emit(a: first.k, b: second.k)
",
        false,
    ),
    (
        "watermark",
        "
event A:
    k: str

event B:
    k: str

stream G = B
    .watermark(out_of_order: 0s)
    .allowed_lateness(0s)
    .emit(k: k)

stream SA = A
    .emit(k: k)
",
        false,
    ),
    (
        "window",
        "
event A:
    k: str

event B:
    k: str

stream WB = B
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

stream SA = A
    .emit(k: k)
",
        false,
    ),
    (
        "timer",
        "
event A:
    k: str

event B:
    k: str

stream S = A
    .emit(k: k)

stream WA = A
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

stream Beat = timer(30s)
    .emit(kind: \"beat\")
",
        true,
    ),
    (
        "absence",
        "
event A:
    k: str

event B:
    k: str

stream PW = B
    .partition_by(k)
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

pattern Unanswered =
    A as a
    -> NOT B where k == a.k
    within 30m
    partition by k

stream Alerts = Unanswered
    .emit(a: a.k)
",
        false,
    ),
];

fn compile(source: &str, event_time: bool) -> Program {
    let options = if event_time {
        CompileOptions::new().timer_clock(TimerClock::EventTime)
    } else {
        CompileOptions::new()
    };
    Program::compile_with(source, &options).unwrap_or_else(|e| panic!("{e}"))
}

fn at(h: u32, m: u32, s: u32, k: &str) -> String {
    format!(r#"{{"@timestamp": "2026-11-29T{h:02}:{m:02}:{s:02}Z", "k": "{k}"}}"#)
}

fn no_time(k: &str) -> String {
    format!(r#"{{"k": "{k}", "timestamp": "yesterday"}}"#)
}

/// Every event of the first four has a usable time; after them, an event
/// with none comes for each type the snapshots had read.
fn feed() -> Vec<(&'static str, String)> {
    vec![
        ("A", at(10, 0, 1, "x")),
        ("B", at(10, 0, 0, "p")),
        ("A", at(12, 0, 0, "a")),
        ("B", at(10, 0, 30, "p")),
        ("B", no_time("p")),
        ("B", at(10, 0, 40, "p")),
        ("A", no_time("au")),
        ("A", at(12, 0, 20, "a2")),
        ("B", no_time("p")),
        ("B", at(10, 45, 0, "q")),
    ]
}

type Out = Vec<(String, String, serde_json::Value)>;

/// What `events` give, one list per event, then the end of the input.
fn run(program: &mut Program, events: &[(&str, String)]) -> Vec<Out> {
    let out = |emits: Vec<varpulis_engine::Emit>| -> Out {
        emits
            .into_iter()
            .map(|e| {
                (
                    e.stream.clone(),
                    e.event.timestamp.to_rfc3339(),
                    e.to_json(),
                )
            })
            .collect()
    };
    let mut lists: Vec<Out> = events
        .iter()
        .map(|(event_type, json)| out(program.feed_json(event_type, json.as_bytes()).unwrap()))
        .collect();
    lists.push(out(program.end_of_input().unwrap()));
    lists
}

/// Before the fallback on the source clocks, the first event with no usable
/// time of each type went at another type's time or at its arrival: a pair
/// was lost, an event was dropped as late, a window was split, and an
/// absence fired that should not have.
///
/// One snapshot cannot give it. The build that wrote `watermark`'s judged
/// lateness on one watermark for every stream: both B events before the
/// fourth came too late there, behind A's time, and no clock read them, so
/// that snapshot keeps no time of B. B's next event with no usable time
/// then goes at A's 12:00, where the run that never stopped puts it at B's
/// 10:00:30. `G` reads it at both times: it judges lateness on B's clock
/// alone (H23).
///
/// The window streams are compared in every build: with `varpulis-runtime`'s
/// `arrow` feature a snapshot kept no tumbling window (the audit's H26), and
/// they were left out there.
#[test]
fn a_snapshot_written_before_resumes_as_the_run_that_never_stopped() {
    let fixture = include_str!("fixtures/snapshots_without_placement_times.txt");
    let events = feed();
    let mut restored_count = 0;
    let mut differ = Vec::new();
    for line in fixture
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let mut fields = line.splitn(3, ' ');
        let name = fields.next().unwrap();
        let cut: usize = fields.next().unwrap().parse().unwrap();
        let snapshot = fields.next().unwrap();
        let (_, source, event_time) = PROGRAMS
            .iter()
            .find(|(program, ..)| *program == name)
            .unwrap_or_else(|| panic!("no program {name}"));

        let whole = run(&mut compile(source, *event_time), &events);
        let mut restored = compile(source, *event_time);
        restored.restore(snapshot.as_bytes()).unwrap();
        let mut resumed = run(&mut restored, &events[cut..]);
        let mut expected = whole[cut..].to_vec();
        if (name, cut) == ("watermark", 4) {
            let at = |out: &Out| {
                out.iter()
                    .map(|(stream, at, _)| format!("{stream} {at}"))
                    .collect::<Vec<_>>()
            };
            assert_eq!(at(&expected[0]), ["G 2026-11-29T10:00:30+00:00"]);
            assert_eq!(at(&resumed[0]), ["G 2026-11-29T12:00:00+00:00"]);
            expected[0].clear();
            resumed[0].clear();
        }
        if name == "absence" && cut >= 3 {
            // The build that wrote the snapshots completed an absence on the
            // first clock of the pattern's types past its deadline: A's
            // 12:00, the third event. The snapshot holds no run for `x`
            // after it, and the alert this build raises on B's clock, at
            // 10:45, was raised there before the snapshot.
            let before = expected.iter().flatten().count();
            for out in &mut expected {
                out.retain(|(stream, at, _)| {
                    (stream.as_str(), at.as_str()) != ("Alerts", "2026-11-29T10:30:01+00:00")
                });
            }
            assert_eq!(expected.iter().flatten().count(), before - 1, "{whole:?}");
        }
        if resumed != expected {
            differ.push(format!(
                "{name} after {cut} events:\n  resumed {resumed:?}\n  whole   {expected:?}"
            ));
        }
        restored_count += 1;
    }
    assert_eq!(restored_count, 25);
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}
