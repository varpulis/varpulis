//! A snapshot written before the snapshot kept where an event with no
//! usable time goes. Restored, it takes those times from its source clocks,
//! and the run goes on as the run that never stopped, save for a type whose
//! events all came too late before the snapshot (see the test).
//!
//! The snapshots in `fixtures/snapshots_without_placement_times.txt` were
//! written by `Program::snapshot` at 87bf2462, from the programs below, after
//! 0 to 4 events of [`feed`], in a build of `varpulis-engine` alone.
//!
//! Then snapshots that hold the events of a step by the name of the stream it
//! reads them through ([`OVER_A_FILTER`]), some that give a session window per
//! key no clock ([`SESSIONS`]), and some whose runs hold events of a closure
//! that a `.where()` refuses ([`JUDGED`]).

use varpulis_engine::{CompileOptions, Program, TimerClock};
use varpulis_runtime::codec::deserialize;
use varpulis_runtime::persistence::EngineCheckpoint;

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

/// The snapshot of `program` as JSON, whatever codec wrote it.
fn read(program: &Program) -> serde_json::Value {
    let checkpoint: EngineCheckpoint = deserialize(&program.snapshot().unwrap()).unwrap();
    serde_json::to_value(&checkpoint).unwrap()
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

/// Rules over `F`, a stream that only filters, beside where the snapshots of
/// `fixtures/snapshots_of_steps_over_a_filter_at_589425e7.txt` were taken.
const OVER_A_FILTER: [(&str, &str); 2] = [
    (
        "and",
        "
pattern Waits = (A as a and F where v > a.v as b) within 1h
stream W = Waits
    .emit(a: a.n, b: b.n, of: b.event_type)
pattern Ten = (A as a and F as b) -> C as c within 10s
stream T = Ten
    .emit(a: a.n, b: b.n, of: b.event_type)
pattern Eight = (A as a and F as b) -> C as c within 8s
stream E = Eight
    .emit(a: a.n, b: b.n, of: b.event_type)
",
    ),
    (
        "then",
        "
stream Closure = A as a -> all F as b -> C as c
    .within(1h)
    .longest()
    .emit(n: count(b), b: first(b).n, of: first(b).event_type)
pattern Rise = all F.increasing(v) as b -> C as c within 1h
stream Trend = Rise
    .emit(n: count(b), b: first(b).n, of: first(b).event_type)
",
    ),
];

/// `F` as one stream or as two, below the rules or above them.
fn over_a_filter(name: &str) -> String {
    let (rules, place) = name.split_once('.').unwrap();
    let mut over = OVER_A_FILTER.iter();
    let (_, rules) = over.find(|(n, _)| *n == rules).unwrap();
    match place {
        "below" => format!("{rules}stream F = B.where(v > 0)\n"),
        _ => format!("stream G = B.where(v > 0)\nstream F = G.where(v < 100)\n{rules}"),
    }
}

/// `(type, second, v)`: the `A` comes after a `B` that it is before.
const FED_OVER_A_FILTER: [(&str, i64, i64); 5] = [
    ("B", 5, 7),
    ("A", 2, 1),
    ("B", 6, 0),
    ("B", 7, 8),
    ("C", 11, 0),
];

/// The snapshots of [`OVER_A_FILTER`], each with its program and with what
/// the program gives from there on when it does not stop.
fn snapshots_over_a_filter() -> Vec<(&'static str, usize, &'static str, Vec<Out>)> {
    let events = events_over_a_filter();
    let fixture = include_str!("fixtures/snapshots_of_steps_over_a_filter_at_589425e7.txt");
    let snapshots = snapshots_in(fixture).map(|(name, cut, snapshot)| {
        let whole = run(&mut compile(&over_a_filter(name), false), &events);
        (name, cut, snapshot, whole[cut..].to_vec())
    });
    snapshots.collect()
}

/// The lines of a fixture: the name of a program, how many events it read, and
/// its snapshot then.
fn snapshots_in(fixture: &str) -> impl Iterator<Item = (&str, usize, &str)> {
    let lines = fixture.lines().filter(|line| !line.starts_with('#'));
    lines.map(|line| {
        let [name, cut, snapshot] = line.splitn(3, ' ').collect::<Vec<_>>()[..] else {
            panic!("{line}");
        };
        (name, cut.parse().unwrap(), snapshot)
    })
}

fn events_over_a_filter() -> Vec<(&'static str, String)> {
    let event = |(n, (ty, at, v))| {
        let at = 1_764_583_200_000_i64 + 1000 * at;
        let json = serde_json::json!({"timestamp": at, "n": n, "v": v});
        (ty, json.to_string())
    };
    (1..).zip(FED_OVER_A_FILTER).map(event).collect()
}

/// A snapshot may hold the event of a step by the name of the stream that the
/// step reads it through. It is the event of that stream's source, as one that
/// the step takes here, wherever the run holds it: one that waits in an `and`
/// is taken when its sibling comes, and each says the type of the source.
///
/// The engine that wrote these held nothing for the operands of an `and`. The run that
/// it opened with a `B` takes the `A` that comes behind it, as there; the run of that
/// `A` finds no `B` held, and goes on to the next.
#[test]
fn an_event_held_by_the_name_of_its_filter_is_one_of_the_source() {
    let events = events_over_a_filter();
    let mut given = Vec::new();
    for (name, cut, snapshot, whole) in snapshots_over_a_filter() {
        assert!(snapshot.contains(r#""event_type":"F""#), "{name} {cut}");
        let mut restored = compile(&over_a_filter(name), false);
        restored.restore(snapshot.as_bytes()).unwrap();
        let mut resumed = run(&mut restored, &events[cut..]);
        if name.starts_with("and.") {
            let of_the_next = |(_, _, event): &mut (_, _, serde_json::Value)| event["b"] == 4;
            let more = resumed
                .iter_mut()
                .flat_map(|of| of.extract_if(.., of_the_next));
            let more: Vec<_> = more.map(|(of, ..)| of).collect();
            // The `B` that it goes on to is the fourth event.
            assert_eq!(more, if cut < 4 { &["W", "T"][..] } else { &["T"] });
        }
        assert_eq!(resumed, whole, "{name} after {cut} events");
        given.extend(resumed.into_iter().flatten());
    }
    for stream in ["W", "T", "Closure", "Trend"] {
        let of = given.iter().filter(|(of, ..)| of == stream);
        let types: Vec<_> = of.map(|(_, _, event)| &event["of"]).collect();
        assert!(
            !types.is_empty() && types.iter().all(|t| *t == "B"),
            "{stream}: {types:?}"
        );
    }
    assert!(given.iter().all(|(stream, ..)| stream != "E"), "{given:?}");
}

/// A run of v0.11.0 has no date. One that an `and` opened starts at the
/// earliest event it took, the `A` at 2 s, though it holds the `B` that came
/// first by the name of the stream: when the `C` comes at 11 s, `Ten` gives its
/// match, and `Eight` is over. A run still in its `and` does not say there
/// which operands took its events, and gives none.
#[test]
fn a_run_of_v0_11_0_starts_at_the_earliest_event_of_an_and_over_a_filter() {
    let of_v0_11_0: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/v0.11.0/sequence.4.json")).unwrap();
    let states = of_v0_11_0["sase_states"].as_object().unwrap();
    let pattern = states.values().next().unwrap();
    let run_of_it = pattern["active_runs"][0].as_object().unwrap();
    let events = events_over_a_filter();
    let mut restored_count = 0;
    let snapshots = snapshots_over_a_filter().into_iter();
    for (name, cut, snapshot, _) in
        snapshots.filter(|(name, cut, ..)| name.starts_with("and.") && *cut == 2)
    {
        let mut snapshot: serde_json::Value = serde_json::from_str(snapshot).unwrap();
        let top = snapshot.as_object_mut().unwrap();
        top.retain(|key, _| of_v0_11_0.get(key).is_some());
        for pattern_here in top["sase_states"].as_object_mut().unwrap().values_mut() {
            let kept = pattern_here.as_object_mut().unwrap();
            kept.retain(|key, _| pattern.get(key).is_some());
            for run in kept["active_runs"].as_array_mut().unwrap() {
                let run = run.as_object_mut().unwrap();
                run.retain(|key, _| run_of_it.contains_key(key));
                for date in ["event_time_started_at_ms", "event_time_deadline_ms"] {
                    run[date] = serde_json::Value::Null;
                }
            }
        }
        let mut restored = compile(&over_a_filter(name), false);
        restored.restore(snapshot.to_string().as_bytes()).unwrap();
        let given = run(&mut restored, &events[cut..]).into_iter().flatten();
        let given: Vec<_> = given
            .map(|(stream, at, event)| (stream, at, event["a"].clone(), event["b"].clone()))
            .collect();
        let at = "2025-12-01T10:00:11+00:00".to_string();
        assert_eq!(given, [("T".to_string(), at, 2.into(), 1.into())], "{name}");
        restored_count += 1;
    }
    assert_eq!(restored_count, 2);
}

/// A session window per key, in a stream that reads its events at once and in
/// one that takes turns with the window above it, and how many events its first
/// session holds: `fixtures/session_windows_at_1cb201b6.txt` has their
/// snapshots.
const SESSIONS: [(&str, &str, i64); 2] = [
    (
        "at_once",
        "
stream S = A
    .partition_by(k)
    .window(session: 5m)
    .aggregate(k: last(k), n: count())
    .emit(k: k, n: n)
",
        3,
    ),
    (
        "in_turns",
        "
stream Ten = B
    .partition_by(k)
    .window(10s)
    .aggregate(k: last(k), n: count())
    .emit(k: k, n: n)
stream S = merge(Ten, A)
    .partition_by(k)
    .window(session: 5m)
    .aggregate(k: last(k), n: count())
    .emit(k: k, n: n)
",
        5,
    ),
];

/// A session window per key that a snapshot gives no clock goes on at the clocks
/// of its types. An event of another key, an hour behind them, comes too late:
/// it opens no session, as in the program that did not stop.
#[test]
fn a_session_window_restored_without_a_clock_goes_on_at_those_of_its_types() {
    let fed = [
        ("B", at(10, 0, 0, "x")),
        ("A", at(10, 0, 1, "x")),
        ("B", at(10, 1, 0, "x")),
        ("A", at(10, 1, 0, "x")),
        ("A", at(9, 0, 0, "y")),
        ("A", at(10, 2, 0, "x")),
        ("B", at(10, 30, 0, "x")),
        ("A", at(10, 30, 0, "x")),
    ];
    let fixture = include_str!("fixtures/session_windows_at_1cb201b6.txt");
    let snapshots: Vec<_> = snapshots_in(fixture).collect();
    assert_eq!(snapshots.len(), SESSIONS.len());
    for ((name, source, held), (of, cut, snapshot)) in SESSIONS.iter().zip(snapshots) {
        assert_eq!(*name, of);
        assert!(!snapshot.contains("clock_ms"), "{name}");
        let whole = run(&mut compile(source, false), &fed);
        // And one of this version, of a window that it has given none yet.
        let mut own = compile(source, false);
        for (event_type, event) in &fed[..cut] {
            own.feed_json(event_type, event.as_bytes()).unwrap();
        }
        let mut own = read(&own);
        let window = &mut own["window_states"]["S"];
        assert!(window["shape"].is_string() && window["clock_ms"].is_i64());
        window["clock_ms"] = serde_json::Value::Null;
        window["clock_ns"] = serde_json::Value::Null;
        for snapshot in [snapshot.to_owned(), own.to_string()] {
            let mut restored = compile(source, false);
            restored.restore(snapshot.as_bytes()).unwrap();
            let resumed = run(&mut restored, &fed[cut..]);
            assert_eq!(resumed, whole[cut..], "{name}");
            let sessions = resumed.iter().flatten().filter(|(of, ..)| of == "S");
            let mut sessions = sessions.map(|(.., s)| (s["k"].as_str(), s["n"].as_i64()));
            assert_eq!(sessions.next(), Some((Some("x"), Some(*held))), "{name}");
            assert!(sessions.all(|(key, _)| key == Some("x")), "{name}");
        }
    }
}

/// So does a session window that the snapshot does not have, its stream being
/// one that was added since.
#[test]
fn a_session_window_added_since_the_snapshot_starts_at_the_clocks_of_its_types() {
    let before = "stream T = A\n    .emit(k: k)\n";
    let mut program = compile(before, false);
    let (event_type, event) = ("A", at(10, 0, 0, "x"));
    program.feed_json(event_type, event.as_bytes()).unwrap();
    let snapshot = program.snapshot().unwrap();

    let mut restored = compile(&format!("{before}{}", SESSIONS[0].1), false);
    restored.restore(&snapshot).unwrap();
    let fed = [
        ("A", at(9, 0, 0, "y")),
        ("A", at(10, 1, 0, "x")),
        ("A", at(10, 20, 0, "x")),
    ];
    let given = run(&mut restored, &fed).into_iter().map(|out| {
        let sessions = out.into_iter().filter(|(of, ..)| of == "S");
        sessions.map(|(.., s)| (s["k"].clone(), s["n"].clone()))
    });
    let given: Vec<Vec<_>> = given.map(Iterator::collect).collect();
    let one = || vec![("x".into(), 1.into())];
    assert_eq!(given, [vec![], vec![], one(), one()]);
}

/// Three patterns with a closure right before an absence, beside a sequence and
/// a window: `fixtures/closures_before_an_absence_at_1cb201b6.txt` has their
/// snapshots, one where the absence is over, and one where the step after it has
/// its event too.
const CLOSURES: &str = "
pattern Alone = all A as a -> NOT B within 10s
pattern Silent = A as a -> all D as d -> NOT B within 10s
pattern Between = all A as a -> NOT B -> C as c within 10s partition by k

stream Ends = Alone
    .emit(n: count(a))
stream After = Silent
    .emit(n: count(d))
stream Then = Between
    .emit(n: count(a))
stream Beside = A as a -> C as c
    .within(10s)
    .emit(n: match_count)
stream Three = A
    .window(3)
    .aggregate(n: count())
    .emit(n: n)
";

/// A run can hold the first event that a closure right before an absence did not
/// take: it is over, as one that was cancelled is. What the snapshot holds
/// beside it goes on, and so do the runs of the same patterns that are at their
/// closure.
#[test]
fn a_run_past_a_closure_before_an_absence_is_over() {
    let fed = [
        ("A", 0),
        ("A", 1),
        ("D", 2),
        ("B", 3),
        ("C", 4),
        ("A", 5),
        ("C", 6),
        ("D", 7),
        ("B", 30),
        ("A", 31),
    ];
    let fed = fed.map(|(event_type, second)| (event_type, at(10, 0, second, "x")));
    let mut never = compile(CLOSURES, false);
    let whole = run(&mut never, &fed);
    let last = whole[7..].iter().flatten().map(|(of, ..)| of.as_str());
    assert_eq!(last.collect::<Vec<_>>(), ["Ends", "After"]);
    let own = read(&never);

    let fixture = include_str!("fixtures/closures_before_an_absence_at_1cb201b6.txt");
    let mut cuts = Vec::new();
    for (_, cut, snapshot) in snapshots_in(fixture) {
        let mut restored = compile(CLOSURES, false);
        restored.restore(snapshot.as_bytes()).unwrap();
        let resumed = run(&mut restored, &fed[cut..]);
        assert_eq!(resumed, whole[cut..], "after {cut} events");
        cuts.push(cut);

        // No run is so in a snapshot that says how its patterns are built.
        let mut said: serde_json::Value = serde_json::from_str(snapshot).unwrap();
        for (name, pattern) in said["sase_states"].as_object_mut().unwrap() {
            pattern["layout"] = own["sase_states"][name]["layout"].clone();
            assert!(pattern["layout"].is_u64(), "{name}");
        }
        let refused = compile(CLOSURES, false).restore(said.to_string().as_bytes());
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("a match that had begun has no place in it"));
    }
    assert_eq!(cuts, [4, 7]);
}

/// The programs whose snapshots are in `fixtures/closures_judged_at_v0.11.0.txt`, and
/// in that of 1cb201b6. Their `.where()` says which events of the closure wait, and for
/// what. Where the snapshots were written it filtered the matches, and the runs hold
/// every event.
const JUDGED: [(&str, &str); 2] = [
    (
        "closure",
        "
stream S = Login as l -> all Purchase as p -> Refund as r
    .within(1h)
    .where(p.amount > 100)
    .emit(order: p.order)
",
    ),
    (
        "step",
        "
stream S = Login as l -> all Purchase as p -> Refund as r -> Logout
    .within(1h)
    .where(r.order == p.order)
    .emit(order: p.order)
",
    ),
];

/// A run that an older snapshot holds is judged event by event: those that fail the
/// condition wait no more, in the closure and past the step that reads them. The run
/// goes on as the one that never stopped, and gives no match for them.
#[test]
fn the_events_of_a_closure_that_an_older_snapshot_holds_are_judged() {
    let declared = ["Login", "Purchase", "Refund", "Logout"]
        .map(|ty| format!("event {ty}:\n    order: str\n    amount: int\n"));
    let fed = [
        ("Login", r#""order": "", "amount": 0"#),
        ("Purchase", r#""order": "o1", "amount": 50"#),
        ("Purchase", r#""order": "o2", "amount": 500"#),
        ("Refund", r#""order": "o2", "amount": 0"#),
        ("Logout", r#""order": "", "amount": 0"#),
    ];
    let events: Vec<(&str, String)> = (1..)
        .zip(fed)
        .map(|(n, (ty, fields))| {
            let at = 1_764_583_200_000_i64 + 1000 * n;
            (ty, format!(r#"{{"timestamp": {at}, {fields}}}"#))
        })
        .collect();
    let fixtures = [
        include_str!("fixtures/closures_judged_at_v0.11.0.txt"),
        include_str!("fixtures/closures_judged_at_1cb201b6.txt"),
    ];
    for (name, cut, snapshot) in fixtures.into_iter().flat_map(snapshots_in) {
        let (_, vpl) = JUDGED.iter().find(|(known, _)| *known == name).unwrap();
        let vpl = format!("{}{vpl}", declared.concat());
        let whole = run(&mut compile(&vpl, false), &events);
        let mut restored = compile(&vpl, false);
        restored.restore(snapshot.as_bytes()).unwrap();
        let resumed = run(&mut restored, &events[cut..]);
        assert_eq!(resumed, whole[cut..], "{name} after {cut} events");
        let orders = resumed.iter().flatten().map(|(.., e)| &e["order"]);
        assert_eq!(
            orders.collect::<Vec<_>>(),
            ["o2"],
            "{name} after {cut} events"
        );
    }
    assert_eq!(
        fixtures.map(|fixture| snapshots_in(fixture).count()),
        [4, 4]
    );
}
