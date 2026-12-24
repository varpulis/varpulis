//! Snapshots that Varpulis v0.11.0 wrote, in JSON and in MessagePack,
//! restore and go on.
//!
//! `fixtures/v0.11.0` holds them, with the programs, the events and the
//! code that wrote them (`write_at_v0.11.0.rs`): `<program>.<n>.json` and
//! `<program>.<n>.msgpack` after the first n events of `events.txt`, or of
//! `<program>.events.txt` for a program fed events of its own, and
//! `layout.*`, a checkpoint with each part a checkpoint of v0.11.0 has, its
//! runs with every field set. v0.11.0 runs every pattern on processing
//! time, and its snapshot holds no deadline of a run: on event time, a run
//! it wrote restores with the start, the deadline and the `within` of a run
//! that read the same events. Processing time is in
//! `snapshots_of_v0_11_0_on_processing_time.rs`.
//!
//! A build without `varpulis-runtime/binary-codec` restores JSON only. There
//! a MessagePack fixture is read into the checkpoint as the binary codec
//! reads it, and restored as JSON; with the feature, `Program::restore`
//! reads it.

use std::collections::{BTreeMap, BTreeSet};

use varpulis_engine::{DateTime, Event, Program, Utc};
use varpulis_runtime::codec::{self, CheckpointFormat};
use varpulis_runtime::persistence::{
    EngineCheckpoint, HeldEvent, RunCheckpoint, SerializableEvent,
};

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/v0.11.0");

/// The programs, with the `within` of their pattern in seconds.
const PROGRAMS: [(&str, i64); 4] = [
    ("sequence", 3600),
    ("keyed", 3600),
    ("absence", 1800),
    ("closure", 3600),
];

/// After how many events of `events.txt` each snapshot was written.
const CUTS: [usize; 2] = [4, 8];

/// The programs fed events of their own, `<program>.events.txt`, and after
/// how many of them each snapshot was written.
const OWN_EVENTS: [(&str, usize); 6] = [
    ("outside", 3),
    ("refused", 3),
    ("absent", 2),
    ("unbounded", 1),
    ("placed", 4),
    ("unrefunded", 2),
];

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(format!("{FIXTURES}/{name}")).unwrap_or_else(|e| panic!("{name}: {e}"))
}

fn source(program: &str) -> String {
    String::from_utf8(fixture(&format!("{program}.vpl"))).unwrap()
}

fn compile(program: &str) -> Program {
    Program::compile(&source(program)).unwrap_or_else(|e| panic!("{program}: {e}"))
}

/// `events.txt`: a type, a time and `name=value` fields on each line; a
/// value that reads as an integer is one, any other a string.
fn events() -> Vec<Event> {
    events_in("events.txt")
}

/// The events of `file`, written as in `events.txt`.
fn events_in(file: &str) -> Vec<Event> {
    String::from_utf8(fixture(file))
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let mut words = line.split_whitespace();
            let event_type = words.next().unwrap();
            let at: DateTime<Utc> = words.next().unwrap().parse().unwrap();
            words.fold(Event::new_at(event_type, at), |event, field| {
                let (name, value) = field.split_once('=').unwrap();
                match value.parse::<i64>() {
                    Ok(n) => event.with_field(name, n),
                    Err(_) => event.with_field(name, value),
                }
            })
        })
        .collect()
}

/// The checkpoint in a MessagePack snapshot, read by the binary codec when
/// this build has it, and otherwise as it reads it.
fn from_msgpack(bytes: &[u8]) -> Result<EngineCheckpoint, String> {
    if CheckpointFormat::active() == CheckpointFormat::Json {
        rmp_serde::from_slice(bytes).map_err(|e| e.to_string())
    } else {
        codec::deserialize(bytes).map_err(|e| e.to_string())
    }
}

/// A fixture as `Program::restore` takes it in this build.
fn restorable(name: &str) -> Vec<u8> {
    let bytes = fixture(name);
    if name.ends_with(".msgpack") && CheckpointFormat::active() == CheckpointFormat::Json {
        serde_json::to_vec(&from_msgpack(&bytes).unwrap()).unwrap()
    } else {
        bytes
    }
}

fn restored(program: &str, snapshot: &str) -> Program {
    let mut restored = compile(program);
    restored
        .restore(&restorable(snapshot))
        .unwrap_or_else(|e| panic!("{snapshot}: {e}"));
    restored
}

fn checkpoint(program: &Program) -> EngineCheckpoint {
    codec::deserialize(&program.snapshot().unwrap()).unwrap()
}

fn runs(checkpoint: &EngineCheckpoint) -> Vec<&RunCheckpoint> {
    checkpoint
        .sase_states
        .values()
        .flat_map(|sase| {
            sase.active_runs
                .iter()
                .chain(sase.partitioned_runs.values().flatten())
        })
        .collect()
}

/// The place in the list of its checkpoint of an event that a run holds.
fn place(held: &HeldEvent) -> usize {
    match held {
        HeldEvent::At(place) => *place,
        HeldEvent::Whole(event) => panic!("it has no place: {event:?}"),
    }
}

/// What the stack of `run` holds, each event as `checkpoint` lists it.
fn stack(checkpoint: &EngineCheckpoint, run: &RunCheckpoint) -> Vec<SerializableEvent> {
    let places = run.stack.iter().map(|entry| place(&entry.event));
    places.map(|at| checkpoint.events[at].clone()).collect()
}

/// The events that the runs of `checkpoint` hold, by their places.
fn held_by_runs(checkpoint: &EngineCheckpoint) -> BTreeMap<usize, String> {
    let held = runs(checkpoint).into_iter().flat_map(|run| {
        let stack = run.stack.iter().map(|entry| &entry.event);
        stack.chain(run.captured.values())
    });
    let events = held.map(place).map(|at| {
        let event = serde_json::to_string(&checkpoint.events[at]);
        (at, event.unwrap())
    });
    events.collect()
}

/// The checkpoint as JSON, without what depends on the wall clock at the
/// restore, and with each list of keys a set holds in one order.
fn comparable(checkpoint: &EngineCheckpoint) -> serde_json::Value {
    fn strip(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(fields) => {
                for wall_clock in ["started_at_ms", "started_at_ns", "deadline_ms"] {
                    fields.remove(wall_clock);
                }
                if let Some(serde_json::Value::Array(keys)) = fields.get_mut("keys") {
                    keys.sort_by_key(ToString::to_string);
                }
                fields.values_mut().for_each(strip);
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    let mut value = serde_json::to_value(checkpoint).unwrap();
    strip(&mut value);
    value
}

/// What `program` emits for each of `events`, then at the end of the input:
/// one list a call, in one order.
fn calls(program: &mut Program, events: &[Event]) -> Vec<Vec<String>> {
    let payloads = |emits: Vec<varpulis_engine::Emit>| {
        let mut out: Vec<String> = emits
            .iter()
            .map(|emit| {
                let payload = String::from_utf8(emit.to_payload()).unwrap();
                format!("{} {payload}", emit.stream)
            })
            .collect();
        out.sort();
        out
    };
    let mut lists: Vec<Vec<String>> = events
        .iter()
        .map(|event| payloads(program.feed(event.clone()).unwrap()))
        .collect();
    lists.push(payloads(program.end_of_input().unwrap()));
    lists
}

/// The fields a run v0.11.0 wrote come first in the binary layout, in its
/// order: its MessagePack reads as the checkpoint its JSON holds. `layout.*`
/// holds each part a checkpoint of v0.11.0 has, a join, a distinct and a
/// limit too, and its pattern's state and runs have every field set, each
/// to a value of its own: a field read at another field's place reads a
/// value that differs, or none.
#[test]
fn a_message_pack_snapshot_of_v0_11_0_reads_as_its_json() {
    let mut stems = vec!["layout".to_string()];
    for (program, _) in PROGRAMS {
        stems.extend(CUTS.map(|cut| format!("{program}.{cut}")));
    }
    stems.extend(OWN_EVENTS.map(|(program, cut)| format!("{program}.{cut}")));
    for stem in stems {
        let msgpack = from_msgpack(&fixture(&format!("{stem}.msgpack")))
            .unwrap_or_else(|e| panic!("{stem}.msgpack: {e}"));
        let json: EngineCheckpoint =
            serde_json::from_slice(&fixture(&format!("{stem}.json"))).unwrap();
        assert_eq!(
            serde_json::to_value(&msgpack).unwrap(),
            serde_json::to_value(&json).unwrap(),
            "{stem}"
        );
    }
}

/// Each snapshot restores with its runs, and from MessagePack as from JSON:
/// the same state, then the same results, losses and state after the rest
/// of the events. A snapshot taken right after the restore gives the same, and
/// has each event of the runs once.
#[test]
fn each_snapshot_of_v0_11_0_restores_and_goes_on_alike_in_both_formats() {
    let events = events();
    for (program, _) in PROGRAMS {
        for cut in CUTS {
            let at = format!("{program} after {cut} events");
            let mut json = restored(program, &format!("{program}.{cut}.json"));
            let mut msgpack = restored(program, &format!("{program}.{cut}.msgpack"));
            let state = checkpoint(&json);
            assert!(!runs(&state).is_empty(), "{at}: no run restored");
            // The runs share an event, however many of them hold it.
            let held = held_by_runs(&state);
            let different: BTreeSet<_> = held.values().collect();
            assert_eq!(held.len(), different.len(), "{at}: {held:?}");
            assert_eq!(
                comparable(&state),
                comparable(&checkpoint(&msgpack)),
                "{at}"
            );
            let mut again = compile(program);
            again.restore(&json.snapshot().unwrap()).unwrap();
            assert_eq!(
                comparable(&state),
                comparable(&checkpoint(&again)),
                "{at}, taken again"
            );
            let rest = calls(&mut json, &events[cut..]);
            assert_eq!(rest, calls(&mut msgpack, &events[cut..]), "{at}");
            assert_eq!(rest, calls(&mut again, &events[cut..]), "{at}, taken again");
            assert_eq!(
                format!("{:?}", json.losses()),
                format!("{:?}", msgpack.losses())
            );
            assert_eq!(
                comparable(&checkpoint(&json)),
                comparable(&checkpoint(&msgpack)),
                "{at}, after the rest"
            );
        }
    }
}

/// On event time, a run of v0.11.0 gets what a run that read the same
/// events gets here: it starts at its first event, which opened it (a
/// sequence takes no event stamped before its latest), and ends one
/// `within` later.
#[test]
fn a_run_of_v0_11_0_restored_on_event_time_has_the_window_of_a_run_that_read_its_events() {
    for (program, within) in PROGRAMS {
        for cut in CUTS {
            let at = format!("{program} after {cut} events");
            let restored = checkpoint(&restored(program, &format!("{program}.{cut}.json")));
            for run in runs(&restored) {
                let held = stack(&restored, run);
                let read: Vec<Event> = held.into_iter().map(Event::from).collect();
                let mut reader = compile(program);
                for event in &read {
                    reader.feed(event.clone()).unwrap();
                }
                let fresh = checkpoint(&reader);
                let twin = runs(&fresh)
                    .into_iter()
                    .find(|twin| comparable_stack(&fresh, twin) == comparable_stack(&restored, run))
                    .unwrap_or_else(|| panic!("{at}: no run here reads {read:?}"));
                let opened = read[0].timestamp.timestamp_millis();
                assert_eq!(run.event_time_started_at_ms, Some(opened), "{at}");
                assert_eq!(
                    run.event_time_deadline_ms,
                    Some(opened + within * 1000),
                    "{at}"
                );
                assert_eq!(
                    run.event_time_within_ns,
                    Some(u64::try_from(within).unwrap() * 1_000_000_000),
                    "{at}"
                );
                for (field, mine, its) in [
                    (
                        "start",
                        run.event_time_started_at_ns,
                        twin.event_time_started_at_ns,
                    ),
                    (
                        "deadline",
                        run.event_time_deadline_ns,
                        twin.event_time_deadline_ns,
                    ),
                ] {
                    assert_eq!(mine, its, "{at}: {field}");
                }
                assert_eq!(run.event_time_within_ns, twin.event_time_within_ns, "{at}");
                assert_eq!(run.current_state, twin.current_state, "{at}");
                assert_eq!(
                    run.pending_negation_count, twin.pending_negation_count,
                    "{at}"
                );
            }
        }
    }
}

/// The stack of `run`, to compare with that of a run of another engine.
fn comparable_stack(checkpoint: &EngineCheckpoint, run: &RunCheckpoint) -> serde_json::Value {
    let aliases: Vec<_> = run.stack.iter().map(|entry| &entry.alias).collect();
    serde_json::json!({ "events": stack(checkpoint, run), "aliases": aliases })
}

/// Restored, then fed the rest of the events, a snapshot of v0.11.0 gives
/// what this build gives fed every event from the first, save for what
/// v0.11.0 does not keep.
///
/// v0.11.0 does not watch a negated step: its run waits at the step before,
/// and a B of its key does not end it. Its snapshot of `absence` after 8
/// events holds the runs of x at 10:00:00 and 10:00:15, which the B of x at
/// 10:00:20 ends here, and the run of y at 10:00:10, which the B of y at
/// 10:01:10 ends here. Restored, they wait out their absence, and raise
/// their alerts when the B at 11:00:20 takes the clock past their
/// deadlines.
#[test]
fn a_snapshot_of_v0_11_0_goes_on_as_the_run_that_never_stopped() {
    let events = events();
    let alert = |at: &str, k: &str, v: i64| {
        format!(
            r#"Alerts {{"event_type":"Alerts","timestamp":"2026-11-29T{at}Z","k":"{k}","v":{v}}}"#
        )
    };
    let ended_by_a_b = [
        alert("10:30:00", "x", 1),
        alert("10:30:10", "y", 2),
        alert("10:30:15", "x", 9),
    ];
    let mut differ = Vec::new();
    for (program, _) in PROGRAMS {
        let whole = calls(&mut compile(program), &events);
        for cut in CUTS {
            let mut resumed = calls(
                &mut restored(program, &format!("{program}.{cut}.json")),
                &events[cut..],
            );
            if (program, cut) == ("absence", 8) {
                let call = &mut resumed[12 - cut];
                let raised = call.len();
                call.retain(|alert| !ended_by_a_b.contains(alert));
                assert_eq!(raised - call.len(), 3, "{call:?}");
            }
            for (i, (got, want)) in resumed.iter().zip(&whole[cut..]).enumerate() {
                if got != want {
                    differ.push(format!(
                        "{program} after {cut}, call {}:\n  resumed {got:?}\n  whole   {want:?}",
                        cut + i
                    ));
                }
            }
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// The stack and the window of each run, to compare with those of another engine.
fn windows_and_stacks(checkpoint: &EngineCheckpoint) -> Vec<serde_json::Value> {
    let each = runs(checkpoint).into_iter().map(|run| {
        serde_json::json!({
            "state": run.current_state,
            "stack": comparable_stack(checkpoint, run),
            "start": run.event_time_started_at_ns,
            "deadline": run.event_time_deadline_ns,
            "within": run.event_time_within_ns,
        })
    });
    each.collect()
}

/// v0.11.0 holds an event stamped outside the range of the clocks (1677 to
/// 2262) at that time: the A of x stamped 1600, the A of y 2300. This build
/// reads such an event live with no usable time (`@time_unreadable`), at
/// the latest time read of its type, and counts it (`times_unreadable`);
/// restored, it is at the latest time of its type that the snapshot's runs
/// hold, 10:00:00, the A of w's, and the restore counts it. Each run of
/// `outside` then starts at its A and ends an hour later, as the run this
/// build opens fed every event from the first, and the Bs complete them
/// alike.
#[test]
fn a_run_of_v0_11_0_opened_outside_the_range_of_the_clocks_goes_on_as_here() {
    let events = events_in("outside.events.txt");
    let cut = 3;
    let mut reader = compile("outside");
    for event in &events[..cut] {
        reader.feed(event.clone()).unwrap();
    }
    let here = windows_and_stacks(&checkpoint(&reader));
    assert_eq!(here.len(), 3);
    let counted = reader.losses().times_unreadable;
    assert_eq!(counted, 2);
    let whole = calls(&mut reader, &events[cut..]);
    assert!(whole[..3].iter().all(|call| call.len() == 1), "{whole:?}");
    for format in ["json", "msgpack"] {
        let at = format!("outside.{cut}.{format}");
        let mut resumed = restored("outside", &at);
        let back = windows_and_stacks(&checkpoint(&resumed));
        assert_eq!(back.len(), here.len(), "{at}");
        for run in &back {
            assert!(here.contains(run), "{at}: {run}\nnot among {here:#?}");
        }
        assert_eq!(calls(&mut resumed, &events[cut..]), whole, "{at}");
        assert_eq!(resumed.losses().times_unreadable, counted, "{at}");
    }
}

/// A snapshot of v0.11.0 holds none of the clocks of the engine: the end of
/// the input releases a restored pattern's absences to the latest time its
/// runs hold. Restored after both As, then ended, `absent` raises the alert
/// of x, whose 30 seconds end at 10:00:30, before the A of y at 10:00:40,
/// and not the alert of y: what this build raises fed both As and ended.
#[test]
fn the_end_of_the_input_after_a_snapshot_of_v0_11_0_raises_the_alerts_due_by_then() {
    let events = events_in("absent.events.txt");
    let alert = [
        r#"Alerts {"event_type":"Alerts","timestamp":"2026-11-29T10:00:30Z","k":"x","v":1}"#
            .to_string(),
    ];
    let whole = calls(&mut compile("absent"), &events);
    assert_eq!(whole, [vec![], vec![], alert.to_vec()]);
    for format in ["json", "msgpack"] {
        let at = format!("absent.2.{format}");
        let mut resumed = restored("absent", &at);
        assert_eq!(calls(&mut resumed, &[]), [alert.to_vec()], "{at}");
    }
}

/// An event fed after the restore moves the release too: restored after
/// both As, fed an A of z at 10:01:20, then ended, `absent` raises the
/// alerts of x and of y, whose 30 seconds end at 10:01:10, and not that of
/// z: what this build raises fed the three As and ended.
#[test]
fn the_end_of_the_input_after_a_snapshot_of_v0_11_0_reads_the_events_fed_since() {
    let mut events = events_in("absent.events.txt");
    let z = Event::new_at("A", "2026-11-29T10:01:20Z".parse().unwrap())
        .with_field("k", "z")
        .with_field("v", 3i64);
    let alerts = [
        r#"Alerts {"event_type":"Alerts","timestamp":"2026-11-29T10:00:30Z","k":"x","v":1}"#
            .to_string(),
        r#"Alerts {"event_type":"Alerts","timestamp":"2026-11-29T10:01:10Z","k":"y","v":2}"#
            .to_string(),
    ];
    events.push(z.clone());
    let whole = calls(&mut compile("absent"), &events);
    assert_eq!(whole, [vec![], vec![], vec![], alerts.to_vec()]);
    for format in ["json", "msgpack"] {
        let at = format!("absent.2.{format}");
        let mut resumed = restored("absent", &at);
        assert_eq!(
            calls(&mut resumed, std::slice::from_ref(&z)),
            [vec![], alerts.to_vec()],
            "{at}"
        );
    }
}

/// A result the end of the input gives counts as well: restored after the
/// two sales of x, then ended, `unrefunded` closes the window the second
/// sale opened, whose batch, at 10:00:44.999999999, passes the deadline of
/// the first batch and raises its alert before it. A snapshot of v0.11.0
/// holds that first batch at the start of its window, 10:00:00, so its
/// deadline is 10:00:15; this build, fed both sales and ended, dates it at
/// the end of its window and raises the alert at 10:00:34.999999999.
#[test]
fn the_end_of_the_input_after_a_snapshot_of_v0_11_0_reads_the_results_it_gives() {
    let events = events_in("unrefunded.events.txt");
    let batch = |at: &str| {
        format!(r#"Batch {{"event_type":"Batch","timestamp":"2026-11-29T{at}Z","k":"x","n":1}}"#)
    };
    let alert = |at: &str| {
        format!(r#"Alerts {{"event_type":"Alerts","timestamp":"2026-11-29T{at}Z","k":"x","n":1}}"#)
    };
    let whole = calls(&mut compile("unrefunded"), &events);
    assert_eq!(
        whole,
        [
            vec![],
            vec![batch("10:00:19.999999999")],
            vec![alert("10:00:34.999999999"), batch("10:00:44.999999999")],
        ]
    );
    for format in ["json", "msgpack"] {
        let at = format!("unrefunded.2.{format}");
        let mut resumed = restored("unrefunded", &at);
        assert_eq!(
            calls(&mut resumed, &[]),
            [vec![alert("10:00:15"), batch("10:00:44.999999999")]],
            "{at}"
        );
    }
}

/// A run of v0.11.0 whose pattern has no `within` restores on event time
/// with the start of a run that read its events, at its A, and no deadline.
/// The B of x two hours later completes it, as it completes the run of this
/// build fed both events.
#[test]
fn a_run_of_v0_11_0_with_no_within_restores_with_its_start() {
    let events = events_in("unbounded.events.txt");
    let mut reader = compile("unbounded");
    reader.feed(events[0].clone()).unwrap();
    let here = windows_and_stacks(&checkpoint(&reader));
    let whole = calls(&mut reader, &events[1..]);
    assert_eq!(whole[0].len(), 1, "{whole:?}");
    for format in ["json", "msgpack"] {
        let at = format!("unbounded.1.{format}");
        let mut resumed = restored("unbounded", &at);
        let back = windows_and_stacks(&checkpoint(&resumed));
        assert_eq!(back, here, "{at}");
        assert_eq!(calls(&mut resumed, &events[1..]), whole, "{at}");
    }
}

/// v0.11.0 holds the A of x and the D of p at the time they carry, before
/// the range of the clocks. This build reads such an event live at the
/// latest time read of its type, else of any type: the A of x at 10:00:00,
/// the A of w's, though the B of w came later, and the D of p, the first D,
/// at 10:20:00, the B of w's. Restored, each is at the latest time of its
/// type that the snapshot's runs hold, else of any type they hold, the
/// runs of both patterns: the same times. The run of x then ends at
/// 11:00:00, before the B of x, and the run of p at 11:20:00, before the E
/// of p, as the runs this build opens fed every event, and the restore
/// counts both events as reading them counts them.
#[test]
fn an_event_of_v0_11_0_outside_the_clocks_is_placed_by_its_type() {
    let events = events_in("placed.events.txt");
    let cut = 4;
    let mut reader = compile("placed");
    for event in &events[..cut] {
        reader.feed(event.clone()).unwrap();
    }
    let here = windows_and_stacks(&checkpoint(&reader));
    assert_eq!(here.len(), 3);
    let counted = reader.losses().times_unreadable;
    assert_eq!(counted, 2);
    let whole = calls(&mut reader, &events[cut..]);
    assert!(whole.iter().all(Vec::is_empty), "{whole:?}");
    for format in ["json", "msgpack"] {
        let at = format!("placed.{cut}.{format}");
        let mut resumed = restored("placed", &at);
        let back = windows_and_stacks(&checkpoint(&resumed));
        assert_eq!(back.len(), here.len(), "{at}");
        for run in &back {
            assert!(here.contains(run), "{at}: {run}\nnot among {here:#?}");
        }
        assert_eq!(calls(&mut resumed, &events[cut..]), whole, "{at}");
        assert_eq!(resumed.losses().times_unreadable, counted, "{at}");
    }
}

/// A condition after the pattern is asked of the events that a restored run took, as
/// their steps ask it. The snapshot of `placed` holds the A of w, with 0, and its B,
/// with 1.
#[test]
fn a_run_of_v0_11_0_goes_with_an_event_that_a_condition_refuses() {
    let at = "2026-11-29T10:30:00Z";
    let ending = Event::new_at("C", at.parse::<DateTime<Utc>>().unwrap());
    let ending = [ending.with_field("k", "w").with_field("v", 9_i64)];
    let alert = format!(r#"Triples {{"event_type":"Triples","timestamp":"{at}","k":"w","to":9}}"#);
    for (condition, met) in [
        ("b.v == 1", true),
        ("a.v < b.v and c.v == 9", true),
        ("b.v > 1000", false),
        ("c.v == 9 and b_v + 0 > 1000", false),
        ("a.v > 0", false),
    ] {
        let named = "stream Triples = Triple\n";
        let conditioned = format!("{named}    .where({condition})\n");
        let program = source("placed").replacen(named, &conditioned, 1);
        for format in ["json", "msgpack"] {
            let mut restored = Program::compile(&program).unwrap();
            let snapshot = restorable(&format!("placed.4.{format}"));
            restored.restore(&snapshot).unwrap();
            let given = calls(&mut restored, &ending).concat();
            let found: &[String] = if met {
                std::slice::from_ref(&alert)
            } else {
                &[]
            };
            assert_eq!(given, found, "{condition}, {format}");
        }
    }
}
