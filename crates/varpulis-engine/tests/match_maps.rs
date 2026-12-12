//! The maps a pattern's match builds of the events it took, which
//! `first(a)`, `last(a)`, `a[i]` and `collect(a.f)` read, nest no deeper
//! than a value the engine holds, 64 levels of lists and maps (a list of
//! numbers is one). A field nests at most 63 levels in the map of
//! `first(a)` or `last(a)`, and 62 in a map of `a[i]`, which
//! `collect(a.f)` reads too. A field that would nest deeper is left out of
//! the map: reading it there has no value, and `collect(a.f)` leaves it out
//! of its list; `a.f` reads it on the match.
//!
//! Each field left out counts in `values_left_out` once for each event the
//! match took, when a map the match builds of that event leaves it out,
//! whether an event or time completed the match.

use std::time::{Duration, Instant};

use chrono::{TimeZone, Utc};
use varpulis_engine::{Event, Program, Value};

fn compile(source: &str) -> Program {
    Program::compile(source).unwrap_or_else(|e| panic!("{e}"))
}

fn nested_list(levels: usize) -> Value {
    (0..levels).fold(Value::Int(7), |inner, _| Value::array(vec![inner]))
}

fn event(event_type: &str, second: u32) -> Event {
    Event::new_at(
        event_type,
        Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
    )
}

/// What `events` emit, each as the event it carries.
fn feed(program: &mut Program, events: Vec<Event>) -> Vec<Event> {
    events
        .into_iter()
        .flat_map(|event| program.feed(event).unwrap())
        .map(|emit| emit.event)
        .collect()
}

const PAIR: &str = "
event D:
    k: str
    seq: int

pattern Pair =
    D as a
    -> D where seq > a.seq as b
    within 1h

stream Out = Pair
    .emit(k: first(a).k, deep: first(a).deep, whole: a.deep)
";

/// Over a match of an event with a field 64 levels deep, `first(a)` holds
/// the event's other fields and not that one, which `a.deep` reads whole.
/// A field 63 levels deep, the room the map leaves, is kept.
#[test]
fn first_of_an_alias_keeps_a_field_63_levels_deep_and_leaves_out_one_deeper() {
    for levels in [63, 64] {
        let mut program = compile(PAIR);
        let out = feed(
            &mut program,
            vec![
                event("D", 1)
                    .with_field("k", "x")
                    .with_field("seq", 1_i64)
                    .with_field("deep", nested_list(levels)),
                event("D", 2).with_field("k", "y").with_field("seq", 2_i64),
            ],
        );
        assert_eq!(out.len(), 1, "{levels}: {out:?}");
        assert_eq!(out[0].get("k"), Some(&Value::str("x")));
        assert_eq!(out[0].get("whole"), Some(&nested_list(levels)));
        if levels == 63 {
            assert_eq!(out[0].get("deep"), Some(&nested_list(63)));
            assert_eq!(program.losses().values_left_out, 0);
        } else {
            assert_eq!(out[0].get("deep"), None);
            // One at the match, whose map of `a`'s event left `deep` out
            // (the first and the last event of `a` are one), and one at the
            // `.emit()`, where `first(a).deep` had no value.
            assert_eq!(program.losses().values_left_out, 1 + 1);
        }
    }
}

/// A closure read by position, between a start and an end.
const CLOSURE: &str = "
event Start:
    k: str

event Reading:
    k: str

event End:
    k: str

stream X = Start -> all Reading as b -> End
    .longest()
    .emit(n: count(b), k0: b[0].k, d0: b[0].deep, dc: collect(b.deep), df: first(b).deep)
";

/// The same closure, read only at its ends.
const CLOSURE_ENDS: &str = "
event Start:
    k: str

event Reading:
    k: str

event End:
    k: str

stream X = Start -> all Reading as b -> End
    .longest()
    .emit(n: count(b), kf: first(b).k, kl: last(b).k)
";

/// What `source` emits over a closure of three readings, each with a field
/// `deep` nested `levels` levels, and the values it left out.
fn three_readings(source: &str, levels: usize) -> (Vec<Event>, u64) {
    let mut program = compile(source);
    let mut events = vec![event("Start", 1).with_field("k", "s")];
    for i in 0..3_u32 {
        events.push(
            event("Reading", 2 + i)
                .with_field("k", format!("r{i}"))
                .with_field("deep", nested_list(levels)),
        );
    }
    events.push(event("End", 5).with_field("k", "e"));
    let out = feed(&mut program, events);
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].get("n"), Some(&Value::Int(3)));
    (out, program.losses().values_left_out)
}

/// Read by position, a closure builds a map of each event it took, with a
/// field nested at most 62 levels. 62 is kept. 63 is left out of each map,
/// counted once for each event: `b[0].deep` has no value and
/// `collect(b.deep)` leaves it out of its list, while `first(b)` keeps it.
/// 64 is left out of `first(b)` too, and counted once for each event as
/// well.
#[test]
fn a_closure_read_by_position_keeps_a_field_62_levels_deep_and_leaves_out_one_deeper() {
    let (out, left_out) = three_readings(CLOSURE, 62);
    assert_eq!(out[0].get("k0"), Some(&Value::str("r0")));
    assert_eq!(out[0].get("d0"), Some(&nested_list(62)));
    assert_eq!(
        out[0].get("dc"),
        Some(&Value::array(vec![nested_list(62); 3]))
    );
    assert_eq!(out[0].get("df"), Some(&nested_list(62)));
    assert_eq!(left_out, 0);

    let (out, left_out) = three_readings(CLOSURE, 63);
    assert_eq!(out[0].get("k0"), Some(&Value::str("r0")));
    assert_eq!(out[0].get("d0"), None);
    assert_eq!(out[0].get("dc"), Some(&Value::array(vec![])));
    assert_eq!(out[0].get("df"), Some(&nested_list(63)));
    // Three at the match, one for each event, whose map in `_events_b`
    // left `deep` out. At the `.emit()`, one for `b[0].deep`, and three for
    // the events `collect(b.deep)` found without it.
    assert_eq!(left_out, 3 + 1 + 3);

    let (out, left_out) = three_readings(CLOSURE, 64);
    assert_eq!(out[0].get("df"), None);
    // Three at the match: the maps of `first(b)` and `last(b)` left out
    // what the maps of the same events in `_events_b` did. At the
    // `.emit()`, `first(b).deep` too.
    assert_eq!(left_out, 3 + 1 + 3 + 1);
}

/// Read only at its ends, a closure builds a map of its first event and
/// one of its last: a field they leave out counts for those two events, and
/// the event between them, of which no map is built, counts nothing.
#[test]
fn a_closure_read_at_its_ends_counts_its_first_and_last_events() {
    let (out, left_out) = three_readings(CLOSURE_ENDS, 63);
    assert_eq!(out[0].get("kf"), Some(&Value::str("r0")));
    assert_eq!(out[0].get("kl"), Some(&Value::str("r2")));
    assert_eq!(left_out, 0);

    let (out, left_out) = three_readings(CLOSURE_ENDS, 64);
    assert_eq!(out[0].get("kf"), Some(&Value::str("r0")));
    assert_eq!(out[0].get("kl"), Some(&Value::str("r2")));
    assert_eq!(left_out, 2);
}

const UNACKED: &str = "
event Order:
    id: str

event Ack:
    id: str

pattern Unacked =
    Order as o
    -> NOT Ack where id == o.id
    within 4h
    partition by id

stream Alerts = Unacked
    .emit(order: o.id)
";

/// A match time completes, an absence whose deadline passed, counts the
/// fields its maps leave out as a match an event completes does.
#[test]
fn a_match_time_completes_counts_the_fields_its_maps_leave_out() {
    let mut program = compile(UNACKED);
    program.set_idle_grace(Some(Duration::from_mins(1)));
    let order = event("Order", 1)
        .with_field("id", "o-1")
        .with_field("deep", nested_list(64));
    assert!(program.feed(order).unwrap().is_empty());
    let quiet_since = Instant::now();
    let out: Vec<Event> = program
        .tick_at(quiet_since + Duration::from_hours(4) + Duration::from_mins(2))
        .unwrap()
        .into_iter()
        .map(|emit| emit.event)
        .collect();
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].get("order"), Some(&Value::str("o-1")));
    // The match's map of `o`'s event left `deep` out.
    assert_eq!(program.losses().values_left_out, 1);
}
