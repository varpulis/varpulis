//! `first(a)`, `last(a)` and `a[i]`, given whole, are a map of an event, and
//! `collect(a)` a list of them. None nests deeper than a value the engine
//! holds, 64 levels of lists and maps (a list of numbers is one): a field has
//! 63 levels in a map of its event, 62 in one of `collect(a)`, and 63 in the
//! list of `collect(a.f)`. A field that would nest deeper is left out, and
//! counts in `values_left_out` each time an expression builds the map or the
//! list. `a.f`, `first(a).f` and `a[i].f` read it on the event, whole.

use std::time::{Duration, Instant};

use chrono::{TimeZone, Utc};
use varpulis_engine::{Event, Program, Value};

fn compile(source: &str) -> Program {
    Program::compile(source).unwrap_or_else(|e| panic!("{e}\n{source}"))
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

/// What `read` gives over a closure of three readings, each with a field
/// `deep` nested `levels` levels, and the values it left out: in the stream
/// of the pattern, and in one below, whose program builds no other map.
fn over_three_readings(read: &str, levels: usize) -> (Option<Value>, u64) {
    let pattern = "Start -> all Reading as b -> End\n    .longest()";
    let own = format!("stream X = {pattern}\n    .emit(x: {read})\n");
    let below = format!("stream M = {pattern}\n\nstream X = M\n    .emit(x: {read})\n");
    let [own, below] = [own, below].map(|source| {
        let mut program = compile(&source);
        let mut given = Vec::new();
        for (second, ty) in ["Start", "Reading", "Reading", "Reading", "End"]
            .into_iter()
            .enumerate()
        {
            let mut event = event(ty, second as u32).with_field("k", second as i64);
            if ty == "Reading" {
                event = event.with_field("deep", nested_list(levels));
            }
            given.extend(program.feed(event).unwrap());
        }
        assert_eq!(given.len(), 1, "{given:?}\n{source}");
        let given = given[0].event.get("x").cloned();
        (given, program.losses().values_left_out)
    });
    assert_eq!(own, below, "{read}");
    own
}

/// The field `deep` of the map that `read` gives, or of each in its list,
/// and the values left out of them. A map has the other fields whatever it
/// leaves out.
fn deep_of(read: &str, levels: usize) -> (Vec<Option<Value>>, u64) {
    let (given, left_out) = over_three_readings(read, levels);
    let maps = match given {
        Some(Value::Array(maps)) => maps.to_vec(),
        Some(map) => vec![map],
        None => panic!("{read} has no value"),
    };
    let deep = maps.iter().map(|map| match map {
        Value::Map(map) => {
            assert!(map.contains_key("k") && map.contains_key("event_type"));
            map.get("deep").cloned()
        }
        other => panic!("{read}: {other:?}"),
    });
    (deep.collect(), left_out)
}

#[test]
fn a_map_of_an_event_leaves_out_a_field_with_no_room_in_it() {
    for (read, room, maps) in [
        ("first(b)", 63, 1),
        ("last(b)", 63, 1),
        ("b[1]", 63, 1),
        ("collect(b)", 62, 3),
    ] {
        let kept = vec![Some(nested_list(room)); maps];
        assert_eq!(deep_of(read, room), (kept, 0), "{read}");
        let left_out = (vec![None; maps], maps as u64);
        assert_eq!(deep_of(read, room + 1), left_out, "{read}");
    }
}

#[test]
fn a_field_is_read_whole_on_its_event() {
    for read in ["b.deep", "first(b).deep", "last(b).deep", "b[1].deep"] {
        let given = over_three_readings(read, 64);
        assert_eq!(given, (Some(nested_list(64)), 0), "{read}");
    }
    let list = |levels| Some(Value::array(vec![nested_list(levels); 3]));
    assert_eq!(over_three_readings("collect(b.deep)", 63), (list(63), 0));
    let none = Some(Value::array(vec![]));
    assert_eq!(over_three_readings("collect(b.deep)", 64), (none, 3));
    // An expression that builds no map leaves nothing out.
    let count = over_three_readings("count(b) + first(b).k", 64);
    assert_eq!(count, (Some(Value::Int(4)), 0));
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
    .emit(order: first(o))
";

/// A match time completes, an absence whose deadline passed, counts the
/// field its map leaves out as a match an event completes does.
#[test]
fn a_match_time_completes_counts_the_fields_its_maps_leave_out() {
    let mut program = compile(UNACKED);
    program.set_idle_grace(Some(Duration::from_mins(1)));
    let order = event("Order", 1)
        .with_field("id", "o-1")
        .with_field("deep", nested_list(64));
    assert!(program.feed(order).unwrap().is_empty());
    let quiet_since = Instant::now();
    let out = program
        .tick_at(quiet_since + Duration::from_hours(4) + Duration::from_mins(2))
        .unwrap();
    let [emit] = out.as_slice() else {
        panic!("{out:?}");
    };
    let Some(Value::Map(order)) = emit.event.get("order") else {
        panic!("{emit:?}");
    };
    assert_eq!(order.get("id"), Some(&Value::str("o-1")));
    assert_eq!(order.get("deep"), None);
    assert_eq!(program.losses().values_left_out, 1);
}
