//! `partition by k`: two events share a partition when their keys are
//! equal as `==` compares them, and an event without the key joins none.

use std::time::Duration;

use varpulis_core::{Event, Value};
use varpulis_sase::{SaseEngine, SasePattern};

fn step(event_type: &str, alias: &str) -> SasePattern {
    SasePattern::Event {
        event_type: event_type.into(),
        predicate: None,
        alias: Some(alias.into()),
    }
}

/// `A as a -> B as b`, partitioned by `k`.
fn a_then_b() -> SaseEngine {
    SaseEngine::new(SasePattern::Seq(vec![step("A", "a"), step("B", "b")]))
        .with_partition_by("k".to_string())
}

fn keyed(event_type: &str, key: Value) -> Event {
    Event::new(event_type).with_field("k", key)
}

fn unkeyed(event_type: &str) -> Event {
    Event::new(event_type)
}

#[test]
fn a_number_and_the_string_of_its_digits_are_two_keys() {
    for (number, text) in [
        (Value::Int(7), "7"),
        (Value::Bool(true), "true"),
        (Value::Null, "null"),
        (Value::Float(1.5), "1.5"),
    ] {
        let mut e = a_then_b();
        assert!(e.process(&keyed("A", number.clone())).is_empty());
        assert!(
            e.process(&keyed("B", Value::Str(text.into()))).is_empty(),
            "{number:?} and {text:?} are two keys"
        );
        assert_eq!(
            e.process(&keyed("B", number.clone())).len(),
            1,
            "{number:?}"
        );
    }
}

#[test]
fn a_boolean_and_a_number_are_two_keys() {
    for (flag, number) in [(true, 1), (false, 0)] {
        let mut e = a_then_b();
        assert!(e.process(&keyed("A", Value::Bool(flag))).is_empty());
        assert!(
            e.process(&keyed("B", Value::Int(number))).is_empty(),
            "{flag} and {number} are two keys"
        );
        assert_eq!(e.process(&keyed("B", Value::Bool(flag))).len(), 1, "{flag}");
    }
}

#[test]
fn an_integral_float_is_the_integer_it_equals() {
    let mut e = a_then_b();
    assert!(e.process(&keyed("A", Value::Int(7))).is_empty());
    assert_eq!(e.process(&keyed("B", Value::Float(7.0))).len(), 1);
}

#[test]
fn a_string_keeps_its_own_partition() {
    // A string is its own text, as before, and one that starts with the
    // mark of a typed key is still a string.
    for text in ["7", "", "\u{1}n7"] {
        let mut e = a_then_b();
        assert!(e.process(&keyed("A", Value::Str(text.into()))).is_empty());
        assert!(
            e.process(&keyed("B", Value::Int(7))).is_empty(),
            "{text:?} is not 7"
        );
        assert_eq!(
            e.process(&keyed("B", Value::Str(text.into()))).len(),
            1,
            "{text:?}"
        );
    }
}

#[test]
fn an_event_without_the_key_joins_no_partition() {
    let mut e = a_then_b();
    assert!(e.process(&unkeyed("A")).is_empty());
    assert!(e.process(&unkeyed("B")).is_empty(), "it opened no run");
    assert!(e
        .process(&keyed("A", Value::Str(String::new().into())))
        .is_empty());
    assert!(
        e.process(&unkeyed("B")).is_empty(),
        "an empty key is a key; no key is none"
    );
    assert_eq!(e.total_events_without_value, 3);
    assert_eq!(
        e.process(&keyed("B", Value::Str(String::new().into())))
            .len(),
        1
    );
}

#[test]
fn an_absence_without_the_key_cancels_nothing() {
    // A as a -> NOT C -> B as b, partitioned by k.
    let p = SasePattern::Within(
        Box::new(SasePattern::Seq(vec![
            step("A", "a"),
            SasePattern::Not(Box::new(step("C", "c"))),
            step("B", "b"),
        ])),
        Duration::from_mins(1),
    );
    let mut e = SaseEngine::new(p).with_partition_by("k".to_string());
    assert!(e.process(&keyed("A", Value::Int(1))).is_empty());
    assert!(e.process(&unkeyed("C")).is_empty());
    assert_eq!(e.process(&keyed("B", Value::Int(1))).len(), 1);
}
