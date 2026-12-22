//! Extended coverage tests for the persistence module.
//!
//! Covers: SerializableValue round-trips, SerializableEvent conversions and
//! various edge cases.

use std::sync::Arc;

use varpulis_core::Value;
use varpulis_runtime::persistence::{SerializableEvent, SerializableValue};
use varpulis_runtime::Event;

// ---------------------------------------------------------------------------
// 1. SerializableValue round-trips
// ---------------------------------------------------------------------------

#[test]
fn serializable_value_int_round_trip() {
    let mut event = Event::new("T");
    event.data.insert("v".into(), Value::Int(42));

    let se: SerializableEvent = (&event).into();
    assert_eq!(se.fields.get("v"), Some(&SerializableValue::Int(42)));

    let restored: Event = se.into();
    assert_eq!(restored.get_int("v"), Some(42));
}

#[test]
fn serializable_value_float_round_trip() {
    let mut event = Event::new("T");
    event.data.insert("v".into(), Value::Float(3.125));

    let se: SerializableEvent = (&event).into();
    assert_eq!(se.fields.get("v"), Some(&SerializableValue::Float(3.125)));

    let restored: Event = se.into();
    assert_eq!(restored.get_float("v"), Some(3.125));
}

#[test]
fn serializable_value_string_round_trip() {
    let mut event = Event::new("T");
    event.data.insert("v".into(), Value::Str("hello".into()));

    let se: SerializableEvent = (&event).into();
    assert_eq!(
        se.fields.get("v"),
        Some(&SerializableValue::String("hello".to_string()))
    );

    let restored: Event = se.into();
    assert_eq!(restored.get_str("v"), Some("hello"));
}

#[test]
fn serializable_value_bool_round_trip() {
    let mut event = Event::new("T");
    event.data.insert("v".into(), Value::Bool(true));

    let se: SerializableEvent = (&event).into();
    assert_eq!(se.fields.get("v"), Some(&SerializableValue::Bool(true)));

    let restored: Event = se.into();
    assert_eq!(restored.data.get("v"), Some(&Value::Bool(true)));
}

#[test]
fn serializable_value_null_round_trip() {
    let mut event = Event::new("T");
    event.data.insert("v".into(), Value::Null);

    let se: SerializableEvent = (&event).into();
    assert_eq!(se.fields.get("v"), Some(&SerializableValue::Null));

    let restored: Event = se.into();
    assert_eq!(restored.data.get("v"), Some(&Value::Null));
}

#[test]
fn serializable_value_array_round_trip() {
    let arr = Value::array(vec![Value::Int(1), Value::Str("two".into()), Value::Null]);
    let mut event = Event::new("T");
    event.data.insert("v".into(), arr);

    let se: SerializableEvent = (&event).into();
    match se.fields.get("v") {
        Some(SerializableValue::Array(items)) => {
            assert_eq!(items.len(), 3);
            assert_eq!(items[0], SerializableValue::Int(1));
            assert_eq!(items[1], SerializableValue::String("two".to_string()));
            assert_eq!(items[2], SerializableValue::Null);
        }
        other => panic!("Expected Array, got {other:?}"),
    }

    let restored: Event = se.into();
    match restored.data.get("v") {
        Some(Value::Array(a)) => {
            assert_eq!(a.len(), 3);
            assert_eq!(a[0], Value::Int(1));
        }
        other => panic!("Expected Array value, got {other:?}"),
    }
}

#[test]
fn serializable_value_map_round_trip() {
    use indexmap::IndexMap;
    use rustc_hash::FxBuildHasher;

    let mut inner: IndexMap<Arc<str>, Value, FxBuildHasher> = IndexMap::with_hasher(FxBuildHasher);
    inner.insert("a".into(), Value::Int(1));
    inner.insert("b".into(), Value::Float(2.0));

    let mut event = Event::new("T");
    event.data.insert("v".into(), Value::map(inner));

    let se: SerializableEvent = (&event).into();
    match se.fields.get("v") {
        Some(SerializableValue::Map(entries)) => {
            assert_eq!(entries.len(), 2);
        }
        other => panic!("Expected Map, got {other:?}"),
    }

    let restored: Event = se.into();
    match restored.data.get("v") {
        Some(Value::Map(m)) => {
            assert_eq!(m.len(), 2);
            assert_eq!(m.get("a"), Some(&Value::Int(1)));
            assert_eq!(m.get("b"), Some(&Value::Float(2.0)));
        }
        other => panic!("Expected Map value, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// 2. SerializableEvent round-trip with multiple field types
// ---------------------------------------------------------------------------

#[test]
fn serializable_event_multi_field_round_trip() {
    let mut event = Event::new("SensorReading");
    event.data.insert("temp".into(), Value::Float(98.6));
    event.data.insert("count".into(), Value::Int(7));
    event.data.insert("label".into(), Value::Str("ok".into()));
    event.data.insert("active".into(), Value::Bool(false));
    event.data.insert("extra".into(), Value::Null);

    let se: SerializableEvent = (&event).into();
    assert_eq!(se.event_type, "SensorReading");
    assert_eq!(se.fields.len(), 5);

    let restored: Event = se.into();
    assert_eq!(&*restored.event_type, "SensorReading");
    assert_eq!(restored.get_float("temp"), Some(98.6));
    assert_eq!(restored.get_int("count"), Some(7));
    assert_eq!(restored.get_str("label"), Some("ok"));
    assert_eq!(restored.data.get("active"), Some(&Value::Bool(false)));
    assert_eq!(restored.data.get("extra"), Some(&Value::Null));
}

#[test]
fn serializable_event_timestamp_preserved() {
    let ts = chrono::DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();
    let mut event = Event::new("T");
    event.timestamp = ts;

    let se: SerializableEvent = (&event).into();
    assert_eq!(se.timestamp_ms, 1_700_000_000_000);

    let restored: Event = se.into();
    assert_eq!(restored.timestamp.timestamp_millis(), 1_700_000_000_000);
}

// ---------------------------------------------------------------------------
// 7. Edge cases
// ---------------------------------------------------------------------------

#[test]
fn serializable_value_timestamp_round_trip() {
    let mut event = Event::new("T");
    event
        .data
        .insert("ts".into(), Value::Timestamp(1_700_000_000_000_000_000));

    let se: SerializableEvent = (&event).into();
    assert!(matches!(
        se.fields.get("ts"),
        Some(SerializableValue::Timestamp(1_700_000_000_000_000_000))
    ));

    let restored: Event = se.into();
    assert_eq!(
        restored.data.get("ts"),
        Some(&Value::Timestamp(1_700_000_000_000_000_000))
    );
}

#[test]
fn serializable_value_duration_round_trip() {
    let mut event = Event::new("T");
    event
        .data
        .insert("dur".into(), Value::Duration(5_000_000_000));

    let se: SerializableEvent = (&event).into();
    assert!(matches!(
        se.fields.get("dur"),
        Some(SerializableValue::Duration(5_000_000_000))
    ));

    let restored: Event = se.into();
    assert_eq!(
        restored.data.get("dur"),
        Some(&Value::Duration(5_000_000_000))
    );
}

#[test]
fn serializable_value_nested_array_in_map() {
    use indexmap::IndexMap;
    use rustc_hash::FxBuildHasher;

    let inner_arr = Value::array(vec![Value::Int(1), Value::Int(2)]);
    let mut m: IndexMap<Arc<str>, Value, FxBuildHasher> = IndexMap::with_hasher(FxBuildHasher);
    m.insert("nums".into(), inner_arr);

    let mut event = Event::new("T");
    event.data.insert("nested".into(), Value::map(m));

    let se: SerializableEvent = (&event).into();
    let restored: Event = se.into();

    match restored.data.get("nested") {
        Some(Value::Map(map)) => match map.get("nums") {
            Some(Value::Array(arr)) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0], Value::Int(1));
                assert_eq!(arr[1], Value::Int(2));
            }
            other => panic!("Expected nested Array, got {other:?}"),
        },
        other => panic!("Expected Map, got {other:?}"),
    }
}

#[test]
fn serializable_event_empty_fields() {
    let event = Event::new("Empty");

    let se: SerializableEvent = (&event).into();
    assert!(se.fields.is_empty());

    let restored: Event = se.into();
    assert_eq!(&*restored.event_type, "Empty");
    assert!(restored.data.is_empty());
}
