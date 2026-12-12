//! Checkpoint serialization codec.
//!
//! Provides format-agnostic serialization for checkpoint data.
//! - **Default (JSON)**: Human-readable, backward compatible with all existing checkpoints.
//! - **Binary (MessagePack)**: Compact and fast, enabled via the `binary-codec` feature flag.
//!
//! The codec auto-detects the format on deserialization by inspecting the first byte,
//! so checkpoints written in either format can always be read back regardless of
//! which feature is currently enabled.
//!
//! A checkpoint is read no deeper than the deepest of its type
//! ([`Snapshot`]), and one nested deeper is refused. A JSON checkpoint
//! nested past 203 levels (205 for a [`Checkpoint`]) is refused with `a
//! document nested deeper than 203 levels`. Otherwise, in either format, a
//! value nested past 64 levels is refused with `a list or a map nested
//! deeper than 64 levels`.

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::persistence::{Checkpoint, EngineCheckpoint, StoreError};
use crate::MAX_VALUE_DEPTH;

/// Serialization format for checkpoint data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointFormat {
    /// JSON (default) — human-readable, universally supported.
    Json,
    /// MessagePack — compact binary format, ~2-4x smaller and faster.
    #[cfg(feature = "binary-codec")]
    MessagePack,
}

impl CheckpointFormat {
    /// Returns the active checkpoint format based on enabled features.
    ///
    /// With the `binary-codec` feature: returns `MessagePack` (compact, fast).
    /// Without: returns `Json` (human-readable, universal).
    pub const fn active() -> Self {
        #[cfg(feature = "binary-codec")]
        {
            CheckpointFormat::MessagePack
        }
        #[cfg(not(feature = "binary-codec"))]
        {
            Self::Json
        }
    }
}

/// A checkpoint the codec reads, and the deepest document it makes.
///
/// A checkpoint holds values nested at most [`MAX_VALUE_DEPTH`] levels, a
/// list of numbers being one. Its deepest document holds such a value of
/// maps at the bottom of its deepest struct, [`Self::STRUCT_LEVELS`] levels
/// down. In JSON each map takes three levels (`{"Map":[["name",...]]}`)
/// and the scalar at the bottom one (`{"Int":7}`). In MessagePack, which
/// writes a variant's name without a level of its own, each map takes two
/// levels and the scalar none.
pub trait Snapshot: DeserializeOwned {
    /// The levels of objects, lists and maps above the deepest value the
    /// checkpoint holds.
    const STRUCT_LEVELS: usize;

    /// The most levels of objects and arrays its JSON document nests.
    const JSON_DEPTH: usize = Self::STRUCT_LEVELS + 3 * MAX_VALUE_DEPTH + 1;

    /// The most levels of arrays and maps its MessagePack document nests.
    const MSGPACK_DEPTH: usize = Self::STRUCT_LEVELS + 2 * MAX_VALUE_DEPTH;
}

/// 10 levels: the `EngineCheckpoint`, its `sase_states`, a pattern's
/// `SaseCheckpoint`, its `partitioned_runs`, a partition's list of runs, a
/// `RunCheckpoint`, its `stack`, a `StackEntryCheckpoint`, its event and
/// the event's `fields`. So its JSON nests at most 10 + 64 × 3 + 1 = 203
/// levels.
impl Snapshot for EngineCheckpoint {
    const STRUCT_LEVELS: usize = 10;
}

/// An `EngineCheckpoint`'s levels and two more, the `Checkpoint` and its
/// `context_states`: its JSON nests at most 205 levels.
impl Snapshot for Checkpoint {
    const STRUCT_LEVELS: usize = EngineCheckpoint::STRUCT_LEVELS + 2;
}

/// Serialize a value using the specified format.
pub fn serialize<T: Serialize>(value: &T, format: CheckpointFormat) -> Result<Vec<u8>, StoreError> {
    match format {
        CheckpointFormat::Json => {
            serde_json::to_vec(value).map_err(|e| StoreError::SerializationError(e.to_string()))
        }
        #[cfg(feature = "binary-codec")]
        CheckpointFormat::MessagePack => {
            rmp_serde::to_vec(value).map_err(|e| StoreError::SerializationError(e.to_string()))
        }
    }
}

/// Deserialize a value, auto-detecting the format from the data.
///
/// Detection heuristic:
/// - Bytes starting with `{` (0x7B) or `[` (0x5B) → JSON
/// - Everything else → MessagePack (if feature enabled), otherwise try JSON
///
/// A checkpoint nested deeper than `T`'s deepest ([`Snapshot::JSON_DEPTH`],
/// [`Snapshot::MSGPACK_DEPTH`]) is refused. A JSON one is refused with `a
/// document nested deeper than 203 levels` (205 for a [`Checkpoint`]). A
/// MessagePack one holds a value nested past 64 levels, and is refused with
/// `a list or a map nested deeper than 64 levels`.
pub fn deserialize<T: Snapshot>(data: &[u8]) -> Result<T, StoreError> {
    if data.is_empty() {
        return Err(StoreError::SerializationError(
            "empty checkpoint data".to_string(),
        ));
    }

    if is_json(data) {
        from_json(data)
    } else {
        #[cfg(feature = "binary-codec")]
        {
            from_msgpack(data)
        }
        #[cfg(not(feature = "binary-codec"))]
        {
            // No binary codec available — try JSON anyway as a fallback
            from_json(data)
        }
    }
}

/// `data` read as JSON. The parser goes one call deeper for each level, so
/// no read goes past serde_json's own limit of 128 levels until
/// [`nests_deeper`] has bounded the document:
/// - a first read keeps that limit, and a document within it is read in
///   this one pass;
/// - a document the first read refuses, for any reason, is checked:
///   deeper than `T`'s deepest document, it is refused with the depth;
/// - otherwise it is read again with no limit of the parser's own, and
///   this read gives the value or the error.
fn from_json<T: Snapshot>(data: &[u8]) -> Result<T, StoreError> {
    if let Ok(value) = read_json(data, JsonLimit::Parser) {
        return Ok(value);
    }
    let depth = T::JSON_DEPTH;
    if nests_deeper(data, depth) {
        return Err(StoreError::SerializationError(format!(
            "a document nested deeper than {depth} levels"
        )));
    }
    read_json(data, JsonLimit::Checked)
}

/// The depth limit a JSON read keeps.
#[derive(Clone, Copy)]
enum JsonLimit {
    /// serde_json's own, 128 levels.
    Parser,
    /// None of the parser's own: [`nests_deeper`] has bounded the document.
    Checked,
}

/// `data` read as JSON whole, under `limit`.
fn read_json<T: Snapshot>(data: &[u8], limit: JsonLimit) -> Result<T, StoreError> {
    let mut de = serde_json::Deserializer::from_slice(data);
    if matches!(limit, JsonLimit::Checked) {
        de.disable_recursion_limit();
    }
    let value =
        T::deserialize(&mut de).map_err(|e| StoreError::SerializationError(e.to_string()))?;
    de.end()
        .map_err(|e| StoreError::SerializationError(e.to_string()))?;
    Ok(value)
}

/// `data` read as MessagePack, no deeper than `T`'s deepest document. The
/// reader counts each array and map, and refuses the one that brings its
/// count to zero: it starts one above the most levels taken.
#[cfg(feature = "binary-codec")]
fn from_msgpack<T: Snapshot>(data: &[u8]) -> Result<T, StoreError> {
    let mut de = rmp_serde::Deserializer::from_read_ref(data);
    de.set_max_depth(T::MSGPACK_DEPTH + 1);
    T::deserialize(&mut de).map_err(|e| StoreError::SerializationError(e.to_string()))
}

/// Whether the JSON in `data` opens more than `depth` objects and arrays
/// one inside another, in one pass. A bracket inside a string, escaped
/// quotes included, opens nothing.
fn nests_deeper(data: &[u8], depth: usize) -> bool {
    let mut open = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for &byte in data {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
        } else {
            match byte {
                b'"' => in_string = true,
                b'{' | b'[' => {
                    open += 1;
                    if open > depth {
                        return true;
                    }
                }
                b'}' | b']' => open = open.saturating_sub(1),
                _ => {}
            }
        }
    }
    false
}

/// Check if data looks like JSON (starts with `{` or `[`, ignoring whitespace).
fn is_json(data: &[u8]) -> bool {
    data.iter()
        .find(|b| !b.is_ascii_whitespace())
        .is_some_and(|&b| b == b'{' || b == b'[')
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::CHECKPOINT_VERSION;

    #[test]
    fn test_json_roundtrip() {
        let cp = EngineCheckpoint {
            version: CHECKPOINT_VERSION,
            window_states: Default::default(),
            sase_states: Default::default(),
            join_states: Default::default(),
            variables: Default::default(),
            events_processed: 42,
            output_events_emitted: 7,
            watermark_state: None,
            distinct_states: Default::default(),
            limit_states: Default::default(),
            source_offsets: Default::default(),
            source_clocks: Default::default(),
            timers: None,
            latest_event_time: None,
            latest_event_time_by_type: Default::default(),
        };

        let data = serialize(&cp, CheckpointFormat::Json).unwrap();
        assert!(is_json(&data), "JSON serialization should produce JSON");

        let restored: EngineCheckpoint = deserialize(&data).unwrap();
        assert_eq!(restored.events_processed, 42);
        assert_eq!(restored.output_events_emitted, 7);
        assert_eq!(restored.version, CHECKPOINT_VERSION);
    }

    #[cfg(feature = "binary-codec")]
    #[test]
    fn test_msgpack_roundtrip() {
        let cp = EngineCheckpoint {
            version: CHECKPOINT_VERSION,
            window_states: Default::default(),
            sase_states: Default::default(),
            join_states: Default::default(),
            variables: Default::default(),
            events_processed: 1000,
            output_events_emitted: 500,
            watermark_state: None,
            distinct_states: Default::default(),
            limit_states: Default::default(),
            source_offsets: Default::default(),
            source_clocks: Default::default(),
            timers: None,
            latest_event_time: None,
            latest_event_time_by_type: Default::default(),
        };

        let data = serialize(&cp, CheckpointFormat::MessagePack).unwrap();
        assert!(!is_json(&data), "MessagePack should not look like JSON");

        let restored: EngineCheckpoint = deserialize(&data).unwrap();
        assert_eq!(restored.events_processed, 1000);
        assert_eq!(restored.output_events_emitted, 500);
    }

    #[cfg(feature = "binary-codec")]
    #[test]
    fn test_msgpack_smaller_than_json() {
        use std::collections::HashMap;

        use crate::persistence::Checkpoint;

        let cp = Checkpoint {
            id: 1,
            timestamp_ms: 1700000000000,
            events_processed: 100_000,
            window_states: HashMap::new(),
            pattern_states: HashMap::new(),
            metadata: {
                let mut m = HashMap::new();
                m.insert("stream".to_string(), "TestStream".to_string());
                m.insert("tenant".to_string(), "test-tenant-id".to_string());
                m
            },
            context_states: HashMap::new(),
        };

        let json_data = serialize(&cp, CheckpointFormat::Json).unwrap();
        let msgpack_data = serialize(&cp, CheckpointFormat::MessagePack).unwrap();

        assert!(
            msgpack_data.len() < json_data.len(),
            "MessagePack ({} bytes) should be smaller than JSON ({} bytes)",
            msgpack_data.len(),
            json_data.len()
        );
    }

    #[cfg(feature = "binary-codec")]
    #[test]
    fn test_cross_format_deserialize() {
        let cp = EngineCheckpoint {
            version: CHECKPOINT_VERSION,
            window_states: Default::default(),
            sase_states: Default::default(),
            join_states: Default::default(),
            variables: Default::default(),
            events_processed: 99,
            output_events_emitted: 33,
            watermark_state: None,
            distinct_states: Default::default(),
            limit_states: Default::default(),
            source_offsets: Default::default(),
            source_clocks: Default::default(),
            timers: None,
            latest_event_time: None,
            latest_event_time_by_type: Default::default(),
        };

        let json_data = serialize(&cp, CheckpointFormat::Json).unwrap();
        let msgpack_data = serialize(&cp, CheckpointFormat::MessagePack).unwrap();

        // Both should deserialize correctly via auto-detect
        let from_json: EngineCheckpoint = deserialize(&json_data).unwrap();
        let from_msgpack: EngineCheckpoint = deserialize(&msgpack_data).unwrap();

        assert_eq!(from_json.events_processed, 99);
        assert_eq!(from_msgpack.events_processed, 99);
    }

    #[test]
    fn test_empty_data_error() {
        let result = deserialize::<EngineCheckpoint>(&[]);
        assert!(result.is_err());
    }

    /// Runs `f` on a thread with a 2 MiB stack.
    fn on_small_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap()
    }

    /// The JSON of a checkpoint whose deepest struct, the event of a
    /// partitioned run's stack, holds `levels` maps of one entry around a
    /// number.
    fn deepest_document(levels: usize) -> String {
        let mut value = r#"{"Int":7}"#.to_string();
        for _ in 0..levels {
            value = format!(r#"{{"Map":[["k",{value}]]}}"#);
        }
        let run = format!(
            r#"{{"current_state":0,"stack":[{{"event":{{"event_type":"A","timestamp_ms":0,"fields":{{"deep":{value}}}}},"alias":"a"}}],"captured":{{}},"invalidated":false,"pending_negation_count":0}}"#
        );
        format!(
            r#"{{"version":2,"window_states":{{}},"sase_states":{{"P":{{"active_runs":[],"partitioned_runs":{{"north":[{run}]}},"watermark_ms":null,"max_timestamp_ms":null,"total_runs_created":1,"total_runs_completed":0,"total_runs_dropped":0,"total_runs_evicted":0}}}},"join_states":{{}},"variables":{{}},"events_processed":1,"output_events_emitted":0}}"#
        )
    }

    /// The JSON of a checkpoint whose variable `x` holds `levels` lists
    /// around a number.
    fn variable_document(levels: usize) -> String {
        let mut value = r#"{"Int":7}"#.to_string();
        for _ in 0..levels {
            value = format!(r#"{{"Array":[{value}]}}"#);
        }
        format!(
            r#"{{"version":2,"window_states":{{}},"sase_states":{{}},"join_states":{{}},"variables":{{"x":{value}}},"events_processed":0,"output_events_emitted":0}}"#
        )
    }

    #[test]
    fn the_depth_check_counts_objects_and_arrays_one_inside_another() {
        let doc = br#"{"a":[1,{"b":[]}],"c":{}}"#;
        assert!(!nests_deeper(doc, 4));
        assert!(nests_deeper(doc, 3));
        // Side by side, not one inside another.
        assert!(!nests_deeper(b"[[],[],[]]", 2));
        // Brackets in a string open nothing, after an escaped quote or an
        // escaped backslash too.
        assert!(!nests_deeper(br#"["[[[{{{", "\"[[[", "\\", "]]]"]"#, 1));
        assert!(nests_deeper(br#"["\\", [[ "#, 2));
        assert!(!nests_deeper(br#"["\\\"[[[", 1]"#, 1));
    }

    #[test]
    fn the_deepest_document_of_each_checkpoint() {
        assert_eq!(EngineCheckpoint::JSON_DEPTH, 203);
        assert_eq!(Checkpoint::JSON_DEPTH, 205);
        assert_eq!(EngineCheckpoint::MSGPACK_DEPTH, 138);
        assert_eq!(Checkpoint::MSGPACK_DEPTH, 140);
        // The deepest struct holding a value nested as deep as a value
        // goes: 203 levels.
        let doc = deepest_document(MAX_VALUE_DEPTH);
        assert!(!nests_deeper(doc.as_bytes(), 203));
        assert!(nests_deeper(doc.as_bytes(), 202));
    }

    #[test]
    fn the_deepest_checkpoint_reads_back_in_each_format() {
        on_small_stack(|| {
            let doc = deepest_document(MAX_VALUE_DEPTH);
            let cp: EngineCheckpoint = deserialize(doc.as_bytes()).unwrap();
            let json = serialize(&cp, CheckpointFormat::Json).unwrap();
            assert!(
                serde_json::from_slice::<serde_json::Value>(&json).is_err(),
                "deeper than serde_json reads with its own limit"
            );
            let again: EngineCheckpoint = deserialize(&json).unwrap();
            assert_eq!(serialize(&again, CheckpointFormat::Json).unwrap(), json);
            #[cfg(feature = "binary-codec")]
            {
                let msgpack = serialize(&cp, CheckpointFormat::MessagePack).unwrap();
                let again: EngineCheckpoint = deserialize(&msgpack).unwrap();
                assert_eq!(serialize(&again, CheckpointFormat::Json).unwrap(), json);
            }
        });
    }

    /// A document past serde_json's own limit and within the deepest
    /// checkpoint gets the error of the read with no limit, never the
    /// parser's limit.
    #[test]
    fn a_malformed_document_past_the_parsers_limit_gets_the_error_of_the_read_with_no_limit() {
        on_small_stack(|| {
            let deep = deepest_document(MAX_VALUE_DEPTH);
            assert!(serde_json::from_str::<serde_json::Value>(&deep).is_err());
            for doc in [
                // A scalar with no value, 203 levels down.
                deep.replacen(r#"{"Int":7}"#, r#"{"Int":}"#, 1),
                // A byte after the document.
                format!("{deep} x"),
            ] {
                let err = deserialize::<EngineCheckpoint>(doc.as_bytes()).unwrap_err();
                let mut de = serde_json::Deserializer::from_str(&doc);
                de.disable_recursion_limit();
                let unlimited = <EngineCheckpoint as serde::Deserialize>::deserialize(&mut de)
                    .and_then(|_| de.end())
                    .unwrap_err();
                assert_eq!(err.to_string(), format!("Serialization error: {unlimited}"));
                assert!(!err.to_string().contains("recursion limit"), "{err}");
            }
        });
    }

    #[test]
    fn a_document_deeper_than_the_deepest_checkpoint_is_refused() {
        on_small_stack(|| {
            let doc = deepest_document(MAX_VALUE_DEPTH + 1);
            let err = deserialize::<EngineCheckpoint>(doc.as_bytes()).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Serialization error: a document nested deeper than 203 levels"
            );
            let mut doc = "[".repeat(206);
            doc.push_str(&"]".repeat(206));
            let err = deserialize::<Checkpoint>(doc.as_bytes()).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Serialization error: a document nested deeper than 205 levels"
            );
        });
    }

    #[test]
    fn a_value_nested_deeper_than_a_value_goes_is_refused_on_reading() {
        on_small_stack(|| {
            let cp: EngineCheckpoint =
                deserialize(variable_document(MAX_VALUE_DEPTH).as_bytes()).unwrap();
            assert!(cp.variables.contains_key("x"));
            let err =
                deserialize::<EngineCheckpoint>(variable_document(MAX_VALUE_DEPTH + 1).as_bytes())
                    .unwrap_err();
            assert!(
                err.to_string()
                    .contains("a list or a map nested deeper than 64 levels"),
                "{err}"
            );
        });
    }

    /// The MessagePack reader takes as many levels as the deepest
    /// checkpoint holds, and refuses one more: here an unknown field of
    /// arrays, which the reader goes through without a type to stop it.
    #[cfg(feature = "binary-codec")]
    #[test]
    fn a_messagepack_document_deeper_than_the_deepest_checkpoint_is_refused() {
        on_small_stack(|| {
            // A map of one entry, "x", holding `arrays` arrays one inside
            // another: 1 + `arrays` levels.
            let document = |arrays: usize| {
                let mut bytes = vec![0x81, 0xa1, b'x'];
                bytes.extend(std::iter::repeat_n(0x91, arrays - 1));
                bytes.push(0x90);
                bytes
            };
            let most = EngineCheckpoint::MSGPACK_DEPTH;
            let err = deserialize::<EngineCheckpoint>(&document(most - 1)).unwrap_err();
            assert!(err.to_string().contains("missing field"), "{err}");
            let err = deserialize::<EngineCheckpoint>(&document(most)).unwrap_err();
            assert!(err.to_string().contains("depth limit exceeded"), "{err}");
        });
    }

    #[test]
    fn test_active_format() {
        let format = CheckpointFormat::active();
        #[cfg(feature = "binary-codec")]
        assert_eq!(format, CheckpointFormat::MessagePack);
        #[cfg(not(feature = "binary-codec"))]
        assert_eq!(format, CheckpointFormat::Json);
    }
}
