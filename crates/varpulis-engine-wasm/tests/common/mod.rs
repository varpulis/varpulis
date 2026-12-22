//! What a page does with `WasmEngine`: it loads a program, gives it the
//! events of an input, and reads what comes back.

use serde_json::Value;
use varpulis_engine_wasm::WasmEngine;
use varpulis_runtime::event_file::StreamingEventReader;

/// A method's answer.
pub fn read(answer: &str) -> Value {
    serde_json::from_str(answer).unwrap_or_else(|e| panic!("{e}: {answer}"))
}

/// An engine with `vpl` loaded.
pub fn loaded(vpl: &str) -> WasmEngine {
    let mut engine = WasmEngine::new();
    let answer = read(&engine.load(vpl));
    assert_eq!(answer["ok"], true, "{answer}\n{vpl}");
    engine
}

/// The outputs of an answer that is no error.
pub fn outputs(answer: &str) -> Vec<Value> {
    let mut answer = read(answer);
    assert_eq!(answer["ok"], true, "{answer}");
    match answer["outputs"].take() {
        Value::Array(outputs) => outputs,
        other => panic!("{other}"),
    }
}

/// The events of an event file, each as the payload a page gives.
pub fn payloads(events: &str) -> Vec<String> {
    StreamingEventReader::new(events.as_bytes())
        .map(|event| event.unwrap_or_else(|e| panic!("{e}")).to_sink_payload())
        .map(|payload| String::from_utf8(payload).unwrap())
        .collect()
}

/// What a page gets from a whole input.
pub struct Run {
    /// Each output, as `varpulis simulate` prints it.
    pub emits: Vec<Value>,
    /// The `connector` and the `topic` of each, `null` when it has neither.
    pub sent_to: Vec<Value>,
    pub losses: Value,
}

/// Give a program its `events`, one at a time or in one array, then end the
/// input.
pub fn run(vpl: &str, events: &[String], in_a_batch: bool) -> Run {
    let mut engine = loaded(vpl);
    let mut given = if in_a_batch {
        outputs(&engine.process_batch(&format!("[{}]", events.join(", "))))
    } else {
        let each = events.iter().map(|event| engine.process_event(event));
        each.flat_map(|answer| outputs(&answer)).collect()
    };
    given.extend(outputs(&engine.finish()));
    Run {
        emits: given.iter().map(printed).collect(),
        sent_to: given.iter().map(sent_to).collect(),
        losses: read(&engine.losses()),
    }
}

/// An output as the command prints it: its type, unless a field of its own
/// says one, its time and its fields.
fn printed(output: &Value) -> Value {
    let mut line = output["event"].as_object().unwrap().clone();
    line.entry("event_type")
        .or_insert_with(|| output["event_type"].clone());
    line.insert("timestamp".to_string(), output["timestamp"].clone());
    Value::Object(line)
}

fn sent_to(output: &Value) -> Value {
    let to = ["connector", "topic"].map(|key| Some((key.to_string(), output.get(key)?.clone())));
    let to: serde_json::Map<_, _> = to.into_iter().flatten().collect();
    if to.is_empty() {
        Value::Null
    } else {
        Value::Object(to)
    }
}
