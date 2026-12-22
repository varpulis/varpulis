//! # Varpulis Engine WASM
//!
//! Full VPL engine compiled to WebAssembly.  Parse VPL programs, process events,
//! and receive output events — all in the browser or any JS/TS runtime.
//!
//! ## Usage (JavaScript/TypeScript)
//!
//! ```javascript
//! import { WasmEngine } from '@varpulis/engine';
//!
//! const engine = new WasmEngine();
//! engine.load(`
//!   event Sensor:
//!     temperature: float
//!     zone: str
//!
//!   stream Hot = Sensor
//!     .where(temperature > 100)
//!     .emit(zone: zone, temp: temperature)
//! `);
//!
//! const outputs = engine.processEvent('{"event_type":"Sensor","temperature":150,"zone":"A"}');
//! // outputs: [{"stream":"Hot","event_type":"Hot","event":{"zone":"A","temp":150},"timestamp":"..."}]
//! ```

use serde::Serialize;
use varpulis_runtime::engine::graph::program_to_graph;

pub mod simulate;

/// Run a VPL program over a `.evt` text the way `varpulis simulate` does:
/// timers on event time, every event fed in order, then the end of input.
///
/// Returns JSON: `{ ok, notes, events_in, emits, sent_to, losses }`. `notes`
/// are the errors and warnings, each with its `file` (`"program"` or
/// `"events"`) and, when it has one, its 1-based `line` and `column`;
/// `sent_to` says for each emit the `connector` and the `topic` of the `.to()`
/// it goes by, `null` when it goes by none; `losses` always carries every
/// counter of [`simulate::Losses`], zeros included. See [`simulate::run`].
#[wasm_bindgen]
pub fn simulate(vpl: &str, events: &str) -> String {
    capture_panics();
    after_trap();
    json(&simulate::run(vpl, events))
}

/// The last panic's message, kept by [`simulate`]'s panic hook: in
/// WebAssembly a panic aborts as a bare `unreachable` trap, and this is what
/// the page can say about it instead.
static LAST_PANIC: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());

fn capture_panics() {
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        std::panic::set_hook(Box::new(|info| {
            if let Ok(mut last) = LAST_PANIC.lock() {
                *last = info.to_string();
            }
        }));
    });
}

/// The message of the last panic in this instance, empty if none. After a
/// panic the instance is not to be used again: the page reloads it.
#[wasm_bindgen(js_name = "lastPanic")]
pub fn last_panic() -> String {
    LAST_PANIC.lock().map(|s| s.clone()).unwrap_or_default()
}
use varpulis_runtime::engine::Output;
use varpulis_runtime::Engine;
use wasm_bindgen::prelude::*;

/// WASM-accessible VPL engine.
///
/// Create with `new WasmEngine()`, load VPL via `load()`, process events via
/// `processEvent()` or `processBatch()`, and receive output events as JSON.
#[wasm_bindgen]
pub struct WasmEngine {
    engine: Engine,
    program_source: String,
    program_loaded: bool,
}

impl std::fmt::Debug for WasmEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmEngine")
            .field("program_loaded", &self.program_loaded)
            .finish()
    }
}

impl Default for WasmEngine {
    fn default() -> Self {
        Self {
            engine: Engine::new_sync(),
            program_source: String::new(),
            program_loaded: false,
        }
    }
}

/// JSON result for load/reload operations.
#[derive(Serialize)]
struct LoadResult {
    ok: bool,
    streams: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    /// The validator's warnings on a program that loads, formatted as
    /// `varpulis check` prints them: what runs, and likely not as meant.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
}

/// JSON result for event processing: one for each `.to()` an event goes by,
/// as the page says (`docs/language/syntax.md`, Output Routing).
#[derive(Serialize)]
struct OutputEvent {
    /// The stream the output came from.
    stream: String,
    /// The connector of the `.to()` it goes by, when it goes by one.
    #[serde(skip_serializing_if = "Option::is_none")]
    connector: Option<String>,
    /// The topic of this event, when that `.to()` or its connector names one.
    #[serde(skip_serializing_if = "Option::is_none")]
    topic: Option<String>,
    /// The event's type: the stream's name, the `T` of its `.emit as T()`,
    /// or the type a function's `emit` gave it in its `.process()`.
    event_type: String,
    /// The event's fields.
    event: serde_json::Value,
    timestamp: String,
}

/// JSON result for processing.
#[derive(Serialize)]
struct ProcessResult {
    ok: bool,
    outputs: Vec<OutputEvent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[wasm_bindgen]
impl WasmEngine {
    /// Create a new engine instance.
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Load a VPL program.  Returns JSON: `{ ok, streams, error?, warnings? }`,
    /// `warnings` being the validator's, as `varpulis check` prints them.
    ///
    /// Replaces any previously loaded program.  Call this before processing events.
    pub fn load(&mut self, vpl: &str) -> String {
        after_trap();
        let program = match varpulis_parser::parse(vpl) {
            Ok(p) => p,
            Err(e) => {
                return json(&LoadResult {
                    ok: false,
                    streams: vec![],
                    error: Some(format!("Parse error: {e}")),
                    warnings: vec![],
                });
            }
        };

        // What this engine does not run is refused, and any other error is
        // reported with it.
        let unsupported = varpulis_core::validate::support::check_engine_support(
            &program,
            varpulis_core::validate::support::EngineSupport::WITHOUT_TIMERS,
        );
        // What the validator refuses is refused here too, as by
        // `varpulis check` and `Program::compile`.
        let validation = varpulis_core::validate::validate(vpl, &program);
        if validation.has_errors() {
            let refused = varpulis_core::validate::ValidationResult {
                diagnostics: validation
                    .diagnostics
                    .into_iter()
                    .chain(unsupported.diagnostics)
                    .collect(),
            };
            return json(&LoadResult {
                ok: false,
                streams: vec![],
                error: Some(format!("Load error: {}", refused.format(vpl).trim_end())),
                warnings: vec![],
            });
        }
        if unsupported.has_errors() {
            let mut error = format!("Load error: {}", unsupported.format(vpl).trim_end());
            if let Some(e) = Engine::new_sync().error_beside(&program) {
                error.push_str(&format!("\n{e}"));
            }
            return json(&LoadResult {
                ok: false,
                streams: vec![],
                error: Some(error),
                warnings: vec![],
            });
        }

        match self.engine.load(&program) {
            Ok(()) => {
                self.program_source = vpl.to_string();
                self.program_loaded = true;
                let streams = self
                    .engine
                    .stream_names()
                    .into_iter()
                    .map(String::from)
                    .collect();
                json(&LoadResult {
                    ok: true,
                    streams,
                    error: None,
                    warnings: validation.format(vpl).lines().map(str::to_string).collect(),
                })
            }
            Err(e) => json(&LoadResult {
                ok: false,
                streams: vec![],
                error: Some(format!("Load error: {e}")),
                warnings: vec![],
            }),
        }
    }

    /// Process a single event (JSON object).  Returns JSON: `{ ok, outputs, error? }`.
    ///
    /// The event JSON must include an `event_type` field matching a declared event type.
    /// Additional fields are the event data.
    ///
    /// ```json
    /// {"event_type": "Sensor", "temperature": 150, "zone": "A"}
    /// ```
    #[wasm_bindgen(js_name = "processEvent")]
    pub fn process_event(&mut self, event_json: &str) -> String {
        after_trap();
        let event = match parse_event(event_json) {
            Ok(e) => e,
            Err(msg) => {
                return json(&ProcessResult {
                    ok: false,
                    outputs: vec![],
                    error: Some(msg),
                });
            }
        };

        match self.engine.process_batch_sync_outputs(vec![event]) {
            Ok(outputs) => json(&ProcessResult {
                ok: true,
                outputs: outputs.into_iter().map(output_event).collect(),
                error: None,
            }),
            Err(e) => json(&ProcessResult {
                ok: false,
                outputs: vec![],
                error: Some(format!("Processing error: {e}")),
            }),
        }
    }

    /// Process a batch of events (JSON array of objects).  Returns JSON: `{ ok, outputs, error? }`.
    #[wasm_bindgen(js_name = "processBatch")]
    pub fn process_batch(&mut self, events_json: &str) -> String {
        after_trap();
        let events: Vec<serde_json::Value> = match serde_json::from_str(events_json) {
            Ok(v) => v,
            Err(e) => {
                return json(&ProcessResult {
                    ok: false,
                    outputs: vec![],
                    error: Some(format!("Invalid JSON array: {e}")),
                });
            }
        };

        let parsed: Result<Vec<_>, _> = events
            .iter()
            .map(|v| {
                let s = serde_json::to_string(v).unwrap_or_default();
                parse_event(&s)
            })
            .collect();

        let events = match parsed {
            Ok(e) => e,
            Err(msg) => {
                return json(&ProcessResult {
                    ok: false,
                    outputs: vec![],
                    error: Some(msg),
                });
            }
        };

        match self.engine.process_batch_sync_outputs(events) {
            Ok(outputs) => json(&ProcessResult {
                ok: true,
                outputs: outputs.into_iter().map(output_event).collect(),
                error: None,
            }),
            Err(e) => json(&ProcessResult {
                ok: false,
                outputs: vec![],
                error: Some(format!("Processing error: {e}")),
            }),
        }
    }

    /// Get the pipeline topology as a JSON graph.
    #[wasm_bindgen(js_name = "getTopology")]
    pub fn get_topology(&self) -> String {
        if self.program_source.is_empty() {
            return r#"{"nodes":[],"edges":[]}"#.to_string();
        }
        match varpulis_parser::parse(&self.program_source) {
            Ok(program) => {
                let graph = program_to_graph(&program);
                serde_json::to_string(&graph)
                    .unwrap_or_else(|_| r#"{"nodes":[],"edges":[]}"#.into())
            }
            Err(_) => r#"{"nodes":[],"edges":[]}"#.to_string(),
        }
    }

    /// Get loaded stream names as a JSON array.
    #[wasm_bindgen(js_name = "getStreams")]
    pub fn get_streams(&self) -> String {
        let streams: Vec<&str> = self.engine.stream_names();
        serde_json::to_string(&streams).unwrap_or_else(|_| "[]".into())
    }

    /// Enable or disable trace mode.
    #[wasm_bindgen(js_name = "setTrace")]
    pub fn set_trace(&mut self, enabled: bool) {
        self.engine.set_trace_enabled(enabled);
    }

    /// Drain trace entries as a JSON array.
    #[wasm_bindgen(js_name = "drainTrace")]
    pub fn drain_trace(&mut self) -> String {
        let entries = self.engine.drain_trace();
        let json_entries: Vec<serde_json::Value> = entries
            .into_iter()
            .map(|e| serde_json::to_value(format!("{e:?}")).unwrap_or_default())
            .collect();
        serde_json::to_string(&json_entries).unwrap_or_else(|_| "[]".into())
    }

    /// Validate VPL without loading.  Returns JSON: `{ ok, error? }`.
    ///
    /// Refuses what [`WasmEngine::load`] refuses before loading: a parse
    /// error, or a construct this engine does not run (E100 to E104).
    pub fn validate(&self, vpl: &str) -> String {
        match varpulis_parser::parse(vpl) {
            Ok(program) => {
                let unsupported = varpulis_core::validate::support::check_engine_support(
                    &program,
                    varpulis_core::validate::support::EngineSupport::WITHOUT_TIMERS,
                );
                if unsupported.has_errors() {
                    let error = unsupported.format(vpl).trim_end().to_string();
                    json(&serde_json::json!({"ok": false, "error": error}))
                } else {
                    r#"{"ok":true}"#.to_string()
                }
            }
            Err(e) => {
                let error = format!("{e}");
                json(&serde_json::json!({"ok": false, "error": error}))
            }
        }
    }

    /// Check if a program is loaded.
    #[wasm_bindgen(js_name = "isLoaded")]
    pub fn is_loaded(&self) -> bool {
        self.program_loaded
    }
}

// =============================================================================
// Helpers
// =============================================================================

/// Each entry point starts from no open call. A trap (a `RangeError` on the
/// JavaScript engine's stack, a panic) unwinds without running Rust's
/// destructors, and the call levels it held would stay counted in this
/// instance, cutting every later recursion short.
fn after_trap() {
    varpulis_runtime::engine::evaluator::reset_open_calls();
}

fn json<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value)
        .unwrap_or_else(|_| r#"{"ok":false,"error":"serialization failed"}"#.into())
}

fn parse_event(json_str: &str) -> Result<varpulis_core::Event, String> {
    let value: serde_json::Value =
        serde_json::from_str(json_str).map_err(|e| format!("Invalid JSON: {e}"))?;

    let event_type = value
        .get("event_type")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "Missing 'event_type' field".to_string())?;

    let mut event = varpulis_core::Event::new(event_type);

    if let Some(obj) = value.as_object() {
        for (key, val) in obj {
            if key == "event_type" || key == "timestamp" {
                continue;
            }
            if let Some(v) = json_value_to_core_value(val) {
                event = event.with_field(key.as_str(), v);
            }
        }
    }

    Ok(event)
}

fn json_value_to_core_value(v: &serde_json::Value) -> Option<varpulis_core::Value> {
    match v {
        serde_json::Value::Null => Some(varpulis_core::Value::Null),
        serde_json::Value::Bool(b) => Some(varpulis_core::Value::Bool(*b)),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(varpulis_core::Value::Int)
            .or_else(|| n.as_f64().map(varpulis_core::Value::Float)),
        serde_json::Value::String(s) => Some(varpulis_core::Value::str(s)),
        _ => None,
    }
}

/// An output, with its event's type, the stream it came from and the `.to()`
/// it goes by.
fn output_event(output: Output) -> OutputEvent {
    let (stream, sink, event) = output.into_parts();
    let (connector, topic) = match sink {
        Some(sink) => (Some(sink.connector_name), sink.topic),
        None => (None, None),
    };
    let mut fields = serde_json::Map::new();
    for (key, value) in &event.data {
        fields.insert(key.to_string(), core_value_to_json(value));
    }
    OutputEvent {
        stream: stream.to_string(),
        connector,
        topic,
        event_type: event.event_type.to_string(),
        event: serde_json::Value::Object(fields),
        timestamp: event.timestamp.to_rfc3339(),
    }
}

fn core_value_to_json(v: &varpulis_core::Value) -> serde_json::Value {
    match v {
        varpulis_core::Value::Null => serde_json::Value::Null,
        varpulis_core::Value::Bool(b) => serde_json::Value::Bool(*b),
        varpulis_core::Value::Int(i) => serde_json::json!(*i),
        varpulis_core::Value::Float(f) => serde_json::json!(*f),
        varpulis_core::Value::Str(s) => serde_json::Value::String(s.to_string()),
        _ => serde_json::Value::String(format!("{v:?}")),
    }
}

// =============================================================================
// Tests (run natively, not in WASM)
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_engine() {
        let engine = WasmEngine::new();
        assert!(!engine.is_loaded());
        assert_eq!(engine.get_streams(), "[]");
    }

    #[test]
    fn test_load_valid_vpl() {
        let mut engine = WasmEngine::new();
        let result = engine.load("event T:\n    x: int\n\nstream S = T .where(x > 10) .emit(v: x)");
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(json["ok"], true);
        assert!(json["streams"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("S")));
        assert!(engine.is_loaded());
    }

    #[test]
    fn test_load_invalid_vpl() {
        let mut engine = WasmEngine::new();
        let result = engine.load("this is not valid vpl {{{{");
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(json["ok"], false);
        assert!(json["error"].as_str().unwrap().contains("Parse error"));
    }

    #[test]
    fn test_load_refuses_what_check_refuses() {
        // `.not(B)` with no sequence: the engine alone loaded it and emitted
        // the B events as the stream's own.
        let mut engine = WasmEngine::new();
        let result = engine.load("stream S = A\n    .not(B)\n    .emit(x: x)\n");
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(json["ok"], false);
        let error = json["error"].as_str().unwrap();
        assert!(error.contains("2:5: error[E020] `.not(B)`"), "{error}");
        assert!(!engine.is_loaded());
        let result =
            engine.load("stream S = A as a -> B as b\n    .forecast()\n    .emit(x: b.x)\n");
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(json["ok"], false);
        let error = json["error"].as_str().unwrap();
        assert!(error.contains("2:5: error[E090] .forecast()"), "{error}");
        assert!(!engine.is_loaded());
    }

    #[test]
    fn test_load_gives_the_warnings() {
        // A stream whose results go nowhere loads, with the warning
        // `varpulis check` gives.
        let mut engine = WasmEngine::new();
        let result = engine.load("stream S = A\n    .window(5s)\n    .aggregate(n: count())\n");
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(json["ok"], true);
        let warnings = json["warnings"].as_array().unwrap();
        assert!(
            warnings
                .iter()
                .any(|w| w.as_str().unwrap().contains("1:1: warning[W004]")),
            "{result}"
        );
        // A program with none has no `warnings` field.
        let result = engine.load("stream S = A\n    .emit(x: x)\n");
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert!(json.get("warnings").is_none(), "{result}");
    }

    #[test]
    fn test_an_emit_as_a_type_is_named_by_its_stream() {
        let mut engine = WasmEngine::new();
        let loaded = engine.load(
            "event A:\n    k: str\nevent Alert:\n    k: str\nstream S = A\n    .emit as Alert(k: k)\n",
        );
        assert!(loaded.contains("\"ok\":true"), "{loaded}");
        let result = engine.process_event(r#"{"event_type":"A","k":"u"}"#);
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        let outputs = json["outputs"].as_array().unwrap();
        assert_eq!(outputs.len(), 1, "{result}");
        assert_eq!(outputs[0]["stream"], "S");
    }

    /// The outputs of `program` for `T` events 1 and 2, fed one at a time
    /// to an engine and as one batch to another: for each, the outputs of
    /// `stream`, as its name and the output's `n`.
    fn outputs_of(program: &str, stream: &str) -> [Vec<String>; 2] {
        let of = |result: &str| -> Vec<String> {
            let json: serde_json::Value = serde_json::from_str(result).unwrap();
            json["outputs"]
                .as_array()
                .unwrap_or_else(|| panic!("{result}"))
                .iter()
                .filter(|o| o["stream"] == stream)
                .map(|o| format!("{} n={}", o["stream"], o["event"]["n"]))
                .collect()
        };
        let mut one = WasmEngine::new();
        let loaded = one.load(program);
        assert!(loaded.contains("\"ok\":true"), "{loaded}\n{program}");
        let mut each = of(&one.process_event(r#"{"event_type":"T","n":1}"#));
        each.extend(of(&one.process_event(r#"{"event_type":"T","n":2}"#)));
        let mut batch = WasmEngine::new();
        batch.load(program);
        let all =
            of(&batch.process_batch(r#"[{"event_type":"T","n":1},{"event_type":"T","n":2}]"#));
        [each, all]
    }

    /// A `.process()` whose function emits `X`, and a `.where()` with no
    /// `.emit()`, each with a `.to()`, and a `.process()` stream that builds
    /// its events again with `.aggregate()`: their outputs are named by the
    /// stream, whether a stream reads them or not.
    #[test]
    fn test_a_stream_is_named_the_same_whether_a_stream_reads_it_or_not() {
        let head = "connector Out = console()\n\nevent T:\n    n: int\n\nfn f(n: int):\n    emit X(n: n)\n\n";
        for (stream, reader, ns) in [
            (
                "stream S = T\n    .process(f(n))\n    .to(Out)\n",
                "stream R = X\n    .emit(n: n)\n",
                &[1, 2][..],
            ),
            (
                "stream S = T\n    .where(n > 0)\n    .to(Out)\n",
                "stream R = S\n    .emit(n: n)\n",
                &[1, 2][..],
            ),
            (
                "stream S = T\n    .process(f(n))\n    .window(2)\n    .aggregate(n: count())\n",
                "stream R = S\n    .emit(n: n)\n",
                &[2][..],
            ),
        ] {
            let named = |name: &str| -> Vec<String> {
                ns.iter().map(|n| format!("\"{name}\" n={n}")).collect()
            };
            let want = named("S");
            let unread = outputs_of(&format!("{head}{stream}"), "S");
            let read = format!("{head}{stream}\n{reader}");
            assert_eq!(unread, [want.clone(), want.clone()], "unread:\n{stream}");
            assert_eq!(
                outputs_of(&read, "S"),
                [want.clone(), want],
                "read:\n{stream}"
            );
            let r = named("R");
            assert_eq!(outputs_of(&read, "R"), [r.clone(), r], "read:\n{stream}");
        }
    }

    /// The outputs of `stream` in `program` for `T` events 1 and 2, fed one
    /// at a time and as one batch: each as its stream, its event's type and
    /// its `n`.
    fn typed_outputs(program: &str, stream: &str) -> [Vec<String>; 2] {
        let of = |result: &str| -> Vec<String> {
            let json: serde_json::Value = serde_json::from_str(result).unwrap();
            json["outputs"]
                .as_array()
                .unwrap_or_else(|| panic!("{result}"))
                .iter()
                .filter(|o| o["stream"] == stream)
                .map(|o| format!("{} {} n={}", o["stream"], o["event_type"], o["event"]["n"]))
                .collect()
        };
        let mut one = WasmEngine::new();
        let loaded = one.load(program);
        assert!(loaded.contains("\"ok\":true"), "{loaded}\n{program}");
        let mut each = of(&one.process_event(r#"{"event_type":"T","n":1}"#));
        each.extend(of(&one.process_event(r#"{"event_type":"T","n":2}"#)));
        let mut batch = WasmEngine::new();
        batch.load(program);
        let all =
            of(&batch.process_batch(r#"[{"event_type":"T","n":1},{"event_type":"T","n":2}]"#));
        [each, all]
    }

    /// Each output carries its event's type next to its stream: the type a
    /// function's `emit` names, whether a stream reads it or not, `T` after
    /// `.emit as T()`, and the stream's name after `.emit()`.
    #[test]
    fn test_each_output_carries_its_type() {
        let head = "event T:\n    n: int\n\nevent Alert:\n    n: int\n\nfn sort_out(n: int):\n    if n % 2 == 0:\n        emit Even(n: n)\n    else:\n        emit Odd(n: n)\n\n";
        let sorted = "stream S = T\n    .process(sort_out(n))\n";
        let want = vec![
            "\"S\" \"Odd\" n=1".to_string(),
            "\"S\" \"Even\" n=2".to_string(),
        ];
        for program in [
            format!("{head}{sorted}"),
            format!("{head}{sorted}\nstream R = Even\n    .emit(n: n)\n"),
        ] {
            assert_eq!(
                typed_outputs(&program, "S"),
                [want.clone(), want.clone()],
                "{program}"
            );
        }
        let read = format!("{head}{sorted}\nstream R = Even\n    .emit(n: n)\n");
        let r = vec!["\"R\" \"R\" n=2".to_string()];
        assert_eq!(typed_outputs(&read, "R"), [r.clone(), r]);
        for (stream, ty) in [
            ("stream S = T\n    .emit as Alert(n: n)\n", "Alert"),
            ("stream S = T\n    .emit(n: n)\n", "S"),
        ] {
            let want = vec![format!("\"S\" \"{ty}\" n=1"), format!("\"S\" \"{ty}\" n=2")];
            assert_eq!(
                typed_outputs(&format!("{head}{stream}"), "S"),
                [want.clone(), want],
                "{stream}"
            );
        }
    }

    /// An event two `.to()`s take is two outputs, each with the connector and
    /// the topic it goes to; a result that goes by none has neither.
    #[test]
    fn test_each_output_says_where_it_goes() {
        let mut engine = WasmEngine::new();
        let loaded = engine.load(
            "connector Bus = nats(url: \"nats://localhost:4222\")\n\
             connector Log = console()\n\
             stream S = T\n    .to(Bus, topic: \"t.\" + k)\n    .to(Log)\n    .where(n > 1)\n",
        );
        assert!(loaded.contains("\"ok\":true"), "{loaded}");
        let result = engine.process_batch(
            r#"[{"event_type":"T","k":"a","n":1},{"event_type":"T","k":"b","n":2}]"#,
        );
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        let outputs: Vec<_> = (json["outputs"].as_array().unwrap().iter())
            .map(|o| {
                let to = (o.get("connector"), o.get("topic"));
                let to = (to.0.and_then(|c| c.as_str()), to.1.and_then(|t| t.as_str()));
                (o["event"]["n"].as_i64().unwrap(), to)
            })
            .collect();
        assert_eq!(
            outputs,
            [
                (1, (Some("Bus"), Some("t.a"))),
                (1, (Some("Log"), None)),
                (2, (Some("Bus"), Some("t.b"))),
                (2, (Some("Log"), None)),
                (2, (None, None)),
            ],
            "{result}"
        );
    }

    #[test]
    fn test_process_event_matching() {
        let mut engine = WasmEngine::new();
        engine.load("event T:\n    x: int\n\nstream S = T .where(x > 10) .emit(v: x)");
        let result = engine.process_event(r#"{"event_type":"T","x":42}"#);
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(json["ok"], true);
        let outputs = json["outputs"].as_array().unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0]["stream"], "S");
        assert_eq!(outputs[0]["event"]["v"], 42);
    }

    #[test]
    fn test_process_event_filtered() {
        let mut engine = WasmEngine::new();
        engine.load("event T:\n    x: int\n\nstream S = T .where(x > 10) .emit(v: x)");
        let result = engine.process_event(r#"{"event_type":"T","x":5}"#);
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(json["ok"], true);
        assert!(json["outputs"].as_array().unwrap().is_empty());
    }

    #[test]
    fn test_process_batch() {
        let mut engine = WasmEngine::new();
        engine.load("event T:\n    x: int\n\nstream S = T .where(x > 10) .emit(v: x)");
        let result = engine.process_batch(
            r#"[{"event_type":"T","x":5},{"event_type":"T","x":42},{"event_type":"T","x":100}]"#,
        );
        let json: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(json["ok"], true);
        assert_eq!(json["outputs"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn test_get_topology() {
        let mut engine = WasmEngine::new();
        engine.load("event T:\n    x: int\n\nstream S = T .where(x > 10) .emit(v: x)");
        let topo = engine.get_topology();
        let json: serde_json::Value = serde_json::from_str(&topo).unwrap();
        assert!(!json["nodes"].as_array().unwrap().is_empty());
        assert!(!json["edges"].as_array().unwrap().is_empty());
    }

    #[test]
    fn test_validate() {
        let engine = WasmEngine::new();
        let valid = engine.validate("event T:\n    x: int");
        let json: serde_json::Value = serde_json::from_str(&valid).unwrap();
        assert_eq!(json["ok"], true);

        let invalid = engine.validate("not valid {{");
        let json: serde_json::Value = serde_json::from_str(&invalid).unwrap();
        assert_eq!(json["ok"], false);
    }
}
