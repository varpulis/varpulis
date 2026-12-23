//! # Varpulis Engine WASM
//!
//! The Varpulis engine compiled to WebAssembly: load a VPL program, give it
//! events, read its outputs, in a browser or any JavaScript runtime. It is
//! the engine that the `varpulis` command runs and that a host embeds
//! ([`varpulis_engine::Program`]): the same program and the same events give
//! the same results, but for the last digits of a float, the sign of a zero,
//! and calls that nest deep. The last digits may differ where `exp`, `log`,
//! `log10`, `pow`, `**`, `sin`, `cos` or `tan` computes the float: the command
//! has them from the machine's math library. Calls of functions nest 64 deep
//! here and 256 in the command (`docs/language/syntax.md`, Functions): an
//! expression that goes deeper has no value, and a program that computes one
//! as it loads is refused.
//!
//! ## Usage (JavaScript/TypeScript)
//!
//! Every method answers with JSON text.
//!
//! ```javascript
//! import { WasmEngine } from '@varpulis/engine';
//!
//! const engine = new WasmEngine();
//! const loaded = JSON.parse(engine.load(`
//!   event Sensor:
//!     temperature: float
//!     zone: str
//!
//!   stream Hot = Sensor
//!     .where(temperature > 100)
//!     .emit(zone: zone, temp: temperature)
//! `));
//! // loaded: {"ok":true,"streams":["Hot"]}
//!
//! const answer = JSON.parse(engine.processEvent(
//!   '{"event_type":"Sensor","timestamp":1767225600000,"temperature":150,"zone":"A"}'));
//! // answer: {"ok":true,"outputs":[{"stream":"Hot","event_type":"Hot",
//! //          "event":{"zone":"A","temp":150},"timestamp":"2026-01-01T00:00:00Z"}]}
//! ```
//!
//! ## Events
//!
//! An event is one flat JSON object, read as a host reads a payload. The text
//! under `event_type` is its type; without one, the type is the text under
//! `type`, or the name of a Windows event, from its `EventID` and its
//! `Channel`. Every other field is a field of the event with the value it
//! has, a list or an object included. An integer past the signed 64-bit ones
//! is the text of its digits.
//!
//! ## Time
//!
//! An event carries its time in a field such as `timestamp`, in epoch
//! milliseconds or RFC 3339 (`docs/language/syntax.md`, The time of an event,
//! gives the others). One that carries none has the time at which the page
//! gives it.
//!
//! Windows, joins, `.within()` and `timer()` go by the times of the events,
//! not by the clock of the page. A `timer()` fires when the page gives an
//! event of its time or later, whatever its type. A time window closes by the
//! clocks of the types it reads, and so does an absence
//! (`docs/reference/windows-aggregations.md`, When windows close): an event of
//! another type does not close it. A page that wants its windows closed while
//! a type is silent calls `finish()` at the end: the time windows still open
//! give what they hold, as at the end of the file that `varpulis simulate`
//! reads.
//!
//! ## What is left out
//!
//! `losses()` counts what the program let go of without an error, such as an
//! event that had no value for a condition, that came too late, or that was
//! cut to the limits of an event.
//!
//! ## When a method throws
//!
//! What is wrong with a program or an event is in the answer, under `error`.
//! A method that throws has stopped the engine. After a `RangeError`, which
//! says that the page's stack ran out, make a new `WasmEngine`: the one that
//! threw cannot be used again. After any other error, load the module again:
//! `lastPanic()` says why, when it was a panic.

use std::sync::Arc;

use serde::Serialize;
use serde_json::value::RawValue;
use varpulis_core::event::FxIndexMap;
use varpulis_core::Value;
use varpulis_engine::{
    CompileOptions, DateTime, Emit, Error, PipelineGraph, Program, TimerClock, Utc,
};
use wasm_bindgen::prelude::*;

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

/// The last panic's message, kept by the hook of [`capture_panics`]: in
/// WebAssembly a panic aborts as a bare `unreachable` trap, and this is what
/// the page can say about it instead.
static LAST_PANIC: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());

/// Keep the message of a panic from now on, and report it as it was. Called
/// by [`simulate`] and by the constructor of [`WasmEngine`], through which a
/// page comes to every method.
fn capture_panics() {
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        let report = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if let Ok(mut last) = LAST_PANIC.lock() {
                *last = info.to_string();
            }
            report(info);
        }));
    });
}

/// The message of the last panic in this instance, empty if none. After a
/// panic the instance is not to be used again: the page reloads it.
#[wasm_bindgen(js_name = "lastPanic")]
pub fn last_panic() -> String {
    LAST_PANIC.lock().map(|s| s.clone()).unwrap_or_default()
}

/// A VPL engine for a page: `load()` a program, give it events with
/// `processEvent()` or `processBatch()`, and end the input with `finish()`.
#[wasm_bindgen]
#[derive(Debug, Default)]
pub struct WasmEngine {
    /// The program loaded, with all that it holds.
    program: Option<Program>,
    /// The events cut to the limits of an event in the arrays the program
    /// took none of. It counts an event as it reads it.
    cut_in_refused: u64,
    /// What `setTrace` said: it stands for the programs loaded after it too.
    trace: bool,
}

/// What `load` and `validate` answer.
#[derive(Serialize)]
struct Checked<'a> {
    ok: bool,
    /// The program's streams, in the order written. Given by `load` alone.
    #[serde(skip_serializing_if = "Option::is_none")]
    streams: Option<&'a [String]>,
    /// Why the program is refused.
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    /// The warnings on a program that is not: what runs, and likely not as
    /// meant.
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    warnings: &'a [String],
}

/// What `processEvent`, `processBatch` and `finish` answer.
#[derive(Serialize)]
struct Given<'a> {
    ok: bool,
    outputs: Vec<OutputEvent<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// An output: one for each `.to()` an event goes by
/// (`docs/language/syntax.md`, Output Routing).
#[derive(Serialize)]
struct OutputEvent<'a> {
    /// The stream the output came from.
    stream: &'a str,
    /// The connector of the `.to()` it goes by, when it goes by one.
    #[serde(skip_serializing_if = "Option::is_none")]
    connector: Option<&'a str>,
    /// The topic of this event, when that `.to()` or its connector names one.
    #[serde(skip_serializing_if = "Option::is_none")]
    topic: Option<&'a str>,
    /// The event's type: the stream's name, the `T` of its `.emit as T()`,
    /// or the type a function's `emit` gave it in its `.process()`.
    event_type: &'a str,
    /// The event's fields, in the order the program writes them.
    event: &'a FxIndexMap<Arc<str>, Value>,
    timestamp: &'a DateTime<Utc>,
}

impl<'a> From<&'a Emit> for OutputEvent<'a> {
    fn from(emit: &'a Emit) -> Self {
        let sink = emit.sink.as_ref();
        Self {
            stream: &emit.stream,
            connector: sink.map(|sink| sink.connector_name.as_str()),
            topic: sink.and_then(|sink| sink.topic.as_deref()),
            event_type: &emit.event.event_type,
            event: &emit.event.data,
            timestamp: &emit.event.timestamp,
        }
    }
}

#[wasm_bindgen]
impl WasmEngine {
    /// An engine with no program.
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        capture_panics();
        Self::default()
    }

    /// Load a program, in place of the one loaded before. Returns JSON:
    /// `{ ok, streams, error?, warnings? }`: the program's streams in the
    /// order written, then the errors of a program that is refused, or the
    /// warnings on one that is not, as `varpulis check` gives them. `warnings`
    /// has a text for each line: the hint of a warning is one of its own.
    ///
    /// The program starts from nothing: what the one before held, its losses
    /// and its trace go with it. A program that is refused changes nothing:
    /// the one loaded before, if there is one, stays with all that it holds,
    /// and takes the events that follow.
    pub fn load(&mut self, vpl: &str) -> String {
        after_trap();
        match compile(vpl) {
            Ok(mut program) => {
                program.set_trace(self.trace);
                self.cut_in_refused = 0;
                let program = self.program.insert(program);
                json(&Checked {
                    ok: true,
                    streams: Some(program.streams()),
                    error: None,
                    warnings: program.warnings(),
                })
            }
            Err(e) => json(&Checked {
                ok: false,
                streams: Some(&[]),
                error: Some(e.to_string()),
                warnings: &[],
            }),
        }
    }

    /// Give the program an event, a JSON object. Returns JSON:
    /// `{ ok, outputs, error? }`.
    ///
    /// ```json
    /// {"event_type": "Sensor", "timestamp": 1767225600000, "temperature": 150, "zone": "A"}
    /// ```
    ///
    /// Each output is `{ stream, connector?, topic?, event_type, event,
    /// timestamp }`: the stream it came from, the connector and the topic of
    /// the `.to()` it goes by, its type, its fields in the order the program
    /// writes them, and its time (RFC 3339, UTC).
    #[wasm_bindgen(js_name = "processEvent")]
    pub fn process_event(&mut self, event_json: &str) -> String {
        self.outputs(|program| {
            let event = program.read_json(event_json.as_bytes());
            let given = event.and_then(|event| program.feed(event));
            given.map_err(|e| e.to_string())
        })
    }

    /// Give the program the events of a JSON array, in order. Returns JSON as
    /// `processEvent` does, with the outputs of all of them.
    ///
    /// When an element of the array is not an event, the program takes none
    /// of them: `error` says which element it is (`events[2]: ...`, counted
    /// from 0) and what is wrong with it.
    #[wasm_bindgen(js_name = "processBatch")]
    pub fn process_batch(&mut self, events_json: &str) -> String {
        let mut cut_in_refused = 0;
        let answer = self.outputs(|program| {
            // Each element as it is written: the program reads it as it reads
            // an event that comes alone.
            let elements: Vec<&RawValue> = serde_json::from_str(events_json)
                .map_err(|e| format!("Invalid JSON array: {e}"))?;
            let cut = program.losses().inputs_cut;
            let events: Result<Vec<_>, _> = (elements.iter().enumerate())
                .map(|(i, element)| {
                    let event = program.read_json(element.get().as_bytes());
                    event.map_err(|e| format!("events[{i}]: {e}"))
                })
                .collect();
            if events.is_err() {
                cut_in_refused = program.losses().inputs_cut - cut;
            }
            program.feed_batch(events?).map_err(|e| e.to_string())
        });
        self.cut_in_refused += cut_in_refused;
        answer
    }

    /// End the input, as at the end of the file that `varpulis simulate`
    /// reads: every time window still open gives its result, and so does what
    /// still waits though the events have passed its time, an absence or a
    /// closure that ends its pattern under `.longest()` or `.subsets()`.
    /// Returns JSON as `processEvent` does.
    ///
    /// It is the last call of an input: `load` the program again to give it
    /// another. A page that does not call it gets what the times of its
    /// events have closed.
    pub fn finish(&mut self) -> String {
        self.outputs(|program| program.end_of_input().map_err(|e| e.to_string()))
    }

    /// What the program let go of without an error since it was loaded, as
    /// JSON: every counter of `simulate`'s `losses`, zeros included. An array
    /// that `processBatch` refuses counts nothing.
    pub fn losses(&self) -> String {
        let losses = self.program.as_ref().map(Program::losses);
        let mut losses = losses.unwrap_or_default();
        losses.inputs_cut -= self.cut_in_refused;
        json(&simulate::Losses::from(losses))
    }

    /// The program's streams and their operators as a graph, in JSON:
    /// `{ nodes, edges }`, both empty when no program is loaded. The
    /// parameters of a `.from()` and a `.to()` are there by name, and the
    /// topic alone with its value.
    #[wasm_bindgen(js_name = "getTopology")]
    pub fn get_topology(&self) -> String {
        let graph = self.program.as_ref().map(Program::graph).transpose();
        let none = || PipelineGraph {
            nodes: Vec::new(),
            edges: Vec::new(),
        };
        // The program's text, which this reads again, parsed when it was
        // loaded: there is a graph whenever there is a program.
        json(&graph.ok().flatten().unwrap_or_else(none))
    }

    /// The names of the program's streams, in the order written, as a JSON
    /// array.
    #[wasm_bindgen(js_name = "getStreams")]
    pub fn get_streams(&self) -> String {
        let streams = self.program.as_ref().map(Program::streams);
        json(streams.unwrap_or_default())
    }

    /// Keep a trace of the events given from now on, or stop: `drainTrace`
    /// gives it. It holds for the programs loaded after this call too.
    #[wasm_bindgen(js_name = "setTrace")]
    pub fn set_trace(&mut self, enabled: bool) {
        self.trace = enabled;
        if let Some(program) = &mut self.program {
            program.set_trace(enabled);
        }
    }

    /// The entries of the trace since the last call, as a JSON array of texts.
    #[wasm_bindgen(js_name = "drainTrace")]
    pub fn drain_trace(&mut self) -> String {
        let entries = self.program.as_mut().map(Program::take_trace);
        let entries = entries.unwrap_or_default();
        let entries: Vec<String> = entries.iter().map(|e| format!("{e:?}")).collect();
        json(&entries)
    }

    /// What `load` would say of a program, without loading it. Returns JSON:
    /// `{ ok, error?, warnings? }`, the warnings as `load` gives them.
    pub fn validate(&self, vpl: &str) -> String {
        after_trap();
        let program = compile(vpl);
        json(&Checked {
            ok: program.is_ok(),
            streams: None,
            error: program.as_ref().err().map(ToString::to_string),
            warnings: program.as_ref().map_or(&[], Program::warnings),
        })
    }

    /// Whether a program is loaded.
    #[wasm_bindgen(js_name = "isLoaded")]
    pub fn is_loaded(&self) -> bool {
        self.program.is_some()
    }
}

impl WasmEngine {
    /// What the program gives for `ask`, as JSON.
    fn outputs(&mut self, ask: impl FnOnce(&mut Program) -> Result<Vec<Emit>, String>) -> String {
        after_trap();
        let given = match &mut self.program {
            Some(program) => ask(program),
            None => Err("no program is loaded".to_string()),
        };
        let (emits, error) = match given {
            Ok(emits) => (emits, None),
            Err(e) => (Vec::new(), Some(e)),
        };
        json(&Given {
            ok: error.is_none(),
            outputs: emits.iter().map(OutputEvent::from).collect(),
            error,
        })
    }
}

// =============================================================================
// Helpers
// =============================================================================

/// Compile a program as `varpulis check` and `varpulis simulate` do: its
/// timers go by the times of its events.
fn compile(vpl: &str) -> Result<Program, Error> {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    Program::compile_with(vpl, &options)
}

/// Each entry point starts from no open call. A trap (a `RangeError` on the
/// JavaScript engine's stack, a panic) unwinds without running Rust's
/// destructors, and the call levels it held would stay counted in this
/// instance, cutting every later recursion short.
fn after_trap() {
    varpulis_runtime::engine::evaluator::reset_open_calls();
}

fn json<T: Serialize + ?Sized>(value: &T) -> String {
    serde_json::to_string(value)
        .unwrap_or_else(|_| r#"{"ok":false,"error":"serialization failed"}"#.into())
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
        let error = json["error"].as_str().unwrap();
        assert!(error.starts_with("VPL does not parse: Line 1"), "{error}");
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
