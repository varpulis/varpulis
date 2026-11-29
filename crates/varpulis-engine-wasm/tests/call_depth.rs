//! In WebAssembly, user-function calls nest at most 64 deep. Run with
//! `wasm-pack test --release --node crates/varpulis-engine-wasm`.
//!
//! The wasm frames also run on the JavaScript engine's own stack, which no
//! wasm code can grow (about 1 MB in Node): 64 is what a body that holds its
//! recursive call deep inside an expression still fits in. Release only: an
//! unoptimised build's frames are several times larger.
#![cfg(all(target_arch = "wasm32", not(debug_assertions)))]

use varpulis_engine_wasm::WasmEngine;
use wasm_bindgen_test::wasm_bindgen_test;

/// `f(n)` is `n`, `n + 1` calls deep, its call `ops` operators deep in the
/// body.
fn program(ops: usize) -> String {
    let body = format!("{}1 + f(n - 1)", "0 + ".repeat(ops));
    format!(
        "event T:\n    n: int\n\nfn f(n: int) -> int:\n    return if n <= 0 then 0 else {body}\n\nstream S = T\n    .emit(v: f(n))\n"
    )
}

fn engine(ops: usize) -> WasmEngine {
    let mut engine = WasmEngine::new();
    let loaded: serde_json::Value = serde_json::from_str(&engine.load(&program(ops))).unwrap();
    assert_eq!(loaded["ok"], true, "{loaded}");
    engine
}

/// The `v` emitted for `n`, or `None` when nothing is.
fn emitted(engine: &mut WasmEngine, n: i64) -> Option<String> {
    let out = engine.process_event(&format!(r#"{{"event_type": "T", "n": {n}}}"#));
    let out: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(out["ok"], true, "{out}");
    let outputs = out["outputs"].as_array().unwrap();
    assert!(outputs.len() <= 1, "{out}");
    outputs.first().map(|o| o["event"]["v"].to_string())
}

#[wasm_bindgen_test]
fn recursion_runs_to_64_and_is_cut_past_it() {
    let mut engine = engine(0);
    // 64 calls: f(63) down to f(0).
    assert_eq!(emitted(&mut engine, 63).as_deref(), Some("63"));
    for n in [64, 100_000] {
        assert_eq!(emitted(&mut engine, n), None, "n = {n}");
    }
    // The levels of a cut recursion are freed.
    assert_eq!(emitted(&mut engine, 10).as_deref(), Some("10"));
}

#[wasm_bindgen_test]
fn a_deep_body_runs_to_the_limit() {
    for ops in [20, 100, 200] {
        let mut engine = engine(ops);
        assert_eq!(
            emitted(&mut engine, 63).as_deref(),
            Some("63"),
            "{ops} operators"
        );
        assert_eq!(emitted(&mut engine, 64), None, "{ops} operators");
    }
}
