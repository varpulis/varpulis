//! The call depth limit is the same in the WASM build: 256 calls. Run with
//! `wasm-pack test --release --node crates/varpulis-engine-wasm`.
//!
//! Release only: the wasm frames run on the JavaScript engine's own stack,
//! which no wasm code can grow (about 1 MB in Node), and an unoptimised
//! build's frames exhaust it before 256 levels.
#![cfg(all(target_arch = "wasm32", not(debug_assertions)))]

use varpulis_engine_wasm::WasmEngine;
use wasm_bindgen_test::wasm_bindgen_test;

const PROGRAM: &str = "event T:\n    n: int\n\nfn f(n: int) -> int:\n    return if n <= 0 then 0 else 1 + f(n - 1)\n\nstream S = T\n    .emit(v: f(n))\n";

fn process(engine: &mut WasmEngine, n: i64) -> serde_json::Value {
    let out = engine.process_event(&format!(r#"{{"event_type": "T", "n": {n}}}"#));
    serde_json::from_str(&out).unwrap()
}

#[wasm_bindgen_test]
fn recursion_runs_to_the_limit_and_is_cut_past_it() {
    let mut engine = WasmEngine::new();
    let loaded: serde_json::Value = serde_json::from_str(&engine.load(PROGRAM)).unwrap();
    assert_eq!(loaded["ok"], true, "{loaded}");

    let at_limit = process(&mut engine, 255);
    assert_eq!(at_limit["ok"], true, "{at_limit}");
    let outputs = at_limit["outputs"].as_array().unwrap();
    assert_eq!(outputs.len(), 1, "{at_limit}");
    assert!(outputs[0].to_string().contains("255"), "{at_limit}");

    for n in [256, 100_000] {
        let past = process(&mut engine, n);
        assert_eq!(past["ok"], true, "{past}");
        assert!(past["outputs"].as_array().unwrap().is_empty(), "{past}");
    }
}
