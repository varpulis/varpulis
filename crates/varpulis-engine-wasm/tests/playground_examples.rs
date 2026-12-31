//! The browser playground runs `simulate`, and another page the class
//! `WasmEngine`; this pins both to the examples' golden detections and
//! controls, the same ones
//! `crates/varpulis-engine/tests/playground_examples.rs` pins on the CLI's
//! run. So the page cannot show something the engine's own test does not.

mod common;

use std::path::{Path, PathBuf};

use serde_json::Value;
use varpulis_engine_wasm::simulate::{run, Losses};

fn dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/playground")
}

fn read(name: &str) -> String {
    std::fs::read_to_string(dir().join(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
}

fn check(id: &str, what: &str, vpl: &str, evt: &str, entry: &Value) {
    let want = &entry["expect"];
    let out = run(vpl, evt);
    assert!(out.ok, "{id} ({what}): {:?}", out.notes);
    assert!(
        out.notes.iter().all(|n| n.severity != "error"),
        "{id} ({what}): {:?}",
        out.notes
    );
    assert_eq!(out.losses, losses(entry), "{id} ({what})");
    assert_eq!(&Value::Array(out.emits), want, "{id} ({what})");
}

/// The counters `entry` lists, the others at 0.
fn losses(entry: &Value) -> Losses {
    let listed = |key: &str| entry["losses"][key].as_u64().unwrap_or(0);
    Losses {
        runs_dropped: listed("runs_dropped"),
        runs_evicted: listed("runs_evicted"),
        join_events_evicted: listed("join_events_evicted"),
        and_events_evicted: listed("and_events_evicted"),
        filters_without_value: listed("filters_without_value"),
        timer_periods_skipped: listed("timer_periods_skipped"),
        calls_cut: listed("calls_cut"),
        values_left_out: listed("values_left_out"),
        outputs_without_topic: listed("outputs_without_topic"),
        statements_without_value: listed("statements_without_value"),
        times_unreadable: listed("times_unreadable"),
        late_events: listed("late_events"),
        sequence_steps_out_of_order: listed("sequence_steps_out_of_order"),
        events_read_early: listed("events_read_early"),
        inputs_cut: listed("inputs_cut"),
        closure_events_unasked: listed("closure_events_unasked"),
        late_runs_cut: listed("late_runs_cut"),
        events_by_one_name: listed("events_by_one_name"),
    }
}

fn edit(text: &str, edits: &[Value]) -> String {
    let mut out = text.to_string();
    for e in edits {
        let find = e["find"].as_str().unwrap();
        assert_eq!(out.matches(find).count(), 1, "{find:?}");
        out = out.replacen(find, e["replace"].as_str().unwrap(), 1);
    }
    out
}

/// Runs `check` on every example, as it ships and under each of its controls.
fn each_case(check: impl Fn(&str, &str, &str, &str, &Value)) {
    let manifest: Vec<Value> = serde_json::from_str(&read("examples.json")).unwrap();
    for entry in &manifest {
        let id = entry["id"].as_str().unwrap();
        let vpl = read(entry["vpl"].as_str().unwrap());
        let evt = read(entry["events"].as_str().unwrap());
        check(id, "as shipped", &vpl, &evt, entry);
        for c in entry["controls"].as_array().unwrap() {
            let edits = c["edits"].as_array().unwrap();
            let (v, e) = match c["file"].as_str().unwrap() {
                "vpl" => (edit(&vpl, edits), evt.clone()),
                _ => (vpl.clone(), edit(&evt, edits)),
            };
            check(id, c["what"].as_str().unwrap(), &v, &e, c);
        }
    }
}

#[test]
fn simulate_gives_every_example_and_control_its_detections() {
    each_case(check);
}

/// The class gives them too, its events given one at a time or in one array.
#[test]
fn the_class_gives_every_example_and_control_its_detections() {
    each_case(|id, what, vpl, evt, entry| {
        let events = common::payloads(evt);
        let sent_to = serde_json::to_value(run(vpl, evt).sent_to).unwrap();
        for in_a_batch in [false, true] {
            let page = common::run(vpl, &events, in_a_batch);
            let what = format!("{id} ({what}), in a batch: {in_a_batch}");
            assert_eq!(Value::Array(page.emits), entry["expect"], "{what}");
            assert_eq!(Value::Array(page.sent_to), sent_to, "{what}");
            let losses = serde_json::to_value(losses(entry)).unwrap();
            assert_eq!(page.losses, losses, "{what}");
        }
    });
}
