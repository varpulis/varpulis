//! The playground's examples, run the way `varpulis simulate` runs them.
//!
//! `examples/playground/examples.json` lists each example: its program, its
//! input, every detection it must raise (the whole emitted object, timestamp
//! included), and one or more controls. A control edits the input or the
//! program to remove what the detection depends on (deliver the shipment,
//! let the agent block the host) and lists what the edited run emits
//! instead. So an example that stops detecting fails here, and so does one
//! that would detect whatever the input said.
//!
//! The run is the CLI's: `Program::compile_with` on event time, the `.evt`
//! file parsed by `EventFileParser`, every event fed in order, then
//! `end_of_input`. Every emit of every stream is kept, as the playground
//! shows them all.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde_json::Value;
use varpulis_engine::{CompileOptions, LossCounters, Program, TimerClock};
use varpulis_runtime::event_file::EventFileParser;

/// What the playground accepted per run when it was served.
const MAX_EVENTS_PER_RUN: usize = 10_000;
const MAX_VPL_LENGTH: usize = 50_000;

fn dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/playground")
        .canonicalize()
        .expect("examples/playground exists")
}

fn read(name: &str) -> String {
    let path = dir().join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn manifest() -> Vec<Value> {
    let raw = read("examples.json");
    match serde_json::from_str(&raw).expect("examples.json parses") {
        Value::Array(entries) => entries,
        other => panic!("examples.json is not a list: {other}"),
    }
}

fn str_field<'a>(entry: &'a Value, key: &str) -> &'a str {
    entry[key]
        .as_str()
        .unwrap_or_else(|| panic!("{key} missing or not a string in {entry}"))
}

fn list<'a>(entry: &'a Value, key: &str) -> &'a [Value] {
    entry[key]
        .as_array()
        .unwrap_or_else(|| panic!("{key} missing or not a list in {entry}"))
}

struct Run {
    events: usize,
    emits: Vec<Value>,
    losses: LossCounters,
}

fn run(id: &str, vpl: &str, evt: &str) -> Run {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    let mut program =
        Program::compile_with(vpl, &options).unwrap_or_else(|e| panic!("{id}: compile: {e}"));
    let events = EventFileParser::parse(evt).unwrap_or_else(|e| panic!("{id}: events: {e}"));
    let count = events.len();
    let mut emits = Vec::new();
    for timed in events {
        for emit in program
            .feed(timed.event)
            .unwrap_or_else(|e| panic!("{id}: feed: {e}"))
        {
            emits.push(emit.to_json());
        }
    }
    for emit in program
        .end_of_input()
        .unwrap_or_else(|e| panic!("{id}: end of input: {e}"))
    {
        emits.push(emit.to_json());
    }
    Run {
        events: count,
        emits,
        losses: program.losses(),
    }
}

/// Apply a control's edits; each `find` must occur exactly once, so an
/// edit cannot silently stop applying when the input changes.
fn edit(id: &str, text: &str, edits: &[Value]) -> String {
    let mut out = text.to_string();
    for e in edits {
        let find = str_field(e, "find");
        let replace = str_field(e, "replace");
        let n = out.matches(find).count();
        assert_eq!(n, 1, "{id}: control edit {find:?} occurs {n} times");
        out = out.replacen(find, replace, 1);
    }
    out
}

fn show(emits: &[Value]) -> String {
    emits
        .iter()
        .map(|e| format!("    {e}"))
        .collect::<Vec<_>>()
        .join("\n")
}

const LOSSES: [&str; 9] = [
    "runs_dropped",
    "runs_evicted",
    "filters_without_value",
    "timer_periods_skipped",
    "calls_cut",
    "values_left_out",
    "statements_without_value",
    "times_unreadable",
    "late_events",
];

/// What a run may let go: the entry's `losses`, each counter 0 when not
/// listed. A control that removes what the example depends on can show a
/// loss (without its watermark, late readings are dropped and counted).
fn want_losses(id: &str, entry: &Value) -> [u64; 9] {
    if let Some(listed) = entry.get("losses") {
        let listed = listed
            .as_object()
            .unwrap_or_else(|| panic!("{id}: losses is not an object"));
        for key in listed.keys() {
            assert!(
                LOSSES.contains(&key.as_str()),
                "{id}: no loss counter {key}"
            );
        }
    }
    LOSSES.map(|key| entry["losses"][key].as_u64().unwrap_or(0))
}

fn assert_losses(id: &str, what: &str, losses: &LossCounters, want: [u64; 9]) {
    assert_eq!(
        [
            losses.runs_dropped,
            losses.runs_evicted,
            losses.filters_without_value,
            losses.timer_periods_skipped,
            losses.calls_cut,
            losses.values_left_out,
            losses.statements_without_value,
            losses.times_unreadable,
            losses.late_events
        ],
        want,
        "{id} ({what}): the engine let go of other events than listed: {losses:?}"
    );
}

#[test]
fn every_example_raises_exactly_its_detections() {
    let mut failures = Vec::new();
    for entry in manifest() {
        let id = str_field(&entry, "id");
        let vpl = read(str_field(&entry, "vpl"));
        let evt = read(str_field(&entry, "events"));
        let expect = list(&entry, "expect");
        assert!(
            !expect.is_empty(),
            "{id}: an example that detects nothing shows nothing"
        );

        let got = run(id, &vpl, &evt);
        assert!(got.events <= MAX_EVENTS_PER_RUN, "{id}: too many events");
        assert!(vpl.len() <= MAX_VPL_LENGTH, "{id}: program too long");
        assert_losses(id, "as shipped", &got.losses, want_losses(id, &entry));
        if got.emits != expect {
            failures.push(format!(
                "{id}: expected\n{}\n  got\n{}",
                show(expect),
                show(&got.emits)
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

#[test]
fn every_control_changes_the_outcome() {
    let mut failures = Vec::new();
    for entry in manifest() {
        let id = str_field(&entry, "id");
        let vpl = read(str_field(&entry, "vpl"));
        let evt = read(str_field(&entry, "events"));
        let expect = list(&entry, "expect");
        let controls = list(&entry, "controls");
        assert!(!controls.is_empty(), "{id}: no control");

        for control in controls {
            let what = str_field(control, "what");
            let edits = list(control, "edits");
            let (vpl, evt) = match str_field(control, "file") {
                "vpl" => (edit(id, &vpl, edits), evt.clone()),
                "events" => (vpl.clone(), edit(id, &evt, edits)),
                other => panic!("{id}: control file {other:?} is neither vpl nor events"),
            };
            let want = list(control, "expect");
            assert_ne!(
                want, expect,
                "{id} ({what}): a control that changes nothing proves nothing"
            );
            let got = run(id, &vpl, &evt);
            assert_losses(id, what, &got.losses, want_losses(id, control));
            if got.emits != want {
                failures.push(format!(
                    "{id} ({what}): expected\n{}\n  got\n{}",
                    show(want),
                    show(&got.emits)
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

#[test]
fn the_manifest_and_the_directory_agree() {
    let entries = manifest();
    let mut ids = BTreeSet::new();
    let mut listed = BTreeSet::new();
    for entry in &entries {
        let id = str_field(entry, "id");
        assert!(ids.insert(id.to_string()), "{id} listed twice");
        for key in ["name", "category", "description"] {
            assert!(!str_field(entry, key).is_empty(), "{id}: empty {key}");
        }
        for key in ["vpl", "events"] {
            listed.insert(str_field(entry, key).to_string());
        }
        // Each program says, in its header, what it would take elsewhere.
        let vpl = read(str_field(entry, "vpl"));
        assert!(
            vpl.lines().any(|l| l.starts_with("# Elsewhere:")),
            "{id}: the header has no `# Elsewhere:` line"
        );
    }
    let on_disk: BTreeSet<String> = std::fs::read_dir(dir())
        .expect("read examples/playground")
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.extension()
                .is_some_and(|x| x.eq_ignore_ascii_case("vpl") || x.eq_ignore_ascii_case("evt"))
        })
        .map(|p| {
            p.file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    assert_eq!(
        on_disk, listed,
        "every .vpl and .evt in examples/playground must be in examples.json, and only those"
    );
}
