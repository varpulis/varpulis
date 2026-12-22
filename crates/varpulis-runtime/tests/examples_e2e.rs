//! Execution gate for the shipped `examples/` and `demos/` VPL files.
//!
//! Modelled on `security_demo_e2e.rs`: load the file we actually ship, feed it
//! the data we actually ship, and assert on the output. `varpulis check` only
//! *parses* — it cannot tell a working example from one that emits nothing, and
//! three shipped examples were silently emitting nothing.
//!
//! Three layers, all mandatory:
//!
//! 1. [`EXAMPLE_CASES`] — every `.vpl` that has a sibling `.evt` is run and its
//!    exact output count asserted. Exact, not `>= 1`: an example whose output
//!    count moves is a regression worth looking at.
//! 2. [`every_vpl_evt_pair_is_covered`] — walks the tree and fails if a pair
//!    exists that the table does not mention, so a new example cannot be added
//!    without an assertion.
//! 3. [`every_datafree_vpl_loads`] — every `.vpl` with no `.evt` (most of
//!    `demos/`) must still parse AND compile into the engine.
//!
//! Known-failing engine behaviour is recorded in [`KNOWN_FAILING_EXAMPLES`],
//! [`LOAD_EXEMPT`] and [`known_failing`] as assertions on the *broken*
//! behaviour, so the day the engine is fixed they go red and force the record
//! to be updated. Nothing is silently tolerated, and nothing here fixes the
//! engine — engine semantics are owned elsewhere.

mod common;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::mpsc;

use common::Engine;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::event::Event;
use varpulis_runtime::event_file::EventFileParser;

// ===========================================================================
// Harness
// ===========================================================================

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root")
        .to_path_buf()
}

fn load_file(rel: &str) -> String {
    let full = workspace_root().join(rel);
    std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("read {}: {e}", full.display()))
}

/// Run a VPL program over an `.evt` file and collect what it emits: the
/// events, then the end of the input, as `varpulis simulate` runs a file.
///
/// The end of the input is not decoration: without it 25_watermarks emits
/// nothing and 08_session_window one session of its three, and a harness
/// that left it out would report working examples as broken — the mirror
/// image of the bug this file exists to catch.
fn run_example(vpl_rel: &str, evt_rel: &str) -> Vec<Event> {
    let code = load_file(vpl_rel);
    let program = parse(&code).unwrap_or_else(|e| panic!("{vpl_rel}: parse failed: {e:?}"));

    let events: Vec<Event> = EventFileParser::parse(&load_file(evt_rel))
        .unwrap_or_else(|e| panic!("{evt_rel}: parse failed: {e:?}"))
        .into_iter()
        .map(|te| te.event)
        .collect();
    assert!(!events.is_empty(), "{evt_rel} contains no events");

    let mut engine = varpulis_runtime::Engine::new_sync();
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{vpl_rel}: engine load failed: {e:?}"));
    let mut out = engine
        .process_batch_sync_collect(events)
        .unwrap_or_else(|e| panic!("{vpl_rel}: processing failed: {e:?}"));
    engine
        .flush_end_of_input_sync()
        .unwrap_or_else(|e| panic!("{vpl_rel}: end-of-input drain failed: {e:?}"));
    out.extend(engine.take_collected_outputs());
    out
}

fn field<'a>(e: &'a Event, name: &str) -> Option<&'a Value> {
    e.data.get(name)
}

// ===========================================================================
// 1. Every shipped .vpl/.evt pair, with its exact output count
// ===========================================================================

/// `(vpl, evt, expected output count)`.
///
/// Every count here was measured against the shipped files. A zero is NOT
/// allowed: an example that emits nothing does not demonstrate anything, which
/// is exactly the failure this file exists to prevent.
const EXAMPLE_CASES: &[(&str, &str, usize)] = &[
    ("examples/hvac_demo.vpl", "examples/hvac_demo.evt", 28),
    (
        "examples/financial_markets.vpl",
        "examples/financial_markets.evt",
        138,
    ),
    (
        "examples/vpl-by-example/19_join.vpl",
        "examples/vpl-by-example/19_join.evt",
        4,
    ),
    (
        "examples/vpl-by-example/01_hello_world.vpl",
        "examples/vpl-by-example/01_hello_world.evt",
        2,
    ),
    (
        "examples/vpl-by-example/02_filtering.vpl",
        "examples/vpl-by-example/02_filtering.evt",
        9,
    ),
    (
        "examples/vpl-by-example/03_event_declarations.vpl",
        "examples/vpl-by-example/03_event_declarations.evt",
        3,
    ),
    (
        "examples/vpl-by-example/04_field_selection.vpl",
        "examples/vpl-by-example/04_field_selection.evt",
        8,
    ),
    (
        "examples/vpl-by-example/05_tumbling_window.vpl",
        "examples/vpl-by-example/05_tumbling_window.evt",
        // Three, as its own .evt documents: "Window 1 (0s-5s) ... Window 2
        // (5s-10s) ... Window 3 (10s-15s)". It was recorded as 2 because the
        // final window was dropped at end of input until #218.
        3,
    ),
    (
        "examples/vpl-by-example/06_count_window.vpl",
        "examples/vpl-by-example/06_count_window.evt",
        2,
    ),
    (
        "examples/vpl-by-example/07_sliding_window.vpl",
        "examples/vpl-by-example/07_sliding_window.evt",
        4,
    ),
    (
        "examples/vpl-by-example/08_session_window.vpl",
        "examples/vpl-by-example/08_session_window.evt",
        3,
    ),
    (
        "examples/vpl-by-example/09_basic_aggregations.vpl",
        "examples/vpl-by-example/09_basic_aggregations.evt",
        1,
    ),
    (
        "examples/vpl-by-example/10_partitioned_aggregations.vpl",
        "examples/vpl-by-example/10_partitioned_aggregations.evt",
        2,
    ),
    (
        "examples/vpl-by-example/11_simple_sequence.vpl",
        "examples/vpl-by-example/11_simple_sequence.evt",
        2,
    ),
    (
        "examples/vpl-by-example/12_multi_step_sequence.vpl",
        "examples/vpl-by-example/12_multi_step_sequence.evt",
        1,
    ),
    (
        "examples/vpl-by-example/13_kleene_plus.vpl",
        "examples/vpl-by-example/13_kleene_plus.evt",
        3,
    ),
    (
        "examples/vpl-by-example/14_negation.vpl",
        "examples/vpl-by-example/14_negation.evt",
        1,
    ),
    (
        "examples/vpl-by-example/15_temporal_constraints.vpl",
        "examples/vpl-by-example/15_temporal_constraints.evt",
        // One, as its own .evt documents: "slow_traveler: US -> Japan in 2
        // hours → NO MATCH (exceeds 1h)". It was recorded as 2 because
        // `.within()` was enforced against arrival time until #219.
        1,
    ),
    (
        "examples/vpl-by-example/16_partition_by_patterns.vpl",
        "examples/vpl-by-example/16_partition_by_patterns.evt",
        // Was 4: the fourth alerted on bob, who never logged in successfully
        // (a closure followed by a step emitted before the step arrived).
        3,
    ),
    (
        "examples/vpl-by-example/17_reusable_patterns.vpl",
        "examples/vpl-by-example/17_reusable_patterns.evt",
        4,
    ),
    (
        "examples/vpl-by-example/18_match_all.vpl",
        "examples/vpl-by-example/18_match_all.evt",
        3,
    ),
    (
        "examples/vpl-by-example/20_merge.vpl",
        "examples/vpl-by-example/20_merge.evt",
        6,
    ),
    (
        "examples/vpl-by-example/21_functions.vpl",
        "examples/vpl-by-example/21_functions.evt",
        3,
    ),
    (
        "examples/vpl-by-example/22_conditional_expressions.vpl",
        "examples/vpl-by-example/22_conditional_expressions.evt",
        3,
    ),
    (
        "examples/vpl-by-example/23_forecasting.vpl",
        "examples/vpl-by-example/23_forecasting.evt",
        6,
    ),
    (
        "examples/vpl-by-example/25_watermarks.vpl",
        "examples/vpl-by-example/25_watermarks.evt",
        1,
    ),
    (
        "examples/vpl-by-example/27_strictly_increasing.vpl",
        "examples/vpl-by-example/27_strictly_increasing.evt",
        1,
    ),
    (
        "examples/vpl-by-example/28_strictly_decreasing.vpl",
        "examples/vpl-by-example/28_strictly_decreasing.evt",
        1,
    ),
    (
        "examples/vpl-by-example/29_seq_vs_arrow.vpl",
        "examples/vpl-by-example/29_seq_vs_arrow.evt",
        2,
    ),
    (
        "examples/vpl-by-example/30_emission_modes.vpl",
        "examples/vpl-by-example/30_emission_modes.evt",
        11,
    ),
    (
        "examples/vpl-by-example/31_array_semantics.vpl",
        "examples/vpl-by-example/31_array_semantics.evt",
        1,
    ),
    (
        "examples/vpl-by-example/32_and_or.vpl",
        "examples/vpl-by-example/32_and_or.evt",
        4,
    ),
];

/// Examples whose VPL is correct but which the ENGINE currently drops on the
/// floor. `(vpl, evt, observed_now, intended, why)`.
///
/// These assert the BROKEN count. When the engine is fixed the assertion trips,
/// which is the point — the entry then moves into [`EXAMPLE_CASES`] with its
/// intended count. Nothing here is a licence to leave an example unexercised.
const KNOWN_FAILING_EXAMPLES: &[(&str, &str, usize, usize, &str)] = &[
    // Empty, and it should stay that way.
];

/// Examples the load refuses, each with the code its header names
/// (`# engine-refuses:`). `(vpl, evt, code)`. Each keeps its `.evt` for the
/// day it loads again, when it moves into [`EXAMPLE_CASES`].
const REFUSED_EXAMPLES: &[(&str, &str, &str)] = &[
    // `.trend_aggregate()` is refused until it is rewritten from the
    // tutorial's definitions.
    (
        "examples/transaction_monitoring.vpl",
        "examples/transaction_monitoring.evt",
        "E090",
    ),
    (
        "examples/vpl-by-example/24_trend_aggregation.vpl",
        "examples/vpl-by-example/24_trend_aggregation.evt",
        "E090",
    ),
];

#[test]
fn refused_examples_are_refused_with_their_code() {
    for (vpl, _, code) in REFUSED_EXAMPLES {
        let source = load_file(vpl);
        assert!(
            source.contains(&format!("# engine-refuses: {code}")),
            "{vpl}: its header does not say `# engine-refuses: {code}`"
        );
        let program = parse(&source).unwrap_or_else(|e| panic!("{vpl}: parse failed: {e:?}"));
        let (tx, _rx) = mpsc::channel();
        let err = Engine::new(tx).load(&program).expect_err(vpl).to_string();
        assert!(err.contains(&format!("error[{code}]")), "{vpl}: {err}");
    }
}

#[test]
fn known_failing_examples_still_fail() {
    for (vpl, evt, observed, intended, why) in KNOWN_FAILING_EXAMPLES {
        let out = run_example(vpl, evt);
        assert_eq!(
            out.len(),
            *observed,
            "KNOWN-FAILING CASE MOVED: {vpl} now emits {} event(s), not the              recorded {observed}. If it emits the intended {intended}, delete              its KNOWN_FAILING_EXAMPLES entry and add it to EXAMPLE_CASES.\n\n             Recorded cause: {why}",
            out.len()
        );
    }
}

#[test]
fn every_example_emits_its_expected_output() {
    let mut failures: Vec<String> = Vec::new();

    for (vpl, evt, expected) in EXAMPLE_CASES {
        assert_ne!(
            *expected, 0,
            "{vpl}: an expectation of 0 outputs is never acceptable — an example \
             that emits nothing demonstrates nothing. Fix the example."
        );
        let out = run_example(vpl, evt);
        if out.len() != *expected {
            failures.push(format!(
                "  {vpl}: expected {expected} output event(s), got {}",
                out.len()
            ));
        }
    }

    assert!(
        failures.is_empty(),
        "shipped examples no longer produce their documented output:\n{}",
        failures.join("\n")
    );
}

// ===========================================================================
// 2. Coverage — no example may exist without an assertion
// ===========================================================================

fn collect_vpl_files() -> Vec<PathBuf> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                // Vendored/derived trees carry no shipped examples.
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                if name == "node_modules" || name == "target" || name == "dist" {
                    continue;
                }
                // The playground's examples run on the shipped engine
                // (`varpulis-engine`'s `Program`, as `varpulis simulate`
                // does) and are gated there, detection by detection:
                // crates/varpulis-engine/tests/playground_examples.rs.
                if rel(&path) == "examples/playground" {
                    continue;
                }
                walk(&path, out);
            } else if path.extension().and_then(|e| e.to_str()) == Some("vpl") {
                out.push(path);
            }
        }
    }

    let root = workspace_root();
    let mut out = Vec::new();
    walk(&root.join("examples"), &mut out);
    walk(&root.join("demos"), &mut out);
    out.sort();
    out
}

fn rel(path: &Path) -> String {
    path.strip_prefix(workspace_root())
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

#[test]
fn every_vpl_evt_pair_is_covered() {
    let declared: BTreeSet<&str> = EXAMPLE_CASES
        .iter()
        .map(|(vpl, _, _)| *vpl)
        .chain(KNOWN_FAILING_EXAMPLES.iter().map(|(vpl, _, _, _, _)| *vpl))
        .chain(REFUSED_EXAMPLES.iter().map(|(vpl, _, _)| *vpl))
        .collect();

    let mut uncovered = Vec::new();
    for vpl in collect_vpl_files() {
        if vpl.with_extension("evt").exists() {
            let r = rel(&vpl);
            if !declared.contains(r.as_str()) {
                uncovered.push(r);
            }
        }
    }

    assert!(
        uncovered.is_empty(),
        "these examples ship an .evt but no output assertion — add them to \
         EXAMPLE_CASES so they are actually executed:\n  {}",
        uncovered.join("\n  ")
    );

    // The reverse direction: a table entry whose files vanished would otherwise
    // pass silently by never being reached.
    let listed = EXAMPLE_CASES
        .iter()
        .map(|(vpl, evt, _)| (*vpl, *evt))
        .chain(
            KNOWN_FAILING_EXAMPLES
                .iter()
                .map(|(vpl, evt, _, _, _)| (*vpl, *evt)),
        )
        .chain(REFUSED_EXAMPLES.iter().map(|(vpl, evt, _)| (*vpl, *evt)));
    for (vpl, evt) in listed {
        assert!(
            workspace_root().join(vpl).exists(),
            "the example tables list {vpl}, which does not exist"
        );
        assert!(
            workspace_root().join(evt).exists(),
            "the example tables list {evt}, which does not exist"
        );
    }
}

// ===========================================================================
// 3. Data-free examples must still compile into the engine
// ===========================================================================

/// `.vpl` files that cannot be loaded into a bare engine here, each with its
/// reason. Kept explicit so "it does not load" is always a recorded decision,
/// never an omission — and [`every_datafree_vpl_loads`] fails if one of these
/// starts loading, so the list cannot rot.
const LOAD_EXEMPT: &[(&str, &str)] = &[];

#[test]
fn every_datafree_vpl_loads() {
    let exempt: BTreeSet<&str> = LOAD_EXEMPT.iter().map(|(p, _)| *p).collect();
    let mut failures = Vec::new();

    for vpl in collect_vpl_files() {
        if vpl.with_extension("evt").exists() {
            continue; // covered by EXAMPLE_CASES, which loads *and* runs it
        }
        let r = rel(&vpl);
        let source = std::fs::read_to_string(&vpl).expect("read vpl");
        let loaded = match parse(&source) {
            Ok(program) => {
                let (tx, _rx) = mpsc::channel();
                let mut engine = Engine::new(tx);
                engine.load(&program).map_err(|e| format!("{e:?}"))
            }
            Err(e) => Err(format!("parse failed: {e:?}")),
        };

        match (exempt.contains(r.as_str()), loaded) {
            (false, Err(e)) => failures.push(format!("  {r}: {e}")),
            (true, Ok(())) => failures.push(format!(
                "  {r}: LISTED IN LOAD_EXEMPT BUT NOW LOADS — remove the entry                  (recorded reason: {})",
                LOAD_EXEMPT
                    .iter()
                    .find(|(p, _)| *p == r)
                    .map_or("", |(_, why)| why)
            )),
            _ => {}
        }
    }

    assert!(
        failures.is_empty(),
        "shipped VPL files that do not compile (or exemptions that are now \
         stale):\n{}\n\nExempt today:\n{}",
        failures.join("\n"),
        LOAD_EXEMPT
            .iter()
            .map(|(p, why)| format!("  {p}: {why}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

// ===========================================================================
// Content assertions for the three examples that used to emit nothing
// ===========================================================================

#[test]
fn negation_example_cancels_the_run_the_cancellation_touched() {
    // Was: `-> Payment ... .not(Payment ...)`, self-contradictory, 0 outputs.
    let out = run_example(
        "examples/vpl-by-example/14_negation.vpl",
        "examples/vpl-by-example/14_negation.evt",
    );
    assert_eq!(out.len(), 1, "exactly the uncancelled order should confirm");
    let e = &out[0];
    assert_eq!(field(e, "alert"), Some(&Value::str("order_confirmed")));
    assert_eq!(field(e, "order_id"), Some(&Value::Int(1)));
    assert_eq!(field(e, "customer"), Some(&Value::str("Alice")));
    assert_eq!(
        field(e, "amount"),
        Some(&Value::Float(100.0)),
        "the payment amount must be carried through"
    );
    // Order 2 was cancelled before its payment arrived.
    assert!(
        out.iter()
            .all(|e| field(e, "order_id") != Some(&Value::Int(2))),
        "the cancelled order must not be confirmed"
    );
}

#[test]
fn forecasting_example_predicts_before_the_pattern_completes() {
    // Was: `warmup: 50` against a 9-event file — structurally unreachable, so
    // the PST never left warmup and the stream emitted nothing.
    let out = run_example(
        "examples/vpl-by-example/23_forecasting.vpl",
        "examples/vpl-by-example/23_forecasting.evt",
    );
    assert_eq!(out.len(), 6, "8 training runs, warmup 3 => 6 predictions");
    for e in &out {
        assert_eq!(field(e, "alert"), Some(&Value::str("PREDICTED_TAKEOVER")));
        let Some(Value::Float(p)) = field(e, "probability") else {
            panic!("forecast alert without a probability: {:?}", e.data);
        };
        assert!(
            *p > 0.6,
            "the .where(forecast_probability > 0.6) filter must hold, got {p}"
        );
        assert!(
            matches!(field(e, "severity"), Some(Value::Str(s)) if &**s == "CRITICAL" || &**s == "HIGH"),
            "severity must be derived from the probability: {:?}",
            e.data
        );
    }
}

/// `stream field=value ...` for each output of one of `streams`, the fields
/// that `fields` names.
fn shown(out: &[Event], streams: &[&str], fields: &[&str]) -> Vec<String> {
    let of = out.iter().filter(|e| streams.contains(&&*e.event_type));
    of.map(|e| {
        let fields = fields.iter().filter_map(|f| Some((f, field(e, f)?)));
        let fields: Vec<String> = fields.map(|(f, v)| format!(" {f}={v}")).collect();
        format!("{}{}", e.event_type, fields.concat())
    })
    .collect()
}

/// Each reading meets the one of the other type that its zone gave last, as
/// the header of the events says: 100, less 5 for each degree away from 22.
#[test]
fn the_join_example_gives_the_comfort_of_each_pair() {
    let out = run_example(
        "examples/vpl-by-example/19_join.vpl",
        "examples/vpl-by-example/19_join.evt",
    );
    assert_eq!(
        shown(
            &out,
            &["ComfortIndex"],
            &["zone", "temperature", "humidity", "comfort"]
        ),
        [
            "ComfortIndex zone=\"office\" temperature=22 humidity=45 comfort=100",
            "ComfortIndex zone=\"server_room\" temperature=19 humidity=40 comfort=85",
            "ComfortIndex zone=\"office\" temperature=23 humidity=45 comfort=95",
            "ComfortIndex zone=\"office\" temperature=23 humidity=48 comfort=95",
        ]
    );
}

/// The building's comfort index joins the temperature and the humidity of
/// each zone, five minutes by five minutes; its other rules read the same
/// windows. The values are worked out by hand in the header of the events.
#[test]
fn the_building_demo_scores_each_zone_and_raises_its_alerts() {
    let out = run_example("examples/hvac_demo.vpl", "examples/hvac_demo.evt");
    let comfort = shown(
        &out,
        &["ComfortIndex"],
        &["zone", "temperature", "humidity", "comfort_score"],
    );
    let expected = [
        ("office", 21.0, 45.0, 92.5),
        ("reception", 20.0, 40.0, 85.0),
        ("server_room", 20.0, 40.0, 85.0),
        ("office", 22.0, 50.0, 100.0),
        ("reception", 24.0, 40.0, 85.0),
        ("server_room", 21.0, 40.0, 90.0),
        ("office", 23.0, 55.0, 92.5),
        ("reception", 30.0, 60.0, 55.0),
        ("server_room", 20.0, 28.0, 79.0),
        ("office", 29.0, 50.0, 65.0),
        ("reception", 26.0, 60.0, 75.0),
        ("server_room", 20.0, 40.0, 85.0),
    ];
    let row = |(zone, temperature, humidity, score): (&str, f64, f64, f64)| {
        let [temperature, humidity, score] = [temperature, humidity, score].map(Value::Float);
        format!(
            "ComfortIndex zone={} temperature={temperature} humidity={humidity} \
             comfort_score={score}",
            Value::from(zone)
        )
    };
    assert_eq!(comfort, expected.map(row));

    let alerts = shown(
        &out,
        &[
            "ServerRoomAlert",
            "HumidityAnomaly",
            "TemperatureAnomaly",
            "CascadeFailure",
            "CompressorDegradation",
        ],
        &[
            "zone",
            "temperature",
            "humidity",
            "first_zone",
            "second_zone",
            "avg_pressure",
            "avg_power",
        ],
    );
    let texts = [
        "ServerRoomAlert zone=\"server_room\" temperature=25",
        "TemperatureAnomaly zone=\"reception\" temperature=30",
        "HumidityAnomaly zone=\"server_room\" humidity=28",
        "TemperatureAnomaly zone=\"office\" temperature=29",
        "CascadeFailure first_zone=\"reception\" second_zone=\"office\"",
        "CompressorDegradation zone=\"server_room\" avg_pressure=15 avg_power=3.5",
        "CompressorDegradation zone=\"server_room\" avg_pressure=15.5 avg_power=3.75",
        "CompressorDegradation zone=\"server_room\" avg_pressure=16 avg_power=4",
    ];
    assert_eq!(alerts, texts);
    let kinds = shown(&out, &["AllAlerts"], &["alert_type"]);
    assert_eq!(kinds.len(), texts.len(), "{kinds:?}");
}

/// The market example's indicators, which two joins gather, against their
/// formulas worked out here from the closes alone, and its signals.
#[test]
fn the_market_indicators_are_what_their_formulas_give() {
    const EVENTS: &str = "examples/financial_markets.evt";
    let average = |v: &[f64]| v.iter().sum::<f64>() / v.len() as f64;
    // The exponential average of a window starts at its first value.
    let ema = |v: &[f64]| {
        let k = 2.0 / (v.len() as f64 + 1.0);
        v[1..].iter().fold(v[0], |e, x| x * k + e * (1.0 - k))
    };
    let number = |e: &Event, f: &str| match field(e, f) {
        Some(Value::Float(x)) => *x,
        other => panic!("{f} is {other:?} in {e:?}"),
    };
    let closes: Vec<f64> = EventFileParser::parse(&load_file(EVENTS))
        .unwrap()
        .iter()
        .filter(|e| &*e.event.event_type == "OHLCV")
        .map(|e| number(&e.event, "close"))
        .collect();
    assert_eq!(closes.len(), 52);
    // The last `n` values up to the `at`-th.
    let last = |v: &[f64], at: usize, n: usize| v[at - n..at].to_vec();

    let out = run_example("examples/financial_markets.vpl", EVENTS);
    let of =
        |stream: &str| -> Vec<&Event> { out.iter().filter(|e| &*e.event_type == stream).collect() };
    let near = |stream: &str, f: &str, expected: Vec<f64>| {
        let given: Vec<f64> = of(stream).iter().map(|e| number(e, f)).collect();
        assert_eq!(given.len(), expected.len(), "{stream}");
        for (i, (g, e)) in given.iter().zip(&expected).enumerate() {
            assert!((g - e).abs() < 1e-9, "{stream}.{f} {i}: {g}, not {e}");
        }
    };
    let from = |first: usize| first..=closes.len();
    let sma = |n: usize| from(n).map(|at| average(&last(&closes, at, n))).collect();
    near("SMA20", "sma_20", sma(20));
    near("SMA50", "sma_50", sma(50));

    let bands = |side: f64| {
        let band = |at: usize| {
            let w = last(&closes, at, 20);
            let m = average(&w);
            let squares = w.iter().map(|x| (x - m).powi(2)).sum::<f64>();
            m + side * 2.0 * (squares / 19.0).sqrt()
        };
        from(20).map(band).collect::<Vec<f64>>()
    };
    near("BollingerBands", "upper_band", bands(1.0));
    near("BollingerBands", "lower_band", bands(-1.0));

    let changes: Vec<f64> = closes.windows(2).map(|w| w[1] - w[0]).collect();
    let rsi = (14..=changes.len()).map(|at| {
        let w = last(&changes, at, 14);
        let gain = average(&w.iter().map(|x| x.max(0.0)).collect::<Vec<_>>());
        let loss = average(&w.iter().map(|x| (-x).max(0.0)).collect::<Vec<_>>());
        100.0 - 100.0 / (1.0 + gain / (loss + 0.0001))
    });
    near("RSI", "rsi", rsi.collect());

    let macd: Vec<f64> = from(26)
        .map(|at| ema(&last(&closes, at, 12)) - ema(&last(&closes, at, 26)))
        .collect();
    near("MACDSignal", "macd_line", macd[8..].to_vec());
    let signal = macd.windows(9).map(ema);
    near("MACDSignal", "signal_line", signal.collect());

    let signals: Vec<String> = out
        .iter()
        .filter(|e| &*e.event_type != "AllSignals")
        .filter_map(|e| {
            let candle = e.timestamp.timestamp() / 60;
            Some(format!("{candle}: {}", field(e, "signal_type")?))
        })
        .collect();
    let expected = [
        "33: \"NEWS_DRIVEN_SPIKE\"",
        "35: \"MACD_BULLISH\"",
        "50: \"RSI_OVERBOUGHT\"",
        "51: \"RSI_OVERBOUGHT\"",
        "51: \"GOLDEN_CROSS\"",
        "52: \"RSI_OVERBOUGHT\"",
    ];
    assert_eq!(signals, expected);
    assert_eq!(of("AllSignals").len(), expected.len());
}

// ===========================================================================
// Known-failing engine behaviour
//
// These assert the CURRENTLY BROKEN behaviour. When the engine is fixed they
// go red, which is the point: the record has to be updated deliberately rather
// than the gap being forgotten. Engine semantics are owned elsewhere — this
// file only records what is observed.
// ===========================================================================

mod known_failing {
    use super::*;

    /// KNOWN FAILING (varpulis-runtime, observed on v0.11.0): on a stream that
    /// uses `.forecast()`, `.emit()` resolves literals and the `forecast_*`
    /// variables but NOT the sequence aliases, so `user: login.user_id`,
    /// `ip: login.ip` and `amount: tx.amount` are dropped from the alert
    /// instead of being filled in.
    ///
    /// The example is written the way a user would reasonably write it and is
    /// left that way on purpose; this test pins the gap. When the engine
    /// resolves aliases through `.forecast()`, this test fails — delete it and
    /// tighten `forecasting_example_predicts_before_the_pattern_completes`
    /// to assert the alias fields are present.
    #[test]
    fn forecast_emit_drops_pattern_aliases() {
        let out = run_example(
            "examples/vpl-by-example/23_forecasting.vpl",
            "examples/vpl-by-example/23_forecasting.evt",
        );
        assert!(!out.is_empty(), "forecast example must emit something");
        for e in &out {
            assert!(
                field(e, "user").is_none()
                    && field(e, "ip").is_none()
                    && field(e, "amount").is_none(),
                "KNOWN-FAILING CASE FIXED: `.forecast()` now resolves pattern aliases in \
                 `.emit()` ({:?}). Remove this test and assert the fields positively in \
                 forecasting_example_predicts_before_the_pattern_completes, and drop the \
                 KNOWN LIMITATION note from examples/vpl-by-example/23_forecasting.vpl.",
                e.data
            );
        }
    }
}
