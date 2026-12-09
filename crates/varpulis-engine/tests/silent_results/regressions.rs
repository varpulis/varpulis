//! The minimal program of each silent wrong result the harness and the
//! code-reading pass of 2026-11 found, with what the documentation says it
//! should give. Each is `#[ignore]`d with its reason until its fix lands:
//! the fix un-ignores it. `cargo test -p varpulis-engine --test
//! silent_results -- --ignored` shows which still fail.

use varpulis_engine::Program;

/// What `vpl` emits over `events` (`(type, seconds, fields as JSON)`), one
/// list per event then one for the end of the input, and the sum of the
/// loss counters.
fn run(vpl: &str, events: &[(&str, i64, &str)]) -> (Vec<Vec<serde_json::Value>>, u64) {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let strip = |emits: Vec<varpulis_engine::Emit>| -> Vec<serde_json::Value> {
        emits
            .iter()
            .map(|e| {
                let mut json = e.to_json();
                if let Some(map) = json.as_object_mut() {
                    map.remove("timestamp");
                    map.remove("event_type");
                }
                json
            })
            .collect()
    };
    let mut out = Vec::new();
    for (ty, secs, fields) in events {
        let sep = if fields.is_empty() { "" } else { "," };
        let json = format!(
            "{{\"ts\":{}{sep}{fields}}}",
            1_700_000_000_000 + secs * 1000
        );
        out.push(strip(program.feed_json(ty, json.as_bytes()).unwrap()));
    }
    out.push(strip(program.end_of_input().unwrap()));
    let losses = crate::engine::total(&program);
    (out, losses)
}

/// Every emit of the run, in order.
fn all(vpl: &str, events: &[(&str, i64, &str)]) -> Vec<serde_json::Value> {
    run(vpl, events).0.into_iter().flatten().collect()
}

/// Every emit of the run, in order, and the loss counters.
fn counted(
    vpl: &str,
    events: &[(&str, i64, &str)],
) -> (Vec<serde_json::Value>, varpulis_engine::LossCounters) {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut out = Vec::new();
    for (ty, secs, fields) in events {
        let sep = if fields.is_empty() { "" } else { "," };
        let json = format!(
            "{{\"ts\":{}{sep}{fields}}}",
            1_700_000_000_000 + secs * 1000
        );
        out.extend(program.feed_json(ty, json.as_bytes()).unwrap());
    }
    out.extend(program.end_of_input().unwrap());
    let emits = out
        .iter()
        .map(|e| {
            let mut json = e.to_json();
            if let Some(map) = json.as_object_mut() {
                map.remove("timestamp");
                map.remove("event_type");
            }
            json
        })
        .collect();
    (emits, program.losses())
}

/// The value `expr` has in an emit, on one event `A { x: 3, y: 1.5, s: "p" }`.
fn value(expr: &str) -> serde_json::Value {
    let vpl = format!("stream S = A\n    .emit(v: {expr})\n");
    let out = all(&vpl, &[("A", 0, r#""x":3,"y":1.5,"s":"p""#)]);
    out.first()
        .and_then(|e| e.get("v").cloned())
        .unwrap_or(serde_json::Value::Null)
}

/// Whether `expr` has a value in an emit, on the event of [`value`]: a
/// field with no value is left out, where a null one is written.
fn has_value(expr: &str) -> bool {
    let vpl = format!("stream S = A\n    .emit(v: {expr})\n");
    let out = all(&vpl, &[("A", 0, r#""x":3,"y":1.5,"s":"p""#)]);
    out.first().is_some_and(|e| e.get("v").is_some())
}

/// The `x` of the events of `events` that pass `.where(pred)`.
fn passing(pred: &str, events: &[(&str, i64, &str)]) -> Vec<i64> {
    let vpl = format!("stream S = A\n    .where({pred})\n    .emit(x: x)\n");
    all(&vpl, events)
        .iter()
        .filter_map(|e| e["x"].as_i64())
        .collect()
}

const TWO: &[(&str, i64, &str)] = &[
    ("A", 0, r#""x":3,"y":1.5,"s":"p""#),
    ("A", 1, r#""x":-7,"s":"Q""#),
];

// ---- detections: a match missed or invented ------------------------------

/// sase-patterns.md, "Emission Modes": a closure that ends the pattern
/// emits "one match each time it takes a B"; under the default
/// skip-till-any-match "a step skips whatever comes before its event".
#[test]
fn a_closure_that_ends_a_pattern_skips_an_event_its_filter_refuses() {
    let vpl = "stream S = A as a\n    -> all B where x > 0 as b\n    .within(10s)\n    \
               .emit(n: count(b))\n";
    let (out, _) = run(
        vpl,
        &[
            ("A", 0, r#""x":1"#),
            ("B", 1, r#""x":5"#),
            ("B", 2, r#""x":-1"#),
            ("B", 3, r#""x":7"#),
        ],
    );
    assert_eq!(out[1], vec![serde_json::json!({"n": 1})]);
    assert_eq!(out[3], vec![serde_json::json!({"n": 2})], "{out:?}");
}

/// sase-patterns.md, "Skip-Till-Any-Match (Default)": "Every event that can
/// start the pattern opens a run"; the runs already open go on.
#[test]
fn a_new_start_does_not_end_the_run_in_the_last_closure() {
    let vpl = "stream S = A as a\n    -> all B as b\n    .within(10s)\n    \
               .emit(a: a.x, n: count(b))\n";
    let (out, _) = run(
        vpl,
        &[
            ("A", 0, r#""x":1"#),
            ("B", 1, r#""x":5"#),
            ("A", 2, r#""x":2"#),
            ("B", 3, r#""x":7"#),
        ],
    );
    let mut last = out[3].clone();
    last.sort_by_key(|e| e["a"].as_i64());
    assert_eq!(
        last,
        vec![
            serde_json::json!({"a": 1, "n": 2}),
            serde_json::json!({"a": 2, "n": 1})
        ],
        "{out:?}"
    );
}

/// [`run`], each emit with its time in milliseconds after the events' zero.
fn dated(vpl: &str, events: &[(&str, i64, &str)]) -> Vec<Vec<(i64, serde_json::Value)>> {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let strip = |emits: Vec<varpulis_engine::Emit>| -> Vec<(i64, serde_json::Value)> {
        emits
            .iter()
            .map(|e| {
                let mut json = e.to_json();
                if let Some(map) = json.as_object_mut() {
                    map.remove("timestamp");
                    map.remove("event_type");
                }
                (
                    e.event.timestamp.timestamp_millis() - 1_700_000_000_000,
                    json,
                )
            })
            .collect()
    };
    let mut out = Vec::new();
    for (ty, secs, fields) in events {
        let sep = if fields.is_empty() { "" } else { "," };
        let json = format!(
            "{{\"ts\":{}{sep}{fields}}}",
            1_700_000_000_000 + secs * 1000
        );
        out.push(strip(program.feed_json(ty, json.as_bytes()).unwrap()));
    }
    out.push(strip(program.end_of_input().unwrap()));
    out
}

/// operators.md, "Absence": "It waits for the clock of the type that can
/// cancel it ... A faster type does not decide it, so an `Ack` that comes
/// late, but stamped inside the `within`, still cancels the run."
#[test]
fn an_absence_waits_for_the_clock_of_the_type_that_can_cancel_it() {
    let vpl = "pattern P =\n    A as a\n    -> NOT C where k == a.k\n    within 4500ms\n\n\
               stream S = P\n    .emit(x: a.x)\n";
    let (out, losses) = run(
        vpl,
        &[
            ("C", 0, r#""k":"z""#),
            ("A", 16, r#""k":"w","x":8"#),
            // A's clock passes the deadline; C's is still at 0.
            ("A", 21, r#""k":"w","x":9"#),
            // C delivers late: within the 4.5 s of the first A.
            ("C", 17, r#""k":"w""#),
            ("C", 40, r#""k":"w""#),
        ],
    );
    assert_eq!(losses, 0);
    assert!(out[2].is_empty(), "raised before C's clock passed: {out:?}");
    assert!(
        !out.iter().flatten().any(|e| e["x"] == 8),
        "the first A was answered by the C at 17 s: {out:?}"
    );
}

/// sase-patterns.md, a closure that ends the pattern under `.longest()`:
/// "Its match comes out when the `within` passes, holding every transfer
/// the run took, dated at the deadline. The `within` passes in event time,
/// on the clock of the closure's type, since a transfer that comes late but
/// stamped inside the `within` still extends the run". A's clock past the
/// deadline completed the run, and the late B was lost.
#[test]
fn a_closure_that_ends_the_pattern_waits_for_the_clock_of_its_type() {
    let vpl = "stream S = A where x > 0 as a\n    -> all B as b\n    .within(10s)\n    \
               .longest()\n    .emit(n: count(b), last: b.x)\n";
    let out = dated(
        vpl,
        &[
            ("B", 0, r#""x":0"#),
            ("A", 1, r#""x":1"#),
            ("B", 2, r#""x":2"#),
            // Opens no run, and takes A's clock past the deadline.
            ("A", 20, r#""x":-1"#),
            // Late, stamped inside the 10 s: the run takes it.
            ("B", 5, r#""x":5"#),
            ("B", 30, r#""x":30"#),
        ],
    );
    assert!(out[3].is_empty(), "A's clock completed the run: {out:?}");
    assert_eq!(
        out[5],
        vec![(11_000, serde_json::json!({"n": 2, "last": 5}))],
        "{out:?}"
    );
    assert!(out[6].is_empty(), "{out:?}");
}

/// operators.md, "Absence": "The end of a replayed file releases the quiet
/// types to the latest time read of the types feeding the pattern: an
/// absence whose deadline that time has passed is raised, one whose
/// deadline is later is not." sase-patterns.md: a closure that ends the
/// pattern is released the same way. Each is dated at its deadline. The
/// end of the input released neither.
#[test]
fn the_end_of_the_input_releases_what_its_last_time_has_passed() {
    let absence = "pattern P =\n    A as a\n    -> NOT C where k == a.k\n    within 4500ms\n\n\
                   stream S = P\n    .emit(x: a.x)\n";
    let out = dated(
        absence,
        &[
            ("C", 0, r#""k":"z""#),
            ("A", 10, r#""k":"w","x":1"#),
            ("A", 20, r#""k":"u","x":2"#),
        ],
    );
    assert!(out[2].is_empty(), "raised before C's clock passed: {out:?}");
    assert_eq!(
        out[3],
        vec![(14_500, serde_json::json!({"x": 1}))],
        "{out:?}"
    );

    let closure = "stream S = A as a\n    -> all B as b\n    .within(10s)\n    \
                   .longest()\n    .emit(a: a.x, n: count(b))\n";
    let out = dated(
        closure,
        &[
            ("B", 0, ""),
            ("A", 1, r#""x":1"#),
            ("B", 3, ""),
            ("A", 20, r#""x":2"#),
        ],
    );
    assert!(out[3].is_empty(), "raised before B's clock passed: {out:?}");
    assert_eq!(
        out[4],
        vec![(11_000, serde_json::json!({"a": 1, "n": 1}))],
        "{out:?}"
    );
}

/// windows-aggregations.md: "The idle grace releases a quiet type live."
/// A closure that ends the pattern under `.longest()` on a feed that goes
/// quiet completes a grace after its deadline, dated at the deadline.
#[test]
fn the_idle_grace_completes_a_closure_on_a_quiet_feed() {
    let vpl = "stream S = A as a\n    -> all B as b\n    .within(10s)\n    \
               .longest()\n    .emit(n: count(b))\n";
    let mut program = Program::compile(vpl).unwrap();
    program.set_idle_grace(Some(std::time::Duration::from_secs(1)));
    let start = chrono::Utc::now().timestamp_millis();
    for (ty, secs) in [("A", 0), ("B", 1), ("B", 2)] {
        let json = format!("{{\"ts\":{}}}", start + secs * 1000);
        assert!(program.feed_json(ty, json.as_bytes()).unwrap().is_empty());
    }
    let later = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let ticked = program.tick_at(later).unwrap();
    assert_eq!(ticked.len(), 1, "the grace completes the closure");
    assert_eq!(ticked[0].to_json()["n"], 2);
    assert_eq!(ticked[0].event.timestamp.timestamp_millis(), start + 10_000);
}

/// Review R3: a type that can cancel an absence and has not been read yet
/// holds it as well. Its first event, late but stamped inside the
/// `within`, still cancels: an `Ack` listed after the orders it answers
/// raised a false alert. A replay releases the rest at the end of the
/// input, dated at their deadlines; a `.not()` type not read yet holds them
/// the same way.
#[test]
fn an_absence_waits_for_a_type_not_read_yet() {
    let vpl = "pattern P = Order as o -> NOT Ack where id == o.id within 5s\n\
               stream S = P\n    .emit(order: o.id)\n";
    let late_ack = [
        ("Order", 0, r#""id":"o1""#),
        ("Order", 10, r#""id":"o2""#),
        ("Ack", 3, r#""id":"o1""#),
    ];
    let out = dated(vpl, &late_ack);
    assert!(out.iter().all(Vec::is_empty), "{out:?}");
    let out = dated(vpl, &late_ack[..2]);
    assert!(out[..2].iter().all(Vec::is_empty), "{out:?}");
    assert_eq!(
        out[2],
        vec![(5_000, serde_json::json!({"order": "o1"}))],
        "{out:?}"
    );

    let unless = "pattern P = Order as o -> NOT Ack where id == o.id within 5s\n\
                  stream S = P\n    .not(Cancel where id == o.id)\n    .emit(order: o.id)\n";
    let out = dated(
        unless,
        &[
            ("Order", 0, r#""id":"o1""#),
            ("Ack", 20, r#""id":"o9""#),
            ("Order", 21, r#""id":"o2""#),
            // The first Cancel, late, stamped inside o1's five seconds.
            ("Cancel", 2, r#""id":"o1""#),
        ],
    );
    assert!(out.iter().all(Vec::is_empty), "{out:?}");
}

/// R3, live: a type not read yet is quiet from the first event the program
/// read. Once the idle grace has passed, it releases the absences it held,
/// each dated at its deadline.
#[test]
fn the_idle_grace_releases_an_absence_whose_cancelling_type_never_came() {
    use std::time::{Duration, Instant};
    let vpl = "pattern P = Order as o -> NOT Ack where id == o.id within 5s\n\
               stream S = P\n    .emit(order: o.id)\n";
    let mut program = Program::compile(vpl).unwrap();
    program.set_idle_grace(Some(Duration::from_secs(1)));
    let start = chrono::Utc::now().timestamp_millis();
    for (id, secs) in [("o1", 0), ("o2", 10)] {
        let json = format!(r#"{{"ts":{},"id":"{id}"}}"#, start + secs * 1000);
        assert!(program
            .feed_json("Order", json.as_bytes())
            .unwrap()
            .is_empty());
    }
    let within_the_grace = Instant::now() + Duration::from_millis(500);
    assert!(program.tick_at(within_the_grace).unwrap().is_empty());
    let later = Instant::now() + Duration::from_secs(30);
    let ticked = program.tick_at(later).unwrap();
    let mut raised: Vec<(i64, serde_json::Value)> = ticked
        .iter()
        .map(|e| {
            (
                e.event.timestamp.timestamp_millis() - start,
                e.to_json()["order"].clone(),
            )
        })
        .collect();
    raised.sort_by_key(|(t, _)| *t);
    assert_eq!(
        raised,
        vec![
            (5_000, serde_json::json!("o1")),
            (15_000, serde_json::json!("o2"))
        ]
    );
}

/// R3: `A -> NOT B -> NOT C` waits for the clocks of B and C. B cancels the
/// run until the deadline, as C does, so B's clock holds the deadline too.
#[test]
fn two_absences_in_a_row_wait_for_both_clocks() {
    let vpl = "pattern P = A as a -> NOT B where x == a.x -> NOT C where x == a.x within 10s\n\
               stream S = P\n    .emit(ax: a.x)\n";
    let out = dated(
        vpl,
        &[
            ("A", 0, r#""x":1"#),
            ("B", 1, r#""x":9"#),
            ("C", 1, r#""x":9"#),
            // C's clock passes the deadline; B's is still at 1.
            ("C", 20, r#""x":9"#),
            // B delivers late, inside the ten seconds.
            ("B", 5, r#""x":1"#),
        ],
    );
    assert!(out.iter().all(Vec::is_empty), "{out:?}");
}

/// R3, a limit the docs state: a type's clock is the type's across all
/// keys, so a key whose events lag behind another's lose its late event
/// unless the stream tolerates the lag. `.watermark(out_of_order: 30s)`
/// does: o1's own late ack cancels it, and only o2 is raised, at the end
/// of the input.
#[test]
fn a_lag_between_keys_needs_an_out_of_order_tolerance() {
    let vpl = "pattern P = Order as o -> NOT Ack where id == o.id within 5s partition by id\n\
               stream S = P\n    .watermark(out_of_order: 30s)\n    .emit(order: o.id)\n";
    let out = dated(
        vpl,
        &[
            ("Order", 0, r#""id":"o1""#),
            ("Order", 0, r#""id":"o2""#),
            ("Ack", 15, r#""id":"o2""#),
            ("Ack", 3, r#""id":"o1""#),
        ],
    );
    assert!(out[..4].iter().all(Vec::is_empty), "{out:?}");
    assert_eq!(
        out[4],
        vec![(5_000, serde_json::json!({"order": "o2"}))],
        "{out:?}"
    );
}

/// A program restored from its snapshot keeps the clock of the type that
/// can cancel an absence. Without it, the next A, of a faster type, raised
/// the absence that a late C still cancelled in the run that never stopped.
#[test]
fn a_restored_absence_keeps_the_clock_of_the_type_that_can_cancel_it() {
    let vpl = "pattern P =\n    A as a\n    -> NOT C where k == a.k\n    within 4500ms\n\n\
               stream S = P\n    .emit(x: a.x)\n";
    let events = [
        ("C", 0, r#""k":"z""#),
        ("A", 16, r#""k":"w","x":8"#),
        ("A", 22, r#""k":"u","x":10"#),
        ("C", 17, r#""k":"w""#),
        ("C", 40, r#""k":"w""#),
    ];
    let straight = restoring(vpl, &events, None);
    assert_eq!(
        straight,
        vec![serde_json::json!({"event_type": "S", "x": 10})]
    );
    assert_eq!(restoring(vpl, &events, Some(1)), straight);
}

/// builtins.md, "Fields the event does not carry": "A condition on a field
/// the event does not carry is **false**". `y * 0` was folded to 0 when the
/// program loaded, and `s * 1` to `s` (H4).
#[test]
fn a_missing_field_times_zero_is_still_missing() {
    assert_eq!(
        passing("x <= (y * 0)", &[("A", 0, r#""x":-1"#)]),
        Vec::<i64>::new()
    );
    assert_eq!(value("s * 0"), serde_json::Value::Null);
    assert_eq!(value("s * 1"), serde_json::Value::Null);
    assert_eq!(value("y * 0"), serde_json::json!(0.0));
}

/// operators.md: "`==` and `!=` have a value for any two values: values of
/// different types are unequal, so `"5" == 5` is false and `"5" != 5` is
/// true". Only the orderings have no value between a string and a number.
#[test]
fn an_inequality_between_a_string_and_a_number_holds() {
    assert_eq!(passing("s != 3", TWO), vec![3, -7]);
    assert_eq!(passing("s == 3", TWO), Vec::<i64>::new());
    let (_, losses) = run("stream S = A\n    .where(s < 3)\n    .emit(x: x)\n", TWO);
    assert_eq!(losses, 2, "an ordering has no value: counted");
}

/// operators.md lists `&`, `|`, `^`, `~`, `<<`, `>>`; `check` accepts them.
/// Fixed in PR 5 (H20): they had no value, and `>>` was read as `<<`.
#[test]
fn bitwise_operators_have_a_value() {
    assert_eq!(passing("(x & 1) == 1", TWO), vec![3, -7]);
    assert_eq!(value("x | 4"), serde_json::json!(7));
    assert_eq!(value("x ^ 1"), serde_json::json!(2));
    assert_eq!(value("~x"), serde_json::json!(-4));
    assert_eq!(value("x << 2"), serde_json::json!(12));
    assert_eq!(value("x >> 1"), serde_json::json!(1));
    // `>>` keeps the sign.
    assert_eq!(passing("x >> 1 == -4", TWO), vec![-7]);
    // A shift by 64 places or more, or a bit operator on a float, has none.
    assert!(!has_value("x << 64"));
    assert!(!has_value("y & 1"));
}

/// grammar.md: `comp_op ::= ... | 'is'`; `check` accepts `y is null`.
/// Fixed in PR 5 (H21): `is` had no value in `.where()`, and since #320 in
/// a `->` step.
#[test]
fn is_null_holds_for_the_event_without_the_field() {
    assert_eq!(passing("y is null", TWO), vec![-7]);
    assert_eq!(passing("y is not null", TWO), vec![3]);
    assert_eq!(passing("not (y is null)", TWO), vec![3]);
    assert_eq!(value("zz is null"), serde_json::json!(true));
    let step = all(
        "stream S = T as t -> A where y is null as a\n    .emit(x: a.x)\n",
        &[
            ("T", 0, ""),
            ("A", 1, r#""x":3,"y":1.5"#),
            ("A", 2, r#""x":-7"#),
        ],
    );
    assert_eq!(step, vec![serde_json::json!({"x": -7})]);
}

/// operators.md: "The same rule applies inside a `->` sequence step as in
/// `.where()`."
/// Fixed by #320: ordering two strings had no value in `.where()` and a
/// value in a `->` step.
#[test]
fn two_strings_compare_the_same_in_a_filter_and_in_a_step() {
    let filter = passing("s < \"q\"", TWO);
    let step: Vec<i64> = all(
        "stream S = T as t -> A where s < \"q\" as a\n    .emit(x: a.x)\n",
        &[
            ("T", 0, ""),
            ("A", 1, r#""x":3,"s":"p""#),
            ("T", 2, ""),
            ("A", 3, r#""x":-7,"s":"Q""#),
        ],
    )
    .iter()
    .filter_map(|e| e["x"].as_i64())
    .collect();
    let mut step_set = step;
    step_set.dedup();
    assert_eq!(filter, step_set);
}

/// operators.md: comparisons "widen `int` to `float` when the two sides
/// differ in numeric type", so `x == 3.0` holds for 3; `in` is listed with
/// them.
/// Fixed in PR 5 (M4).
#[test]
fn membership_widens_like_equality() {
    assert_eq!(passing("x == 3.0", TWO), vec![3]);
    assert_eq!(passing("x in [3.0]", TWO), vec![3]);
    assert_eq!(passing("x not in [3.0]", TWO), vec![-7]);
    assert_eq!(passing("contains([3.0, 4.0], x)", TWO), vec![3]);
}

/// overview.md: stream operations chain in the order written.
#[test]
fn a_where_before_the_arrow_filters_the_first_step() {
    let out = all(
        "stream S = A.where(x > 5) -> B as b\n    .within(10s)\n    .emit(bx: b.x)\n",
        &[
            ("A", 0, r#""x":1"#),
            ("B", 1, r#""x":10"#),
            ("A", 5, r#""x":10"#),
            ("B", 6, r#""x":1"#),
        ],
    );
    assert_eq!(out, vec![serde_json::json!({"bx": 1})]);
}

/// syntax.md: a top-level declaration is read "anywhere in the program,
/// above or below its declaration"; streams may read streams declared
/// below them.
#[test]
fn a_pattern_may_be_declared_below_the_stream_that_reads_it() {
    let events = [("A", 0, r#""k":"u""#), ("B", 1, r#""k":"u","x":3"#)];
    let pattern = "pattern P = A as a -> B where k == a.k as b within 5s\n";
    let stream = "stream S = P\n    .emit(bx: b.x)\n";
    let above = all(&format!("{pattern}\n{stream}"), &events);
    let below = all(&format!("{stream}\n{pattern}"), &events);
    assert_eq!(above, vec![serde_json::json!({"bx": 3})]);
    assert_eq!(below, above);
}

/// sase-patterns.md writes the key as `alias.field`
/// (`.partition_by(login.user_id)`); the same rule without `.partition_by`
/// matches.
#[test]
#[ignore = "windows-aggregations.md (Partition By) says `.partition_by(a.user)` is `.partition_by(user)`, read on every step's event: a B without `user` joins no partition. Warned at load (W035); reading the key on one step only is a product decision"]
fn a_partition_key_written_with_its_alias_is_read_on_that_step() {
    let out = all(
        "stream S = A as a -> B where uid == a.user as b\n    .within(10s)\n    \
         .partition_by(a.user)\n    .emit(u: a.user)\n",
        &[("A", 0, r#""user":"u""#), ("B", 1, r#""uid":"u""#)],
    );
    assert_eq!(out, vec![serde_json::json!({"u": "u"})]);
}

/// syntax.md: a top-level `const` "is what a stream reads under that name,
/// anywhere in the program". Fixed in PR 5 (H15).
#[test]
fn a_constant_is_read_in_a_merge_branch_and_in_a_function() {
    let events = [("A", 0, r#""x":10"#), ("A", 1, r#""x":1"#)];
    let merged = all(
        "const T = 5\nstream S = merge(stream X = A.where(x > T), stream Y = B.where(x > 100))\n    .emit(x: x)\n",
        &events,
    );
    assert_eq!(merged, vec![serde_json::json!({"x": 10})]);
    let function = all(
        "const T = 5\nfn f(v: int) -> int:\n    return v + T\n\nstream S = A\n    .where(f(x) > 10)\n    .emit(x: x)\n",
        &events,
    );
    assert_eq!(function, vec![serde_json::json!({"x": 10})]);
    // A parameter or a name the body assigns is the function's own.
    let shadowed = all(
        "const T = 5\nfn f(T: int) -> int:\n    return T\n\n\
         fn g(v: int) -> int:\n    let T = 100\n    return v + T\n\n\
         stream S = A\n    .emit(a: f(x), b: g(x))\n",
        &events[..1],
    );
    assert_eq!(shadowed, vec![serde_json::json!({"a": 10, "b": 110})]);
    // So does a loop variable.
    let looped = all(
        "const T = 5\nfn f(v: int) -> int:\n    var s := 0\n    for T in [1, 2]:\n        \
         s := s + T\n    return s + v\n\nstream S = A\n    .emit(fx: f(x))\n",
        &events[..1],
    );
    assert_eq!(looped, vec![serde_json::json!({"fx": 13})]);
    // A join's `.on()` reads it too: `Program` runs no join, so that one is
    // `a_constant_is_read_in_a_join_on` in varpulis-parser.
}

/// windows-aggregations.md: "`.watermark(out_of_order: 30s)` on a stream
/// holds its windows 30 seconds longer"; syntax.md: a `const` is read
/// anywhere.
#[test]
fn a_watermark_tolerance_may_be_a_constant() {
    let events = [
        ("A", 1, r#""x":1"#),
        ("A", 4, r#""x":2"#),
        ("A", 6, r#""x":3"#),
        ("A", 3, r#""x":4"#),
        ("A", 12, r#""x":5"#),
        ("A", 30, r#""x":6"#),
    ];
    let tail = ".window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let literal = all(
        &format!("stream S = A\n    .watermark(out_of_order: 3s)\n    {tail}"),
        &events,
    );
    let constant = all(
        &format!("const OOO = 3s\nstream S = A\n    .watermark(out_of_order: OOO)\n    {tail}"),
        &events,
    );
    assert_eq!(literal, constant);
}

/// sase-patterns.md, "Temporal Constraints": the `within` bounds the run;
/// a bound that is not a duration is not one the documentation defines.
/// A number has no unit and is refused; `2 * 5s` is ten seconds
/// (`at_load::a_constant_duration_expression_is_honoured`).
#[test]
fn a_within_that_is_not_a_duration_is_refused() {
    let vpl = |bound: &str| {
        format!("stream S = A as a -> B as b\n    .within({bound})\n    .emit(x: b.x)\n")
    };
    let refused = Program::compile(&vpl("5")).unwrap_err().to_string();
    assert!(
        refused.contains("2:5:") && refused.contains("`.within(5)`"),
        "{refused}"
    );
    Program::compile(&vpl("2 * 5s")).unwrap();
}

/// builtins.md: `.not(T)` "invalidates active pattern runs if the forbidden
/// event arrives"; on a stream with no run it has no meaning, and it used
/// to emit the B events as the stream's own. Refused.
#[test]
fn a_not_on_a_plain_stream_is_refused() {
    let refused = Program::compile("stream S = A\n    .not(B)\n    .emit(x: x)\n")
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("2:5:") && refused.contains("`.not(B)`"),
        "{refused}"
    );
}

/// A rule that `check` accepted with no word, and that never fires: no
/// step is `z`. `z.k` may read the field `k` of a map field `z` the event
/// carries (types.md, "Nested Field Access"; an event carries fields its
/// declaration does not list), so it loads. Where B is declared without
/// `z`, `check` and the load warn (W034).
#[test]
fn an_alias_nothing_binds_is_warned_about() {
    let vpl = "event A:\n    k: str\nevent B:\n    k: str\n\
               stream S = A as a -> B where k == z.k as b\n    .within(10s)\n    .emit(k: a.k)\n";
    let warned = Program::check_with_warnings(vpl).unwrap_or_else(|e| panic!("{e}"));
    assert!(
        warned.iter().any(|w| w.starts_with("5:")
            && w.contains("warning[W034] the `where` of step 'B' reads `z.`")),
        "{warned:?}"
    );
}

/// syntax.md, "Inner Join", wrote `.window(5m, policy: "watermark")`. The
/// engine never read a policy: it was a sliding window with a one-minute
/// slide. Refused, and gone from the docs.
#[test]
fn a_window_policy_is_refused() {
    let refused = Program::compile(
        "stream S = A\n    .window(5s, policy: \"watermark\")\n    .aggregate(n: count())\n    \
         .emit(n: n)\n",
    )
    .unwrap_err()
    .to_string();
    assert!(
        refused.contains("2:5:") && refused.contains("`policy:"),
        "{refused}"
    );
}

/// windows-aggregations.md, "Window Types": a size is a duration or a
/// count. `2.5` is neither, and is refused; `2s + 3s` is five seconds.
#[test]
fn a_window_size_that_is_neither_a_duration_nor_a_count_is_refused() {
    let vpl = |size: &str| {
        format!("stream S = A\n    .window({size})\n    .aggregate(n: count())\n    .emit(n: n)\n")
    };
    let refused = Program::compile(&vpl("2.5")).unwrap_err().to_string();
    assert!(
        refused.contains("2:5:") && refused.contains("`.window(2.5)`"),
        "{refused}"
    );
    let events: Vec<(&str, i64, &str)> = (0..12).map(|i| ("A", i, r#""x":1"#)).collect();
    assert_eq!(all(&vpl("2s + 3s"), &events), all(&vpl("5s"), &events));
}

/// overview.md: a stream reads a stream; nothing bounds how many.
#[test]
fn a_chain_of_twelve_streams_passes_its_event_on() {
    use std::fmt::Write as _;
    let mut vpl = "stream S1 = A\n    .where(x > 0)\n".to_string();
    for i in 2..=12 {
        let _ = writeln!(vpl, "stream S{i} = S{}\n    .where(x > 0)", i - 1);
    }
    vpl.push_str("stream Near = S9\n    .emit(x: x)\nstream Far = S12\n    .emit(x: x)\n");
    let out = all(&vpl, &[("A", 0, r#""x":1"#)]);
    assert_eq!(out.len(), 2, "{out:?}");
}

/// windows-aggregations.md: "A window fed by several types waits for the
/// slowest of them, so a source that delivers late does not see its
/// windows closed by a faster one."
#[test]
fn a_window_over_two_types_waits_for_the_slowest() {
    let out = all(
        "stream S = merge(A, B)\n    .window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        &[
            ("B", 0, ""),
            ("A", 1, ""),
            ("A", 6, ""),
            // B delivers late: its clock was at 0 when A passed the end.
            ("B", 3, ""),
            ("A", 7, ""),
            ("B", 8, ""),
        ],
    );
    assert_eq!(
        out,
        vec![serde_json::json!({"n": 3}), serde_json::json!({"n": 3})]
    );
}

/// operators.md: values of different types do not match; builtins.md: a
/// condition on a missing field is false.
#[test]
fn a_number_and_a_string_are_two_partition_keys() {
    let out = all(
        "stream S = A as a -> B as b\n    .within(10s)\n    .partition_by(k)\n    .emit(x: b.x)\n",
        &[
            ("A", 0, r#""k":7"#),
            ("B", 1, r#""k":"7","x":1"#),
            ("A", 2, ""),
            ("B", 3, r#""k":"","x":2"#),
        ],
    );
    assert_eq!(out, Vec::<serde_json::Value>::new());
}

/// windows-aggregations.md, "Partitioned Windows": two events share a
/// partition when `==` calls their keys equal, and an event without the key
/// joins none and counts in `filters_without_value`. Windows compared keys
/// as text and put a keyless event in a `"default"` window (H10); the key
/// was not in the aggregate's result, so `.emit(k: k)` had nothing (M19).
#[test]
fn a_number_and_a_string_are_two_window_keys() {
    let events = [
        ("A", 0, r#""k":7"#),
        ("A", 1, r#""k":"7""#),
        ("A", 2, r#""k":7.0"#),
        ("A", 3, ""),
        ("A", 4, r#""k":"7""#),
        ("A", 5, r#""k":"default""#),
    ];
    let (out, losses) = run(
        "stream S = A\n    .partition_by(k)\n    .window(10s)\n    .aggregate(n: count())\n    .emit(k: k, n: n)\n",
        &events,
    );
    assert_eq!(
        out.concat(),
        vec![
            serde_json::json!({"k": 7, "n": 2}),
            serde_json::json!({"k": "7", "n": 2}),
            serde_json::json!({"k": "default", "n": 1}),
        ]
    );
    assert_eq!(losses, 1, "the event without the key");
    let (out, losses) = run(
        "stream S = A\n    .partition_by(k)\n    .window(2)\n    .aggregate(n: count())\n    .emit(k: k, n: n)\n",
        &events,
    );
    assert_eq!(
        out.concat(),
        vec![
            serde_json::json!({"k": 7, "n": 2}),
            serde_json::json!({"k": "7", "n": 2}),
        ]
    );
    assert_eq!(losses, 1, "the event without the key");
}

/// windows-aggregations.md, "Partitioned Windows": a result carries its
/// key under the key field's name, as the key's value, an integral float as
/// the int. An aggregate of that name takes the key's place, so
/// `k: last(k)` keeps the event's own value; Vejas's window detects write
/// `ip: last(ip)` over `.partition_by(ip)`.
#[test]
fn an_aggregate_named_like_the_key_takes_its_place() {
    let events = [
        ("A", 0, r#""k":7.0"#),
        ("A", 1, r#""k":7.0"#),
        ("A", 20, r#""k":8.5"#),
    ];
    let results = |aggregate: &str, emit: &str| {
        let vpl = format!(
            "stream S = A\n    .partition_by(k)\n    .window(10s)\n    \
             .aggregate({aggregate})\n    .emit({emit})\n"
        );
        run(&vpl, &events).0.concat()
    };
    assert_eq!(
        results("n: count()", "k: k, n: n"),
        vec![
            serde_json::json!({"k": 7, "n": 2}),
            serde_json::json!({"k": 8.5, "n": 1}),
        ]
    );
    assert_eq!(
        results("k: last(k), n: count()", "k: k, n: n"),
        vec![
            serde_json::json!({"k": 7.0, "n": 2}),
            serde_json::json!({"k": 8.5, "n": 1}),
        ]
    );
    // An aggregate of another value under the key's name: the count.
    assert_eq!(
        results("k: count()", "k: k"),
        vec![serde_json::json!({"k": 2}), serde_json::json!({"k": 1})]
    );
}

/// windows-aggregations.md, "Partitioned Windows": `[7]` and `[7.0]` are
/// two keys, since an array compares element by element without widening.
/// They print alike, and a snapshot filed each partition under the printed
/// key: restored, a window, a count window or a pattern kept one of the two
/// (R3). Each keeps both now, restored after any event.
#[test]
fn two_keys_that_print_alike_keep_their_partitions_across_a_restore() {
    let events = [
        ("A", 0, r#""k":[7],"x":1"#),
        ("A", 1, r#""k":[7.0],"x":2"#),
        ("A", 2, r#""k":{"a":[1]},"x":4"#),
        ("A", 3, r#""k":{"a":[1.0]},"x":8"#),
        ("A", 4, r#""k":[7],"x":16"#),
        ("A", 5, r#""k":[7.0],"x":32"#),
        ("B", 6, r#""k":[7],"x":64"#),
        ("B", 7, r#""k":[7.0],"x":128"#),
        ("A", 30, r#""k":"z","x":0"#),
    ];
    let windowed = |window: &str| {
        format!(
            "stream S = A\n    .partition_by(k)\n    .window({window})\n    \
             .aggregate(n: count(), sx: sum(x))\n    .emit(k: k, n: n, sx: sx)\n"
        )
    };
    let result = |k: serde_json::Value, n: i64, sx: f64| serde_json::json!({"event_type": "S", "k": k, "n": n, "sx": sx});
    let (seven, seven_f) = (serde_json::json!([7]), serde_json::json!([7.0]));
    let (one, one_f) = (
        serde_json::json!({"a": [1]}),
        serde_json::json!({"a": [1.0]}),
    );
    let in_one_window = vec![
        result(seven.clone(), 2, 17.0),
        result(seven_f.clone(), 2, 34.0),
        result(one, 1, 4.0),
        result(one_f, 1, 8.0),
        result(serde_json::json!("z"), 1, 0.0),
    ];
    let pairs = vec![result(seven, 2, 17.0), result(seven_f, 2, 34.0)];
    let matched = |ax: i64, bx: i64| serde_json::json!({"event_type": "S", "ax": ax, "bx": bx});
    for (vpl, expected) in [
        (windowed("10s"), in_one_window.clone()),
        (windowed("session: 10s"), in_one_window),
        (windowed("2"), pairs.clone()),
        (windowed("2, sliding: 1"), pairs),
        (
            "stream S = A as a\n    -> B as b\n    .within(1m)\n    .partition_by(k)\n    \
             .emit(ax: a.x, bx: b.x)\n"
                .to_string(),
            vec![
                matched(1, 64),
                matched(16, 64),
                matched(2, 128),
                matched(32, 128),
            ],
        ),
    ] {
        let straight = restoring(&vpl, &events, None);
        let mut expected = expected;
        expected.sort_by_key(|m| m.to_string());
        assert_eq!(straight, expected, "{vpl}");
        for cut in 0..events.len() - 1 {
            assert_eq!(
                restoring(&vpl, &events, Some(cut)),
                straight,
                "{vpl}restored after event {cut}"
            );
        }
    }
}

/// operators.md, "The Kleene event cap": under `.longest()` "the match
/// itself carries `_kleene_truncated`: the number of events dropped".
#[test]
fn a_restored_closure_still_says_what_it_dropped() {
    let vpl = "stream S = A as a -> all B as b -> C as c\n    .longest()\n    .emit(n: count(b), dropped: _kleene_truncated)\n";
    let feed = |restore_at: Option<usize>| -> Vec<serde_json::Value> {
        let mut program = Program::compile(vpl).unwrap();
        let mut out = Vec::new();
        for i in 0..24_i64 {
            let ty = match i {
                0 => "A",
                23 => "C",
                _ => "B",
            };
            let json = format!("{{\"ts\":{}}}", 1_700_000_000_000 + i * 1000);
            out.extend(program.feed_json(ty, json.as_bytes()).unwrap());
            if restore_at == Some(i as usize) {
                let snapshot = program.snapshot().unwrap();
                program = Program::compile(vpl).unwrap();
                program.restore(&snapshot).unwrap();
            }
        }
        out.iter().map(|e| e.to_json()["dropped"].clone()).collect()
    };
    assert_eq!(feed(None), vec![serde_json::json!(2)]);
    assert_eq!(feed(Some(22)), feed(None));
}

/// windows-aggregations.md, "Tumbling Windows": "The window opens with its
/// first event and lasts `<duration>` of event time."
#[test]
fn a_tumbling_window_opens_with_its_first_event_in_every_build() {
    // 3 s then 5 s after a multiple of 4.5 s (1 700 000 010 000 ms): one
    // window by the documentation, two bins on the epoch. With
    // varpulis-runtime's `arrow` feature (any build of the whole workspace)
    // the window was such a bin.
    let out = all(
        "stream S = A\n    .window(4500ms)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        &[("A", 13, ""), ("A", 15, "")],
    );
    assert_eq!(out, vec![serde_json::json!({"n": 2})]);
}

/// Doc ambiguity 1, read as the rule means it: sase-patterns.md writes the
/// correlation after the steps (`FraudAlert`). A run closes with the event
/// that completes it, so a filter on the match lost the user's transfer
/// that follows another user's.
#[test]
fn a_where_after_the_last_step_picks_the_event_that_completes_the_run() {
    let fraud = "stream S = Login as l -> Transfer as t\n    .within(5m)\n    \
                 .where(l.user == t.user and t.amount > 5000)\n    .emit(amt: t.amount)\n";
    let events = [
        ("Login", 0, r#""user":"u""#),
        ("Transfer", 1, r#""user":"v","amount":9000"#),
        ("Transfer", 2, r#""user":"u","amount":100"#),
        ("Transfer", 3, r#""user":"u","amount":7000"#),
    ];
    assert_eq!(all(fraud, &events), vec![serde_json::json!({"amt": 7000})]);
    // A condition on the match itself still filters the match: the run
    // closes with the first transfer.
    let on_the_match = "stream S = Login as l -> Transfer as t\n    .within(5m)\n    \
                        .where(match_duration_ms >= 2000)\n    .emit(amt: t.amount)\n";
    assert_eq!(all(on_the_match, &events), Vec::<serde_json::Value>::new());
}

/// The completing condition moves to a single last step only. After a
/// closure that ends the pattern, a `.where()` filters the match: the
/// closure takes every B, and the condition reads the match.
#[test]
fn a_where_after_a_closure_that_ends_the_pattern_filters_the_match() {
    let vpl = "stream S = A as a -> all B as b\n    .within(10s)\n    .longest()\n    \
               .where(b.x > a.x)\n    .emit(n: count(b))\n";
    let events = [
        ("A", 0, r#""x":5"#),
        ("B", 1, r#""x":9"#),
        ("B", 2, r#""x":1"#),
        ("B", 3, r#""x":8"#),
        // Past the deadline: the closure ends with its three Bs.
        ("B", 20, r#""x":0"#),
    ];
    assert_eq!(all(vpl, &events), vec![serde_json::json!({"n": 3})]);
}

/// Doc ambiguity 1 on a stream that reads a named pattern: the `.where()`
/// after the pattern is read on its last step, for that stream alone. It
/// filtered the match, and lost the user's transfer after another user's.
#[test]
fn a_where_after_a_named_pattern_picks_the_event_that_completes_the_run() {
    let vpl = "pattern P = Login as l -> Transfer as t within 1m\n\
               stream S = P\n    .where(t.user == l.user)\n    .emit(s: t.amount)\n\
               stream T = P\n    .emit(t: t.amount)\n";
    let events = [
        ("Login", 0, r#""user":"u""#),
        ("Transfer", 1, r#""user":"v","amount":1"#),
        ("Transfer", 2, r#""user":"u","amount":2"#),
    ];
    // T reads the pattern as declared: its run closes with the first
    // transfer.
    assert_eq!(
        all(vpl, &events),
        vec![serde_json::json!({"t": 1}), serde_json::json!({"s": 2})]
    );
}

/// The last step's `timestamp` is the time the engine placed its event at,
/// on the step as on the match: "at least 1.5 s after the login" picks the
/// transfer that completes the run, where it filtered the match and lost
/// the later transfer.
#[test]
fn a_where_on_the_last_steps_time_picks_the_event_that_completes_the_run() {
    let vpl = "stream S = Login as l -> Transfer as t\n    .within(1m)\n    \
               .where(t.timestamp >= l.timestamp + 1500)\n    .emit(n: t.n)\n";
    let events = [
        ("Login", 1, r#""n":1"#),
        ("Transfer", 2, r#""n":2"#),
        ("Transfer", 3, r#""n":3"#),
    ];
    assert_eq!(all(vpl, &events), vec![serde_json::json!({"n": 3})]);
}

/// With eight runs or more waiting at a step, an index finds the runs an
/// event can complete. It read a condition on `timestamp` as a field of
/// that name, where the condition reads the event's time: ten logins
/// carrying a `timestamp` field gave no match, and three gave three.
#[test]
fn a_condition_on_the_time_reads_the_time_with_many_runs_waiting() {
    let vpl = "stream S = Login as l -> Transfer as t\n    .within(1m)\n    \
               .where(t.timestamp >= l.timestamp + 1500)\n    .emit(n: l.n)\n";
    for logins in [3, 10] {
        let fields: Vec<String> = (0..logins)
            .map(|n| format!(r#""n":{n},"timestamp":100000"#))
            .collect();
        let mut events: Vec<(&str, i64, &str)> = fields
            .iter()
            .zip(0..)
            .map(|(f, s)| ("Login", s, f.as_str()))
            .collect();
        events.push(("Transfer", 20, r#""n":99,"timestamp":0"#));
        assert_eq!(all(vpl, &events).len(), logins as usize, "{logins} logins");
    }
}

/// Doc ambiguity 4, read as a reader of "within 5 minutes" reads it: an
/// event stamped exactly at the bound is inside it.
#[test]
fn a_within_takes_an_event_at_its_bound() {
    let vpl = "stream S = A as a -> B as b\n    .within(5s)\n    .emit(x: b.x)\n";
    let events = [
        ("A", 0, ""),
        ("B", 5, r#""x":1"#),
        ("A", 10, ""),
        ("B", 16, r#""x":2"#),
    ];
    assert_eq!(all(vpl, &events), vec![serde_json::json!({"x": 1})]);
}

/// sase-patterns.md, `.subsets()`: one match per non-empty subset of the
/// closure's events, each holding its subset. Each held the whole closure:
/// `count(b)` was 2 and `sum(b.x)` 12 in all three.
#[test]
fn each_subset_match_reads_its_own_events() {
    let vpl = "stream S = A as a -> all B as b -> C as c\n    .within(10s)\n    .subsets()\n    \
               .emit(n: count(b), s: sum(b.x))\n";
    let events = [
        ("A", 0, ""),
        ("B", 1, r#""x":5"#),
        ("B", 2, r#""x":7"#),
        ("C", 3, ""),
    ];
    let mut out = all(vpl, &events);
    out.sort_by_key(|m| m.to_string());
    assert_eq!(
        out,
        vec![
            serde_json::json!({"n": 1, "s": 5.0}),
            serde_json::json!({"n": 1, "s": 7.0}),
            serde_json::json!({"n": 2, "s": 12.0}),
        ]
    );
}

/// Review R1: under `.subsets()`, a match of `A -> all B -> all C` takes a
/// non-empty subset of each closure. The subsets of both closures' events
/// together gave matches with no `B` or no `C`: 15 matches over one B and
/// three Cs, 8 of which did not match the pattern. Restored or not.
#[test]
fn a_subsets_match_takes_a_subset_of_each_closure() {
    let vpl = "stream S = A as a -> all B as b -> all C as c\n    .within(10s)\n    \
               .subsets()\n    .emit(nb: count(b), nc: count(c), sc: sum(c.x))\n";
    let one_b = [
        ("A", 0, r#""x":0"#),
        ("B", 1, r#""x":1"#),
        ("C", 2, r#""x":2"#),
        ("C", 3, r#""x":3"#),
        ("C", 4, r#""x":4"#),
        ("A", 20, r#""x":9"#),
    ];
    let mut expected: Vec<serde_json::Value> = [
        (1, 2.0),
        (1, 3.0),
        (1, 4.0),
        (2, 5.0),
        (2, 6.0),
        (2, 7.0),
        (3, 9.0),
    ]
    .iter()
    .map(|(nc, sc)| serde_json::json!({"event_type": "S", "nb": 1, "nc": nc, "sc": sc}))
    .collect();
    expected.sort_by_key(|m| m.to_string());
    for restore_at in [None, Some(2)] {
        assert_eq!(
            restoring(vpl, &one_b, restore_at),
            expected,
            "{restore_at:?}"
        );
    }
    // Two Bs and two Cs: 3 subsets of each, 9 matches.
    let two_each = [
        ("A", 0, r#""x":0"#),
        ("B", 1, r#""x":1"#),
        ("B", 2, r#""x":2"#),
        ("C", 3, r#""x":3"#),
        ("C", 4, r#""x":4"#),
        ("A", 20, r#""x":9"#),
    ];
    let out = restoring(vpl, &two_each, None);
    assert_eq!(out.len(), 9, "{out:?}");
    assert!(
        out.iter()
            .all(|m| m["nb"].as_i64() >= Some(1) && m["nc"].as_i64() >= Some(1)),
        "{out:?}"
    );
}

/// Review R7: `t.event_type` after a sequence read nothing. A `.where()`
/// that used it dropped every match, and `.emit(ty: t.event_type)` output
/// no `ty`. It reads the type of the step's events, in a condition moved
/// onto the step as on the match.
#[test]
fn an_alias_event_type_reads_the_type_of_its_step() {
    let events = [
        ("Login", 0, r#""user":"u1","amount":10"#),
        ("Transfer", 1, r#""user":"u2","amount":5"#),
        ("Transfer", 2, r#""user":"u1","amount":50"#),
    ];
    let u1 = serde_json::json!({"event_type": "S", "u": "u1", "amt": 50});
    // Moved onto the last step with the condition on the users: the u1
    // transfer completes the run.
    let named = "pattern P = Login as l -> Transfer as t within 1m\nstream S = P\n    \
                 .where(t.event_type == \"Transfer\" and t.user == l.user)\n    \
                 .emit(u: l.user, amt: t.amount)\n";
    assert_eq!(restoring(named, &events, None), vec![u1.clone()]);
    let inline = "stream S = Login as l -> Transfer as t\n    .within(1m)\n    \
                  .where(l.event_type == \"Login\" and t.user == l.user)\n    \
                  .emit(u: l.user, amt: t.amount)\n";
    assert_eq!(restoring(inline, &events, None), vec![u1]);
    // Read on the match, and emitted.
    let emitted = "pattern P = Login as l -> Transfer as t within 1m\nstream S = P\n    \
                   .emit(u: l.user, ty: t.event_type, first: l.event_type)\n";
    let out = restoring(emitted, &events, None);
    assert!(!out.is_empty(), "{out:?}");
    for m in &out {
        assert_eq!(
            (&m["ty"], &m["first"]),
            (&serde_json::json!("Transfer"), &serde_json::json!("Login")),
            "{out:?}"
        );
    }
    // A closure's type, through `last(b)`, on the match. The transfer at
    // 120 s takes the transfers' clock past the minute.
    let closure =
        "stream S = Login as l -> all Transfer as b\n    .within(1m)\n    .longest()\n    \
                   .where(last(b).event_type == \"Transfer\")\n    .emit(n: count(b))\n";
    let mut later = events.to_vec();
    later.push(("Transfer", 120, r#""user":"u3","amount":1"#));
    assert_eq!(
        restoring(closure, &later, None),
        vec![serde_json::json!({"event_type": "S", "n": 2})]
    );
}

/// What `vpl` emits over `events`, sorted, with a snapshot and a restore
/// into a new program after the event at `restore_at`.
fn restoring(
    vpl: &str,
    events: &[(&str, i64, &str)],
    restore_at: Option<usize>,
) -> Vec<serde_json::Value> {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut out = Vec::new();
    for (i, (ty, secs, fields)) in events.iter().enumerate() {
        let sep = if fields.is_empty() { "" } else { "," };
        let json = format!(
            "{{\"ts\":{}{sep}{fields}}}",
            1_700_000_000_000 + secs * 1000
        );
        out.extend(program.feed_json(ty, json.as_bytes()).unwrap());
        if restore_at == Some(i) {
            let snapshot = program.snapshot().unwrap();
            program = Program::compile(vpl).unwrap();
            program.restore(&snapshot).unwrap();
        }
    }
    out.extend(program.end_of_input().unwrap());
    let mut out: Vec<serde_json::Value> = out
        .iter()
        .map(|e| {
            let mut json = e.to_json();
            json.as_object_mut().map(|m| m.remove("timestamp"));
            json
        })
        .collect();
    out.sort_by_key(|m| m.to_string());
    out
}

/// A closure restored between its events and its deadline gives the
/// matches it gives without the restore. The capture rebuilt from the
/// checkpoint gave its events no alias and, under `.subsets()`, enumerated
/// none of the events taken after the restore: 3 matches of 7.
#[test]
fn a_restored_closure_gives_the_matches_it_gives_without_the_restore() {
    let events = [
        ("A", 0, r#""x":0"#),
        ("B", 1, r#""x":1"#),
        ("B", 2, r#""x":2"#),
        ("B", 3, r#""x":3"#),
        ("C", 4, ""),
        ("A", 20, r#""x":9"#),
    ];
    for (vpl, matches) in [
        (
            "stream S = A as a -> all B as b -> C as c\n    .within(10s)\n    .subsets()\n    \
             .emit(n: count(b), s: sum(b.x), bx: b.x)\n",
            7,
        ),
        (
            "stream S = A as a -> all B as b\n    .within(10s)\n    .subsets()\n    \
             .emit(n: count(b), s: sum(b.x), bx: b.x)\n",
            7,
        ),
        (
            "stream S = A as a -> all B as b\n    .within(10s)\n    .longest()\n    \
             .emit(n: count(b), s: sum(b.x), bx: b.x)\n",
            1,
        ),
        (
            "stream S = A as a -> all B as b\n    .within(10s)\n    \
             .emit(n: count(b), s: sum(b.x), bx: b.x)\n",
            3,
        ),
    ] {
        let straight = restoring(vpl, &events, None);
        assert_eq!(straight.len(), matches, "{vpl}");
        assert_eq!(restoring(vpl, &events, Some(2)), straight, "{vpl}");
    }
}

// ---- values --------------------------------------------------------------

/// Doc ambiguity 14, read as `count(x)` reads it: `first(x)` and `last(x)`
/// are the values of the first and last events that have one, where the
/// window's first or last event without `x` made them null.
#[test]
fn first_and_last_skip_an_event_without_the_value() {
    let vpl = "stream S = A\n    .window(4)\n    \
               .aggregate(f: first(x), l: last(x), n: count())\n    .emit(f: f, l: l, n: n)\n";
    let events = [
        ("A", 0, r#""y":1"#),
        ("A", 1, r#""x":2"#),
        ("A", 2, r#""x":3"#),
        ("A", 3, r#""x":null"#),
    ];
    assert_eq!(
        all(vpl, &events),
        vec![serde_json::json!({"f": 2, "l": 3, "n": 4})]
    );
}

/// builtins.md: "`min(a, b)` / `max(a, b)`: Min/max of two values".
#[test]
fn min_and_max_of_two_values_after_a_sequence() {
    let out = all(
        "stream S = A as a -> B as b\n    .emit(lo: min(a.x, b.x), hi: max(a.x, 100))\n",
        &[("A", 0, r#""x":9"#), ("B", 1, r#""x":1"#)],
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0]["lo"].as_f64(), Some(1.0), "{out:?}");
    assert_eq!(out[0]["hi"].as_f64(), Some(100.0), "{out:?}");
}

/// operators.md, "Operator Precedence": `**` binds tighter than unary `-`.
/// Fixed in PR 5 (M1).
#[test]
fn power_binds_tighter_than_negation() {
    assert_eq!(value("-x ** 2"), serde_json::json!(-9));
    assert_eq!(value("(-x) ** 2"), serde_json::json!(9));
    // Two integers give an integer, exact past 2 ** 53; a negative exponent
    // a float.
    assert_eq!(
        value("x ** 39"),
        serde_json::json!(4_052_555_153_018_976_267_i64)
    );
    assert_eq!(value("2 ** -1"), serde_json::json!(0.5));
    assert!(!has_value("x ** 40"));
    // `pow(a, b)` is `a ** b`: it went through a float.
    assert_eq!(
        value("pow(x, 39)"),
        serde_json::json!(4_052_555_153_018_976_267_i64)
    );
    assert!(!has_value("pow(x, 40)"));
}

/// builtins.md: `round(x, n?)`. Fixed in PR 5 (M2).
#[test]
fn round_keeps_the_decimals_asked_for() {
    assert_eq!(value("round(2.345, 2)").as_f64(), Some(2.35));
    // builtins.md: the product `x * 10^n` is rounded, as a float computes
    // it: 2.675 * 100 is 267.5 there, and 1.005 * 100 a little below 100.5.
    assert_eq!(value("round(2.675, 2)").as_f64(), Some(2.68));
    assert_eq!(value("round(1.005, 2)").as_f64(), Some(1.0));
    assert_eq!(value("round(y, 1)").as_f64(), Some(1.5));
    assert_eq!(value("round(y)"), serde_json::json!(2));
    assert_eq!(value("round(x, 2)").as_f64(), Some(3.0));
    // `n` is a whole number of decimals from 0 to 15.
    assert!(!has_value("round(y, 16)"));
    assert!(!has_value("round(y, -1)"));
}

/// builtins.md: `floor`, `ceil` and `round` give an integer, as `to_int`
/// does. A NaN, an infinity and a float past the integers have none: the
/// cast made a NaN 0 and the others the nearest end. Fixed in PR 5.
#[test]
fn a_float_with_no_integer_is_not_rounded_to_one() {
    for f in ["floor", "ceil", "round", "to_int"] {
        for arg in [
            "sqrt(-1.0)",
            "10.0 ** 400",
            "y * 10.0 ** 300",
            "-y * 10.0 ** 300",
        ] {
            assert!(!has_value(&format!("{f}({arg})")), "{f}({arg})");
        }
    }
    assert_eq!(value("floor(y)"), serde_json::json!(1));
    assert_eq!(value("ceil(y)"), serde_json::json!(2));
    assert_eq!(value("round(-y)"), serde_json::json!(-2));
    assert_eq!(value("to_int(-y)"), serde_json::json!(-1));
}

/// types.md: `int` is a signed 64-bit integer; an operation that leaves it
/// has no int to give. Fixed in PR 5 (M3, L4): on literals it wrapped, and
/// the constant folder panicked on `-(-9223372036854775807 - 1)` in a debug
/// build. It is refused when the program loads (E062); on a field, it has
/// no value.
#[test]
fn integer_overflow_is_not_a_value() {
    for literal in [
        "9223372036854775807 + 1",
        "2 ** 70",
        "-(-9223372036854775807 - 1)",
        "1 << 64",
        "7 / 0",
        "5s + 1",
    ] {
        let vpl = format!("stream S = A\n    .emit(v: {literal})\n");
        let refused = Program::check(&vpl).expect_err(literal).to_string();
        assert!(refused.contains("E062"), "{literal}: {refused}");
    }
    assert!(!has_value("x * 9223372036854775807"));
    assert!(!has_value("abs(x - 9223372036854775807 - 4)"));
    assert!(!has_value("-(x - 9223372036854775807 - 4)"));
    assert!(!has_value("x / 0"));
    assert_eq!(value("-7 / 2"), serde_json::json!(-3));
    assert_eq!(value("-7 % 3"), serde_json::json!(-1));
}

/// windows-aggregations.md: `percentile(field, q)`, "q ... between 0.0 and
/// 1.0"; `count(distinct(field))`.
#[test]
fn an_aggregate_argument_out_of_range_is_refused_or_honoured() {
    let events: Vec<(&str, i64, String)> =
        (1..=5).map(|i| ("A", i, format!("\"x\":{i}"))).collect();
    let events: Vec<(&str, i64, &str)> = events
        .iter()
        .map(|(t, s, f)| (*t, *s, f.as_str()))
        .collect();
    let vpl = "stream S = A\n    .window(1m)\n    .aggregate(p: percentile(x, 95), d: count(distinct(x + 1)))\n    .emit(p: p, d: d)\n";
    match Program::check(vpl) {
        Err(_) => {}
        Ok(()) => {
            let out = all(vpl, &events);
            assert_ne!(out[0]["p"].as_f64(), Some(3.0), "the median: {out:?}");
            assert_eq!(out[0]["d"].as_f64(), Some(5.0), "{out:?}");
        }
    }
}

/// types.md, "Nested Field Access", reads a plain stream's event through
/// its alias (`Order as o .where(o.total > 1000)`). Fixed in PR 5 (M9).
#[test]
fn an_alias_on_a_plain_stream_reads_the_event() {
    let out = all(
        "stream S = A as a\n    .where(a.x > 5)\n    .emit(x: a.x)\n",
        &[("A", 0, r#""x":10"#), ("A", 1, r#""x":1"#)],
    );
    assert_eq!(out, vec![serde_json::json!({"x": 10})]);
    // A filter on the source reads it too, and so does a field of the
    // event that is not under the alias.
    let filtered = all(
        "stream S = A where a.x > 5 as a\n    .emit(x: a.x, y: y)\n",
        &[("A", 0, r#""x":10,"y":2"#), ("A", 1, r#""x":1,"y":2"#)],
    );
    assert_eq!(filtered, vec![serde_json::json!({"x": 10, "y": 2})]);
    // A lambda parameter named like the alias binds its own `a`; one
    // named like a field read through the alias does not take that read
    // (the review of #332, A9: `a.x` had no value there).
    let lambdas = all(
        "stream S = A as a\n    .emit(i: [1, 2].map(i => a.x + i), x: [1, 2].map(x => a.x + x), \
         a: [{\"x\": 1}].map(a => a.x), n: [1].map(x => [5].map(x => a.x + x)), \
         inner: [1].map(x => [a.x + x, [7].map(x => x)]))\n",
        &[("A", 0, r#""x":10"#)],
    );
    let want = serde_json::json!({
        "i": [11, 12],
        "x": [11, 12],
        "a": [1],
        "n": [[15]],
        "inner": [[11, [7]]]
    });
    // Field by field, so each wrong one is named.
    let wrong: Vec<_> = want
        .as_object()
        .unwrap()
        .iter()
        .filter(|(k, v)| lambdas.first().and_then(|o| o.get(k.as_str())) != Some(*v))
        .map(|(k, _)| k.as_str())
        .collect();
    assert!(wrong.is_empty(), "{wrong:?} differ in {lambdas:?}");
    assert_eq!(lambdas.len(), 1, "{lambdas:?}");
}

/// syntax.md: an `if` whose condition is not `true` or `false` has no
/// value. An `.emit()` leaves its field out and counts it in
/// `values_left_out`; a `.where()` drops the event and counts it in
/// `filters_without_value` alone. Taking `else` (as #332 first did) made
/// an alert say "ok" for a ratio with no denominator (A1 of its review).
#[test]
fn an_if_without_a_true_or_false_condition_has_no_value() {
    let events = [
        ("A", 0, r#""errors":3,"total":0,"n":null"#),
        ("A", 1, r#""errors":30,"total":100,"n":true"#),
    ];
    let (out, losses) = counted(
        "stream S = A\n    .emit(level: if errors * 100 / total > 5 then \"alert\" else \"ok\", \
         missing: if zz > 1 then 1 else 2, flag: if n then 1 else 2, \
         chained: if total == 0 then \"none\" else if errors * 100 / total > 5 then \"alert\" \
         else \"ok\")\n",
        &events,
    );
    assert_eq!(
        out,
        vec![
            serde_json::json!({"chained": "none"}),
            serde_json::json!({"level": "alert", "flag": 1, "chained": "alert"}),
        ]
    );
    // `level`, `missing` and `flag` on the first event, `missing` on the
    // second.
    assert_eq!(losses.values_left_out, 4, "{losses:?}");
    assert_eq!(losses.filters_without_value, 0, "{losses:?}");
    assert_eq!(value("if x > 1 then 1 else 2"), serde_json::json!(1));

    // In a `.where()`, the event is dropped and counted once, as a
    // condition without a value.
    let (out, losses) = counted(
        "stream S = A\n    .where(if errors * 100 / total > 5 then true else false)\n    \
         .emit(e: errors)\n",
        &events,
    );
    assert_eq!(out, vec![serde_json::json!({"e": 30})]);
    assert_eq!(losses.filters_without_value, 1, "{losses:?}");
    assert_eq!(losses.values_left_out, 0, "{losses:?}");
}

/// syntax.md, `values_left_out`: each field an `.emit()`, a `.select()` or
/// an `emit` statement leaves out, whatever the cause, and each event an
/// aggregate skips because its expression has no value there. They were
/// left out in silence (A1 and A2 of the review of #332).
#[test]
fn a_value_left_out_is_counted_whatever_the_cause() {
    use serde_json::json;
    // `k: x - 2` is computed, so the `.emit()` goes through the evaluator;
    // `.emit(v: zz, k: x)` names fields alone and copies them.
    let emit = |expr: &str| format!("stream S = A\n    .emit(v: {expr}, k: x - 2)\n");
    let k = || vec![json!({"k": 1})];
    let cases: Vec<(&str, String, &str, Vec<serde_json::Value>, u64)> = vec![
        (
            "a field the event does not carry",
            emit("zz"),
            r#""x":3"#,
            k(),
            1,
        ),
        (
            "a field the event does not carry, copied",
            "stream S = A\n    .emit(v: zz, k: x)\n".into(),
            r#""x":3"#,
            vec![json!({"k": 3})],
            1,
        ),
        (
            "an integer past 64 bits",
            emit("x ** 53"),
            r#""x":3"#,
            k(),
            1,
        ),
        (
            "a division by zero",
            emit("x / zero"),
            r#""x":3,"zero":0"#,
            k(),
            1,
        ),
        // N9: `round(y, 15)` past the floats.
        (
            "round past the floats",
            emit("round(y, 15)"),
            r#""x":3,"y":1e294"#,
            k(),
            1,
        ),
        (
            "min of a NaN",
            emit("min(sqrt(y - 10.0), 1.0)"),
            r#""x":3,"y":1.0"#,
            k(),
            1,
        ),
        (
            "a .select(), which outputs to the streams that read it",
            "stream S = A\n    .select(v: x / zero, k: 1)\nstream T = S\n    .emit(k: k)\n".into(),
            r#""x":3,"zero":0"#,
            k(),
            1,
        ),
        (
            "a .select() field that the .emit() after it reads again, at both",
            "stream S = A\n    .select(v: x / zero, k: 1)\n    .emit(v: v, k: k)\n".into(),
            r#""x":3,"zero":0"#,
            k(),
            2,
        ),
        (
            "an emit statement of a .process() function",
            "event A:\n    x: int\n\nevent Out:\n    v: int\n    k: int\n\n\
             fn relay(x: int):\n    emit Out(v: x / 0, k: 1)\n\n\
             stream P = A\n    .process(relay(x))\n"
                .into(),
            r#""x":3"#,
            k(),
            1,
        ),
        (
            "a field that has a value",
            "stream S = A\n    .emit(v: x * 2)\n".into(),
            r#""x":3"#,
            vec![json!({"v": 6})],
            0,
        ),
    ];
    // Every case runs, and every failing one is listed.
    let mut failures = Vec::new();
    for (case, vpl, fields, want, left_out) in &cases {
        let (out, losses) = counted(vpl, &[("A", 0, fields)]);
        if out != *want || losses.values_left_out != *left_out {
            failures.push(format!("{case}: {out:?}, {losses:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The review of #332, A1: `max(x ** 2)` over 3, 5000000000 and 4 gives
/// 16, and counts the input it skipped. An aggregate of a bare field reads
/// the events that carry it and counts none.
#[test]
fn an_aggregate_counts_the_inputs_it_skips() {
    let events = [
        ("A", 0, r#""x":3"#),
        ("A", 1, r#""x":5000000000"#),
        ("A", 2, r#""x":4"#),
        ("A", 20, r#""x":1"#),
    ];
    let (out, losses) = counted(
        "stream S = A\n    .window(10s)\n    .aggregate(n: count(), m: max(x ** 2))\n    \
         .emit(n: n, m: m)\n",
        &events,
    );
    assert_eq!(out[0], serde_json::json!({"n": 3, "m": 16.0}));
    assert_eq!(losses.values_left_out, 1, "{losses:?}");
    // Sliding windows of 10 s every 5 s: the event at 6 s is in two of
    // them, and the aggregate of each skips it.
    let (out, losses) = counted(
        "stream S = A\n    .window(10s, sliding: 5s)\n    .aggregate(n: count(), m: max(x ** 2))\n    \
         .emit(n: n, m: m)\n",
        &[
            ("A", 1, r#""x":3"#),
            ("A", 6, r#""x":5000000000"#),
            ("A", 8, r#""x":4"#),
            ("A", 40, r#""x":1"#),
        ],
    );
    assert_eq!(
        out,
        vec![
            serde_json::json!({"n": 3, "m": 16.0}),
            serde_json::json!({"n": 2, "m": 16.0}),
            serde_json::json!({"n": 1, "m": 1.0}),
        ]
    );
    assert_eq!(losses.values_left_out, 2, "{losses:?}");
    let (_, losses) = counted(
        "stream S = A\n    .window(10s)\n    .aggregate(s: sum(x))\n    .emit(s: s)\n",
        &[
            ("A", 0, r#""x":3"#),
            ("A", 1, r#""y":1"#),
            ("A", 20, r#""x":1"#),
        ],
    );
    assert_eq!(losses.values_left_out, 0, "{losses:?}");
}

/// builtins.md: `to_string(x)` is `x` as text, `join(list, sep)` joins the
/// items' text, and `len` and `substring` count characters. Fixed in PR 5
/// (M17): strings came out quoted, `len("hé")` was 3, and `substring`
/// failed on a character past one byte.
#[test]
fn text_functions_count_characters_and_do_not_quote() {
    assert_eq!(value("to_string(s)"), serde_json::json!("p"));
    assert_eq!(value("to_string(1s + 500ms)"), serde_json::json!("1500ms"));
    assert_eq!(
        value("join([s, \"b\", x], \"-\")"),
        serde_json::json!("p-b-3")
    );
    assert_eq!(value("len(\"hé\")"), serde_json::json!(2));
    assert_eq!(value("substring(\"héllo\", 1, 3)"), serde_json::json!("él"));
    assert_eq!(value("substring(\"héllo\", 3)"), serde_json::json!("lo"));
}

/// An array literal with an element that has no value has none: it used to
/// drop the element (M23, on the PR D list), so `[zz, 1]` had one item.
#[test]
fn an_array_with_an_element_without_value_has_none() {
    assert!(!has_value("[zz, 1]"));
    assert!(!has_value("len([zz, 1])"));
    assert_eq!(value("len([x, 1])"), serde_json::json!(2));
}

/// builtins.md: `min(a, b)` / `max(a, b)`. Two integers give an integer;
/// a NaN has no order, so no value (on the PR D list with H22).
#[test]
fn min_and_max_of_a_nan_have_no_value() {
    assert_eq!(value("max(x, 2)"), serde_json::json!(3));
    assert_eq!(value("min(x, 2.5)").as_f64(), Some(2.5));
    assert!(!has_value("max(x, sqrt(-1.0))"));
    assert!(!has_value("min(sqrt(-1.0), y)"));
}

/// operators.md: a duration adds to a duration. Fixed in PR 5 (L5):
/// `1s + 500ms` in an emit had no value.
#[test]
fn durations_add_in_an_emit() {
    // On two literals it is computed when the program loads, and on a
    // duration computed per event by the evaluator.
    let d = "(if x > 0 then 1s else 2s)";
    assert!(has_value("1s + 500ms"));
    assert_eq!(value("1s + 500ms"), value("1500ms"));
    assert_eq!(value(&format!("{d} + 500ms")), value("1500ms"));
    assert_eq!(value(&format!("2 * {d}")), value("2s"));
    assert_eq!(value(&format!("{d} * 3 / 2")), value("1500ms"));
    // Below zero, it has none; on literals, `1s - 2s` is refused (E062).
    assert!(!has_value(&format!("{d} - 2s")));
}

// ---- time, fixed in #323 -------------------------------------------------

/// The engine's promise: what it lets go of, it counts. An event dropped
/// for coming too late counts in `late_events`, and only the stream whose
/// `.allowed_lateness()` it came too late for drops it (H23): a filter on
/// the same type, and the streams of a type no such stream reads, still
/// read it.
#[test]
fn an_event_dropped_for_being_late_is_counted() {
    let vpl = "stream W = A\n    .watermark(out_of_order: 1s)\n    .allowed_lateness(1s)\n    \
               .window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n\
               stream F = A\n    .where(x > 0)\n    .emit(x: x)\n\
               stream G = B\n    .where(x > 0)\n    .emit(y: x)\n";
    let (out, losses) = run(
        vpl,
        &[
            ("A", 10, r#""x":1"#),
            ("A", 20, r#""x":2"#),
            ("A", 5, r#""x":3"#),
            ("B", 2, r#""x":4"#),
        ],
    );
    let read = |field: &str| -> Vec<i64> {
        out.iter()
            .flatten()
            .filter_map(|e| e.get(field).and_then(serde_json::Value::as_i64))
            .collect()
    };
    assert_eq!(read("x"), vec![1, 2, 3], "F reads every A: {out:?}");
    assert_eq!(read("y"), vec![4], "G reads its B: {out:?}");
    assert_eq!(read("n"), vec![1, 1], "W drops the A at 5 s: {out:?}");
    assert_eq!(losses, 1, "W's drop counts once: {out:?}");
}

/// syntax.md: a stream's `.allowed_lateness()` is measured from its clock,
/// "the slowest clock of the types feeding it, less its
/// `.watermark(out_of_order: ...)`". With a 10 s watermark, the clock is at
/// 10 s once A reaches 20 s, so an A at 15 s is in time for a 2 s lateness.
#[test]
fn the_lateness_is_measured_from_the_clock_the_watermark_holds_back() {
    let vpl = "stream W = A\n    .watermark(out_of_order: 10s)\n    .allowed_lateness(2s)\n    \
               .window(5s)\n    .aggregate(n: count(), s: sum(x))\n    .emit(n: n, s: s)\n";
    let (out, losses) = run(vpl, &[("A", 20, r#""x":1"#), ("A", 15, r#""x":2"#)]);
    assert_eq!(
        out.concat(),
        vec![
            serde_json::json!({"n": 1, "s": 2.0}),
            serde_json::json!({"n": 1, "s": 1.0}),
        ]
    );
    assert_eq!(losses, 0);
}

/// The review of #333, B4: `.forecast(max_depth: 0)` loads and runs a model
/// of order zero, which reads no context: each forecast is made at depth 0,
/// where a depth of 1 reads the event before. 5b refused it, in the
/// validator and at load.
#[test]
fn a_forecast_of_depth_zero_reads_no_context() {
    let types = "CCBAAACACAABBACABAACABACACCBCACCACCAAACBBCBBCCCCCACBCBCAABCC";
    let events: Vec<(&str, i64, &str)> = (0..types.len())
        .map(|i| (&types[i..=i], i64::try_from(i).unwrap(), ""))
        .collect();
    let depths = |depth: u32| -> Vec<i64> {
        let vpl = format!(
            "stream S = A as a\n    -> B as b\n    .within(5m)\n    \
             .forecast(warmup: 0, max_depth: {depth}, confidence: 0.0)\n    \
             .emit(d: forecast_context_depth)\n"
        );
        let (out, _) = counted(&vpl, &events);
        out.iter()
            .filter_map(|e| e.get("d").and_then(serde_json::Value::as_i64))
            .collect()
    };
    let zero = depths(0);
    let one = depths(1);
    assert!(!zero.is_empty() && zero.iter().all(|d| *d == 0), "{zero:?}");
    assert!(one.contains(&1), "{one:?}");
}

/// The review of #333, B2: a closure on its own, refused on a stream
/// (E020), runs as a named pattern, as E020's hint offers: each `A` adds to
/// the run, until the minute is out.
#[test]
fn a_lone_closure_runs_as_a_named_pattern() {
    let (out, losses) = counted(
        "pattern P = all A as b within 1m\nstream T = P\n    .emit(n: count(b))\n",
        &[("A", 0, ""), ("A", 10, ""), ("A", 20, ""), ("A", 80, "")],
    );
    assert_eq!(
        out,
        vec![
            serde_json::json!({"n": 1}),
            serde_json::json!({"n": 2}),
            serde_json::json!({"n": 3}),
            serde_json::json!({"n": 1}),
        ]
    );
    assert_eq!(losses, varpulis_engine::LossCounters::default());
}

/// The review of #333, B1: in a stream's own sequence, a step or a `.not()`
/// that names a stream which only filters reads that stream's source with
/// its `.where()`, so `.allowed_lateness()` applies there as it does when
/// the filter is written in the step: the late event is dropped and
/// counted. So in the first step. 5b refused the three, and main the first.
#[test]
fn lateness_applies_through_a_stream_that_only_filters() {
    // `W` filters, in a `.where()` or in its source, and a watermark of its
    // own changes nothing of that, nor a `.partition_by()` that nothing
    // after it reads (N1 of the recheck of #333: `check` refused it).
    let ws = [
        "stream W = A\n    .where(x > 0)\n",
        "stream W = A where x > 0\n",
        "stream W = A\n    .where(x > 0)\n    .watermark(out_of_order: 1s)\n",
        "stream W = A\n    .partition_by(k)\n    .where(x > 0)\n",
    ];
    let late = "    .within(10s)\n    .allowed_lateness(1s)\n";
    // Each position: the stream read through `W`, the same with the filter
    // in the step, and events where one `A` comes late for the stream.
    // What the stream gives with the lateness, and without it.
    #[allow(clippy::type_complexity)]
    let cases: [(
        &str,
        &str,
        &str,
        &str,
        Vec<(&str, i64, &str)>,
        serde_json::Value,
    ); 3] = [
        (
            "a later step",
            "stream S = B as b -> W as w\n",
            "stream S = B as b -> A where x > 0 as w\n",
            "    .emit(b: b.n, x: w.x)\n",
            vec![
                ("B", 0, r#""n":1"#),
                ("A", 8, r#""x":-1"#),
                ("B", 8, r#""n":2"#),
                ("A", 5, r#""x":5"#),
                ("A", 9, r#""x":6"#),
            ],
            // Without the lateness, A@5 is stamped before B@8: the run of
            // B@8 takes A@9 (H45).
            serde_json::json!([[{"b": 1, "x": 6}, {"b": 2, "x": 6}], [{"b": 1, "x": 5}, {"b": 2, "x": 6}]]),
        ),
        (
            "a .not()",
            "stream S = B as b -> C as c\n    .not(W)\n",
            "stream S = B as b -> C as c\n    .not(A where x > 0)\n",
            "    .emit(b: b.n)\n",
            vec![
                ("B", 0, r#""n":1"#),
                ("B", 4, r#""n":2"#),
                ("A", 8, r#""x":-1"#),
                ("A", 2, r#""x":5"#),
                ("C", 9, ""),
            ],
            // Without the lateness, A@2 is inside the run of B@0 and stamped
            // before the run of B@4 (H45).
            serde_json::json!([[{"b": 1}, {"b": 2}], [{"b": 2}]]),
        ),
        (
            "the first step",
            "stream S = W as w -> B as b\n",
            "stream S = A where x > 0 as w -> B as b\n",
            "    .emit(x: w.x, b: b.n)\n",
            vec![
                ("A", 0, r#""x":1"#),
                ("A", 8, r#""x":-1"#),
                ("B", 8, r#""n":1"#),
                ("A", 5, r#""x":5"#),
                ("B", 9, r#""n":2"#),
            ],
            serde_json::json!([[{"x": 1, "b": 1}], [{"x": 1, "b": 1}, {"x": 5, "b": 2}]]),
        ),
    ];
    let mut failures = Vec::new();
    for ((case, through, written, emit, events, outputs), w) in
        cases.iter().flat_map(|c| ws.iter().map(move |w| (c, w)))
    {
        let run =
            |head: &str, lateness: &str| counted(&format!("{w}{head}{lateness}{emit}"), events);
        let (got, losses) = run(through, late);
        let (want, written_losses) = run(written, late);
        let (without, _) = run(through, "    .within(10s)\n");
        if got != want
            || losses.late_events != 1
            || written_losses.late_events != 1
            || serde_json::json!([got, without]) != *outputs
        {
            failures.push(format!(
                "{case}, {w:?}: through W {got:?} ({losses:?}), written {want:?} \
                 ({written_losses:?}), without lateness {without:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// An event whose time cannot be read was placed at its arrival time, and
/// a replay jumped to the present. It is placed at a time the engine has
/// read, and the runs open before it keep their `.within()`.
#[test]
fn an_event_with_no_readable_time_does_not_end_a_within() {
    let vpl = "stream S = A as a -> B as b\n    .within(1h)\n    .emit(a: a.x, b: b.x)\n";
    let mut program = Program::compile(vpl).unwrap();
    let mut out = Vec::new();
    for json in [
        r#"{"event_type":"A","ts":1700000001000,"x":1}"#,
        r#"{"event_type":"C","ts":"yesterday","x":2}"#,
        r#"{"event_type":"A","ts":"yesterday","x":3}"#,
        r#"{"event_type":"B","ts":1700000003000,"x":4}"#,
    ] {
        out.extend(program.feed_json("A", json.as_bytes()).unwrap());
    }
    let pairs: Vec<(i64, i64)> = out
        .iter()
        .map(|e| {
            let j = e.to_json();
            (j["a"].as_i64().unwrap_or(0), j["b"].as_i64().unwrap_or(0))
        })
        .collect();
    assert!(
        pairs.contains(&(1, 4)),
        "the run opened at 10:00:01 was ended: {pairs:?}"
    );
}

/// M22: a window's numeric aggregate reads the numbers of its field. With
/// none it is null, where `sum(zz)` was 0.0 and `.where(s < 1)` held. A
/// value that is not a number is skipped and counted in `values_left_out`,
/// once by each aggregate; an event without the field is passed over, as
/// `count(x)` passes it over.
#[test]
fn a_window_aggregate_over_no_number_is_null_and_counts_what_it_skips() {
    use serde_json::json;
    let events = [
        ("A", 0, r#""x":3"#),
        ("A", 1, ""),
        ("A", 2, r#""x":"str""#),
        ("A", 3, r#""x":3.0"#),
        ("A", 4, r#""x":5"#),
        ("A", 20, r#""x":1"#),
    ];
    let (out, losses) = counted(
        "stream S = A\n    .window(10s)\n    \
         .aggregate(n: count(), s: sum(x), a: avg(x), lo: min(x), hi: max(x), z: sum(zz))\n    \
         .emit(n: n, s: s, a: a, lo: lo, hi: hi, z: z)\n",
        &events,
    );
    assert_eq!(
        out,
        vec![
            json!({"n": 5, "s": 11.0, "a": 11.0 / 3.0, "lo": 3.0, "hi": 5.0, "z": null}),
            json!({"n": 1, "s": 1.0, "a": 1.0, "lo": 1.0, "hi": 1.0, "z": null}),
        ]
    );
    // "str", skipped by `sum`, `avg`, `min` and `max`.
    assert_eq!(losses.values_left_out, 4, "{losses:?}");
    // A null sum is no number below 1: the condition has no value.
    let (out, losses) = counted(
        "stream S = A\n    .window(10s)\n    .aggregate(z: sum(zz))\n    .where(z < 1)\n    \
         .emit(z: z)\n",
        &events,
    );
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(losses.filters_without_value, 2, "{losses:?}");
}

/// A `.having()` whose condition has no value drops the result and counts
/// it in `filters_without_value`, as a `.where()` does. With `sum` null
/// over no number, `.having(s < 1)` dropped such a window without a count;
/// before, it let it through with 0.0.
#[test]
fn a_having_without_a_value_counts_the_result_it_drops() {
    let (out, losses) = counted(
        "stream S = A\n    .window(10s)\n    .aggregate(s: sum(x), n: count())\n    \
         .having(s < 1)\n    .emit(s: s, n: n)\n",
        &[
            ("A", 0, r#""y":1"#),
            ("A", 1, r#""y":2"#),
            ("A", 20, r#""x":4.0"#),
        ],
    );
    // The first window, with no `x`, is counted. The second, with 4.0, is
    // not: its condition is false.
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(losses.filters_without_value, 1, "{losses:?}");
}

/// H38: an aggregate's expression calls the program's functions, declared
/// above or below its stream. It evaluated them with none, so `max(sq(x))`
/// was null on every window. A call cut short counts in `calls_cut`, once
/// per event, and not in `values_left_out`.
#[test]
fn an_aggregate_calls_the_programs_functions() {
    use serde_json::json;
    let events = [
        ("A", 0, r#""x":3"#),
        ("A", 1, r#""x":-4"#),
        ("A", 20, r#""x":1"#),
    ];
    let function = "fn sq(v: int) -> int:\n    return v * v\n";
    let stream =
        "stream S = A\n    .window(10s)\n    .aggregate(u: max(sq(x)), e: max(x * x))\n    \
                  .emit(u: u, e: e)\n";
    for vpl in [format!("{function}{stream}"), format!("{stream}{function}")] {
        let (out, losses) = counted(&vpl, &events);
        assert_eq!(
            out,
            vec![json!({"u": 16.0, "e": 16.0}), json!({"u": 1.0, "e": 1.0})],
            "{vpl}"
        );
        assert_eq!(losses.values_left_out, 0, "{vpl}: {losses:?}");
    }
    let (out, losses) = counted(
        "fn deep(v: int) -> int:\n    return deep(v)\nstream S = A\n    .window(10s)\n    \
         .aggregate(n: count(), u: max(deep(x)))\n    .emit(n: n, u: u)\n",
        &events,
    );
    assert_eq!(
        out,
        vec![json!({"n": 2, "u": null}), json!({"n": 1, "u": null})]
    );
    assert_eq!(
        (losses.calls_cut, losses.values_left_out),
        (3, 0),
        "{losses:?}"
    );
}

/// M18: arithmetic between aggregates computes as the evaluator does. Two
/// integers give an integer, `/` truncating; a division by zero has no
/// value, so the result leaves the field out and counts it, as the
/// `.emit()` that reads it does. It was 0 for an integer zero and NaN for
/// a float one. A division by a literal zero is refused at load (E062).
#[test]
fn an_aggregate_division_by_zero_is_left_out_and_counted() {
    use serde_json::json;
    let events = [
        ("A", 0, r#""k":"u""#),
        ("A", 1, r#""k":"v""#),
        ("A", 2, r#""k":"u""#),
        ("A", 3, r#""k":"u""#),
        ("A", 4, r#""k":"w""#),
        ("A", 20, r#""k":"u""#),
    ];
    let (out, losses) = counted(
        "stream S = A\n    .window(10s)\n    \
         .aggregate(n: count(), r: count() / count_distinct(k), f: count() * 1.0 / count_distinct(k), \
         none: count() / count_distinct(zz), fz: count() / (count_distinct(zz) * 1.0))\n    \
         .emit(n: n, r: r, f: f, none: none, fz: fz)\n",
        &events,
    );
    assert_eq!(
        out,
        vec![
            json!({"n": 5, "r": 1, "f": 5.0 / 3.0}),
            json!({"n": 1, "r": 1, "f": 1.0}),
        ]
    );
    // `none` and `fz`, at the aggregate and at the `.emit()`, in each window.
    assert_eq!(losses.values_left_out, 8, "{losses:?}");
    for item in ["sum(x) / 0", "count() / 0.0", "sum(x / 0)", "max(x % 0)"] {
        let vpl =
            format!("stream S = A\n    .window(10s)\n    .aggregate(r: {item})\n    .emit(r: r)\n");
        let refused = Program::compile(&vpl).map(|_| ()).unwrap_err().to_string();
        assert!(refused.contains("error[E062]"), "{item}: {refused}");
    }
}

/// M24: `count_distinct(b.x)`, `stddev(b.x)`, `median(b.x)` and the other
/// window aggregates read the events the closure's alias took, as a window
/// reads its events. They had no value, and the `.emit()` left the field
/// out. Each counts the values it skips, as `sum(b.x)` now does, and
/// `collect(b.x)` counts the events it leaves out of its list.
#[test]
fn a_window_aggregate_reads_the_events_a_closure_took() {
    use serde_json::json;
    let vpl = "fn tot(v: float) -> float:\n    return v * 2\n\
               stream S = A as a -> all B as b -> C as c\n    .within(10s)\n    .longest()\n    \
               .emit(t: tot(sum(b.x)), cd: count_distinct(b.x), sd: stddev(b.x), md: median(b.x), \
               p: percentile(b.x, 1.0), xs: collect(b.x))\n";
    let (out, losses) = counted(
        vpl,
        &[
            ("A", 0, r#""x":1"#),
            ("B", 1, r#""x":10"#),
            ("B", 2, r#""x":20"#),
            ("B", 3, r#""y":0"#),
            ("B", 4, r#""x":30"#),
            ("C", 5, r#""x":5"#),
        ],
    );
    assert_eq!(
        out,
        vec![json!({"t": 120.0, "cd": 3, "sd": 10.0, "md": 20.0, "p": 30.0, "xs": [10, 20, 30]})]
    );
    // The `B` without `x`, left out of `xs`.
    assert_eq!(losses.values_left_out, 1, "{losses:?}");
    let (out, losses) = counted(
        vpl,
        &[
            ("A", 0, r#""x":1"#),
            ("B", 1, r#""x":10"#),
            ("B", 2, r#""x":"s""#),
            ("B", 3, r#""x":30"#),
            ("C", 5, r#""x":5"#),
        ],
    );
    assert_eq!(
        out,
        // `sd`: the square root of 200 as `Emit::to_json` writes it, one
        // bit off (L19): it reads the payload back with serde_json's
        // default float parser, and the payload has 14.142135623730951.
        // The fix of L19 makes this value and the one below ...951.
        vec![
            json!({"t": 80.0, "cd": 3, "sd": 14.142135623730953, "md": 20.0, "p": 30.0, "xs": [10, "s", 30]})
        ]
    );
    // "s", skipped by `sum`, `stddev`, `median` and `percentile`.
    assert_eq!(losses.values_left_out, 4, "{losses:?}");
    // Alone in its `.emit()`, without a `collect()` that keeps the events.
    let (out, _) = counted(
        "stream S = A as a -> all B as b -> C as c\n    .within(10s)\n    .longest()\n    \
         .emit(sd: stddev(b.x))\n",
        &[
            ("A", 0, r#""x":1"#),
            ("B", 1, r#""x":10"#),
            ("B", 2, r#""x":30"#),
            ("C", 5, r#""x":5"#),
        ],
    );
    // The same value, one bit off the same way (L19).
    assert_eq!(out, vec![json!({"sd": 14.142135623730953})]);
}

/// A closure's aggregate in a `.where()` counts what it skips, as in an
/// `.emit()`: the count was made, and no stream took it.
#[test]
fn a_closure_aggregate_in_a_where_counts_what_it_skips() {
    use serde_json::json;
    let (out, losses) = counted(
        "stream S = A as a -> all B as b -> C as c\n    .within(10s)\n    .longest()\n    \
         .where(stddev(b.x) > 1)\n    .emit(n: count(b))\n",
        &[
            ("A", 0, r#""x":1"#),
            ("B", 1, r#""x":10"#),
            ("B", 2, r#""x":"s""#),
            ("B", 3, r#""x":30"#),
            ("C", 5, r#""x":5"#),
        ],
    );
    assert_eq!(out, vec![json!({"n": 3})]);
    assert_eq!(losses.values_left_out, 1, "{losses:?}");
}

// ---------------------------------------------------------------------------
// Found by the coverage pass of 04/12 (test/harness-coverage-1): session
// windows, timers, events out of order within their type, the documented
// programs and the programs Vejas ships.
// ---------------------------------------------------------------------------

/// Every emit of a run, sorted: for the findings below the order is not
/// the point.
fn sorted_emits(out: Vec<serde_json::Value>) -> Vec<String> {
    let mut texts: Vec<String> = out.into_iter().map(|v| v.to_string()).collect();
    texts.sort();
    texts
}

/// H39. windows-aggregations.md, "Session Windows": "Events no more than
/// `<gap>` apart in time are one session, whatever order they come in";
/// "When windows close": an event "within the gap of a session that has
/// given its result" is dropped and counted in `late_events`. A partitioned
/// session window took such an event into a session of its key that an
/// event out of order had opened, and counted nothing.
#[test]
fn a_partitioned_session_drops_an_event_within_the_gap_of_a_session_it_gave() {
    use serde_json::json;
    let (out, losses) = counted(
        "stream S = A\n    .partition_by(k)\n    .window(session: 4s)\n    \
         .aggregate(n: count(), s: sum(x))\n    .emit(k: k, n: n, s: s)\n",
        &[
            ("A", 16, r#""k":"u","x":5"#),
            // Moves the clock to 25 s: the session of u gives its result.
            ("A", 25, r#""k":"v","x":6"#),
            // 4 s before the clock, 5 s after that session: a new session.
            ("A", 21, r#""k":"u","x":2"#),
            // 3 s after the session of u that gave its result: late.
            ("A", 19, r#""k":"u","x":-3"#),
        ],
    );
    assert_eq!(
        sorted_emits(out),
        sorted_emits(vec![
            json!({"k": "u", "n": 1, "s": 5.0}),
            json!({"k": "u", "n": 1, "s": 2.0}),
            json!({"k": "v", "n": 1, "s": 6.0}),
        ])
    );
    assert_eq!(losses.late_events, 1, "{losses:?}");
}

/// H39, a chain (review of #338). windows-aggregations.md, "When windows
/// close": a partitioned window forgets a key once the clock is more than
/// three gaps past the last event of its last session, and a key's session
/// window takes no event stamped more than two gaps before the clock it
/// opened at. Past the first bound, events out of order, each within a gap
/// before the one before, joined a session the first of them opened, the
/// last within the gap of a session the key had given, and nothing was
/// counted.
#[test]
fn a_partitioned_session_drops_a_chain_that_reaches_back_past_its_bound() {
    use serde_json::json;
    let (out, losses) = counted(
        "stream S = A\n    .partition_by(k)\n    .window(session: 4s)\n    \
         .aggregate(n: count(), s: sum(x))\n    .emit(k: k, n: n, s: s)\n",
        &[
            ("A", 16, r#""k":"u","x":5"#),
            // The clock at 30 s: u's session gives its result, and u is
            // forgotten (28 s is three gaps past its last event).
            ("A", 30, r#""k":"v","x":6"#),
            // u's window opens again at 30 s, so it takes nothing stamped
            // before 22 s.
            ("A", 26, r#""k":"u","x":1"#),
            ("A", 23, r#""k":"u","x":2"#),
            // Within a gap of 23 s, and of u's first session: late.
            ("A", 19, r#""k":"u","x":100"#),
        ],
    );
    assert_eq!(
        sorted_emits(out),
        sorted_emits(vec![
            json!({"k": "u", "n": 1, "s": 5.0}),
            json!({"k": "u", "n": 2, "s": 3.0}),
            json!({"k": "v", "n": 1, "s": 6.0}),
        ])
    );
    assert_eq!(losses.late_events, 1, "{losses:?}");
}

/// L25. cli-reference.md gives an event file line as `Type { field: value,
/// ... }`; the reader takes a key written in quotes with its quotes, so the
/// field reaches the program under another name and every filter on it
/// drops the event, with no error. Fixed, the reader either refuses the line
/// or reads the key without its quotes, as a VPL map literal does.
#[test]
#[ignore = "L25: the event file reader keeps the quotes of a quoted key in the field name"]
fn an_event_file_key_in_quotes_is_read_without_them_or_refused() {
    use varpulis_runtime::event_file::EventFileParser;
    let Ok(events) = EventFileParser::parse("Proxy { \"c-ip\": \"10.0.0.5\" }\n") else {
        return;
    };
    let keys: Vec<String> = events[0]
        .event
        .data
        .keys()
        .map(ToString::to_string)
        .collect();
    assert_eq!(keys, ["c-ip"]);
}

// ---------------------------------------------------------------------------
// Found by reading the second half of pest_parser.rs (04/12, item 7 of the
// coverage pass). Each passes when the load refuses the program, or when it
// gives what the docs say.
// ---------------------------------------------------------------------------

/// The emits of `vpl` over `events`, or `None` when the load refuses it.
fn all_or_refused(vpl: &str, events: &[(&str, i64, &str)]) -> Option<Vec<serde_json::Value>> {
    Program::compile(vpl).ok()?;
    Some(all(vpl, events))
}

/// H40. syntax.md:57-61: a window's size "is a duration literal, a `const`
/// that holds one, or arithmetic on them"; windows-aggregations.md:
/// `.window(d)` is a tumbling window, `[start, start + duration)`. The
/// parser read a const whose name starts with `session` as a session gap,
/// and dropped its `sliding:`.
#[test]
fn a_window_size_constant_is_read_by_its_value_whatever_its_name() {
    use serde_json::json;
    let events: Vec<(&str, i64, &str)> = [0, 3, 6, 9, 12, 15, 40]
        .iter()
        .map(|s| ("A", *s, ""))
        .collect();
    for name in ["window_len", "session_len"] {
        let vpl = format!(
            "const {name} = 10s\n\nstream S = A\n    .window({name})\n    \
             .aggregate(n: count())\n    .emit(n: n)\n"
        );
        assert_eq!(
            all(&vpl, &events),
            vec![json!({"n": 4}), json!({"n": 2}), json!({"n": 1})],
            "{name}"
        );
    }
}

/// H41. types.md:237-238: "Any built-in function can be called as a method
/// on its first argument"; builtins.md lists `log(x)`. At the end of a
/// step's `where`, `a.v.log()` lost its call, which became a `.log()` stream
/// operator: `v > a.v.log()` read `v > a.v`, and `check` said ok.
#[test]
fn a_method_call_in_a_step_is_the_call() {
    use serde_json::json;
    let events = [("A", 0, r#""k":"a1","v":100.0"#), ("B", 1, r#""v":50.0"#)];
    let step = |cond: &str| {
        format!("stream S = A as a\n    -> B where {cond}\n    .within(1m)\n    .emit(k: a.k)\n")
    };
    assert_eq!(
        all(&step("v > log(a.v)"), &events),
        vec![json!({"k": "a1"})]
    );
    if let Some(out) = all_or_refused(&step("v > a.v.log()"), &events) {
        assert_eq!(out, vec![json!({"k": "a1"})]);
    }
    if let Some(out) = all_or_refused(&step("v < a.v.log()"), &events) {
        assert!(out.is_empty(), "{out:?}");
    }
}

/// H42. grammar.md:258 and :293: `if` ... `then` ... `else` is an
/// expression that has its `else`, and `if expr ':' block` a statement; `if`,
/// `then` and `else` are keywords (grammar.md:18-19). In a function body
/// they were read as names, so `if c then return true` was four expression
/// statements, the last a `return`, and the function returned true for
/// every event.
#[test]
fn a_function_line_the_grammar_does_not_have_is_refused() {
    use serde_json::json;
    let vpl = "fn is_large(amount: float) -> bool:\n    if amount > 10000.0 then return true\n    \
               return false\n\nstream Large = Transfer\n    .where(is_large(amount))\n    .emit(id: id)\n";
    let events = [
        ("Transfer", 0, r#""id":"t1","amount":50.0"#),
        ("Transfer", 1, r#""id":"t2","amount":20000.0"#),
    ];
    if let Some(out) = all_or_refused(vpl, &events) {
        assert_eq!(out, vec![json!({"id": "t2"})]);
    }
    let vpl = "fn pos(x: int) -> int:\n    return x if x > 0 else 0\n\nstream S = A\n    \
               .emit(p: pos(x))\n";
    if let Some(out) = all_or_refused(vpl, &[("A", 0, r#""x":-5"#)]) {
        assert_eq!(out, vec![json!({"p": 0})]);
    }
}

/// L26. syntax.md: `/* */` comments go between tokens; operators.md:
/// `not in`. A comment between `not` and `in` turned the test into `==`.
#[test]
fn a_comment_inside_not_in_changes_nothing() {
    use serde_json::json;
    let events = [("A", 0, r#""k":"u""#), ("A", 1, r#""k":"w""#)];
    let vpl = "stream S = A\n    .where(k not/* deny */in [\"u\", \"v\"])\n    .emit(k: k)\n";
    if let Some(out) = all_or_refused(vpl, &events) {
        assert_eq!(out, vec![json!({"k": "w"})]);
    }
}

/// L27. operators.md:28-29: "A duration below zero or past 292 years has no
/// value", and an operation on literals with no value is refused (E062), as
/// `106752d + 0s` is. The literal alone had a value.
#[test]
fn a_duration_literal_past_292_years_has_no_value() {
    use serde_json::json;
    if let Some(out) = all_or_refused("stream S = A\n    .emit(d: 106752d)\n", &[("A", 0, "")]) {
        assert_eq!(out, vec![json!({})]);
    }
}
