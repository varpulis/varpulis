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

/// The value `expr` has in an emit, on one event `A { x: 3, y: 1.5, s: "p" }`.
fn value(expr: &str) -> serde_json::Value {
    let vpl = format!("stream S = A\n    .emit(v: {expr})\n");
    let out = all(&vpl, &[("A", 0, r#""x":3,"y":1.5,"s":"p""#)]);
    out.first()
        .and_then(|e| e.get("v").cloned())
        .unwrap_or(serde_json::Value::Null)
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
#[ignore = "a closure that ends a pattern stops for good at the first event its filter refuses"]
fn a_closure_that_ends_a_pattern_skips_an_event_its_filter_refuses() {
    let vpl = "stream S = A as a\n    -> all B where x > 0 as b\n    .emit(n: count(b))\n";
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
#[ignore = "an event of the first step's type ends the run that is in the pattern's last closure"]
fn a_new_start_does_not_end_the_run_in_the_last_closure() {
    let vpl = "stream S = A as a\n    -> all B as b\n    .emit(a: a.x, n: count(b))\n";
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

/// windows-aggregations.md: "An absence ... completes on the same clocks,
/// once they pass its deadline", and what several types feed "waits for the
/// slowest of them, so a source that delivers late does not see its windows
/// closed by a faster one".
#[test]
#[ignore = "an absence is confirmed by the first of its types to pass the deadline, not the slowest"]
fn an_absence_waits_for_the_slowest_of_its_types() {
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

/// builtins.md, "Fields the event does not carry": "A condition on a field
/// the event does not carry is **false**".
#[test]
#[ignore = "`e * 0` is 0 whatever `e` is, a missing field and a string included"]
fn a_missing_field_times_zero_is_still_missing() {
    assert_eq!(
        passing("x <= (y * 0)", &[("A", 0, r#""x":-1"#)]),
        Vec::<i64>::new()
    );
    assert_eq!(value("s * 0"), serde_json::Value::Null);
}

/// operators.md: "Comparisons between values that are not both numeric (a
/// string and an int, say) are neither true nor false: the predicate does
/// not match."
#[test]
#[ignore = "`!=` between a string and a number is true"]
fn an_inequality_between_a_string_and_a_number_does_not_match() {
    assert_eq!(passing("s != 3", TWO), Vec::<i64>::new());
}

/// operators.md lists `&`, `|`, `^`, `~`, `<<`, `>>`; `check` accepts them.
#[test]
#[ignore = "bitwise operators have no value: a filter that uses one never passes"]
fn bitwise_operators_have_a_value() {
    assert_eq!(passing("(x & 1) == 1", TWO), vec![3, -7]);
    assert_eq!(value("x | 4"), serde_json::json!(7));
    assert_eq!(value("x << 2"), serde_json::json!(12));
}

/// grammar.md: `comp_op ::= ... | 'is'`; `check` accepts `y is null`.
#[test]
#[ignore = "`is` has no value in `.where()` and is always true in a `->` step"]
fn is_null_holds_for_the_event_without_the_field() {
    assert_eq!(passing("y is null", TWO), vec![-7]);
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
#[test]
#[ignore = "`in` does not widen: `x in [3.0]` is false for x = 3"]
fn membership_widens_like_equality() {
    assert_eq!(passing("x == 3.0", TWO), vec![3]);
    assert_eq!(passing("x in [3.0]", TWO), vec![3]);
}

/// overview.md: stream operations chain in the order written.
#[test]
#[ignore = "a `.where()` written before `->` is applied to the match, where its fields have no value"]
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
#[ignore = "a stream that reads a pattern declared below it never fires"]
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
#[ignore = "`.partition_by(a.user)` reads `user` on every step's event: a step whose event names the key otherwise never matches"]
fn a_partition_key_written_with_its_alias_is_read_on_that_step() {
    let out = all(
        "stream S = A as a -> B where uid == a.user as b\n    .within(10s)\n    \
         .partition_by(a.user)\n    .emit(u: a.user)\n",
        &[("A", 0, r#""user":"u""#), ("B", 1, r#""uid":"u""#)],
    );
    assert_eq!(out, vec![serde_json::json!({"u": "u"})]);
}

/// syntax.md: a top-level `const` "is what a stream reads under that name,
/// anywhere in the program".
#[test]
#[ignore = "a constant is not substituted in a `merge(...)` branch nor in a function body (counted in filters_without_value)"]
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
}

/// windows-aggregations.md: "`.watermark(out_of_order: 30s)` on a stream
/// holds its windows 30 seconds longer"; syntax.md: a `const` is read
/// anywhere.
#[test]
#[ignore = "`.watermark(out_of_order: X)` is zero unless X is a duration literal, a `const` included"]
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
#[test]
#[ignore = "`.within(X)` is five minutes when X is not a duration literal, with no error"]
fn a_within_that_is_not_a_duration_is_refused() {
    for bound in ["5", "2 * 5s"] {
        let vpl = format!("stream S = A as a -> B as b\n    .within({bound})\n    .emit(x: b.x)\n");
        assert!(
            Program::check(&vpl).is_err(),
            "`.within({bound})` loads, and bounds the run to five minutes"
        );
    }
}

/// builtins.md: `.not(T)` "invalidates active pattern runs if the forbidden
/// event arrives"; it adds no event to a stream.
#[test]
#[ignore = "`.not(B)` on a stream with no sequence emits the B events as the stream's own"]
fn a_not_on_a_plain_stream_adds_no_event() {
    let out = all(
        "stream S = A\n    .not(B)\n    .emit(x: x)\n",
        &[("A", 0, r#""x":1"#), ("B", 1, r#""x":2"#)],
    );
    assert_eq!(out, vec![serde_json::json!({"x": 1})]);
}

/// A rule that `check` accepts and that can never fire.
#[test]
#[ignore = "a step's `where` may read an alias nothing binds: the rule loads and never fires"]
fn an_alias_nothing_binds_is_refused() {
    let vpl = "stream S = A as a -> B where k == z.k as b\n    .within(10s)\n    .emit(k: a.k)\n";
    assert!(Program::check(vpl).is_err(), "loads, and never fires");
}

/// syntax.md, "Inner Join", writes `.window(5m, policy: "watermark")`.
#[test]
#[ignore = "`.window(5s, policy: ...)` is read as a sliding window with a one-minute slide"]
fn a_window_policy_is_not_a_slide() {
    let events: Vec<(&str, i64, &str)> = (0..5).map(|i| ("A", i, r#""x":1"#)).collect();
    let tail = ".aggregate(n: count())\n    .emit(n: n)\n";
    let plain = all(
        &format!("stream S = A\n    .window(5s)\n    {tail}"),
        &events,
    );
    let policy = all(
        &format!("stream S = A\n    .window(5s, policy: \"watermark\")\n    {tail}"),
        &events,
    );
    assert_eq!(plain, vec![serde_json::json!({"n": 5})]);
    assert_eq!(policy, plain);
}

/// windows-aggregations.md, "Window Types": a size is a duration or a
/// count.
#[test]
#[ignore = "`.window(2.5)` and `.window(2s + 3s)` load as five-minute windows"]
fn a_window_size_that_is_neither_a_duration_nor_a_count_is_refused() {
    for size in ["2.5", "2s + 3s"] {
        let vpl = format!(
            "stream S = A\n    .window({size})\n    .aggregate(n: count())\n    .emit(n: n)\n"
        );
        assert!(
            Program::check(&vpl).is_err(),
            "`.window({size})` loads as a five-minute window"
        );
    }
}

/// overview.md: a stream reads a stream; nothing bounds how many.
#[test]
#[ignore = "an event stops at the tenth stream of a chain: the eleventh receives nothing, with a debug log line only"]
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
#[ignore = "a tumbling window over `merge(A, B)` is closed by the next event it receives, whatever the other type's clock"]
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
#[ignore = "partition keys are compared as text: 7 and \"7\" share a partition, and an event without the key shares one with the key \"\""]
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

/// operators.md, "The Kleene event cap": under `.longest()` "the match
/// itself carries `_kleene_truncated`: the number of events dropped".
#[test]
#[ignore = "a snapshot does not keep how many events a closure dropped: restored, the match has no `_kleene_truncated`"]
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
#[ignore = "with varpulis-runtime's `arrow` feature (any build of the whole workspace) a tumbling time window is a bin on the epoch: two events 2 s apart fall in two 4.5 s windows; passes in a build of varpulis-engine alone"]
fn a_tumbling_window_opens_with_its_first_event_in_every_build() {
    assert!(!crate::engine::windows_are_bins_on_the_epoch());
}

// ---- values --------------------------------------------------------------

/// builtins.md: "`min(a, b)` / `max(a, b)`: Min/max of two values".
#[test]
#[ignore = "in the emit of a sequence, `min(a.x, b.x)` and `max(a.x, 100)` return their first argument"]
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
#[test]
#[ignore = "`-x ** 2` is `(-x) ** 2`"]
fn power_binds_tighter_than_negation() {
    assert_eq!(value("-x ** 2").as_f64(), Some(-9.0));
}

/// builtins.md: `round(x, n?)`.
#[test]
#[ignore = "`round(x, n)` ignores `n`"]
fn round_keeps_the_decimals_asked_for() {
    assert_eq!(value("round(2.345, 2)").as_f64(), Some(2.35));
    assert_eq!(value("round(y, 1)").as_f64(), Some(1.5));
}

/// types.md: `int` is a signed 64-bit integer; an addition that leaves it
/// has no int to give.
#[test]
#[ignore = "integer arithmetic on literals wraps: `9223372036854775807 + 1` is negative, `2 ** 70` is 0"]
fn integer_overflow_is_not_a_value() {
    let wrapped = value("9223372036854775807 + 1");
    assert!(wrapped.as_i64().is_none_or(|v| v > 0), "{wrapped}");
    assert_ne!(value("2 ** 70"), serde_json::json!(0));
}

/// windows-aggregations.md: `percentile(field, q)`, "q ... between 0.0 and
/// 1.0"; `count(distinct(field))`.
#[test]
#[ignore = "an aggregate argument the compiler does not expect falls back: `percentile(x, 95)` is the median, `count(distinct(x + 1))` is 0"]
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
/// its alias (`Order as o .where(o.total > 1000)`).
#[test]
#[ignore = "an alias on a stream with no `->` has no value: `A as a .where(a.x > 5)` never passes"]
fn an_alias_on_a_plain_stream_reads_the_event() {
    let out = all(
        "stream S = A as a\n    .where(a.x > 5)\n    .emit(x: a.x)\n",
        &[("A", 0, r#""x":10"#)],
    );
    assert_eq!(out, vec![serde_json::json!({"x": 10})]);
}

// ---- in progress in #323 -------------------------------------------------

/// The engine's promise: what it lets go of, it counts. #323 adds the
/// `late_events` counter.
#[test]
#[ignore = "an event dropped for arriving too late is counted nowhere (#323 adds `late_events`)"]
fn an_event_dropped_for_being_late_is_counted() {
    let vpl = "stream W = A\n    .watermark(out_of_order: 1s)\n    .allowed_lateness(1s)\n    \
               .window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n\
               stream F = A\n    .where(x > 0)\n    .emit(x: x)\n";
    let (out, losses) = run(
        vpl,
        &[
            ("A", 10, r#""x":1"#),
            ("A", 20, r#""x":2"#),
            ("A", 5, r#""x":3"#),
        ],
    );
    let passed = out
        .iter()
        .flatten()
        .filter(|e| e.get("x").is_some())
        .count();
    assert!(
        passed == 3 || losses > 0,
        "the event at 5 s reached no stream and no counter: {out:?}"
    );
}

/// CHANGELOG (#321): an event whose time cannot be read "is still placed"
/// at its arrival time; #323 places it at the current event time, so that
/// a replay does not jump to the present.
#[test]
#[ignore = "an event with no readable time is placed at the wall clock: in a replay it ends every open `.within()` (#323)"]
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
