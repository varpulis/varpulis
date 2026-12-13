//! What a step's condition counts. A step reads the `.where()` of the
//! stream it names first, then its equalities with fields of the run's
//! earlier events, then its other comparisons with them, then the rest,
//! each only while the ones before it hold. The counts are the same with
//! seven runs waiting and with eight, where the predicate index files the
//! runs, and after a snapshot and a restore.

use varpulis_engine::{EvalBudget, LossCounters, Program};

fn compile(vpl: &str) -> Program {
    Program::check(vpl).unwrap_or_else(|e| panic!("{e}"));
    Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"))
}

fn feed(program: &mut Program, event_type: &str, json: &str) {
    program
        .feed_json(event_type, json.as_bytes())
        .unwrap_or_else(|e| panic!("{e}: {json}"));
}

/// What one event adds to (`values_left_out`, `filters_without_value`,
/// `calls_cut`).
fn counts(program: &mut Program, event_type: &str, json: &str) -> (u64, u64, u64) {
    let before = program.losses();
    feed(program, event_type, json);
    let after = program.losses();
    let delta = |f: fn(&LossCounters) -> u64| f(&after) - f(&before);
    (
        delta(|l| l.values_left_out),
        delta(|l| l.filters_without_value),
        delta(|l| l.calls_cut),
    )
}

/// An `A` opening a run at `09:00:<secs>`, with `fields` besides.
fn a_at(secs: u32, fields: &str) -> String {
    format!(r#"{{{fields}"timestamp": "2026-12-01T09:00:{secs:02}Z"}}"#)
}

/// `b` fed with seven runs waiting and with eight, each run opened by
/// `a(i)`: what it adds to the counts, for each number of runs.
fn with_seven_runs_and_eight(
    vpl: &str,
    a: impl Fn(u32) -> String,
    b: &str,
) -> Vec<(u32, (u64, u64, u64))> {
    [7, 8]
        .into_iter()
        .map(|runs| {
            let mut program = compile(vpl);
            for i in 0..runs {
                feed(&mut program, "A", &a(i));
            }
            (runs, counts(&mut program, "B", b))
        })
        .collect()
}

const B_AT: &str = r#""timestamp": "2026-12-01T09:00:30Z""#;

/// The map leaves `gone` out each time it is read; the comparison with
/// `a.limit` is read before it.
const MAP_AFTER_LIMIT: &str = "event A:\n    limit: float\n\nevent B:\n    price: float\n    k: int\n\n\
                               stream S = A as a\n    \
                               -> B where len({\"gone\": missing, \"kept\": k}) == 1 and price > a.limit as b\n    \
                               .within(1m)\n    .emit(p: b.price)\n";

fn limit_100(i: u32) -> String {
    a_at(i, r#""limit": 100.0, "#)
}

/// A B below every run's bound reads no map: nothing left out, with seven
/// runs or eight. A B above every bound reads it once for each run.
#[test]
fn a_step_condition_reads_its_comparison_first_with_seven_runs_waiting_and_eight() {
    let below = format!(r#"{{"price": 1.0, "k": 1, {B_AT}}}"#);
    assert_eq!(
        with_seven_runs_and_eight(MAP_AFTER_LIMIT, limit_100, &below),
        [(7, (0, 0, 0)), (8, (0, 0, 0))]
    );
    let above = format!(r#"{{"price": 1000.0, "k": 1, {B_AT}}}"#);
    assert_eq!(
        with_seven_runs_and_eight(MAP_AFTER_LIMIT, limit_100, &above),
        [(7, (7, 0, 0)), (8, (8, 0, 0))]
    );
}

/// `missing > 0.0` has no value; it is read only by a run whose comparison
/// with `a.limit` holds.
#[test]
fn a_condition_without_a_value_after_a_comparison_that_fails_counts_nothing() {
    let vpl = "event A:\n    limit: float\n\nevent B:\n    price: float\n\n\
               stream S = A as a\n    -> B where missing > 0.0 and price > a.limit as b\n    \
               .within(1m)\n    .emit(p: b.price)\n";
    let below = format!(r#"{{"price": 1.0, {B_AT}}}"#);
    assert_eq!(
        with_seven_runs_and_eight(vpl, limit_100, &below),
        [(7, (0, 0, 0)), (8, (0, 0, 0))]
    );
    let above = format!(r#"{{"price": 1000.0, {B_AT}}}"#);
    assert_eq!(
        with_seven_runs_and_eight(vpl, limit_100, &above),
        [(7, (0, 1, 0)), (8, (0, 1, 0))]
    );
}

/// Ten runs, five of which have expired by the B: the program restored
/// from a snapshot and the one that never stopped count the same.
#[test]
fn a_step_condition_counts_the_same_after_a_restore() {
    let mut program = compile(MAP_AFTER_LIMIT);
    for secs in [0, 1, 2, 3, 4, 40, 41, 42, 43, 44] {
        feed(&mut program, "A", &limit_100(secs));
    }
    let snapshot = program.snapshot().expect("snapshot");
    let mut restored = compile(MAP_AFTER_LIMIT);
    restored.restore(&snapshot).expect("restore");
    for (b, expected) in [
        (
            r#"{"price": 1.0, "k": 1, "timestamp": "2026-12-01T09:01:30Z"}"#,
            0,
        ),
        (
            r#"{"price": 1000.0, "k": 1, "timestamp": "2026-12-01T09:01:31Z"}"#,
            5,
        ),
    ] {
        assert_eq!(
            (counts(&mut program, "B", b), counts(&mut restored, "B", b)),
            ((expected, 0, 0), (expected, 0, 0)),
            "(never stopped, restored) on {b}"
        );
    }
}

const ID_AND_LIMIT: &str = "event A:\n    limit: float\n    id: int\n\nevent B:\n    price: float\n    id: int\n\n\
                            stream S = A as a\n    -> B where price > a.limit and id == a.id as b\n    \
                            .within(1m)\n    .emit(p: b.price)\n";

fn id_and_limit(i: u32) -> String {
    a_at(i, &format!(r#""limit": 100.0, "id": {i}, "#))
}

/// The equality is read before the ordering written first. A B without
/// `price` whose `id` no run holds stops every run at the equality; one
/// whose `id` a run holds reaches `price > a.limit` there, without a value.
#[test]
fn an_equality_is_read_before_an_ordering() {
    let nobody = format!(r#"{{"id": 999, {B_AT}}}"#);
    assert_eq!(
        with_seven_runs_and_eight(ID_AND_LIMIT, id_and_limit, &nobody),
        [(7, (0, 0, 0)), (8, (0, 0, 0))]
    );
    let run_3 = format!(r#"{{"id": 3, {B_AT}}}"#);
    assert_eq!(
        with_seven_runs_and_eight(ID_AND_LIMIT, id_and_limit, &run_3),
        [(7, (0, 1, 0)), (8, (0, 1, 0))]
    );
}

/// A string does not order against a number: each run has no value for
/// `price > a.limit`, with the index as without.
#[test]
fn an_ordering_between_kinds_counts_with_eight_runs_as_with_seven() {
    let vpl = "event A:\n    limit: float\n\nevent B:\n    price: float\n\n\
               stream S = A as a\n    -> B where price > a.limit as b\n    \
               .within(1m)\n    .emit(p: b.price)\n";
    let high = format!(r#"{{"price": "high", {B_AT}}}"#);
    assert_eq!(
        with_seven_runs_and_eight(vpl, limit_100, &high),
        [(7, (0, 1, 0)), (8, (0, 1, 0))]
    );
}

/// The runs opened by an `A` without `min_qty` have no value for
/// `qty > a.min_qty`, read before `price < a.cap` fails.
#[test]
fn a_run_without_a_value_for_a_comparison_counts_with_eight_runs_as_with_seven() {
    let vpl = "event A:\n    limit: float\n    cap: float\n    min_qty: int\n\n\
               event B:\n    price: float\n    qty: int\n\n\
               stream S = A as a\n    \
               -> B where price > a.limit and qty > a.min_qty and price < a.cap as b\n    \
               .within(1m)\n    .emit(p: b.price)\n";
    let a = |i| a_at(i, r#""limit": 0.0, "cap": 10.0, "#);
    let b = format!(r#"{{"price": 50.0, "qty": 1, {B_AT}}}"#);
    assert_eq!(
        with_seven_runs_and_eight(vpl, a, &b),
        [(7, (0, 1, 0)), (8, (0, 1, 0))]
    );
}

/// `price > a.limit` is read first, and the index files the runs by the
/// interval on `qty`: a B without `price` reaches each run without a value.
#[test]
fn an_event_without_a_compared_field_counts_with_eight_runs_as_with_seven() {
    let vpl = "event A:\n    limit: float\n    min: int\n    max: int\n\n\
               event B:\n    price: float\n    qty: int\n\n\
               stream S = A as a\n    \
               -> B where price > a.limit and qty > a.min and qty < a.max as b\n    \
               .within(1m)\n    .emit(p: b.price)\n";
    let a = |i| a_at(i, r#""limit": 0.0, "min": 10, "max": 20, "#);
    let b = format!(r#"{{"qty": 1, {B_AT}}}"#);
    assert_eq!(
        with_seven_runs_and_eight(vpl, a, &b),
        [(7, (0, 1, 0)), (8, (0, 1, 0))]
    );
}

/// `Big` passes the Bs of kind `big`. A step that names it reads its
/// `.where()` first, as a `.not()` that names it does, and counts nothing
/// for it.
const STREAM_STEP: &str =
    "event A:\n    limit: float\n\nevent B:\n    price: float\n    kind: str\n\n\
                           event C:\n    k: int\n\nstream Big = B\n    .where(kind == \"big\")\n\n";

/// A B that `Big` rejects counts nothing at the step, though it has no
/// `price`. A B that `Big` passes, whose price is a string, has no value
/// for `price > a.limit`: one judgment, with seven runs waiting and with
/// eight.
#[test]
fn a_step_naming_a_stream_reads_the_streams_where_first() {
    let step = format!(
        "{STREAM_STEP}stream S = A as a\n    -> Big where price > a.limit as b\n    \
         .within(1m)\n    .emit(p: b.price)\n"
    );
    let negation = format!(
        "{STREAM_STEP}stream S = A as a\n    -> C as c\n    .not(Big where price > a.limit)\n    \
         .within(1m)\n    .emit(k: c.k)\n"
    );
    let small = format!(r#"{{"kind": "small", {B_AT}}}"#);
    let big = format!(r#"{{"kind": "big", "price": "high", {B_AT}}}"#);
    for vpl in [&step, &negation] {
        assert_eq!(
            with_seven_runs_and_eight(vpl, limit_100, &small),
            [(7, (0, 0, 0)), (8, (0, 0, 0))],
            "{vpl}"
        );
        assert_eq!(
            with_seven_runs_and_eight(vpl, limit_100, &big),
            [(7, (0, 1, 0)), (8, (0, 1, 0))],
            "{vpl}"
        );
    }
}

/// A B without `id`, stamped 09:00:03: the runs opened after it hide it,
/// and those opened at or before it judge it, without a value.
#[test]
fn a_run_that_hides_the_event_leaves_the_judgment_to_the_others() {
    let vpl = "event A:\n    id: int\n\nevent B:\n    id: int\n\n\
               stream S = A as a\n    -> B where id == a.id as b\n    \
               .within(1m)\n    .emit(i: b.id)\n";
    let b = r#"{"timestamp": "2026-12-01T09:00:03Z"}"#;
    // Seven runs opened at 01 to 07, eight at 00 to 07.
    let counted: Vec<_> = [7u32, 8]
        .into_iter()
        .map(|runs| {
            let mut program = compile(vpl);
            for secs in 8 - runs..8 {
                feed(
                    &mut program,
                    "A",
                    &a_at(secs, &format!(r#""id": {secs}, "#)),
                );
            }
            (runs, counts(&mut program, "B", b))
        })
        .collect();
    assert_eq!(counted, [(7, (0, 1, 0)), (8, (0, 1, 0))]);
}

/// A closure reads `price > a.limit` before the map: a B below the bound
/// leaves nothing out, a B above it leaves `gone` out.
#[test]
fn a_closure_reads_its_comparison_first() {
    let vpl = "event A:\n    limit: float\n\nevent B:\n    price: float\n    k: int\n\nevent C:\n    k: int\n\n\
               stream S = A as a\n    \
               -> all B where len({\"gone\": missing, \"kept\": k}) == 1 and price > a.limit as b\n    \
               -> C as c\n    .within(1m)\n    .emit(n: count(b))\n";
    let mut program = compile(vpl);
    feed(&mut program, "A", &limit_100(0));
    assert_eq!(
        counts(
            &mut program,
            "B",
            r#"{"price": 1.0, "k": 1, "timestamp": "2026-12-01T09:00:01Z"}"#
        ),
        (0, 0, 0)
    );
    assert_eq!(
        counts(
            &mut program,
            "B",
            r#"{"price": 1000.0, "k": 1, "timestamp": "2026-12-01T09:00:02Z"}"#
        ),
        (1, 0, 0)
    );
}

/// An absence and a `.not()` read `id == a.id` before the map: a B of
/// another `id` leaves nothing out, and one of the run's `id` leaves
/// `gone` out and cancels the run.
#[test]
fn a_negated_step_reads_its_comparison_first() {
    let types =
        "event A:\n    id: int\n\nevent B:\n    id: int\n    k: int\n\nevent C:\n    id: int\n\n";
    let condition = "len({\"gone\": missing, \"kept\": k}) == 1 and id == a.id";
    for stream in [
        format!(
            "pattern P =\n    A as a\n    -> NOT B where {condition}\n    -> C as c\n    within 1m\n\n\
             stream S = P\n    .emit(i: c.id)\n"
        ),
        format!(
            "stream S = A as a\n    -> C as c\n    .not(B where {condition})\n    .within(1m)\n    \
             .emit(i: c.id)\n"
        ),
    ] {
        let vpl = format!("{types}{stream}");
        let mut program = compile(&vpl);
        feed(&mut program, "A", &a_at(0, r#""id": 1, "#));
        assert_eq!(
            counts(
                &mut program,
                "B",
                r#"{"id": 2, "k": 1, "timestamp": "2026-12-01T09:00:01Z"}"#
            ),
            (0, 0, 0),
            "{stream}"
        );
        assert_eq!(
            counts(
                &mut program,
                "B",
                r#"{"id": 1, "k": 1, "timestamp": "2026-12-01T09:00:02Z"}"#
            ),
            (1, 0, 0),
            "{stream}"
        );
        let emitted = program
            .feed_json("C", br#"{"id": 1, "timestamp": "2026-12-01T09:00:03Z"}"#)
            .expect("feeds");
        assert!(emitted.is_empty(), "{stream}: {emitted:?}");
    }
}

/// Ten runs, then a B at 09:01:30 that the five opened at 09:00:0x are past:
/// five runs wait, inside the band where the index stays on once it was.
/// The program restored from a snapshot taken there and the one that never
/// stopped visit the same runs, so they spend the same budget: a later B
/// costs nothing in either. Each B is below every bound, and the budget of
/// an input event covers one comparison, not five.
#[test]
fn a_restore_inside_the_band_visits_what_a_program_that_never_stopped_visits() {
    let budget = EvalBudget::new(8, 1 << 20);
    for partition in ["", "    .partition_by(part)\n"] {
        let vpl = format!(
            "event A:\n    limit: float\n    part: int\n\nevent B:\n    price: float\n    part: int\n\n\
             stream S = A as a\n    -> B where price > a.limit * 1.5 as b\n    .within(1m)\n\
             {partition}    .emit(p: b.price)\n"
        );
        let mut program = compile(&vpl);
        program.set_event_budget(budget);
        for secs in [0, 1, 2, 3, 4, 40, 41, 42, 43, 44] {
            feed(
                &mut program,
                "A",
                &a_at(secs, r#""limit": 100.0, "part": 1, "#),
            );
        }
        let b = |at: &str| {
            format!(r#"{{"price": 1.0, "part": 1, "timestamp": "2026-12-01T09:01:{at}Z"}}"#)
        };
        assert_eq!(
            counts(&mut program, "B", &b("30")),
            (0, 0, 0),
            "{partition:?}"
        );
        let snapshot = program.snapshot().expect("snapshot");
        let mut restored = compile(&vpl);
        restored.set_event_budget(budget);
        restored.restore(&snapshot).expect("restore");
        assert_eq!(
            (
                counts(&mut program, "B", &b("31")),
                counts(&mut restored, "B", &b("31"))
            ),
            ((0, 0, 0), (0, 0, 0)),
            "{partition:?}: (never stopped, restored)"
        );
    }
}
