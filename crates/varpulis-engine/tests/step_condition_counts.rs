//! What a step's condition counts. A step reads, once per event before
//! any run, the `.where()` of the stream it names, then the parts of its
//! condition that read the event alone, in the order written. Each run then
//! reads its equalities with fields of the run's earlier events, then its
//! other comparisons with them, then the rest, each only while the ones
//! before it hold. The counts are the same with seven runs waiting and
//! with eight, where the predicate index files the runs.
//!
//! In event time, a program restored from a snapshot gives what the
//! program that never stopped gives, while the budget of an event lasts: the
//! same results, in the same order, and the same counts. Where it runs out,
//! it can do so at another run in each of the two, and each counts the cut.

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
    matches_and_counts(program, event_type, json).1
}

/// How many matches one event completes, and what it adds to
/// (`values_left_out`, `filters_without_value`, `calls_cut`).
fn matches_and_counts(
    program: &mut Program,
    event_type: &str,
    json: &str,
) -> (usize, (u64, u64, u64)) {
    let before = program.losses();
    let matches = program
        .feed_json(event_type, json.as_bytes())
        .unwrap_or_else(|e| panic!("{e}: {json}"))
        .len();
    let after = program.losses();
    let delta = |f: fn(&LossCounters) -> u64| f(&after) - f(&before);
    (
        matches,
        (
            delta(|l| l.values_left_out),
            delta(|l| l.filters_without_value),
            delta(|l| l.calls_cut),
        ),
    )
}

/// An `A` opening a run at `09:00:<secs>`, with `fields` besides.
fn a_at(secs: u32, fields: &str) -> String {
    format!(r#"{{{fields}"timestamp": "2026-12-01T09:00:{secs:02}Z"}}"#)
}

/// An event of part 1 at `09:00:00` plus `secs`, with `fields` besides.
fn at(secs: u32, fields: &str) -> String {
    format!(
        r#"{{{fields}"part": 1, "timestamp": "2026-12-01T09:{:02}:{:02}Z"}}"#,
        secs / 60,
        secs % 60
    )
}

/// Every count of [`LossCounters`].
fn every_count(l: &LossCounters) -> [u64; 11] {
    [
        l.runs_dropped,
        l.runs_evicted,
        l.filters_without_value,
        l.timer_periods_skipped,
        l.calls_cut,
        l.values_left_out,
        l.times_unreadable,
        l.times_unreadable_replaced,
        l.late_events,
        l.streams_reset,
        l.sequence_steps_out_of_order,
    ]
}

/// Where [`every_count`] has `calls_cut`.
const CUT: usize = 4;

/// What one event gives: its matches, in order, and what it adds to every
/// count.
fn outcome(program: &mut Program, event_type: &str, json: &str) -> (Vec<String>, [u64; 11]) {
    let before = every_count(&program.losses());
    let emits = program
        .feed_json(event_type, json.as_bytes())
        .unwrap_or_else(|e| panic!("{e}: {json}"))
        .iter()
        .map(|emit| emit.to_json().to_string())
        .collect();
    let after = every_count(&program.losses());
    (emits, std::array::from_fn(|i| after[i] - before[i]))
}

/// A program compiled from `vpl` and restored from a snapshot of `program`.
fn restored_from(program: &Program, vpl: &str) -> Program {
    let snapshot = program.snapshot().expect("snapshot");
    let mut restored = compile(vpl);
    restored.restore(&snapshot).expect("restore");
    restored
}

/// `events` fed under `budget` to the program that never stopped and to a
/// program restored from its snapshot, then one more event under the
/// default budget, which finds the runs each still holds: the first
/// difference in matches or counts, if any.
fn first_difference(
    program: Program,
    vpl: &str,
    budget: EvalBudget,
    events: &[(&str, String)],
    last: (&str, String),
) -> Option<String> {
    let restored = restored_from(&program, vpl);
    first_difference_with(program, restored, budget, events, last)
}

/// [`first_difference`], with `restored` the program restored from a
/// snapshot of `program`.
fn first_difference_with(
    mut program: Program,
    mut restored: Program,
    budget: EvalBudget,
    events: &[(&str, String)],
    last: (&str, String),
) -> Option<String> {
    program.set_event_budget(budget);
    restored.set_event_budget(budget);
    for (i, (event_type, json)) in events.iter().chain([&last]).enumerate() {
        if i == events.len() {
            program.set_event_budget(EvalBudget::DEFAULT);
            restored.set_event_budget(EvalBudget::DEFAULT);
        }
        let never_stopped = outcome(&mut program, event_type, json);
        let after_restore = outcome(&mut restored, event_type, json);
        if never_stopped != after_restore {
            return Some(format!(
                "{event_type} {json}: never stopped {never_stopped:?}, restored {after_restore:?}"
            ));
        }
    }
    None
}

/// Without a partition, and with one.
const PARTITIONS: [&str; 2] = ["", "    .partition_by(part)\n"];

/// `A as a -> B where price > a.limit * 1.5`, within a minute, with
/// `partition` before its `.emit()`.
fn above_one_and_a_half(partition: &str) -> String {
    format!(
        "event A:\n    limit: float\n    id: int\n    part: int\n\n\
         event B:\n    price: float\n    part: int\n\n\
         stream S = A as a\n    -> B where price > a.limit * 1.5 as b\n    .within(1m)\n\
         {partition}    .emit(i: a.id)\n"
    )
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

/// The map leaves `gone` out each time it is read. It reads the A
/// (`a.limit`), so each run reads it, after the comparison with `a.limit`.
const MAP_AFTER_LIMIT: &str = "event A:\n    limit: float\n\nevent B:\n    price: float\n    k: int\n\n\
                               stream S = A as a\n    \
                               -> B where len({\"gone\": missing, \"kept\": a.limit}) == 1 and price > a.limit as b\n    \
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

/// `a.missing > 0.0` has no value; it is read only by a run whose
/// comparison with `a.limit` holds.
#[test]
fn a_condition_without_a_value_after_a_comparison_that_fails_counts_nothing() {
    let vpl = "event A:\n    limit: float\n\nevent B:\n    price: float\n\n\
               stream S = A as a\n    -> B where a.missing > 0.0 and price > a.limit as b\n    \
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

/// Ten runs, then a B below every bound at 09:01:30 that the five opened
/// at 09:00:0x are past: five runs wait, inside the band where the index
/// stays on once it was. A snapshot taken there, or after one more B above
/// every bound that the budget cuts, which files again the runs it woke
/// and did not complete: under budgets that cut, the Bs above every bound
/// after it wake the same runs in the same order in both programs, which
/// give the same matches and counts.
#[test]
fn a_restore_inside_the_band_gives_what_a_program_that_never_stopped_gives() {
    let b = |secs| ("B", at(secs, r#""price": 1000.0, "#));
    let mut differences = Vec::new();
    for partition in PARTITIONS {
        let vpl = above_one_and_a_half(partition);
        for steps in 1..=14 {
            let budget = EvalBudget::new(steps, 1 << 20);
            for cut_before in [false, true] {
                let mut program = compile(&vpl);
                for secs in [0, 1, 2, 3, 4, 40, 41, 42, 43, 44] {
                    let fields = format!(r#""limit": 100.0, "id": {secs}, "#);
                    feed(&mut program, "A", &at(secs, &fields));
                }
                feed(&mut program, "B", &at(90, r#""price": 1.0, "#));
                if cut_before {
                    program.set_event_budget(budget);
                    let (event_type, json) = b(91);
                    feed(&mut program, event_type, &json);
                }
                if let Some(difference) =
                    first_difference(program, &vpl, budget, &[b(92), b(93)], b(94))
                {
                    differences.push(format!(
                        "{partition:?}, {steps} steps, cut before the snapshot: {cut_before}: \
                         {difference}"
                    ));
                }
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// Four runs and no index: the B at 09:00:10 completes the first run, and
/// the three left keep the order they were created in. Restored, under budgets
/// that cut, they give the same matches and counts.
#[test]
fn a_restore_without_an_index_gives_what_a_program_that_never_stopped_gives() {
    let mut differences = Vec::new();
    for partition in PARTITIONS {
        let vpl = above_one_and_a_half(partition);
        for steps in 1..=14 {
            let mut program = compile(&vpl);
            for (id, limit) in [1.0, 100.0, 100.0, 100.0].into_iter().enumerate() {
                let fields = format!(r#""limit": {limit:?}, "id": {id}, "#);
                feed(&mut program, "A", &at(id as u32, &fields));
            }
            let (first, _) = outcome(&mut program, "B", &at(10, r#""price": 2.0, "#));
            assert_eq!(
                first,
                [r#"{"event_type":"S","i":0,"timestamp":"2026-12-01T09:00:10Z"}"#],
                "{partition:?}"
            );
            let b = |secs| ("B", at(secs, r#""price": 1000.0, "#));
            if let Some(difference) = first_difference(
                program,
                &vpl,
                EvalBudget::new(steps, 1 << 20),
                &[b(11)],
                b(12),
            ) {
                differences.push(format!("{partition:?}, {steps} steps: {difference}"));
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// The A read at 09:01:02 is past the runs opened in the first two seconds,
/// and the Bs before it come after it: they find those runs, whose end they
/// are not past, and the runs in time opened before them. Restored, a program
/// gives the same matches and counts, whether the index files the runs or not,
/// while the budget lasts. Where it does not, each program counts the cut, and
/// what it gives is right: each match is that of a run the Bs complete under a
/// budget that lasts, given once.
#[test]
fn a_restore_with_runs_past_their_end_gives_what_a_program_that_never_stopped_gives() {
    // What three Bs give, the last under the default budget.
    let given = |program: &mut Program, budget: EvalBudget| {
        [(50, budget), (51, budget), (52, EvalBudget::DEFAULT)].map(|(secs, budget)| {
            program.set_event_budget(budget);
            outcome(program, "B", &at(secs, r#""price": 1000.0, "#))
        })
    };
    let completed = |given: &[(Vec<String>, [u64; 11])]| {
        let matches = given.iter().flat_map(|(matches, _)| matches);
        let runs = matches.map(|m| m.split(r#","timestamp""#).next().map(str::to_string));
        let mut runs: Vec<_> = runs.collect();
        runs.sort();
        runs
    };
    let mut differences = Vec::new();
    // Under how many budgets nothing is cut, and something.
    let mut budgets = [0, 0];
    for partition in PARTITIONS {
        let vpl = above_one_and_a_half(partition);
        for opened in [
            vec![0, 1, 20, 21],
            vec![0, 1, 20, 21, 22, 23, 24, 25, 26, 27],
            // With those past their end they are eight, without them three.
            vec![0, 0, 1, 1, 1, 20, 21],
        ] {
            let started = || {
                let mut program = compile(&vpl);
                feed(&mut program, "B", &at(0, r#""price": 1.0, "#));
                for &secs in &opened {
                    // Every other run is out of reach of the Bs.
                    let limit = if secs % 2 == 0 { 100.0 } else { 9_000.0 };
                    let fields = format!(r#""limit": {limit:?}, "id": {secs}, "#);
                    feed(&mut program, "A", &at(secs, &fields));
                }
                feed(&mut program, "A", &at(62, r#""limit": 100.0, "id": 62, "#));
                program
            };
            let whole = given(&mut started(), EvalBudget::DEFAULT);
            for steps in 1..=60 {
                let budget = EvalBudget::new(steps, 1 << 20);
                let never_stopped = started();
                let restored = restored_from(&never_stopped, &vpl);
                for (which, mut program) in
                    [("never stopped", never_stopped), ("restored", restored)]
                {
                    let given = given(&mut program, budget);
                    let cut = given.iter().any(|(_, counts)| counts[CUT] > 0);
                    budgets[usize::from(cut)] += 1;
                    let mut runs = completed(&whole).into_iter();
                    let right = if cut {
                        completed(&given).iter().all(|run| runs.any(|r| r == *run))
                    } else {
                        given == whole
                    };
                    if !right {
                        differences.push(format!(
                            "{partition:?}, {} runs, {steps} steps, {which}: {given:?}, not {whole:?}",
                            opened.len()
                        ));
                    }
                }
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
    assert!(!budgets.contains(&0), "{budgets:?}");
}

/// `A -> (B -> C or X -> Y) -> D where price > a.limit * 1.5`, within a
/// minute, with `partition` before its `.emit()`.
fn after_an_or(partition: &str) -> String {
    format!(
        "event A:\n    limit: float\n    id: int\n    part: int\n\
         event B:\n    part: int\nevent C:\n    part: int\n\
         event X:\n    part: int\nevent Y:\n    part: int\n\
         event D:\n    price: float\n    part: int\n\n\
         pattern P =\n    A as a\n    -> ((B as b -> C as c) or (X as x -> Y as y))\n    \
         -> D where price > a.limit * 1.5 as d\n    within 1m\n\n\
         stream Out = P\n{partition}    .emit(i: a.id)\n"
    )
}

/// Ten runs, five of them past by 09:01:05. The five others fork at the
/// `or`, and the copies that take C leave it for D, a step the index files.
/// Each is filed when the pass that settles its families ends, as a
/// restore files it: under budgets that cut, the Ds after a snapshot taken
/// then give the same matches and counts in both programs.
#[test]
fn a_run_that_leaves_an_or_is_filed_as_a_restore_files_it() {
    let opened = |program: &mut Program| {
        for (id, secs) in [0, 1, 2, 3, 4, 40, 41, 42, 43, 44].into_iter().enumerate() {
            let fields = format!(r#""limit": 100.0, "id": {id}, "#);
            feed(program, "A", &at(secs, &fields));
        }
        feed(program, "B", &at(65, ""));
        feed(program, "C", &at(66, ""));
    };
    let d = |secs, price: f64| ("D", at(secs, &format!(r#""price": {price:?}, "#)));
    let mut differences = Vec::new();
    for partition in PARTITIONS {
        let vpl = after_an_or(partition);
        let mut program = compile(&vpl);
        opened(&mut program);
        let (_, above) = d(67, 1000.0);
        let (matches, _) = outcome(&mut program, "D", &above);
        assert_eq!(matches.len(), 5, "{partition:?}: {matches:?}");
        for steps in 1..=14 {
            let mut program = compile(&vpl);
            opened(&mut program);
            if let Some(difference) = first_difference(
                program,
                &vpl,
                EvalBudget::new(steps, 1 << 20),
                &[d(67, 1.0), d(68, 1000.0)],
                d(69, 1000.0),
            ) {
                differences.push(format!("{partition:?}, {steps} steps: {difference}"));
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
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

/// A run at `b`, which the index files from 8 runs, and a run at the
/// closure, which it never files, both hide a B stamped before them. The
/// run at `b`, created first, could have taken the B; whether the closure's
/// run could have taken it reads its map, which reads the A and leaves two
/// values out of a B without `k`. Whichever run answers first, with seven runs
/// waiting or eight, the check counts its answer alone.
#[test]
fn whether_a_run_could_have_taken_a_hidden_event_counts_only_the_answer() {
    let vpl = "event A:\n    id: int\nevent B:\n    id: int\n    k: int\nevent C:\n    id: int\n\n\
               stream S = A as a\n    -> B where id == a.id as b\n    \
               -> all B where len({\"gone\": missing, \"kept\": k, \"id\": a.id}) == 1 as c\n    \
               -> C as d\n    .within(1m)\n    .emit(i: a.id)\n";
    let counted: Vec<_> = [7u32, 8]
        .into_iter()
        .map(|runs| {
            let mut program = compile(vpl);
            feed(&mut program, "A", &a_at(5, r#""id": 1, "#));
            feed(&mut program, "A", &a_at(6, r#""id": 2, "#));
            feed(&mut program, "B", &a_at(7, r#""id": 2, "k": 1, "#));
            for i in 0..runs - 2 {
                feed(
                    &mut program,
                    "A",
                    &a_at(8 + i, &format!(r#""id": {}, "#, 11 + i)),
                );
            }
            (runs, outcome(&mut program, "B", &a_at(4, r#""id": 1, "#)))
        })
        .collect();
    // Nothing left out, and one step out of order: the B.
    let mut answer = [0; 11];
    answer[10] = 1;
    assert_eq!(
        counted,
        [(7, (vec![], answer)), (8, (vec![], answer))],
        "(runs, (matches, counts))"
    );
}

/// A closure reads `price > a.limit` before the map, which reads the A: a
/// B below the bound leaves nothing out, a B above it leaves `gone` out.
#[test]
fn a_closure_reads_its_comparison_first() {
    let vpl = "event A:\n    limit: float\n\nevent B:\n    price: float\n    k: int\n\nevent C:\n    k: int\n\n\
               stream S = A as a\n    \
               -> all B where len({\"gone\": missing, \"kept\": a.limit}) == 1 and price > a.limit as b\n    \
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

/// `all B where … v > b.v as b` after an A without `v`: the first B has
/// nothing to compare `b.v` with, and the condition is read once, in three
/// values, the comparison unknown. The map leaves `gone` out once, as it
/// does at the second B, which compares with the first.
#[test]
fn a_closures_first_event_reads_its_condition_once() {
    let vpl =
        "event A:\n    id: int\nevent B:\n    v: float\n    k: int\nevent C:\n    id: int\n\n\
               stream S = A as a\n    \
               -> all B where len({\"gone\": missing, \"kept\": k}) == 1 and v > b.v as b\n    \
               -> C as c\n    .within(1m)\n    .emit(n: count(b))\n";
    let mut program = compile(vpl);
    feed(&mut program, "A", &a_at(0, r#""id": 1, "#));
    let first = counts(&mut program, "B", &a_at(1, r#""v": 2.0, "k": 1, "#));
    let second = counts(&mut program, "B", &a_at(2, r#""v": 3.0, "k": 1, "#));
    assert_eq!([first, second], [(1, 0, 0), (1, 0, 0)]);
    let (emits, _) = outcome(&mut program, "C", &a_at(3, r#""id": 1, "#));
    assert_eq!(
        emits,
        [r#"{"event_type":"S","n":2,"timestamp":"2026-12-01T09:00:03Z"}"#]
    );
}

/// `all B where v > b.v and w > 0.0 as b`: a B without `w` is not taken,
/// for want of a value, and counts once in `filters_without_value`, at the
/// closure's first event as at its later ones. When the A before it has a
/// `v`, the first B compares with it; when it has none, the condition is
/// read in three values, and `w > 0.0` decides.
#[test]
fn a_closures_first_event_counts_a_part_without_a_value() {
    let vpl = "event A:\n    id: int\n    v: float\nevent B:\n    v: float\n    w: float\n\
               event C:\n    id: int\n\n\
               stream S = A as a\n    -> all B where v > b.v and w > 0.0 as b\n    \
               -> C as c\n    .within(1m)\n    .emit(n: count(b))\n";
    for a in [r#""id": 1, "v": 1.0, "#, r#""id": 1, "#] {
        let mut program = compile(vpl);
        feed(&mut program, "A", &a_at(0, a));
        let counted: Vec<_> = [
            r#""v": 2.0, "#,
            r#""v": 3.0, "w": 1.0, "#,
            r#""v": 4.0, "#,
            r#""v": 5.0, "w": 1.0, "#,
        ]
        .iter()
        .zip(1..)
        .map(|(b, secs)| counts(&mut program, "B", &a_at(secs, b)))
        .collect();
        assert_eq!(
            counted,
            [(0, 1, 0), (0, 0, 0), (0, 1, 0), (0, 0, 0)],
            "A {{{a}}}"
        );
        let (emits, _) = outcome(&mut program, "C", &a_at(5, r#""id": 1, "#));
        assert_eq!(
            emits,
            [r#"{"event_type":"S","n":2,"timestamp":"2026-12-01T09:00:05Z"}"#],
            "A {{{a}}}"
        );
    }
}

/// A closure's first event is taken unless its condition is false whatever
/// the alias would hold. The A before the first B has no `v`, so
/// `not (if b.v > 1.0 then true else true)`, false whatever `b.v` is,
/// takes no B, and the C completes nothing; `v > 0.0` takes the B.
#[test]
fn a_closures_first_event_is_not_taken_when_its_condition_is_false_whatever_the_alias_holds() {
    for (condition, matches) in [
        ("not (if b.v > 1.0 then true else true)", 0),
        ("v > 0.0", 1),
    ] {
        let vpl = format!(
            "event A:\n    id: int\nevent B:\n    v: float\nevent C:\n    id: int\n\n\
             pattern P =\n    A as a\n    -> all B where {condition} as b\n    -> C as c\n    \
             within 1m\n\n\
             stream Out = P\n    .emit(n: 1)\n"
        );
        let mut program = compile(&vpl);
        feed(&mut program, "A", &a_at(0, r#""id": 1, "#));
        feed(&mut program, "B", &a_at(1, r#""v": 2.0, "#));
        let (emits, _) = outcome(&mut program, "C", &a_at(2, r#""id": 1, "#));
        assert_eq!(emits.len(), matches, "{condition}: {emits:?}");
    }
}

/// The event types of [`first_b_of`] and [`later_b`].
const TYPES: &str = "event A:\n    id: int\n    v: float\n\
                     event B:\n    v: float\n    w: float\n    k: int\n    flag: int\n\
                     event C:\n    id: int\n\n";

/// A program of A, B and C with `sequences` after the three types: for an
/// A with a `v` and one without, what a first B with the fields `b` counts,
/// and how many matches the C after it completes.
fn first_b_of(sequences: &str, b: &str) -> Vec<(&'static str, (u64, u64, u64), usize)> {
    let vpl = format!("{TYPES}{sequences}");
    [
        ("A with v", r#""id": 1, "v": 1.0, "#),
        ("A without v", r#""id": 1, "#),
    ]
    .into_iter()
    .map(|(label, a)| {
        let mut program = compile(&vpl);
        feed(&mut program, "A", &a_at(0, a));
        let first = counts(&mut program, "B", &a_at(1, b));
        let (emits, _) = outcome(&mut program, "C", &a_at(2, r#""id": 1, "#));
        (label, first, emits.len())
    })
    .collect()
}

/// `A as a -> <closure> -> C as c`, within a minute, in a `pattern`
/// declaration (a stream's `where` takes no `if`).
fn after_a(closure: &str) -> String {
    format!(
        "pattern P =\n    A as a\n    -> {closure}\n    -> C as c\n    within 1m\n\n\
         stream Out = P\n    .emit(n: 1)\n"
    )
}

/// [`first_b_of`] for `A as a -> all B where <condition> as b -> C`.
fn first_b(condition: &str, b: &str) -> Vec<(&'static str, (u64, u64, u64), usize)> {
    first_b_of(&after_a(&format!("all B where {condition} as b")), b)
}

/// A program of A, B and C with `sequences` after the three types: what a
/// B with the fields `b` counts at the closure's later events, after an A
/// with `v == 1.0` and a first B with the fields `first`, and how many
/// matches the C after it completes.
fn later_b(sequences: &str, first: &str, b: &str) -> ((u64, u64, u64), usize) {
    let mut program = compile(&format!("{TYPES}{sequences}"));
    feed(&mut program, "A", &a_at(0, r#""id": 1, "v": 1.0, "#));
    feed(&mut program, "B", &a_at(1, first));
    let later = counts(&mut program, "B", &a_at(2, b));
    let (emits, _) = outcome(&mut program, "C", &a_at(3, r#""id": 1, "#));
    (later, emits.len())
}

/// A later B that the closure does not take, counted once in
/// `filters_without_value`: the C completes the match of the A and the
/// first B.
const LATER_NOT_TAKEN_COUNTED: ((u64, u64, u64), usize) = ((0, 1, 0), 1);

/// The first B is not taken, after an A with a `v` and after one without,
/// and counts once in `filters_without_value`: the C completes nothing.
const NOT_TAKEN_COUNTED: [(&str, (u64, u64, u64), usize); 2] =
    [("A with v", (0, 1, 0), 0), ("A without v", (0, 1, 0), 0)];

/// `if flag > 0 then v > b.v else true`: a B without `flag` gives the `if`
/// no value whatever `b` holds, as the evaluator reads an `if` at the
/// closure's later events. The first B is not taken, whether the A before
/// it has a `v` (the condition reads the A under `b`) or not (three
/// values), and counts once in `filters_without_value`.
#[test]
fn a_closures_first_event_whose_if_condition_has_no_value_is_not_taken() {
    assert_eq!(
        first_b("(if flag > 0 then v > b.v else true)", r#""v": 2.0, "#),
        NOT_TAKEN_COUNTED,
        "(A, the first B's counts, matches)"
    );
}

/// `if flag > 0 and v > 0.0 then v > b.v else true`: an `if` reads its
/// condition by its value, where an `and` has one even when an operand has
/// none. A B without `flag` makes the condition false: the first B takes
/// `else`, counts nothing, and the C completes the match, whether the A
/// before it has a `v` or not.
#[test]
fn a_closures_first_event_reads_its_if_condition_by_its_value() {
    assert_eq!(
        first_b(
            "(if flag > 0 and v > 0.0 then v > b.v else true)",
            r#""v": 2.0, "#
        ),
        [("A with v", (0, 0, 0), 1), ("A without v", (0, 0, 0), 1)],
        "(A, the first B's counts, matches)"
    );
}

/// `v > b.v` has no value for a B without `v`, whatever `b` holds. The
/// closure's later events do not take such a B, and its first event is not
/// taken either, whether the A before it has a `v` (the condition reads the
/// A under `b`) or not (three values): it counts once in
/// `filters_without_value`, in a stream as in a `pattern` declaration.
#[test]
fn a_closures_first_event_without_the_field_it_compares_is_not_taken() {
    let stream = "stream S = A as a\n    -> all B where v > b.v as b\n    -> C as c\n    \
                  .within(1m)\n    .emit(n: 1)\n";
    assert_eq!(
        first_b_of(stream, r#""k": 1, "#),
        NOT_TAKEN_COUNTED,
        "stream"
    );
    assert_eq!(
        first_b("v > b.v", r#""k": 1, "#),
        NOT_TAKEN_COUNTED,
        "pattern"
    );
}

/// The same through `.increasing(v)`.
#[test]
fn an_increasing_closures_first_event_without_its_field_is_not_taken() {
    let pattern = "pattern P =\n    A as a\n    -> all B.increasing(v) as b\n    -> C as c\n    \
                   within 1m\n\nstream Out = P\n    .emit(n: 1)\n";
    assert_eq!(first_b_of(pattern, r#""k": 1, "#), NOT_TAKEN_COUNTED);
}

/// An arithmetic operator and a minus sign have no value when an operand
/// has none, as a comparison has none: `v > b.v * 1.0`, `(v - b.v) > 0.0`
/// and `-v < -b.v` have none for a B without `v`, whatever `b` holds, and
/// the first B is not taken. A B with a `v` is taken.
#[test]
fn a_closures_first_event_without_the_field_it_computes_with_is_not_taken() {
    for condition in ["v > b.v * 1.0", "(v - b.v) > 0.0", "-v < -b.v"] {
        assert_eq!(
            first_b(condition, r#""k": 1, "#),
            NOT_TAKEN_COUNTED,
            "{condition}"
        );
        assert_eq!(
            first_b(condition, r#""v": 2.0, "#),
            [("A with v", (0, 0, 0), 1), ("A without v", (0, 0, 0), 1)],
            "{condition}"
        );
    }
}

/// A bit operator has no value when an operand has none, as an arithmetic
/// operator has none: the closure's later events do not take a B without
/// `k`, and count it. Its first event does not take one either, whether
/// the A before it has a `v` or not, and counts it.
#[test]
fn a_bit_operator_without_an_operand_has_no_value_at_the_first_event() {
    for condition in [
        "(k & b.k) == 0",
        "(k | b.k) > 0",
        "(k << b.k) >= 0",
        "~(k + b.k) < 0",
    ] {
        let pattern = after_a(&format!("all B where {condition} as b"));
        assert_eq!(
            later_b(&pattern, r#""k": 1, "v": 2.0, "#, r#""v": 3.0, "#),
            LATER_NOT_TAKEN_COUNTED,
            "later: {condition}"
        );
        assert_eq!(
            first_b(condition, r#""v": 2.0, "#),
            NOT_TAKEN_COUNTED,
            "first: {condition}"
        );
    }
}

/// `in` has no value when its left operand has none: `k in [b.k, 2]` has
/// none for a B without `k`, at the closure's later events and at its
/// first.
#[test]
fn a_membership_without_its_operand_has_no_value_at_the_first_event() {
    let pattern = after_a("all B where k in [b.k, 2] as b");
    assert_eq!(
        later_b(&pattern, r#""k": 1, "v": 2.0, "#, r#""v": 3.0, "#),
        LATER_NOT_TAKEN_COUNTED,
        "later"
    );
    assert_eq!(
        first_b("k in [b.k, 2]", r#""v": 2.0, "#),
        NOT_TAKEN_COUNTED,
        "first"
    );
}

/// An ordering or an arithmetic operator has no value with `null`,
/// whatever the other side holds: the closure's later events do not take a
/// B whose `v` is `null`, and count it. Its first event does not take one
/// either, whether the A before it has a `v` or not, and counts it.
#[test]
fn an_ordering_with_null_has_no_value_at_the_first_event() {
    for closure in [
        "all B where v > b.v as b",
        "all B where (v - b.v) > 0.0 as b",
        "all B.increasing(v) as b",
    ] {
        let pattern = after_a(closure);
        assert_eq!(
            later_b(&pattern, r#""v": 2.0, "#, r#""v": null, "#),
            LATER_NOT_TAKEN_COUNTED,
            "later: {closure}"
        );
        assert_eq!(
            first_b_of(&pattern, r#""v": null, "#),
            NOT_TAKEN_COUNTED,
            "first: {closure}"
        );
    }
}

/// `==` has a value with `null` (`null == null` holds): a first B whose `v`
/// is `null` reads the A with a `v` under `b`, which makes `v == b.v` false
/// with a value, and after the A without one the equality is unknown and
/// the B is taken.
#[test]
fn an_equality_with_null_stays_unknown_at_the_first_event() {
    assert_eq!(
        first_b("v == b.v", r#""v": null, "#),
        [("A with v", (0, 0, 0), 0), ("A without v", (0, 0, 0), 1)]
    );
}

/// For a closure that opens the pattern (`SaseEngine::start_at`): what a
/// first B with the fields `b` counts, and how many matches the C after it
/// completes.
fn opening_b(closure: &str, b: &str) -> ((u64, u64, u64), usize) {
    let vpl = format!(
        "event B:\n    v: float\n    k: int\nevent C:\n    id: int\n\n\
         pattern P =\n    {closure}\n    -> C as c\n    within 1m\n\n\
         stream Out = P\n    .emit(n: 1)\n"
    );
    let mut program = compile(&vpl);
    let first = counts(&mut program, "B", &a_at(1, b));
    let (emits, _) = outcome(&mut program, "C", &a_at(2, r#""id": 1, "#));
    (first, emits.len())
}

/// A closure that opens the pattern has no event before its first, and its
/// condition is read in three values (`SaseEngine::start_at`). A B without
/// `v` gives the comparison no value whatever `b` holds: it opens no run,
/// counts once in `filters_without_value`, and the C after it completes
/// nothing. A B with a `v` opens one.
#[test]
fn a_closure_that_opens_the_pattern_takes_no_first_event_without_the_field_it_compares() {
    for closure in [
        "all B where v > b.v as b",
        "all B where v > b.v * 1.0 as b",
        "all B.increasing(v) as b",
    ] {
        assert_eq!(
            [
                opening_b(closure, r#""k": 1, "#),
                opening_b(closure, r#""v": 2.0, "#)
            ],
            [((0, 1, 0), 0), ((0, 0, 0), 1)],
            "{closure}"
        );
    }
}

/// The same for a bit operator, for a B without `k`, and for an ordering
/// and an arithmetic operator with `null`, for a B whose `v` is `null`.
#[test]
fn a_closure_that_opens_the_pattern_takes_no_first_event_whose_operand_has_no_value() {
    for (closure, without, with) in [
        (
            "all B where (k & b.k) == 0 as b",
            r#""v": 2.0, "#,
            r#""k": 1, "#,
        ),
        (
            "all B where v > b.v as b",
            r#""v": null, "#,
            r#""v": 2.0, "#,
        ),
        (
            "all B where (v - b.v) > 0.0 as b",
            r#""v": null, "#,
            r#""v": 2.0, "#,
        ),
    ] {
        assert_eq!(
            [opening_b(closure, without), opening_b(closure, with)],
            [((0, 1, 0), 0), ((0, 0, 0), 1)],
            "{closure}"
        );
    }
}

/// `if v > b.v then true else true`: for a B without `v`, the condition has
/// no value whatever `b` holds, and the `if` has none, as the evaluator
/// reads it at the closure's later events. The first B is not taken, and
/// counts once in `filters_without_value`.
#[test]
fn an_if_whose_condition_has_no_value_whatever_the_alias_holds_has_none() {
    assert_eq!(
        first_b("(if v > b.v then true else true)", r#""k": 1, "#),
        NOT_TAKEN_COUNTED
    );
}

/// `if flag > 0 and b.v > 1.0 then v > 0.0 else true`: an `if` reads its
/// condition by its value, where an `and` with an operand without a value
/// is false. A B without `flag` takes `else` and counts nothing, and the C
/// completes the match.
#[test]
fn an_if_reads_an_and_in_its_condition_by_its_value() {
    assert_eq!(
        first_b(
            "(if flag > 0 and b.v > 1.0 then v > 0.0 else true)",
            r#""v": 2.0, "#
        ),
        [("A with v", (0, 0, 0), 1), ("A without v", (0, 0, 0), 1)]
    );
}

/// `if k > 0 then (w > 0.0 and v > b.v) else true`: an `if` reads its
/// branches by their value, where `w > 0.0 and v > b.v` is false for a B
/// without `w`. The first B is not taken and counts nothing, as at the
/// closure's later events.
#[test]
fn an_if_reads_its_branch_by_its_value() {
    assert_eq!(
        first_b(
            "(if k > 0 then (w > 0.0 and v > b.v) else true)",
            r#""k": 1, "v": 2.0, "#
        ),
        [("A with v", (0, 0, 0), 0), ("A without v", (0, 0, 0), 0)]
    );
}

/// An absence and a `.not()` read `id == a.id` before the map, which reads
/// the A: a B of another `id` leaves nothing out, and one of the run's `id`
/// leaves `gone` out and cancels the run.
#[test]
fn a_negated_step_reads_its_comparison_first() {
    let types =
        "event A:\n    id: int\n\nevent B:\n    id: int\n    k: int\n\nevent C:\n    id: int\n\n";
    let condition = "len({\"gone\": missing, \"kept\": a.id}) == 1 and id == a.id";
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

/// `A -> B where price > a.limit * 1.5 -> C where v > a.limit * 1.5 or
/// v < 0.0`, within a minute, with `partition` before its `.emit()`. The
/// index plans the B step, not the C step, whose condition is an `or`.
fn then_a_step_the_index_does_not_plan(partition: &str) -> String {
    format!(
        "event A:\n    limit: float\n    id: int\n    part: int\n\
         event B:\n    price: float\n    part: int\n\
         event C:\n    v: float\n    part: int\n\n\
         pattern P =\n    A as a\n    -> B where price > a.limit * 1.5 as b\n    \
         -> C where v > a.limit * 1.5 or v < 0.0 as c\n    within 1m\n\n\
         stream Out = P\n{partition}    .emit(i: a.id)\n"
    )
}

/// Ten runs filed by the index: the first with a high limit, the others
/// with a low one. The B at 09:00:20 wakes the nine others, which take it
/// and wait at C, listed; the B at 09:00:21 wakes the first, which goes
/// back to the end of the list. The list is put back in the order the runs
/// were created, as a restore writes it: under budgets that cut, the Cs
/// after a snapshot give the same matches and counts in both programs.
#[test]
fn a_woken_run_that_goes_back_to_the_list_takes_its_place_in_it() {
    let opened = |program: &mut Program| {
        for id in 0..10 {
            let limit = if id == 0 { 1000.0 } else { 10.0 };
            let fields = format!(r#""limit": {limit:?}, "id": {id}, "#);
            feed(program, "A", &at(id, &fields));
        }
        feed(program, "B", &at(20, r#""price": 100.0, "#));
        feed(program, "B", &at(21, r#""price": 2000.0, "#));
    };
    let c = |secs| ("C", at(secs, r#""v": 5000.0, "#));
    let mut differences = Vec::new();
    for partition in PARTITIONS {
        let vpl = then_a_step_the_index_does_not_plan(partition);
        let mut program = compile(&vpl);
        opened(&mut program);
        let (matches, _) = outcome(&mut program, "C", &c(22).1);
        assert_eq!(matches.len(), 10, "{partition:?}: {matches:?}");
        for steps in 1..=14 {
            let mut program = compile(&vpl);
            opened(&mut program);
            if let Some(difference) = first_difference(
                program,
                &vpl,
                EvalBudget::new(steps, 1 << 20),
                &[c(22)],
                c(23),
            ) {
                differences.push(format!("{partition:?}, {steps} steps: {difference}"));
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// `A -> ((B -> B) or (X -> Y))`, each B `where v > a.limit * 1.5`,
/// within a minute, with `partition` before its `.emit()`.
fn two_bs_or_x_then_y(partition: &str) -> String {
    format!(
        "event A:\n    limit: float\n    id: int\n    part: int\n\
         event B:\n    v: float\n    part: int\n\
         event X:\n    part: int\nevent Y:\n    part: int\n\n\
         pattern P =\n    A as a\n    \
         -> ((B where v > a.limit * 1.5 as b -> B where v > a.limit * 1.5 as c)\n        \
         or (X as x -> Y as y))\n    within 1m\n\n\
         stream Out = P\n{partition}    .emit(i: a.id)\n"
    )
}

/// Three runs at most, at an `or`: the B at 09:00:10 takes the first into
/// an alternative, and with no room for the copy, the copy takes the run's
/// place. The list is put back in the order the runs were created, as a restore
/// writes it: under budgets that cut, the Bs after a snapshot give the same
/// matches and counts in both programs.
#[test]
fn a_copy_that_takes_its_parents_place_takes_its_own_in_the_list() {
    let opened = |program: &mut Program| {
        program.set_max_runs(3);
        for (id, limit) in [(0, 10.0), (1, 1000.0), (2, 1000.0)] {
            let fields = format!(r#""limit": {limit:?}, "id": {id}, "#);
            feed(program, "A", &at(id, &fields));
        }
        feed(program, "B", &at(10, r#""v": 100.0, "#));
    };
    let b = |secs| ("B", at(secs, r#""v": 5000.0, "#));
    let mut differences = Vec::new();
    for partition in PARTITIONS {
        let vpl = two_bs_or_x_then_y(partition);
        let mut program = compile(&vpl);
        opened(&mut program);
        assert_eq!(program.losses().runs_dropped, 1, "{partition:?}");
        let (matches, _) = outcome(&mut program, "B", &b(11).1);
        assert_eq!(matches.len(), 1, "{partition:?}: {matches:?}");
        for steps in 1..=14 {
            let mut program = compile(&vpl);
            opened(&mut program);
            let mut restored = restored_from(&program, &vpl);
            restored.set_max_runs(3);
            if let Some(difference) = first_difference_with(
                program,
                restored,
                EvalBudget::new(steps, 1 << 20),
                &[b(11)],
                b(12),
            ) {
                differences.push(format!("{partition:?}, {steps} steps: {difference}"));
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// `m.user` names no earlier step, so it reads the event: `m` is a map the
/// B carries, and the part is among the rest, read where it is written,
/// after `region == "eu"`. A B of another region counts nothing, with `m`
/// or without.
#[test]
fn a_name_no_earlier_step_binds_reads_the_event() {
    let vpl = "event A:\n    id: int\n\nevent B:\n    region: str\n\n\
               stream S = A as a\n    -> B where region == \"eu\" and user == m.user as b\n    \
               .within(1m)\n    .emit(i: a.id)\n";
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"));
    feed(&mut program, "A", &a_at(0, r#""id": 1, "user": "u", "#));
    for b in [
        r#"{"region": "us", "m": {"user": "u"}, "timestamp": "2026-12-01T09:00:01Z"}"#,
        r#"{"region": "us", "timestamp": "2026-12-01T09:00:02Z"}"#,
    ] {
        assert_eq!(counts(&mut program, "B", b), (0, 0, 0), "{b}");
    }
}

/// `price > a.limit * -1.5` compares the event's `price` with a field of
/// the A, as `price > a.limit * 1.5` does, and is read before the map,
/// which reads the A: a B without `price` leaves nothing out, and counts
/// once for want of a value.
#[test]
fn a_comparison_with_a_negative_number_is_read_before_the_rest() {
    let vpl = |factor: &str| {
        format!(
            "event A:\n    limit: float\nevent B:\n    price: float\n    k: int\n\n\
             stream S = A as a\n    \
             -> B where len({{\"gone\": missing, \"kept\": a.limit}}) == 1 and price > a.limit * {factor} as b\n    \
             .within(1m)\n    .emit(p: b.price)\n"
        )
    };
    let counted: Vec<_> = ["1.5", "-1.5"]
        .into_iter()
        .map(|factor| {
            let mut program = compile(&vpl(factor));
            feed(&mut program, "A", &a_at(0, r#""limit": 10.0, "#));
            (factor, counts(&mut program, "B", &a_at(1, r#""k": 1, "#)))
        })
        .collect();
    assert_eq!(counted, [("1.5", (0, 1, 0)), ("-1.5", (0, 1, 0))]);
}

/// `A as x -> B where … v > x.v as x`: a step that binds `x` again still
/// reads, under `x`, the A the run captured, as under `as y`, and reads
/// the comparison before the map, which reads the A: a B without `v`
/// leaves nothing out, and a B above the A's `v` is taken.
#[test]
fn a_step_that_binds_an_earlier_alias_again_reads_its_comparison_first() {
    let vpl = |alias: &str| {
        format!(
            "event A:\n    v: float\n    k: int\nevent B:\n    v: float\n    k: int\n\n\
             stream S = A as x\n    \
             -> B where len({{\"gone\": missing, \"kept\": x.k}}) == 1 and v > x.v as {alias}\n    \
             .within(1m)\n    .emit(n: 1)\n"
        )
    };
    let counted: Vec<_> = ["y", "x"]
        .into_iter()
        .map(|alias| {
            let mut program = compile(&vpl(alias));
            feed(&mut program, "A", &a_at(0, r#""v": 1.0, "k": 1, "#));
            let without_v = counts(&mut program, "B", &a_at(1, r#""k": 1, "#));
            let (emits, _) = outcome(&mut program, "B", &a_at(2, r#""v": 2.0, "k": 1, "#));
            (alias, without_v, emits)
        })
        .collect();
    let matched =
        vec![r#"{"event_type":"S","n":1,"timestamp":"2026-12-01T09:00:02Z"}"#.to_string()];
    assert_eq!(
        counted,
        [("y", (0, 1, 0), matched.clone()), ("x", (0, 1, 0), matched)]
    );
}

/// `A as a -> NOT B where id == a.id`, within a second, by part. `Spend`
/// reads each B before the sequence does, and its `.where()` takes more
/// than 100 steps.
const UNANSWERED: &str = "event A:\n    id: int\n    part: int\n\
                          event B:\n    id: int\n    part: int\n\n\
                          fn spent(n: int) -> int:\n    var c = 0\n    \
                          for i in 0..n:\n        c := c + 1\n    return c\n\n\
                          stream Spend = B\n    .where(spent(id + 91) < 0)\n\n\
                          pattern Lone =\n    A as a\n    -> NOT B where id == a.id\n    \
                          within 1s\n    partition by part\n\n\
                          stream Out = Lone\n    .emit(i: a.id)\n";

/// Two runs of part 1 hold one deadline, 09:00:01. The clock of the B at
/// 09:00:03 passes it, and that of part 2's run, 09:00:02: the sweep takes
/// the pair out and ends both runs, which no condition decides, then the
/// third. What each deadline gives has a budget of its own, twelve steps for
/// each match and two for its `.emit()`, whatever `Spend` spends of the B's
/// after it. Restored from a snapshot taken after that B, the B at 09:00:05
/// gives what it gives in the sequence that never stopped: the absence of the
/// A of 09:00:03 alone.
#[test]
fn a_sweep_under_a_spent_budget_ends_every_run_that_holds_its_pair() {
    let a = |id: u32, part: u32, secs: u32| a_at(secs, &format!(r#""id": {id}, "part": {part}, "#));
    let b = |secs: u32| a_at(secs, r#""id": 9, "part": 2, "#);
    // The `.where()` of `Spend` is cut, and what the budget of each deadline
    // does not reach of its matches and of their `.emit()`s: two, then one.
    for (steps, cut) in [(1, 4), (13, 4), (14, 2), (27, 2), (28, 1), (30, 1)] {
        let mut program = compile(UNANSWERED);
        for (id, part, secs) in [(1, 1, 0), (2, 1, 0), (3, 2, 1), (4, 2, 3)] {
            feed(&mut program, "A", &a(id, part, secs));
        }
        program.set_event_budget(EvalBudget::new(steps, 1 << 20));
        assert_eq!(
            counts(&mut program, "B", &b(3)),
            (0, 0, cut),
            "{steps} steps"
        );
        program.set_event_budget(EvalBudget::DEFAULT);
        let mut restored = restored_from(&program, UNANSWERED);
        let never_stopped = outcome(&mut program, "B", &b(5));
        assert_eq!(
            never_stopped.0,
            [r#"{"event_type":"Out","i":4,"timestamp":"2026-12-01T09:00:04Z"}"#],
            "{steps} steps"
        );
        assert_eq!(
            outcome(&mut restored, "B", &b(5)),
            never_stopped,
            "{steps} steps"
        );
    }
}

/// A map of the event that holds, and leaves `gone` out each time it is
/// read: `missing` has no value.
const MAP: &str = "len({\"gone\": missing, \"kept\": k}) == 1";

/// `A as a -> B where <MAP> and price > a.limit as b`, with `partition`
/// before its `.emit()`. The map reads the event alone: the step reads it
/// once per event, before any run.
fn map_of_the_event(partition: &str) -> String {
    format!(
        "event A:\n    limit: float\n    part: int\n\n\
         event B:\n    price: float\n    k: int\n    part: int\n\n\
         stream S = A as a\n    \
         -> B where {MAP} and price > a.limit as b\n    \
         .within(1m)\n{partition}    .emit(p: b.price)\n"
    )
}

/// The map leaves `gone` out once per B, whether the runs' comparisons
/// hold or not: with one run waiting, seven or eight (where the predicate
/// index files them), partitioned or not, and after a restore.
#[test]
fn a_part_that_reads_the_event_alone_counts_once_per_event() {
    let mut wrong = Vec::new();
    for partition in PARTITIONS {
        let vpl = map_of_the_event(partition);
        for runs in [1, 7, 8] {
            for price in ["1.0", "1000.0"] {
                let mut program = compile(&vpl);
                for i in 0..runs {
                    feed(&mut program, "A", &at(i, r#""limit": 100.0, "#));
                }
                let mut restored = restored_from(&program, &vpl);
                let b = at(30, &format!(r#""price": {price}, "k": 1, "#));
                let never_stopped = counts(&mut program, "B", &b);
                let after_restore = counts(&mut restored, "B", &b);
                if (never_stopped, after_restore) != ((1, 0, 0), (1, 0, 0)) {
                    wrong.push(format!(
                        "{runs} runs, price {price}, partition {partition:?}: \
                         {never_stopped:?}, restored {after_restore:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The tutorial's `BruteForceDetection` (docs/tutorials/language-tutorial.md,
/// Sequences with Conditions). `status == "failed"` reads the event alone:
/// the step reads it once per event, before `user_id == first.user_id`. An
/// attempt that did not fail and carries no `user_id` counts nothing, with
/// three runs waiting; one that failed and carries no `user_id` counts once,
/// for want of a value in the equality.
#[test]
fn the_tutorials_brute_force_detection_reads_the_status_before_the_user() {
    let vpl = "stream BruteForceDetection = LoginAttempt where status == \"failed\" as first\n    \
               -> LoginAttempt where status == \"failed\" and user_id == first.user_id as second\n    \
               -> LoginAttempt where status == \"failed\" and user_id == first.user_id as third\n    \
               .within(5m)\n    \
               .emit(alert_type: \"BruteForce\", user_id: first.user_id, attempts: 3)\n";
    let mut program = compile(vpl);
    for (secs, user) in [(0, "u1"), (1, "u2"), (2, "u3")] {
        let attempt = a_at(
            secs,
            &format!(r#""status": "failed", "user_id": "{user}", "#),
        );
        feed(&mut program, "LoginAttempt", &attempt);
    }
    let ok = a_at(3, r#""status": "ok", "#);
    assert_eq!(counts(&mut program, "LoginAttempt", &ok), (0, 0, 0));
    let failed = a_at(4, r#""status": "failed", "#);
    assert_eq!(counts(&mut program, "LoginAttempt", &failed), (0, 1, 0));
}

/// Three runs, then a B below every bound and one above. `spread` builds a
/// map that leaves `gone` out, a division by zero having no value. A part
/// that calls a function the program defines is read by each run, after
/// its comparison: the function's body reads what the run hands it, and
/// may read the run's earlier events.
#[test]
fn a_part_that_calls_a_function_of_the_program_is_read_by_each_run() {
    let vpl = "fn spread(p: float) -> int:\n    return len({\"gone\": p / 0.0, \"kept\": p})\n\n\
               event A:\n    limit: float\n\nevent B:\n    price: float\n\n\
               stream S = A as a\n    -> B where spread(price) == 1 and price > a.limit as b\n    \
               .within(1m)\n    .emit(p: b.price)\n";
    let mut program = compile(vpl);
    for i in 0..3 {
        feed(&mut program, "A", &limit_100(i));
    }
    let below = a_at(10, r#""price": 1.0, "#);
    assert_eq!(counts(&mut program, "B", &below), (0, 0, 0));
    let above = a_at(11, r#""price": 1000.0, "#);
    assert_eq!(counts(&mut program, "B", &above), (3, 0, 0));
}

/// Three runs, then a B below every bound and one above. The lambda reads
/// `a.limit`, so its part reads the A: each run reads it, after its
/// comparison.
#[test]
fn a_part_whose_lambda_names_an_earlier_step_is_read_by_each_run() {
    let vpl = "event A:\n    limit: float\n\nevent B:\n    price: float\n\n\
               stream S = A as a\n    \
               -> B where len({\"gone\": missing, \"kept\": range(3).filter(x => x < a.limit)}) == 1 \
               and price > a.limit as b\n    \
               .within(1m)\n    .emit(p: b.price)\n";
    let mut program = compile(vpl);
    for i in 0..3 {
        feed(&mut program, "A", &limit_100(i));
    }
    let below = a_at(10, r#""price": 1.0, "#);
    assert_eq!(counts(&mut program, "B", &below), (0, 0, 0));
    let above = a_at(11, r#""price": 1000.0, "#);
    assert_eq!(counts(&mut program, "B", &above), (3, 0, 0));
}

/// Programs of A, B and C in which the B is forbidden: by an absence in the
/// middle of a pattern, by one at its end, and by a `.not()`, or in which it
/// ends a closure: one that waits for its first event, and one that has
/// begun. Each where `<MAP> and id == a.id`.
fn absences_and_not() -> Vec<(&'static str, String)> {
    let types = "event A:\n    id: int\n    limit: float\n\n\
                 event B:\n    id: int\n    price: float\n    k: int\n\n\
                 event C:\n    id: int\n\n";
    [
        (
            "an absence in the middle",
            format!(
                "pattern P =\n    A as a\n    -> NOT B where {MAP} and id == a.id\n    \
                 -> C as c\n    within 1m\n\nstream S = P\n    .emit(i: c.id)\n"
            ),
        ),
        (
            "an absence at the end",
            format!(
                "pattern P =\n    A as a\n    -> NOT B where {MAP} and id == a.id\n    \
                 within 1m\n\nstream S = P\n    .emit(i: a.id)\n"
            ),
        ),
        (
            "a .not()",
            format!(
                "stream S = A as a\n    -> C as c\n    .not(B where {MAP} and id == a.id)\n    \
                 .within(1m)\n    .emit(i: c.id)\n"
            ),
        ),
        (
            "the end of a closure that waits for its first event",
            format!(
                "stream S = A as a\n    -> all C as c until B where {MAP} and id == a.id\n    \
                 .within(1m)\n    .emit(i: c.id)\n"
            ),
        ),
        (
            "the end of a closure that has begun",
            format!(
                "stream S = all A as a until B where {MAP} and id == a.id\n    -> C as c\n    \
                 .within(1m)\n    .emit(i: c.id)\n"
            ),
        ),
    ]
    .into_iter()
    .map(|(kind, stream)| (kind, format!("{types}{stream}")))
    .collect()
}

/// The programs of [`absences_and_not`], then programs of the same types
/// in which `B where <MAP> and price > a.limit` is a step, a closure and an
/// operand of an `and`.
fn every_kind_of_step() -> Vec<(&'static str, String)> {
    let types = "event A:\n    id: int\n    limit: float\n\n\
                 event B:\n    id: int\n    price: float\n    k: int\n\n\
                 event C:\n    id: int\n\n";
    let others = [
        (
            "a step",
            format!(
                "stream S = A as a\n    -> B where {MAP} and price > a.limit as b\n    \
                 .within(1m)\n    .emit(p: b.price)\n"
            ),
        ),
        (
            "a closure",
            format!(
                "stream S = A as a\n    -> all B where {MAP} and price > a.limit as b\n    \
                 -> C as c\n    .within(1m)\n    .emit(n: count(b))\n"
            ),
        ),
        (
            "an operand of an and",
            format!(
                "pattern P =\n    A as a\n    -> B where {MAP} and price > a.limit as b and C as c\n    \
                 within 1m\n\nstream S = P\n    .emit(i: a.id)\n"
            ),
        ),
    ]
    .into_iter()
    .map(|(kind, stream)| (kind, format!("{types}{stream}")));
    absences_and_not().into_iter().chain(others).collect()
}

/// A step, a closure and what ends it, an absence in the middle of a pattern and at its
/// end, a `.not()` and an operand of an `and` read the parts of their
/// condition that read the event alone once per event, before any run:
/// with three runs waiting, the map leaves `gone` out once for each B, of
/// an `id` no run holds, below every bound or above.
#[test]
fn every_kind_of_step_reads_the_parts_that_read_the_event_alone_once_per_event() {
    let mut wrong = Vec::new();
    for (kind, vpl) in every_kind_of_step() {
        let mut program = compile(&vpl);
        for id in 1..=3 {
            feed(
                &mut program,
                "A",
                &a_at(id, &format!(r#""id": {id}, "limit": 100.0, "#)),
            );
        }
        for (secs, price) in [(10, "1.0"), (11, "1000.0")] {
            let b = a_at(secs, &format!(r#""id": 9, "price": {price}, "k": 1, "#));
            let counted = counts(&mut program, "B", &b);
            if counted != (1, 0, 0) {
                wrong.push(format!("{kind}, price {price}: {counted:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Three runs, of ids 1, 2 and 2, then a B of `id` 2: the equality of two
/// runs holds, and each of them reads what is left of the condition of an
/// absence, a `.not()` or the end of a closure. The map is read once per event, before the runs,
/// and by none of them again.
#[test]
fn an_absence_and_a_not_read_the_part_once_when_a_run_reads_the_rest() {
    let mut wrong = Vec::new();
    for (kind, vpl) in absences_and_not() {
        let mut program = compile(&vpl);
        for (secs, id) in [(1, 1), (2, 2), (3, 2)] {
            feed(
                &mut program,
                "A",
                &a_at(secs, &format!(r#""id": {id}, "limit": 100.0, "#)),
            );
        }
        let b = a_at(10, r#""id": 2, "price": 1.0, "k": 1, "#);
        let counted = counts(&mut program, "B", &b);
        if counted != (1, 0, 0) {
            wrong.push(format!("{kind}: {counted:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Each kind of step, first with no run waiting, then with three runs
/// opened after the B's time, which each hide the B. No run waiting, the
/// step reads nothing and counts nothing. With runs waiting that hide the
/// B, it reads the parts that read the event alone once and counts what
/// they leave out, though no run reads more.
#[test]
fn a_part_read_once_per_event_counts_when_a_run_waits_even_one_that_hides_the_event() {
    let mut wrong = Vec::new();
    for (kind, vpl) in every_kind_of_step() {
        let b = a_at(5, r#""id": 1, "price": 1000.0, "k": 1, "#);
        let mut nobody = compile(&vpl);
        let no_run = matches_and_counts(&mut nobody, "B", &b);
        let mut program = compile(&vpl);
        for id in 1..=3 {
            feed(
                &mut program,
                "A",
                &a_at(20 + id, &format!(r#""id": {id}, "limit": 100.0, "#)),
            );
        }
        let hidden = matches_and_counts(&mut program, "B", &b);
        if (no_run, hidden) != ((0, (0, 0, 0)), (0, (1, 0, 0))) {
            wrong.push(format!("{kind}: no run {no_run:?}, hidden {hidden:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A run in a closure waits at the closure and at the step after it, and a
/// run before an `or` waits at each alternative it is still open to: each
/// of these steps reads the parts of its condition that read the event
/// alone, and they count, even when another of the steps takes the event.
/// With 1, 7 and 8 runs, a B that the closure takes without `status`
/// counts once in `filters_without_value` at the step after it, and a B
/// that the first alternative takes counts once what the map of the second
/// leaves out. The matches are the pattern's: none for the Bs of the
/// closure, and one per run for the C after the alternative.
#[test]
fn a_step_a_run_waits_at_counts_its_parts_read_once_when_another_step_takes_the_event() {
    let closure = "event A:\n    id: int\n    limit: float\n\n\
                   event B:\n    k: int\n    price: float\n    status: str\n\n\
                   stream S = A as a\n    -> all B where k == 1 as bs\n    \
                   -> B where status == \"x\" and price > a.limit as c\n    \
                   .within(1m)\n    .emit(i: a.id, p: c.price)\n";
    let or = format!(
        "event A:\n    id: int\n    limit: float\n\n\
         event B:\n    k: int\n    price: float\n\n\
         event C:\n    id: int\n\n\
         pattern P =\n    A as a\n    \
         -> (B where k == 1 as e or B where {MAP} and price > a.limit as e)\n    \
         -> C as c\n    within 1m\n\nstream S = P\n    .emit(i: a.id, p: e.price)\n"
    );
    let mut wrong = Vec::new();
    for runs in [1, 7, 8] {
        let mut program = compile(closure);
        for i in 0..runs {
            feed(
                &mut program,
                "A",
                &a_at(i, &format!(r#""id": {i}, "limit": 100.0, "#)),
            );
        }
        let first = a_at(20, r#""k": 1, "price": 1.0, "status": "x", "#);
        let opened = matches_and_counts(&mut program, "B", &first);
        let without_status = a_at(21, r#""k": 1, "price": 1.0, "#);
        let taken = matches_and_counts(&mut program, "B", &without_status);
        if (opened, taken) != ((0, (0, 0, 0)), (0, (0, 1, 0))) {
            wrong.push(format!(
                "a closure, {runs} runs: {opened:?}, then {taken:?}"
            ));
        }
        let mut program = compile(&or);
        for i in 0..runs {
            feed(
                &mut program,
                "A",
                &a_at(i, &format!(r#""id": {i}, "limit": 100.0, "#)),
            );
        }
        let b = a_at(20, r#""k": 1, "price": 1000.0, "#);
        let alternative = matches_and_counts(&mut program, "B", &b);
        let c = matches_and_counts(&mut program, "C", &a_at(21, r#""id": 1, "#));
        if (alternative, c) != ((0, (1, 0, 0)), (runs as usize, (0, 0, 0))) {
            wrong.push(format!(
                "an or, {runs} runs: {alternative:?}, then the C {c:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The parts that read an earlier event are read for one step at a time,
/// until a step takes the event: for the step after a closure, then for the
/// closure. A trend comes before the step after it, and so does a closure
/// whose events fit no step after it. With 1, 7 and 8 runs, a B without the
/// `price` that the step after the closure compares with `a.limit` counts
/// once in `filters_without_value` when that step is read for it, and the
/// closure takes it: the last B gives results, with two Bs before it.
#[test]
fn a_run_in_a_closure_reads_what_compares_with_an_earlier_event_step_by_step() {
    let program = |closure: &str, next: &str| {
        format!(
            "event A:\n    id: int\n    limit: float\n\n\
             event B:\n    v: float\n    price: float\n\n\
             stream S = A as a\n    -> all B{closure} as bs\n    -> B where {next} as c\n    \
             .within(1m)\n    .longest()\n    .emit(i: a.id, n: count(bs))\n"
        )
    };
    // The closure, what the B without a price counts, the `v` of the last B.
    let cases = [
        ("any B", program("", "price > a.limit"), 1, 0.5),
        (
            "a trend",
            program(".increasing(v)", "price > a.limit"),
            0,
            0.5,
        ),
        (
            "no B fits both",
            program(" where v <= a.limit", "price > a.limit and v > a.limit"),
            0,
            200.0,
        ),
    ];
    let mut wrong = Vec::new();
    for (closure, vpl, counted, last) in cases {
        for runs in [1, 7, 8] {
            let mut program = compile(&vpl);
            for i in 0..runs {
                feed(
                    &mut program,
                    "A",
                    &a_at(i, &format!(r#""id": {i}, "limit": 100.0, "#)),
                );
            }
            feed(&mut program, "B", &a_at(20, r#""v": 1.0, "price": 1.0, "#));
            let taken = matches_and_counts(&mut program, "B", &a_at(21, r#""v": 2.0, "#));
            let last = a_at(22, &format!(r#""v": {last:.1}, "price": 1000.0, "#));
            let (given, _) = outcome(&mut program, "B", &last);
            let two_before = given.iter().all(|m| m.contains(r#""n":2"#)) && !given.is_empty();
            if taken != (0, (0, counted, 0)) || !two_before {
                wrong.push(format!("{closure}, {runs} runs: {taken:?}, then {given:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// An event stamped before the latest event of every run, which each run
/// hides: the part read once per event counts what it leaves out once,
/// with 1, 7 and 8 runs, partitioned or not, and after a restore.
#[test]
fn a_hidden_event_counts_the_part_read_once_once_whatever_the_runs() {
    let mut wrong = Vec::new();
    for partition in PARTITIONS {
        let vpl = map_of_the_event(partition);
        for runs in [1, 7, 8] {
            let mut program = compile(&vpl);
            for i in 0..runs {
                feed(&mut program, "A", &at(20 + i, r#""limit": 100.0, "#));
            }
            let mut restored = restored_from(&program, &vpl);
            let b = at(5, r#""price": 1000.0, "k": 1, "#);
            let never_stopped = matches_and_counts(&mut program, "B", &b);
            let after_restore = matches_and_counts(&mut restored, "B", &b);
            if (never_stopped, after_restore) != ((0, (1, 0, 0)), (0, (1, 0, 0))) {
                wrong.push(format!(
                    "{runs} runs, partition {partition:?}: {never_stopped:?}, \
                     restored {after_restore:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The smallest budget, in steps, under which the step reads its map to
/// the end (it leaves `gone` out) with one run waiting.
fn steps_of_the_map() -> u64 {
    let vpl = map_of_the_event("");
    for steps in 1..=64 {
        let mut program = compile(&vpl);
        feed(&mut program, "A", &at(0, r#""limit": 100.0, "#));
        program.set_event_budget(EvalBudget::new(steps, 1 << 20));
        let b = at(30, r#""price": 1000.0, "k": 1, "#);
        if counts(&mut program, "B", &b).0 == 1 {
            return steps;
        }
    }
    panic!("no budget up to 64 steps reads the map to its end");
}

/// A budget that runs out inside the part read once per event cuts the
/// step for every run and counts once in `calls_cut`, with 1, 7 and 8
/// runs, partitioned or not, and after a restore. Every run still waits
/// after the cut: a B under the default budget then completes each.
#[test]
fn a_cut_in_the_part_read_once_counts_once_whatever_the_runs() {
    let enough = steps_of_the_map();
    assert!(enough > 1, "the map costs {enough} steps");
    let mut wrong = Vec::new();
    for partition in PARTITIONS {
        let vpl = map_of_the_event(partition);
        for runs in [1, 7, 8] {
            for steps in 1..enough {
                let mut program = compile(&vpl);
                for i in 0..runs {
                    feed(&mut program, "A", &at(i, r#""limit": 100.0, "#));
                }
                let restored = restored_from(&program, &vpl);
                for (how, mut p) in [("never stopped", program), ("restored", restored)] {
                    p.set_event_budget(EvalBudget::new(steps, 1 << 20));
                    let b = at(30, r#""price": 1000.0, "k": 1, "#);
                    let cut = matches_and_counts(&mut p, "B", &b);
                    p.set_event_budget(EvalBudget::DEFAULT);
                    let again = at(31, r#""price": 1000.0, "k": 1, "#);
                    let (taken, _) = matches_and_counts(&mut p, "B", &again);
                    if cut != (0, (0, 0, 1)) || taken != runs as usize {
                        wrong.push(format!(
                            "{runs} runs, {steps} steps, partition {partition:?}, {how}: \
                             cut B {cut:?}, then {taken} matches"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Under a cap of three runs, eight As: five are dropped. A B then counts
/// the map once, partitioned or not, and after a restore, and each of the
/// three runs kept takes it.
#[test]
fn a_run_cap_leaves_the_part_read_once_counted_once() {
    let mut wrong = Vec::new();
    for partition in PARTITIONS {
        let vpl = map_of_the_event(partition);
        let mut program = compile(&vpl);
        program.set_max_runs(3);
        for i in 0..8 {
            feed(&mut program, "A", &at(i, r#""limit": 100.0, "#));
        }
        let losses = program.losses();
        let dropped = losses.runs_dropped + losses.runs_evicted;
        let mut restored = restored_from(&program, &vpl);
        restored.set_max_runs(3);
        let b = at(30, r#""price": 1000.0, "k": 1, "#);
        let never_stopped = matches_and_counts(&mut program, "B", &b);
        let after_restore = matches_and_counts(&mut restored, "B", &b);
        if dropped != 5 || never_stopped != (3, (1, 0, 0)) || after_restore != never_stopped {
            wrong.push(format!(
                "partition {partition:?}: {dropped} dropped, {never_stopped:?}, \
                 restored {after_restore:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Eight runs, then Bs below every bound, without `k` and above every
/// bound, under budgets that cut the map, which the step reads before any
/// run, or a run's comparison: a program restored from a snapshot gives
/// what the program that never stopped gives, the same matches in the
/// same order and the same counts.
#[test]
fn a_restore_under_a_budget_that_cuts_a_part_read_once_per_event_gives_what_the_program_gives() {
    let mut differences = Vec::new();
    for partition in PARTITIONS {
        let vpl = map_of_the_event(partition);
        for steps in 1..=16 {
            let mut program = compile(&vpl);
            for i in 0..8 {
                feed(&mut program, "A", &at(i, r#""limit": 100.0, "#));
            }
            let events: Vec<(&str, String)> = [
                r#""price": 1.0, "k": 1, "#,
                r#""price": 1000.0, "#,
                r#""price": 1000.0, "k": 1, "#,
            ]
            .iter()
            .enumerate()
            .map(|(i, fields)| ("B", at(30 + i as u32, fields)))
            .collect();
            let last = ("B", at(40, r#""price": 1000.0, "k": 1, "#));
            if let Some(difference) = first_difference(
                program,
                &vpl,
                EvalBudget::new(steps, 1 << 20),
                &events,
                last,
            ) {
                differences.push(format!(
                    "{steps} steps, partition {partition:?}: {difference}"
                ));
            }
        }
    }
    assert!(differences.is_empty(), "{differences:#?}");
}

/// An event stamped past a run's `within` counts nothing for it, though the
/// run is still held: a pattern that ends on an absence holds its run until a
/// clock moves past its deadline.
#[test]
fn a_run_that_is_over_counts_no_event_without_a_value() {
    for end in ["", "    -> NOT Alarm\n"] {
        let vpl = format!(
            "event Alarm:\n    user: str\nevent Net:\n    user: str\n\
             event Proc:\n    user: str\n    v: int\n\
             pattern P =\n    Net as a\n    \
             -> Proc where (user == a.user and v <= 4) as b\n{end}    within 5m\n\
             stream S = P\n    .emit(user: a.user)\n"
        );
        // From eight on, the runs are found by their user.
        for held in [1, 8] {
            let last = 300 + held - 1;
            for (secs, counted) in [(last, 1), (last + 1, 0), (3599, 0)] {
                let mut program = compile(&vpl);
                for i in 0..held {
                    feed(&mut program, "Net", &at(i, &format!(r#""user": "u{i}", "#)));
                }
                for i in 0..2 {
                    feed(
                        &mut program,
                        "Proc",
                        &at(held + i, r#""user": "u0", "v": 9, "#),
                    );
                }
                let (_, without_value, _) = counts(&mut program, "Proc", &at(secs, ""));
                assert_eq!(without_value, counted, "{held} runs, {secs} s\n{vpl}");
            }
        }
    }
}

/// The snapshot holds a run that is over too, and the program restored from it
/// counts what the program that never stopped counts.
#[test]
fn a_restore_with_a_run_that_is_over_counts_what_the_program_counts() {
    let vpl = "event A:\n    v: int\nevent D:\n    v: int\nevent E:\n    v: int\n\
               pattern P =\n    E as x\n    -> NOT A where v > 0\n    \
               -> all E where v > u.v as u\n    within 13s\n\
               stream S = P\n    .not(D)\n    .emit(x: x.v)\n";
    let mut program = compile(vpl);
    feed(&mut program, "E", &at(15, ""));
    feed(&mut program, "D", &at(57, ""));
    let mut restored = restored_from(&program, vpl);
    for program in [&mut program, &mut restored] {
        assert_eq!(counts(program, "A", &at(60, "")), (0, 0, 0));
    }
}
