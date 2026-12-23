//! What a step's condition counts with sase's predicate index forced on and
//! forced off, partitioned or not, its expressions evaluated by the
//! runtime's evaluator as in a compiled program: the values it leaves out
//! (`values_left_out`) and the events it cannot judge
//! (`total_events_without_value`) are the same either way. The parts that
//! read the event alone are read once per event, before any run.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use rustc_hash::FxHashMap;
use varpulis_core::ast::{Arg, BinOp, Expr, UnaryOp};
use varpulis_core::{Event, Value};
use varpulis_runtime::engine::evaluator::{values_left_out, RuntimeExprEvaluator};
use varpulis_runtime::sase::{
    CompareOp, ExprEvaluator, Predicate, SaseEngine, SasePattern, SharedEvent,
};

fn and(left: Predicate, right: Predicate) -> Predicate {
    Predicate::And(Box::new(left), Box::new(right))
}

/// `field op a.captured`
fn cref(field: &str, op: CompareOp, captured: &str) -> Predicate {
    Predicate::CompareRef {
        field: field.into(),
        op,
        ref_alias: "a".into(),
        ref_field: captured.into(),
    }
}

/// `len({"gone": missing, "kept": k}) == 1`: the map leaves `gone` out each
/// time it is evaluated, and the comparison holds. It reads the event
/// alone.
fn map_leaves_one_out() -> Predicate {
    map_keeping(Expr::Ident("k".into()))
}

/// `len({"gone": missing, "kept": a.limit}) == 1`: as
/// [`map_leaves_one_out`], reading the A.
fn map_of_a_leaves_one_out() -> Predicate {
    map_keeping(Expr::Member {
        expr: Box::new(Expr::Ident("a".into())),
        member: "limit".into(),
    })
}

/// `len({"gone": missing, "kept": kept}) == 1`.
fn map_keeping(kept: Expr) -> Predicate {
    let map = Expr::Map(vec![
        ("gone".into(), Expr::Ident("missing".into())),
        ("kept".into(), kept),
    ]);
    Predicate::Expr(Box::new(Expr::Binary {
        op: BinOp::Eq,
        left: Box::new(Expr::Call {
            func: Box::new(Expr::Ident("len".into())),
            args: vec![Arg::Positional(map)],
        }),
        right: Box::new(Expr::Int(1)),
    }))
}

/// `missing > 0.0`, without a value for any event. It reads the event
/// alone.
fn without_value() -> Predicate {
    Predicate::Compare {
        field: "missing".into(),
        op: CompareOp::Gt,
        value: Value::Float(0.0),
    }
}

/// `a.missing > 0.0`, without a value for any run.
fn without_value_in_a() -> Predicate {
    Predicate::Expr(Box::new(Expr::Binary {
        op: BinOp::Gt,
        left: Box::new(Expr::Member {
            expr: Box::new(Expr::Ident("a".into())),
            member: "missing".into(),
        }),
        right: Box::new(Expr::Float(0.0)),
    }))
}

/// The step names a stream that lets the events through whose `kind` is
/// `"big"`.
fn stream_where() -> Predicate {
    Predicate::LetThrough(0)
}

/// The runtime's evaluator, with that stream.
struct WithStream;

impl ExprEvaluator for WithStream {
    fn eval(
        &self,
        expr: &Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> Option<Value> {
        RuntimeExprEvaluator.eval(expr, event, captured)
    }

    fn verdict(
        &self,
        expr: &Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> (bool, bool) {
        RuntimeExprEvaluator.verdict(expr, event, captured)
    }

    fn eval_uncounted(
        &self,
        expr: &Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> Option<Value> {
        RuntimeExprEvaluator.eval_uncounted(expr, event, captured)
    }

    fn lets_through(&self, _: usize, event: &Event) -> bool {
        event.get("kind") == Some(&Value::Str("big".into()))
    }

    fn indexable_comparisons(&self) -> bool {
        RuntimeExprEvaluator.indexable_comparisons()
    }

    fn reads_only_events(&self, expr: &Expr) -> bool {
        RuntimeExprEvaluator.reads_only_events(expr)
    }
}

/// `A as a -> B where condition as b`
fn pattern(condition: Predicate) -> SasePattern {
    SasePattern::Seq(vec![
        SasePattern::Event {
            event_type: "A".into(),
            predicate: None,
            alias: Some("a".into()),
        },
        SasePattern::Event {
            event_type: "B".into(),
            predicate: Some(condition),
            alias: Some("b".into()),
        },
    ])
}

fn engine(pattern: &SasePattern, index: bool, partitioned: bool) -> SaseEngine {
    let mut engine = SaseEngine::new(pattern.clone())
        .with_event_time()
        .with_predicate_index(index);
    if partitioned {
        engine = engine.with_partition_by("part".into());
    }
    engine.set_evaluator(Arc::new(WithStream));
    engine
}

/// An event of `event_type` at `secs` past 09:00, in partition 1.
fn event(event_type: &str, secs: i64, fields: &[(&str, Value)]) -> Event {
    let mut event = Event::new(event_type).with_field("part", Value::Int(1));
    for (name, value) in fields {
        event = event.with_field(*name, value.clone());
    }
    event.timestamp =
        DateTime::<Utc>::from_timestamp(1_764_579_600, 0).expect("valid") + Duration::seconds(secs);
    event
}

struct Case {
    name: &'static str,
    condition: Predicate,
    /// The runs, opened at these seconds.
    opened: &'static [i64],
    /// The fields of the `A` opened at a second.
    a: fn(i64) -> Vec<(&'static str, Value)>,
    b: Event,
    /// What the B adds to (`values_left_out`, `total_events_without_value`).
    counts: (u64, u64),
    /// Whether the index files the runs.
    filed: bool,
}

fn limit_100(_: i64) -> Vec<(&'static str, Value)> {
    vec![("limit", Value::Float(100.0))]
}

fn cases() -> Vec<Case> {
    let map_then_limit = || and(map_leaves_one_out(), cref("price", CompareOp::Gt, "limit"));
    let map_of_a_then_limit = || {
        and(
            map_of_a_leaves_one_out(),
            cref("price", CompareOp::Gt, "limit"),
        )
    };
    let without_value_then_limit = || and(without_value(), cref("price", CompareOp::Gt, "limit"));
    let without_value_in_a_then_limit =
        || and(without_value_in_a(), cref("price", CompareOp::Gt, "limit"));
    let limit_then_id = || {
        and(
            cref("price", CompareOp::Gt, "limit"),
            cref("id", CompareOp::Eq, "id"),
        )
    };
    let limit_and_id = |secs: i64| vec![("limit", Value::Float(100.0)), ("id", Value::Int(secs))];
    let b = |fields: &[(&str, Value)]| event("B", 30, fields);
    vec![
        Case {
            name: "a map of the event, before a comparison that fails",
            condition: map_then_limit(),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("price", Value::Float(1.0)), ("k", Value::Int(1))]),
            counts: (1, 0),
            filed: true,
        },
        Case {
            name: "a map of the event, before a comparison that holds",
            condition: map_then_limit(),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("price", Value::Float(1000.0)), ("k", Value::Int(1))]),
            counts: (1, 0),
            filed: true,
        },
        Case {
            name: "a map of the A, after a comparison that fails",
            condition: map_of_a_then_limit(),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("price", Value::Float(1.0))]),
            counts: (0, 0),
            filed: true,
        },
        Case {
            name: "a map of the A, after a comparison that holds",
            condition: map_of_a_then_limit(),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("price", Value::Float(1000.0))]),
            counts: (3, 0),
            filed: true,
        },
        Case {
            name: "no value in a part of the event, before a comparison that fails",
            condition: without_value_then_limit(),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("price", Value::Float(1.0))]),
            counts: (0, 1),
            filed: true,
        },
        Case {
            name: "no value in a part of the event, before a comparison that holds",
            condition: without_value_then_limit(),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("price", Value::Float(1000.0))]),
            counts: (0, 1),
            filed: true,
        },
        Case {
            name: "no value in a part of the A, after a comparison that fails",
            condition: without_value_in_a_then_limit(),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("price", Value::Float(1.0))]),
            counts: (0, 0),
            filed: true,
        },
        Case {
            name: "no value in a part of the A, after a comparison that holds",
            condition: without_value_in_a_then_limit(),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("price", Value::Float(1000.0))]),
            counts: (0, 1),
            filed: true,
        },
        Case {
            name: "no price, an id no run holds",
            condition: limit_then_id(),
            opened: &[0, 1, 2],
            a: limit_and_id,
            b: b(&[("id", Value::Int(999))]),
            counts: (0, 0),
            filed: true,
        },
        Case {
            name: "no price, the id of a run",
            condition: limit_then_id(),
            opened: &[0, 1, 2],
            a: limit_and_id,
            b: b(&[("id", Value::Int(1))]),
            counts: (0, 1),
            filed: true,
        },
        Case {
            name: "a string against runs filed under numbers",
            condition: cref("price", CompareOp::Gt, "limit"),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("price", Value::Str("high".into()))]),
            counts: (0, 1),
            filed: true,
        },
        Case {
            name: "a run without a value for a comparison",
            condition: and(
                and(
                    cref("price", CompareOp::Gt, "limit"),
                    cref("qty", CompareOp::Gt, "min_qty"),
                ),
                cref("price", CompareOp::Lt, "cap"),
            ),
            opened: &[0, 1, 2],
            a: |_| vec![("limit", Value::Float(0.0)), ("cap", Value::Float(10.0))],
            b: b(&[("price", Value::Float(50.0)), ("qty", Value::Int(1))]),
            counts: (0, 1),
            filed: false,
        },
        Case {
            name: "an event without a field the index does not file by",
            condition: and(
                and(
                    cref("price", CompareOp::Gt, "limit"),
                    cref("qty", CompareOp::Gt, "min"),
                ),
                cref("qty", CompareOp::Lt, "max"),
            ),
            opened: &[0, 1, 2],
            a: |_| {
                vec![
                    ("limit", Value::Float(0.0)),
                    ("min", Value::Int(10)),
                    ("max", Value::Int(20)),
                ]
            },
            b: b(&[("qty", Value::Int(1))]),
            counts: (0, 1),
            filed: true,
        },
        Case {
            name: "an event the stream's where rejects, without price",
            condition: and(stream_where(), cref("price", CompareOp::Gt, "limit")),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[("kind", Value::Str("small".into()))]),
            counts: (0, 0),
            filed: true,
        },
        Case {
            name: "an event the stream's where passes, its price a string",
            condition: and(stream_where(), cref("price", CompareOp::Gt, "limit")),
            opened: &[0, 1, 2],
            a: limit_100,
            b: b(&[
                ("kind", Value::Str("big".into())),
                ("price", Value::Str("high".into())),
            ]),
            counts: (0, 1),
            filed: true,
        },
        Case {
            // Stamped 09:00:05, before every run but the first: the others
            // hide it.
            name: "an event without the field of an equality",
            condition: cref("id", CompareOp::Eq, "id"),
            opened: &[0, 10, 11, 12, 13, 14, 15, 16],
            a: |secs| vec![("id", Value::Int(secs))],
            b: event("B", 5, &[]),
            counts: (0, 1),
            filed: true,
        },
    ]
}

#[test]
fn a_step_condition_counts_the_same_with_the_index_forced_on_and_off() {
    let mut wrong = Vec::new();
    for case in cases() {
        let pattern = pattern(case.condition.clone());
        for partitioned in [false, true] {
            for index in [true, false] {
                let mut engine = engine(&pattern, index, partitioned);
                for &secs in case.opened {
                    engine.process(&event("A", secs, &(case.a)(secs)));
                }
                let filed = engine.parked_run_count() > 0;
                let left_out = values_left_out();
                let judged = engine.total_events_without_value;
                engine.process(&case.b);
                let counts = (
                    values_left_out() - left_out,
                    engine.total_events_without_value - judged,
                );
                if counts != case.counts || filed != (index && case.filed) {
                    wrong.push(format!(
                        "{} (index {index}, partitioned {partitioned}): counts {counts:?}, \
                         filed {filed}; expected {:?}, filed {}",
                        case.name,
                        case.counts,
                        index && case.filed
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// `price op a.limit * -factor`, the factor written with its minus sign.
fn times_negative(op: BinOp, factor: Expr) -> Predicate {
    Predicate::Expr(Box::new(Expr::Binary {
        op,
        left: Box::new(Expr::Ident("price".into())),
        right: Box::new(Expr::Binary {
            op: BinOp::Mul,
            left: Box::new(Expr::Member {
                expr: Box::new(Expr::Ident("a".into())),
                member: "limit".into(),
            }),
            right: Box::new(Expr::Unary {
                op: UnaryOp::Neg,
                expr: Box::new(factor),
            }),
        }),
    }))
}

/// `map and price op a.limit * -factor`, for runs whose limits are 1, 2
/// and 3, so that `a.limit * -factor` is `-factor`, `-2 * factor` and
/// `-3 * factor`, the map reading the A. A number with a minus sign is a
/// number: the step reads the comparison before the map, and the index
/// files the runs by it. A B that no run's comparison passes reads no map;
/// one that some pass is taken by those runs alone, each reading the map
/// once.
#[test]
fn a_comparison_with_a_negative_number_counts_the_same_with_the_index_forced_on_and_off() {
    let ints = (
        Expr::Int(2),
        (|i: i64| Value::Int(i)) as fn(i64) -> Value,
        Value::Int(-4),
    );
    let floats = (
        Expr::Float(1.5),
        (|i: i64| Value::Float(i as f64)) as fn(i64) -> Value,
        Value::Float(-3.0),
    );
    // How many runs a B priced at the second run's bound passes, and a
    // price no run passes.
    let ops = [
        (BinOp::Eq, 1, 100),
        (BinOp::Lt, 1, 100),
        (BinOp::Le, 2, 100),
        (BinOp::Gt, 1, -100),
        (BinOp::Ge, 2, -100),
    ];
    let mut wrong = Vec::new();
    for (factor, number, price) in [ints, floats] {
        for &(op, passed, away) in &ops {
            let pattern = pattern(and(
                map_of_a_leaves_one_out(),
                times_negative(op, factor.clone()),
            ));
            for partitioned in [false, true] {
                for index in [true, false] {
                    for (b_price, expected) in [(number(away), 0), (price.clone(), passed)] {
                        let mut engine = engine(&pattern, index, partitioned);
                        for secs in 0..3 {
                            engine.process(&event("A", secs, &[("limit", number(secs + 1))]));
                        }
                        let filed = engine.parked_run_count() > 0;
                        let left_out = values_left_out();
                        let judged = engine.total_events_without_value;
                        let b = event("B", 30, &[("price", b_price.clone()), ("k", Value::Int(1))]);
                        let matches = engine.process(&b).len();
                        let counts = (
                            values_left_out() - left_out,
                            engine.total_events_without_value - judged,
                        );
                        if counts != (expected, 0) || matches != expected as usize || filed != index
                        {
                            wrong.push(format!(
                                "{op:?} {factor:?}, B price {b_price:?} (index {index}, \
                                 partitioned {partitioned}): counts {counts:?}, {matches} \
                                 matches, filed {filed}; expected ({expected}, 0), {expected} \
                                 matches, filed {index}"
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The map reads the event alone: the step reads it once per event, before
/// any run, and it leaves `gone` out once for a B below every run's bound
/// and for one above, with one run waiting, seven or eight, the index
/// forced on and off, partitioned or not.
#[test]
fn a_part_that_reads_the_event_alone_counts_once_per_event_with_the_index_forced_on_and_off() {
    let pattern = pattern(and(
        map_leaves_one_out(),
        cref("price", CompareOp::Gt, "limit"),
    ));
    let mut wrong = Vec::new();
    for runs in [1, 7, 8] {
        for partitioned in [false, true] {
            for index in [true, false] {
                for price in [1.0, 1000.0] {
                    let mut engine = engine(&pattern, index, partitioned);
                    for secs in 0..runs {
                        engine.process(&event("A", secs, &limit_100(secs)));
                    }
                    let filed = engine.parked_run_count() > 0;
                    let left_out = values_left_out();
                    let judged = engine.total_events_without_value;
                    let b = event(
                        "B",
                        30,
                        &[("price", Value::Float(price)), ("k", Value::Int(1))],
                    );
                    let matches = engine.process(&b).len();
                    let counts = (
                        values_left_out() - left_out,
                        engine.total_events_without_value - judged,
                    );
                    let expected_matches = if price > 100.0 { runs as usize } else { 0 };
                    // A partition builds its index at its next event: the
                    // run that opened it is filed at the second.
                    let expected_filed = index && !(partitioned && runs == 1);
                    if counts != (1, 0) || matches != expected_matches || filed != expected_filed {
                        wrong.push(format!(
                            "{runs} runs, price {price} (index {index}, partitioned \
                             {partitioned}): counts {counts:?}, {matches} matches, filed \
                             {filed}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// An evaluator with a function of its own, `rate`, which holds, and the
/// runtime's evaluator for every other expression. It does not say which
/// expressions read nothing but events
/// (`ExprEvaluator::reads_only_events`), so each run reads every one.
#[derive(Default)]
struct HostFunctions {
    calls: AtomicUsize,
}

impl ExprEvaluator for HostFunctions {
    fn eval(
        &self,
        expr: &Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> Option<Value> {
        if let Expr::Call { func, .. } = expr {
            if matches!(func.as_ref(), Expr::Ident(name) if name == "rate") {
                self.calls.fetch_add(1, Ordering::Relaxed);
                return Some(Value::Bool(true));
            }
        }
        RuntimeExprEvaluator.eval(expr, event, captured)
    }

    fn indexable_comparisons(&self) -> bool {
        true
    }
}

/// `rate(price) and price > a.limit`, with three runs: `rate` is called by
/// each run whose comparison holds, for a B above every bound, and by none
/// for a B below, the index forced on and off, partitioned or not.
#[test]
fn a_part_that_calls_a_function_of_the_host_is_read_by_each_run() {
    let rate = Predicate::Expr(Box::new(Expr::Call {
        func: Box::new(Expr::Ident("rate".into())),
        args: vec![Arg::Positional(Expr::Ident("price".into()))],
    }));
    let pattern = pattern(and(rate, cref("price", CompareOp::Gt, "limit")));
    let mut wrong = Vec::new();
    for partitioned in [false, true] {
        for index in [true, false] {
            for (price, calls) in [(1.0, 0), (1000.0, 3)] {
                let host = Arc::new(HostFunctions::default());
                let mut engine = SaseEngine::new(pattern.clone())
                    .with_event_time()
                    .with_predicate_index(index);
                if partitioned {
                    engine = engine.with_partition_by("part".into());
                }
                engine.set_evaluator(host.clone());
                for secs in 0..3 {
                    engine.process(&event("A", secs, &limit_100(secs)));
                }
                engine.process(&event("B", 30, &[("price", Value::Float(price))]));
                let called = host.calls.load(Ordering::Relaxed);
                if called != calls {
                    wrong.push(format!(
                        "price {price} (index {index}, partitioned {partitioned}): \
                         {called} calls, expected {calls}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
