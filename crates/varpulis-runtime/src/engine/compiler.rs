//! Compilation functions for the Varpulis engine
//!
//! This module contains functions for converting VPL AST elements into
//! runtime structures (aggregators, SASE+ patterns, sequence filters).

use std::time::Duration;

use tracing::warn;
use varpulis_core::ast::{Expr, FollowedByClause, StreamSource, UntilClause};
use varpulis_core::event::every_event_has;

use crate::aggregation::{
    AggBinOp, Avg, Count, CountDistinct, EmaOver, ExprAggregate, First, Last, Max, Median, Min,
    Percentile, StdDev, Sum, P50, P95, P99,
};
use crate::sase::{CompareOp, Predicate, SasePattern, UNNAMED_CLOSURE};
use crate::sequence::SequenceContext;

/// The functions a program declares, which an aggregate's expression may
/// call (H38).
pub type Functions = std::sync::Arc<rustc_hash::FxHashMap<String, super::UserFunction>>;

/// Compile an aggregate expression into an AggregateFunc, with no user
/// function: `compile_aggregate` gives it the program's.
pub fn compile_agg_expr(
    expr: &varpulis_core::ast::Expr,
) -> Option<(Box<dyn crate::aggregation::AggregateFunc>, Option<String>)> {
    compile_agg_expr_in(expr, &Functions::default(), SequenceContext::empty())
}

/// [`compile_agg_expr`], where an expression evaluated per event,
/// `max(sq(x))`, calls the program's `functions`, in the `context` of its
/// stream.
fn compile_agg_expr_in(
    expr: &varpulis_core::ast::Expr,
    functions: &Functions,
    context: &SequenceContext<'static>,
) -> Option<(Box<dyn crate::aggregation::AggregateFunc>, Option<String>)> {
    use varpulis_core::ast::{Arg, BinOp, Expr, UnaryOp};

    match expr.literal() {
        // A literal: `pipeline_id: "device-stats"`, the `8` of
        // `(max(x) - min(x)) * 8`, the `-1` of `sum(x) * -1`.
        Expr::Int(_) | Expr::Float(_) | Expr::Str(_) | Expr::Bool(_) | Expr::Null => {
            let value = expr_to_value(expr).unwrap_or(varpulis_core::Value::Null);
            Some((Box::new(crate::aggregation::ConstantAggregate(value)), None))
        }
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: inner,
        } => match inner.as_ref() {
            Expr::Int(n) => Some((
                Box::new(crate::aggregation::ConstantAggregate(
                    varpulis_core::Value::Int(n.checked_neg()?),
                )),
                None,
            )),
            Expr::Float(f) => Some((
                Box::new(crate::aggregation::ConstantAggregate(
                    varpulis_core::Value::Float(-*f),
                )),
                None,
            )),
            _ => {
                warn!("Unsupported aggregate expression: {:?}", expr);
                None
            }
        },

        // Simple function call: func(field) or func(field, param)
        Expr::Call { func, args } => {
            let func_name = match func.as_ref() {
                Expr::Ident(s) => s.clone(),
                _ => return None,
            };

            // Handle count(distinct(field)) pattern
            if func_name == "count" {
                if let Some(Arg::Positional(Expr::Call {
                    func: inner_func,
                    args: inner_args,
                })) = args.first()
                {
                    if let Expr::Ident(inner_name) = inner_func.as_ref() {
                        if inner_name == "distinct" {
                            // One value per event: a field, or an expression
                            // (`count(distinct(x + 1))`), which was counted as
                            // a field named "value" and gave 0.
                            if args.len() != 1 {
                                return None;
                            }
                            return match inner_args.as_slice() {
                                // The event's time and its type are no
                                // fields: the evaluator reads them.
                                [Arg::Positional(Expr::Ident(s))] if !every_event_has(s) => {
                                    Some((Box::new(CountDistinct), Some(s.clone())))
                                }
                                [Arg::Positional(e)] => Some((
                                    Box::new(
                                        crate::aggregation::ProjectedAggregate::new(
                                            Box::new(CountDistinct),
                                            e.clone(),
                                        )
                                        .with_functions(std::sync::Arc::clone(functions))
                                        .within(context),
                                    ),
                                    None,
                                )),
                                _ => None,
                            };
                        }
                    }
                }
            }

            let field = args.first().and_then(|a| match a {
                Arg::Positional(Expr::Ident(s)) => Some(s.clone()),
                _ => None,
            });

            // An argument that is not a bare identifier is a per-event
            // *expression* — `sum(price * quantity)`, `avg(bytes_in + bytes_out)`,
            // `max(x * 1.1)`, `sum(t.amount)`. Until this branch existed, `field`
            // came out `None` and `aggregation.rs` fell back to a field literally
            // named `"value"`, so those aggregates silently returned 0.0.
            //
            // `count(distinct(x))` is handled above; anything else with a
            // first positional argument that is not an identifier gets
            // wrapped in a `ProjectedAggregate`, `count(x > 3)` included: it
            // counts the events in which the expression has a value.
            let projection: Option<varpulis_core::ast::Expr> = match args.first() {
                // The event's time and its type are no fields: the evaluator
                // reads them.
                Some(Arg::Positional(e @ Expr::Ident(name))) if every_event_has(name) => {
                    Some(e.clone())
                }
                Some(Arg::Positional(Expr::Ident(_))) | None => None,
                Some(Arg::Positional(e)) => Some(e.clone()),
                Some(Arg::Named(_, _)) => None,
            };

            // The arguments each function reads, and no other: a second
            // argument that is not the expected literal (`ema(x, 2.0)`,
            // `percentile(x, 95)`), or one too many, compiles to nothing.
            if args.iter().any(|a| matches!(a, Arg::Named(..))) {
                return None;
            }
            let second = match (func_name.as_str(), args.as_slice()) {
                ("ema" | "percentile", [_, Arg::Positional(e)]) => Some(e),
                ("ema" | "percentile", _) => return None,
                ("count", [] | [_]) => None,
                (_, [_]) => None,
                _ => return None,
            };
            // `ema(x, N)`: a period of N events, a whole number above zero
            // (`2.0` is 2).
            let number = varpulis_core::validate::args::number;
            let period = second
                .and_then(number)
                .filter(|n| *n >= 1.0 && n.fract() == 0.0);
            // `percentile(x, q)`: q between 0 and 1 (windows-aggregations.md).
            let quantile = second.and_then(number).filter(|q| (0.0..=1.0).contains(q));

            let agg_func: Box<dyn crate::aggregation::AggregateFunc> = match func_name.as_str() {
                "count" if args.is_empty() => Box::new(Count),
                // `count(x)` counts the events in which `x` has a value
                // (SQL's `COUNT(x)`); it counted every event.
                "count" => Box::new(crate::aggregation::CountValues),
                "sum" => Box::new(Sum),
                "avg" => Box::new(Avg),
                "min" => Box::new(Min),
                "max" => Box::new(Max),
                "last" => Box::new(Last),
                "first" => Box::new(First),
                "stddev" => Box::new(StdDev),
                "ema" => Box::new(EmaOver(period?)),
                "count_distinct" => Box::new(CountDistinct),
                "median" => Box::new(Median),
                "p50" => Box::new(P50),
                "p95" => Box::new(P95),
                "p99" => Box::new(P99),
                "percentile" => Box::new(Percentile::new(quantile?)),
                other => {
                    // Fallback: check UdfRegistry for custom aggregate UDFs
                    // (checked by compile_aggregate; standard path logs warning)
                    warn!("Unknown aggregation function: {}", other);
                    return None;
                }
            };

            match projection {
                Some(expr) => Some((
                    Box::new(
                        crate::aggregation::ProjectedAggregate::new(agg_func, expr)
                            .with_functions(std::sync::Arc::clone(functions))
                            .within(context),
                    ),
                    None,
                )),
                None => Some((agg_func, field)),
            }
        }

        // Binary expression: left op right (e.g., last(x) - ema(x, 9))
        Expr::Binary { op, left, right } => {
            let agg_op = match op {
                BinOp::Add => AggBinOp::Add,
                BinOp::Sub => AggBinOp::Sub,
                BinOp::Mul => AggBinOp::Mul,
                BinOp::Div => AggBinOp::Div,
                _ => {
                    warn!("Unsupported binary operator in aggregate: {:?}", op);
                    return None;
                }
            };
            // Arithmetic is on numbers: a string, a bool or null there
            // would give a field without a value.
            if [left, right]
                .iter()
                .any(|e| matches!(e.literal(), Expr::Str(_) | Expr::Bool(_) | Expr::Null))
            {
                warn!(
                    "A literal that is not a number in aggregate arithmetic: {:?}",
                    expr
                );
                return None;
            }

            let (left_func, left_field) = compile_agg_expr_in(left, functions, context)?;
            let (right_func, right_field) = compile_agg_expr_in(right, functions, context)?;

            let expr_agg =
                ExprAggregate::new(left_func, left_field, agg_op, right_func, right_field);

            Some((Box::new(expr_agg), None))
        }

        _ => {
            warn!("Unsupported aggregate expression: {:?}", expr);
            None
        }
    }
}

/// The aggregate `expr` writes and the field it reads: a built-in one, else
/// one of `udf_registry`'s. An expression evaluated per event calls the
/// program's `functions`, in the `context` of its stream.
pub(super) fn compile_aggregate(
    expr: &varpulis_core::ast::Expr,
    udf_registry: &crate::udf::UdfRegistry,
    functions: &Functions,
    context: &SequenceContext<'static>,
) -> Option<(Box<dyn crate::aggregation::AggregateFunc>, Option<String>)> {
    // Try built-in first
    if let Some(result) = compile_agg_expr_in(expr, functions, context) {
        return Some(result);
    }

    // Fallback: check UDF registry for custom aggregate
    use varpulis_core::ast::{Arg, Expr};
    if let Expr::Call { func, args } = expr {
        if let Expr::Ident(func_name) = func.as_ref() {
            if let Some(agg_udf) = udf_registry.get_aggregate(func_name) {
                let field = args.first().and_then(|a| match a {
                    Arg::Positional(Expr::Ident(s)) => Some(s.clone()),
                    _ => None,
                });

                let adapter = UdfAggregateAdapter {
                    udf: agg_udf.clone(),
                };
                return Some((Box::new(adapter), field));
            }
        }
    }

    None
}

/// Adapter that wraps a UDF [`Accumulator`](crate::udf::Accumulator) as an [`AggregateFunc`](crate::aggregation::AggregateFunc).
struct UdfAggregateAdapter {
    udf: std::sync::Arc<dyn crate::udf::AggregateUDF>,
}

impl crate::aggregation::AggregateFunc for UdfAggregateAdapter {
    fn name(&self) -> &'static str {
        "udf_aggregate"
    }

    fn apply(&self, events: &[crate::event::Event], field: Option<&str>) -> varpulis_core::Value {
        let mut acc = self.udf.init();
        let field_name = field.unwrap_or("value");
        for event in events {
            if let Some(val) = event.read(field_name) {
                acc.update(&val);
            }
        }
        acc.finish()
    }
}

// =============================================================================
// SASE+ Pattern Compilation
// =============================================================================

/// Information about a derived stream for pattern compilation
#[derive(Debug, Clone)]
pub struct DerivedStreamInfo {
    /// The underlying event type (e.g., "Transaction")
    pub event_type: String,
    /// The number of the stream that lets its events through to the step
    /// ([`Predicate::LetThrough`]); `None` when each of them goes through.
    pub let_through: Option<usize>,
}

/// Stream resolver function type: given a stream name, returns derived stream info if found
pub type StreamResolver<'a> = &'a dyn Fn(&str) -> Option<DerivedStreamInfo>;

/// What the names in a pattern stand for.
#[derive(Clone, Copy)]
pub(crate) struct Names<'a> {
    /// Whether a condition reads an event of a step by this name.
    pub is_alias: &'a dyn Fn(&str) -> bool,
    /// What a step reads in place of a stream that only filters.
    pub streams: StreamResolver<'a>,
}

impl Names<'_> {
    /// The event type that a step or a `.not()` naming `name` reads, and its
    /// condition: that the stream `name` lets the event through, if it is one
    /// that only filters, then the step's own `where`.
    fn read(&self, name: &str, filter: Option<&Expr>) -> (String, Option<Predicate>) {
        let own = filter.map(|filter| step_condition(filter, self.is_alias));
        match (self.streams)(name) {
            Some(info) => {
                let through = info.let_through.map(Predicate::LetThrough);
                (info.event_type, both(through, own))
            }
            None => (name.to_string(), own),
        }
    }

    /// The event that ends a closure, `until`, which has no alias. Its condition reads the
    /// closure's last event by the closure's alias.
    fn end(&self, until: &UntilClause) -> SasePattern {
        self.event(&until.event_type, until.filter.as_ref(), None, None)
    }

    /// The event of a step that names `name`, with its own `where`, its trend
    /// if it is one, and its alias.
    fn event(
        &self,
        name: &str,
        filter: Option<&Expr>,
        trend: Option<&varpulis_core::ast::MonotonicOp>,
        alias: Option<&str>,
    ) -> SasePattern {
        let (event_type, predicate) = self.read(name, filter);
        // Monotonic operators generate self-referencing CompareRef predicates:
        //   .increasing(temp) as r → where temp > r.temp  (Kleene+)
        //   .decreasing(temp) as r → where temp < r.temp  (Kleene+)
        let trend = trend.map(|trend| monotonic_predicate(trend, alias));
        SasePattern::Event {
            event_type,
            predicate: both(predicate, trend),
            alias: alias.map(str::to_string),
        }
    }
}

/// `first` and `then`, in this order, or the one there is.
fn both(first: Option<Predicate>, then: Option<Predicate>) -> Option<Predicate> {
    match (first, then) {
        (Some(first), Some(then)) => Some(Predicate::And(Box::new(first), Box::new(then))),
        (first, then) => first.or(then),
    }
}

/// Compile a sequence source and operations into a SASE+ pattern with stream resolution
pub fn compile_to_sase_pattern_with_resolver(
    source: &StreamSource,
    followed_by_clauses: &[FollowedByClause],
    _negation_clauses: &[FollowedByClause],
    within_duration: Option<Duration>,
    stream_resolver: StreamResolver,
) -> Option<SasePattern> {
    let aliases = sequence_aliases(source, followed_by_clauses);
    let names = Names {
        is_alias: &|name| aliases.contains(&name),
        streams: stream_resolver,
    };
    compile_sequence(source, followed_by_clauses, within_duration, names)
}

/// [`compile_to_sase_pattern_with_resolver`], with what its names stand for.
pub(crate) fn compile_sequence(
    source: &StreamSource,
    followed_by_clauses: &[FollowedByClause],
    within_duration: Option<Duration>,
    names: Names<'_>,
) -> Option<SasePattern> {
    // The source, the first step, or all those of a `sequence()`.
    let mut steps: Vec<SasePattern> = match source {
        StreamSource::Sequence(decl) => decl
            .steps
            .iter()
            .map(|s| names.event(&s.event_type, s.filter.as_ref(), None, Some(&s.alias)))
            .collect(),
        StreamSource::Ident(name) => vec![names.event(name, None, None, None)],
        StreamSource::IdentWithAlias { name, alias } => {
            vec![names.event(name, None, None, Some(alias))]
        }
        StreamSource::IdentWithFilterAndAlias {
            name,
            filter,
            alias,
        } => vec![names.event(name, Some(filter), None, alias.as_deref())],
        StreamSource::AllWithAlias {
            name,
            alias,
            all_strict,
            until,
        } => {
            // match_all -> Kleene+
            let event = names.event(name, None, None, alias.as_deref());
            let end = until.as_deref().map(|until| names.end(until));
            vec![closure_of(event, (false, *all_strict), end)]
        }
        _ => return None,
    };

    // Add followed_by clauses
    for clause in followed_by_clauses {
        let event = names.event(
            &clause.event_type,
            clause.filter.as_ref(),
            clause.monotonic.as_ref(),
            clause.alias.as_deref(),
        );
        // Handle match_all (or monotonic which implies match_all)
        steps.push(if clause.match_all || clause.monotonic.is_some() {
            let end = clause.until.as_deref().map(|until| names.end(until));
            closure_of(event, (clause.strict, clause.all_strict), end)
        } else if clause.each {
            SasePattern::Each(Box::new(event))
        } else if clause.strict {
            SasePattern::Strict(Box::new(event))
        } else {
            event
        });
    }

    // Build the final pattern
    if steps.is_empty() {
        return None;
    }

    let pattern = if steps.len() == 1 {
        // Safe: we just checked steps is not empty
        steps.pop()?
    } else {
        SasePattern::Seq(steps)
    };

    // Apply within constraint if specified
    match within_duration {
        Some(duration) => Some(SasePattern::Within(Box::new(pattern), duration)),
        None => Some(pattern),
    }
}

/// The closure that takes `event`: `all B`. `strict` before it is said of its first event
/// (`strict all B`), and after its `all` of those past that one (`all strict B`). `end`: the
/// event that ends it (`all B until C`).
fn closure_of(
    event: SasePattern,
    (strict, all_strict): (bool, bool),
    end: Option<SasePattern>,
) -> SasePattern {
    let taken = if all_strict {
        SasePattern::Strict(Box::new(event))
    } else {
        event
    };
    let closure = SasePattern::KleenePlus(Box::new(taken));
    let closure = if strict {
        SasePattern::Strict(Box::new(closure))
    } else {
        closure
    };
    match end {
        Some(end) => SasePattern::Until(Box::new(closure), Box::new(end)),
        None => closure,
    }
}

/// `pattern` with `condition` added to its first step's, for an `all` first
/// step whose `.where()` the syntax tree has no place for
/// (`all A as a .where(x > 5) -> B`).
pub(crate) fn with_first_step_condition(pattern: SasePattern, condition: Predicate) -> SasePattern {
    match pattern {
        SasePattern::Within(inner, bound) => SasePattern::Within(
            Box::new(with_first_step_condition(*inner, condition)),
            bound,
        ),
        SasePattern::Seq(mut steps) => {
            if let Some(first) = steps.first_mut() {
                let step = std::mem::replace(first, SasePattern::Seq(Vec::new()));
                *first = with_first_step_condition(step, condition);
            }
            SasePattern::Seq(steps)
        }
        SasePattern::KleenePlus(inner) => {
            SasePattern::KleenePlus(Box::new(with_first_step_condition(*inner, condition)))
        }
        // `all A as a until C .where(x > 5) -> B`: the condition is the closure's.
        SasePattern::Until(closure, end) => SasePattern::Until(
            Box::new(with_first_step_condition(*closure, condition)),
            end,
        ),
        // `all strict A as a .where(x > 5) -> B`.
        SasePattern::Strict(inner) => {
            SasePattern::Strict(Box::new(with_first_step_condition(*inner, condition)))
        }
        SasePattern::Event {
            event_type,
            predicate,
            alias,
        } => SasePattern::Event {
            event_type,
            predicate: Some(match predicate {
                Some(earlier) => Predicate::And(Box::new(earlier), Box::new(condition)),
                None => condition,
            }),
            alias,
        },
        other => other,
    }
}

/// The names the steps of a sequence capture their events by, which a
/// step's condition may read them by.
pub(crate) fn sequence_aliases<'a>(
    source: &'a StreamSource,
    followed_by_clauses: &'a [FollowedByClause],
) -> Vec<&'a str> {
    let mut aliases: Vec<&str> = followed_by_clauses
        .iter()
        .filter_map(|c| c.alias.as_deref())
        .collect();
    match source {
        StreamSource::Sequence(decl) => aliases.extend(decl.steps.iter().map(|s| s.alias.as_str())),
        StreamSource::IdentWithAlias { alias, .. } => aliases.push(alias),
        StreamSource::IdentWithFilterAndAlias { alias, .. }
        | StreamSource::AllWithAlias { alias, .. } => aliases.extend(alias.as_deref()),
        _ => {}
    }
    aliases
}

/// The event type and the condition of a `.not(X where ...)` clause, read as
/// a step that names `X` is.
pub(crate) fn negation_condition(
    clause: &FollowedByClause,
    names: Names<'_>,
) -> (String, Option<Predicate>) {
    names.read(&clause.event_type, clause.filter.as_ref())
}

/// Convert a VPL expression to a SASE predicate.
///
/// Every expression converts: what the pattern engine cannot compare
/// itself stays an expression for the evaluator. A member access
/// `name.field` is read as a field of the event `name` captured; a
/// pattern's own compilation knows its aliases and reads any other `name`
/// as the event's own field, as a `.where()` does.
pub fn expr_to_sase_predicate(expr: &varpulis_core::ast::Expr) -> Option<Predicate> {
    Some(step_condition(expr, &|_| true))
}

/// A step's condition as the pattern engine holds it. It decides as the same
/// condition does in a `.where()`.
///
/// A comparison of a field with a literal, or with a field of an event a
/// step captured (`is_alias` says which names those are), becomes one the
/// engine makes itself, and the predicate index can file runs by; `and`,
/// `or` and `not` stay structural; anything else stays an expression for
/// the evaluator. Nothing is dropped.
///
/// A part that calls a function stays whole, as one expression, unless it
/// is an operand of the top-level `and`: a call cut past the call-depth
/// limit fails the whole expression it is in, which only the evaluator can
/// tell, and splitting it under an `or` or a `not` would let the other
/// operand decide instead. A comparison that the engine makes itself through
/// a list, a map or a long text may be cut too
/// ([`varpulis_sase::ExprEvaluator::compare`]): it does not hold then, nor
/// does its `not`, and an `or` goes by its other operand.
///
/// The validator reads a step's condition the same way on the syntax tree
/// (`condition_reads` in `varpulis_core::validate::session_reads`, E017);
/// `session_reads_agreement_tests` holds the two to one answer.
pub(crate) fn step_condition(
    expr: &varpulis_core::ast::Expr,
    is_alias: &dyn Fn(&str) -> bool,
) -> Predicate {
    use varpulis_core::ast::{BinOp, Expr};

    match expr {
        Expr::Binary {
            op: BinOp::And,
            left,
            right,
        } => Predicate::And(
            Box::new(step_condition(left, is_alias)),
            Box::new(step_condition(right, is_alias)),
        ),
        _ if expr.calls_a_function() => Predicate::Expr(Box::new(expr.clone())),
        _ => structural_condition(expr, is_alias),
    }
}

/// [`step_condition`] for an expression that calls no function.
fn structural_condition(
    expr: &varpulis_core::ast::Expr,
    is_alias: &dyn Fn(&str) -> bool,
) -> Predicate {
    use varpulis_core::ast::{BinOp, Expr, UnaryOp};

    let whole = || Predicate::Expr(Box::new(expr.clone()));
    match expr {
        Expr::Binary {
            op: op @ (BinOp::And | BinOp::Or),
            left,
            right,
        } => {
            let left = Box::new(structural_condition(left, is_alias));
            let right = Box::new(structural_condition(right, is_alias));
            if *op == BinOp::And {
                Predicate::And(left, right)
            } else {
                Predicate::Or(left, right)
            }
        }
        Expr::Binary { op, left, right } => {
            let compare_op = match op {
                BinOp::Eq => CompareOp::Eq,
                BinOp::NotEq => CompareOp::NotEq,
                BinOp::Lt => CompareOp::Lt,
                BinOp::Le => CompareOp::Le,
                BinOp::Gt => CompareOp::Gt,
                BinOp::Ge => CompareOp::Ge,
                _ => return whole(),
            };
            let Expr::Ident(field) = left.as_ref() else {
                return whole();
            };
            // The event's time and its type are no fields: only the
            // evaluator reads them.
            if every_event_has(field)
                || matches!(right.as_ref(), Expr::Member { member, .. } if every_event_has(member))
            {
                return whole();
            }
            // `order_id == order.id`: a field of the event against one of a
            // captured event.
            if let Expr::Member {
                expr: object,
                member,
            } = right.as_ref()
            {
                return match object.as_ref() {
                    Expr::Ident(alias) if is_alias(alias) && !member.is_empty() => {
                        Predicate::CompareRef {
                            field: field.clone(),
                            op: compare_op,
                            ref_alias: alias.clone(),
                            ref_field: member.clone(),
                        }
                    }
                    _ => whole(),
                };
            }
            match expr_to_value(right) {
                Some(value) => Predicate::Compare {
                    field: field.clone(),
                    op: compare_op,
                    value,
                },
                None => whole(),
            }
        }
        Expr::Unary {
            op: UnaryOp::Not,
            expr: inner,
        } => Predicate::Not(Box::new(structural_condition(inner, is_alias))),
        Expr::OfTimes {
            operation,
            declared: [None, None],
        } => structural_condition(operation, is_alias),
        Expr::OfTimes {
            operation,
            declared,
        } => match structural_condition(operation, is_alias) {
            comparison @ (Predicate::Compare { .. } | Predicate::CompareRef { .. }) => {
                Predicate::OfTimes {
                    comparison: Box::new(comparison),
                    declared: *declared,
                }
            }
            _ => whole(),
        },
        _ => whole(),
    }
}

/// Compile a `SasePatternExpr` (from a named `pattern` declaration) into a runtime `SasePattern`.
///
/// `None` when the expression holds a combination the engine does not run:
/// an `and` operand that is neither a single event nor an `or` of single
/// events (a sequence, `all`, `NOT`). The validator refuses those first
/// (E035), with the reason.
pub fn compile_sase_pattern_expr(
    expr: &varpulis_core::ast::SasePatternExpr,
    within: Option<Duration>,
) -> Option<SasePattern> {
    let items = expr.items();
    let names = Names {
        is_alias: &|name| items.iter().any(|item| item.alias.as_deref() == Some(name)),
        streams: &|_| None,
    };
    compile_named_pattern(expr, within, names)
}

/// [`compile_sase_pattern_expr`], with what its names stand for.
pub(crate) fn compile_named_pattern(
    expr: &varpulis_core::ast::SasePatternExpr,
    within: Option<Duration>,
    names: Names<'_>,
) -> Option<SasePattern> {
    let pattern = compile_sase_expr(expr, names)?;

    // Wrap with Within if specified
    if let Some(duration) = within {
        Some(SasePattern::Within(Box::new(pattern), duration))
    } else {
        Some(pattern)
    }
}

fn compile_sase_expr(
    expr: &varpulis_core::ast::SasePatternExpr,
    names: Names<'_>,
) -> Option<SasePattern> {
    use varpulis_core::ast::SasePatternExpr;

    match expr {
        SasePatternExpr::Seq(items) => {
            let mut steps: Vec<SasePattern> = items
                .iter()
                .map(|item| compile_sase_pattern_item(item, names))
                .collect();
            Some(if steps.len() == 1 {
                steps.remove(0)
            } else {
                SasePattern::Seq(steps)
            })
        }
        SasePatternExpr::FollowedBy(parts) => {
            let steps = parts
                .iter()
                .map(|part| compile_sase_expr(part, names))
                .collect::<Option<Vec<_>>>()?;
            Some(SasePattern::Seq(steps))
        }
        SasePatternExpr::Or(parts) => {
            let alternatives = parts
                .iter()
                .map(|part| compile_sase_expr(part, names))
                .collect::<Option<Vec<_>>>()?;
            or_of(alternatives)
        }
        SasePatternExpr::And(parts) => {
            // An `and` joins operands each of which is one event, or an
            // `or` of events: `(A or B) and C` waits for C and for either
            // of A and B, in one state.
            let operands = parts
                .iter()
                .map(|part| and_operand(part, names))
                .collect::<Option<Vec<_>>>()?;
            operands
                .into_iter()
                .rev()
                .reduce(|acc, e| SasePattern::And(Box::new(e), Box::new(acc)))
        }
    }
}

/// `a or b or c` as the engine's binary `Or`, leftmost first.
fn or_of(alternatives: Vec<SasePattern>) -> Option<SasePattern> {
    alternatives
        .into_iter()
        .rev()
        .reduce(|acc, alt| SasePattern::Or(Box::new(alt), Box::new(acc)))
}

/// One operand of an `and`: a single event, a nested `and`, or an `or` of
/// single events. `None` for anything else.
fn and_operand(
    part: &varpulis_core::ast::SasePatternExpr,
    names: Names<'_>,
) -> Option<SasePattern> {
    use varpulis_core::ast::SasePatternExpr;

    match part {
        SasePatternExpr::Seq(_) => single_event(part, names),
        SasePatternExpr::And(_) => compile_sase_expr(part, names),
        SasePatternExpr::Or(alternatives) => or_of(
            alternatives
                .iter()
                .map(|alt| single_event(alt, names))
                .collect::<Option<Vec<_>>>()?,
        ),
        SasePatternExpr::FollowedBy(_) => None,
    }
}

fn single_event(
    part: &varpulis_core::ast::SasePatternExpr,
    names: Names<'_>,
) -> Option<SasePattern> {
    use varpulis_core::ast::SasePatternExpr;

    match part {
        SasePatternExpr::Seq(items) => match items.as_slice() {
            [item]
                if item.kleene.is_none()
                    && !(item.each || item.strict)
                    && !item.event_type.starts_with('!') =>
            {
                Some(compile_sase_pattern_item(item, names))
            }
            _ => None,
        },
        // `((A or B) or C) and D`, should the parser ever leave it nested.
        SasePatternExpr::Or(alternatives) => or_of(
            alternatives
                .iter()
                .map(|alt| single_event(alt, names))
                .collect::<Option<Vec<_>>>()?,
        ),
        _ => None,
    }
}

/// The self-reference `.increasing(field)` or `.decreasing(field)` adds to
/// a closure taken as `alias`: `field > alias.field`, or `<`. A closure
/// written without an alias has a name of the engine's, which the automaton
/// puts there ([`UNNAMED_CLOSURE`]). The event's time and its type are no
/// fields: only the evaluator reads them, so they compile to an expression.
fn monotonic_predicate(mono: &varpulis_core::ast::MonotonicOp, alias: Option<&str>) -> Predicate {
    use varpulis_core::ast::{BinOp, Expr, MonotonicOp};
    let alias = alias.unwrap_or(UNNAMED_CLOSURE).to_string();
    let field = mono.field().to_string();
    let (op, bin_op) = if mono.rises() {
        (CompareOp::Gt, BinOp::Gt)
    } else {
        (CompareOp::Lt, BinOp::Lt)
    };
    if every_event_has(&field) {
        Predicate::Expr(Box::new(Expr::Binary {
            op: bin_op,
            left: Box::new(Expr::Ident(field.clone())),
            right: Box::new(Expr::Member {
                expr: Box::new(Expr::Ident(alias)),
                member: field,
            }),
        }))
    } else {
        let comparison = Predicate::CompareRef {
            field: field.clone(),
            op,
            ref_alias: alias,
            ref_field: field,
        };
        match mono {
            MonotonicOp::OfTimes { declared, .. } => Predicate::OfTimes {
                comparison: Box::new(comparison),
                declared: [Some(*declared); 2],
            },
            _ => comparison,
        }
    }
}

/// Compile a single `SasePatternItem` to a `SasePattern`, handling Kleene operators.
fn compile_sase_pattern_item(
    item: &varpulis_core::ast::SasePatternItem,
    names: Names<'_>,
) -> SasePattern {
    // The parser marks `-> NOT B` by prefixing the event type with `!`
    // (pest_parser.rs: `event_type = format!("!{event_type}")`). Reading that
    // marker is what turns the item into a negation; without it the `!` stayed
    // part of the name, so the state waited for an event type literally called
    // "!B", no event ever had it, and the pattern silently never completed.
    let negated = item.event_type.starts_with('!');
    let event_type = item
        .event_type
        .strip_prefix('!')
        .unwrap_or(&item.event_type);
    let base = names.event(
        event_type,
        item.filter.as_ref(),
        item.monotonic.as_ref(),
        item.alias.as_deref(),
    );

    if negated {
        // A negated item takes no Kleene operator — "not B, repeated" has no
        // meaning the engine could act on, and the grammar does not offer it.
        return SasePattern::Not(Box::new(base));
    }

    match &item.kleene {
        Some(varpulis_core::ast::KleeneOp::Plus) => {
            let end = item.until.as_deref().map(|until| names.end(until));
            closure_of(base, (item.strict, item.all_strict), end)
        }
        Some(varpulis_core::ast::KleeneOp::Star) => SasePattern::KleeneStar(Box::new(base)),
        Some(varpulis_core::ast::KleeneOp::Optional) => {
            // Optional is equivalent to Or(base, empty match) — use KleeneStar for now
            SasePattern::KleeneStar(Box::new(base))
        }
        None if item.each => SasePattern::Each(Box::new(base)),
        None if item.strict => SasePattern::Strict(Box::new(base)),
        None => base,
    }
}

/// Extract all event type names from a `SasePatternExpr`.
pub fn extract_event_types_from_pattern_expr(
    expr: &varpulis_core::ast::SasePatternExpr,
) -> Vec<String> {
    let mut types: Vec<String> = Vec::new();
    for item in expr.items() {
        // Strip the "!" prefix that NOT items use
        let name = item.event_type.trim_start_matches('!');
        let end = item.until.as_deref().map(|end| end.event_type.as_str());
        for name in [Some(name), end].into_iter().flatten() {
            if !types.iter().any(|t| t == name) {
                types.push(name.to_string());
            }
        }
    }
    types
}

/// Convert an AST expression to a Value (for predicates)
fn expr_to_value(expr: &varpulis_core::ast::Expr) -> Option<varpulis_core::Value> {
    use varpulis_core::ast::Expr;
    use varpulis_core::Value;

    match expr.literal() {
        Expr::Int(n) => Some(Value::Int(*n)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Str(s) => Some(s.clone().into()),
        Expr::Bool(b) => Some(Value::Bool(*b)),
        _ => None,
    }
}
