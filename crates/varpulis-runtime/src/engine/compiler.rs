//! Compilation functions for the Varpulis engine
//!
//! This module contains functions for converting VPL AST elements into
//! runtime structures (aggregators, SASE+ patterns, sequence filters).

use std::time::Duration;

use tracing::warn;
use varpulis_core::ast::{FollowedByClause, SequenceStepDecl, StreamSource};

use crate::aggregation::{
    AggBinOp, Avg, Count, CountDistinct, Ema, ExprAggregate, First, Last, Max, Median, Min,
    Percentile, StdDev, Sum, P50, P95, P99,
};
use crate::sase::{CompareOp, Predicate, SasePattern};

/// The functions a program declares, which an aggregate's expression may
/// call (H38).
pub type Functions = std::sync::Arc<rustc_hash::FxHashMap<String, super::UserFunction>>;

/// Compile an aggregate expression into an AggregateFunc, with no user
/// function: [`compile_agg_expr_with_functions`] gives it the program's.
pub fn compile_agg_expr(
    expr: &varpulis_core::ast::Expr,
) -> Option<(Box<dyn crate::aggregation::AggregateFunc>, Option<String>)> {
    compile_agg_expr_in(expr, &Functions::default())
}

/// [`compile_agg_expr`], where an expression evaluated per event,
/// `max(sq(x))`, calls the program's `functions`. It was evaluated with
/// none, so a user function had no value there (H38).
fn compile_agg_expr_in(
    expr: &varpulis_core::ast::Expr,
    functions: &Functions,
) -> Option<(Box<dyn crate::aggregation::AggregateFunc>, Option<String>)> {
    use varpulis_core::ast::{Arg, BinOp, Expr, UnaryOp};

    match expr {
        // A literal: `pipeline_id: "device-stats"`, the `8` of
        // `(max(x) - min(x)) * 8`, the `-1` of `sum(x) * -1`.
        Expr::Int(_) | Expr::Float(_) | Expr::Str(_) | Expr::Bool(_) | Expr::Null => {
            let value = match expr {
                Expr::Int(n) => varpulis_core::Value::Int(*n),
                Expr::Float(f) => varpulis_core::Value::Float(*f),
                Expr::Str(s) => varpulis_core::Value::str(s.as_str()),
                Expr::Bool(b) => varpulis_core::Value::Bool(*b),
                _ => varpulis_core::Value::Null,
            };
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
                                // `timestamp` is the event's time (one
                                // clock), which the evaluator reads, not a
                                // field.
                                [Arg::Positional(Expr::Ident(s))] if s != "timestamp" => {
                                    Some((Box::new(CountDistinct), Some(s.clone())))
                                }
                                [Arg::Positional(e)] => Some((
                                    Box::new(
                                        crate::aggregation::ProjectedAggregate::new(
                                            Box::new(CountDistinct),
                                            e.clone(),
                                        )
                                        .with_functions(std::sync::Arc::clone(functions)),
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
                // `timestamp` is the event's time, which the evaluator reads
                // (one clock), not a field.
                Some(Arg::Positional(e @ Expr::Ident(name))) if name == "timestamp" => {
                    Some(e.clone())
                }
                Some(Arg::Positional(Expr::Ident(_))) | None => None,
                Some(Arg::Positional(e)) => Some(e.clone()),
                Some(Arg::Named(_, _)) => None,
            };

            // The arguments each function reads, and no other: a second
            // argument that was not the expected literal used to fall back
            // (`ema(x, 2.0)` was `ema(x, 12)`, `percentile(x, 95)` the
            // median), and one too many was dropped.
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
            let number = |e: &Expr| match e {
                Expr::Int(n) => Some(*n as f64),
                Expr::Float(f) => Some(*f),
                _ => None,
            };
            // `ema(x, N)`: a period of N events, a whole number above zero
            // (`2.0` is 2).
            let period = second
                .and_then(number)
                .filter(|n| *n >= 1.0 && n.fract() == 0.0 && *n <= usize::MAX as f64)
                .map(|n| n as usize);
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
                "ema" => Box::new(Ema::new(period?)),
                "count_distinct" => Box::new(CountDistinct),
                "median" => Box::new(Median),
                "p50" => Box::new(P50),
                "p95" => Box::new(P95),
                "p99" => Box::new(P99),
                "percentile" => Box::new(Percentile::new(quantile?)),
                other => {
                    // Fallback: check UdfRegistry for custom aggregate UDFs
                    // (checked by compile_agg_expr_with_udfs; standard path logs warning)
                    warn!("Unknown aggregation function: {}", other);
                    return None;
                }
            };

            match projection {
                Some(expr) => Some((
                    Box::new(
                        crate::aggregation::ProjectedAggregate::new(agg_func, expr)
                            .with_functions(std::sync::Arc::clone(functions)),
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
                .any(|e| matches!(e.as_ref(), Expr::Str(_) | Expr::Bool(_) | Expr::Null))
            {
                warn!(
                    "A literal that is not a number in aggregate arithmetic: {:?}",
                    expr
                );
                return None;
            }

            let (left_func, left_field) = compile_agg_expr_in(left, functions)?;
            let (right_func, right_field) = compile_agg_expr_in(right, functions)?;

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

/// Compile an aggregate expression, checking the UDF registry for custom aggregates.
///
/// Falls through to [`compile_agg_expr`] for built-in functions. When a name
/// is not recognized as a built-in but exists in the UDF registry as an aggregate,
/// it is wrapped in an adapter that delegates to the [`Accumulator`](crate::udf::Accumulator).
pub fn compile_agg_expr_with_udfs(
    expr: &varpulis_core::ast::Expr,
    udf_registry: &crate::udf::UdfRegistry,
) -> Option<(Box<dyn crate::aggregation::AggregateFunc>, Option<String>)> {
    compile_agg_expr_with_functions(expr, udf_registry, &Functions::default())
}

/// [`compile_agg_expr_with_udfs`], where an expression evaluated per event
/// calls the program's `functions`.
pub fn compile_agg_expr_with_functions(
    expr: &varpulis_core::ast::Expr,
    udf_registry: &crate::udf::UdfRegistry,
    functions: &Functions,
) -> Option<(Box<dyn crate::aggregation::AggregateFunc>, Option<String>)> {
    // Try built-in first
    if let Some(result) = compile_agg_expr_in(expr, functions) {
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
            if let Some(val) = event.get(field_name) {
                acc.update(val);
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
    /// Optional filter expression from the stream definition
    pub filter: Option<varpulis_core::ast::Expr>,
}

/// Stream resolver function type: given a stream name, returns derived stream info if found
pub type StreamResolver<'a> = &'a dyn Fn(&str) -> Option<DerivedStreamInfo>;

/// Compile a sequence source and operations into a SASE+ pattern with stream resolution
pub fn compile_to_sase_pattern_with_resolver(
    source: &StreamSource,
    followed_by_clauses: &[FollowedByClause],
    _negation_clauses: &[FollowedByClause],
    within_duration: Option<Duration>,
    stream_resolver: StreamResolver,
) -> Option<SasePattern> {
    let mut steps: Vec<SasePattern> = Vec::new();

    let aliases = sequence_aliases(source, followed_by_clauses);
    let is_alias = |name: &str| aliases.contains(&name);

    // Handle source
    match source {
        StreamSource::Sequence(decl) => {
            // sequence() construct with explicit steps
            for step in &decl.steps {
                let pattern = compile_sequence_step_to_sase(step, &is_alias);
                steps.push(pattern);
            }
        }
        StreamSource::Ident(name) => {
            // Check if this is a derived stream
            let (event_type, predicate) = if let Some(info) = stream_resolver(name) {
                (
                    info.event_type,
                    info.filter.as_ref().map(inherited_condition),
                )
            } else {
                (name.clone(), None)
            };
            steps.push(SasePattern::Event {
                event_type,
                predicate,
                alias: None,
            });
        }
        StreamSource::IdentWithAlias { name, alias } => {
            // Check if this is a derived stream
            let (event_type, predicate) = if let Some(info) = stream_resolver(name) {
                (
                    info.event_type,
                    info.filter.as_ref().map(inherited_condition),
                )
            } else {
                (name.clone(), None)
            };
            steps.push(SasePattern::Event {
                event_type,
                predicate,
                alias: Some(alias.clone()),
            });
        }
        StreamSource::IdentWithFilterAndAlias {
            name,
            filter,
            alias,
        } => {
            // Inline filter becomes a SASE predicate
            let (event_type, stream_pred) = if let Some(info) = stream_resolver(name) {
                (
                    info.event_type,
                    info.filter.as_ref().map(inherited_condition),
                )
            } else {
                (name.clone(), None)
            };
            // The step's own filter applies on top of the stream's: both hold,
            // as they do for a later step.
            let inline_pred = step_condition(filter, &is_alias);
            let predicate = Some(match stream_pred {
                Some(stream_pred) => Predicate::And(Box::new(stream_pred), Box::new(inline_pred)),
                None => inline_pred,
            });
            steps.push(SasePattern::Event {
                event_type,
                predicate,
                alias: alias.clone(),
            });
        }
        StreamSource::AllWithAlias { name, alias } => {
            // Check if this is a derived stream
            let (event_type, predicate) = if let Some(info) = stream_resolver(name) {
                (
                    info.event_type,
                    info.filter.as_ref().map(inherited_condition),
                )
            } else {
                (name.clone(), None)
            };
            // match_all -> Kleene+
            let event_pattern = SasePattern::Event {
                event_type,
                predicate,
                alias: alias.clone(),
            };
            steps.push(SasePattern::KleenePlus(Box::new(event_pattern)));
        }
        _ => return None,
    }

    // Add followed_by clauses
    for clause in followed_by_clauses {
        // Check if event_type is a derived stream
        let (resolved_event_type, stream_predicate) =
            if let Some(info) = stream_resolver(&clause.event_type) {
                (info.event_type, info.filter)
            } else {
                (clause.event_type.clone(), None)
            };

        // Combine stream filter with clause filter
        let clause_predicate = clause.filter.as_ref().map(|f| step_condition(f, &is_alias));
        let stream_pred = stream_predicate.as_ref().map(inherited_condition);

        let mut predicate = match (stream_pred, clause_predicate) {
            (Some(sp), Some(cp)) => Some(Predicate::And(Box::new(sp), Box::new(cp))),
            (Some(sp), None) => Some(sp),
            (None, Some(cp)) => Some(cp),
            (None, None) => None,
        };

        // Monotonic operators generate self-referencing CompareRef predicates
        if let Some(ref mono) = clause.monotonic {
            let alias = clause
                .alias
                .as_deref()
                .unwrap_or(&resolved_event_type)
                .to_string();
            let mono_pred = monotonic_predicate(mono, alias);
            predicate = Some(match predicate {
                Some(existing) => Predicate::And(Box::new(existing), Box::new(mono_pred)),
                None => mono_pred,
            });
        }

        let event_pattern = SasePattern::Event {
            event_type: resolved_event_type,
            predicate,
            alias: clause.alias.clone(),
        };

        // Handle match_all (or monotonic which implies match_all)
        let pattern = if clause.match_all || clause.monotonic.is_some() {
            SasePattern::KleenePlus(Box::new(event_pattern))
        } else {
            event_pattern
        };

        steps.push(pattern);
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

/// The event type and condition of a `.not(X where ...)` clause. A stream
/// that only filters is read at its source with its `.where()`, as a step
/// that names it reads it.
pub(crate) fn negation_condition(
    clause: &FollowedByClause,
    is_alias: &dyn Fn(&str) -> bool,
    stream_resolver: StreamResolver,
) -> (String, Option<Predicate>) {
    let (event_type, stream_pred) = match stream_resolver(&clause.event_type) {
        Some(info) => (
            info.event_type,
            info.filter.as_ref().map(inherited_condition),
        ),
        None => (clause.event_type.clone(), None),
    };
    let own = clause.filter.as_ref().map(|f| step_condition(f, is_alias));
    let predicate = match (stream_pred, own) {
        (Some(stream), Some(own)) => Some(Predicate::And(Box::new(stream), Box::new(own))),
        (stream, own) => stream.or(own),
    };
    (event_type, predicate)
}

/// The names a named pattern's items capture their events by.
pub(crate) fn pattern_aliases(expr: &varpulis_core::ast::SasePatternExpr) -> Vec<String> {
    expr.items()
        .into_iter()
        .filter_map(|item| item.alias.clone())
        .collect()
}

/// Compile a sequence step declaration to a SASE pattern
fn compile_sequence_step_to_sase(
    step: &SequenceStepDecl,
    is_alias: &dyn Fn(&str) -> bool,
) -> SasePattern {
    let predicate = step.filter.as_ref().map(|f| step_condition(f, is_alias));

    SasePattern::Event {
        event_type: step.event_type.clone(),
        predicate,
        alias: Some(step.alias.clone()),
    }
}

/// Convert a VPL expression to a SASE predicate.
///
/// Every expression converts: what the pattern engine cannot compare
/// itself stays an expression for the evaluator (it used to be dropped,
/// and with it the whole condition around it). A member access
/// `name.field` is read as a field of the event `name` captured; a
/// pattern's own compilation knows its aliases and reads any other `name`
/// as the event's own field, as a `.where()` does.
pub fn expr_to_sase_predicate(expr: &varpulis_core::ast::Expr) -> Option<Predicate> {
    Some(step_condition(expr, &|_| true))
}

/// A condition a step takes from the stream it names: the stream's
/// `.where()`, read on the event alone and counted by the stream, not by
/// the step (see `Predicate::inherited`).
fn inherited_condition(filter: &varpulis_core::ast::Expr) -> Predicate {
    Predicate::inherited(step_condition(filter, &|_| false))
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
/// operand decide instead.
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
        _ if calls_a_function(expr) => Predicate::Expr(Box::new(expr.clone())),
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
            // `timestamp` is the event's time when it has no field of that
            // name, which only the evaluator supplies.
            if field == "timestamp"
                || matches!(right.as_ref(), Expr::Member { member, .. } if member == "timestamp")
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
                    Expr::Ident(alias) if is_alias(alias) => Predicate::CompareRef {
                        field: field.clone(),
                        op: compare_op,
                        ref_alias: alias.clone(),
                        ref_field: member.clone(),
                    },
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
        _ => whole(),
    }
}

/// Whether `expr` calls a function anywhere (a method call is a call).
fn calls_a_function(expr: &varpulis_core::ast::Expr) -> bool {
    use varpulis_core::ast::Expr;

    match expr {
        Expr::Call { .. } => true,
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_)
        | Expr::Ident(_) => false,
        Expr::Array(items) => items.iter().any(calls_a_function),
        Expr::Map(entries) => entries.iter().any(|(_, e)| calls_a_function(e)),
        Expr::Binary { left, right, .. } => calls_a_function(left) || calls_a_function(right),
        Expr::Unary { expr, .. }
        | Expr::Member { expr, .. }
        | Expr::OptionalMember { expr, .. } => calls_a_function(expr),
        Expr::Index { expr, index } => calls_a_function(expr) || calls_a_function(index),
        Expr::Slice { expr, start, end } => {
            calls_a_function(expr)
                || start.as_deref().is_some_and(calls_a_function)
                || end.as_deref().is_some_and(calls_a_function)
        }
        Expr::Lambda { body, .. } => calls_a_function(body),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            calls_a_function(cond) || calls_a_function(then_branch) || calls_a_function(else_branch)
        }
        Expr::Coalesce { expr, default } => calls_a_function(expr) || calls_a_function(default),
        Expr::Range { start, end, .. } => calls_a_function(start) || calls_a_function(end),
        Expr::Block { stmts, result } => {
            stmts.iter().any(|(_, _, e, _)| calls_a_function(e)) || calls_a_function(result)
        }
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
    let aliases = pattern_aliases(expr);
    let is_alias = |name: &str| aliases.iter().any(|alias| alias == name);
    let pattern = compile_sase_expr(expr, &is_alias)?;

    // Wrap with Within if specified
    if let Some(duration) = within {
        Some(SasePattern::Within(Box::new(pattern), duration))
    } else {
        Some(pattern)
    }
}

fn compile_sase_expr(
    expr: &varpulis_core::ast::SasePatternExpr,
    is_alias: &dyn Fn(&str) -> bool,
) -> Option<SasePattern> {
    use varpulis_core::ast::SasePatternExpr;

    match expr {
        SasePatternExpr::Seq(items) => {
            let mut steps: Vec<SasePattern> = items
                .iter()
                .map(|item| compile_sase_pattern_item(item, is_alias))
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
                .map(|part| compile_sase_expr(part, is_alias))
                .collect::<Option<Vec<_>>>()?;
            Some(SasePattern::Seq(steps))
        }
        SasePatternExpr::Or(parts) => {
            let alternatives = parts
                .iter()
                .map(|part| compile_sase_expr(part, is_alias))
                .collect::<Option<Vec<_>>>()?;
            or_of(alternatives)
        }
        SasePatternExpr::And(parts) => {
            // An `and` joins operands each of which is one event, or an
            // `or` of events: `(A or B) and C` waits for C and for either
            // of A and B, in one state.
            let operands = parts
                .iter()
                .map(|part| and_operand(part, is_alias))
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
    is_alias: &dyn Fn(&str) -> bool,
) -> Option<SasePattern> {
    use varpulis_core::ast::SasePatternExpr;

    match part {
        SasePatternExpr::Seq(_) => single_event(part, is_alias),
        SasePatternExpr::And(_) => compile_sase_expr(part, is_alias),
        SasePatternExpr::Or(alternatives) => or_of(
            alternatives
                .iter()
                .map(|alt| single_event(alt, is_alias))
                .collect::<Option<Vec<_>>>()?,
        ),
        SasePatternExpr::FollowedBy(_) => None,
    }
}

fn single_event(
    part: &varpulis_core::ast::SasePatternExpr,
    is_alias: &dyn Fn(&str) -> bool,
) -> Option<SasePattern> {
    use varpulis_core::ast::SasePatternExpr;

    match part {
        SasePatternExpr::Seq(items) => match items.as_slice() {
            [item] if item.kleene.is_none() && !item.event_type.starts_with('!') => {
                Some(compile_sase_pattern_item(item, is_alias))
            }
            _ => None,
        },
        // `((A or B) or C) and D`, should the parser ever leave it nested.
        SasePatternExpr::Or(alternatives) => or_of(
            alternatives
                .iter()
                .map(|alt| single_event(alt, is_alias))
                .collect::<Option<Vec<_>>>()?,
        ),
        _ => None,
    }
}

/// Compile a single `SasePatternItem` to a `SasePattern`, handling Kleene operators.
/// The self-reference `.increasing(field)` or `.decreasing(field)` adds to
/// a closure taken as `alias`: `field > alias.field`, or `<`. `timestamp`
/// is the event's time (one clock), which only the evaluator reads, so it
/// compiles to an expression.
fn monotonic_predicate(mono: &varpulis_core::ast::MonotonicOp, alias: String) -> Predicate {
    use varpulis_core::ast::{BinOp, Expr, MonotonicOp};
    let (field, op, bin_op) = match mono {
        MonotonicOp::Increasing(f) => (f.clone(), CompareOp::Gt, BinOp::Gt),
        MonotonicOp::Decreasing(f) => (f.clone(), CompareOp::Lt, BinOp::Lt),
    };
    if field == "timestamp" {
        Predicate::Expr(Box::new(Expr::Binary {
            op: bin_op,
            left: Box::new(Expr::Ident(field)),
            right: Box::new(Expr::Member {
                expr: Box::new(Expr::Ident(alias)),
                member: "timestamp".to_string(),
            }),
        }))
    } else {
        Predicate::CompareRef {
            field: field.clone(),
            op,
            ref_alias: alias,
            ref_field: field,
        }
    }
}

fn compile_sase_pattern_item(
    item: &varpulis_core::ast::SasePatternItem,
    is_alias: &dyn Fn(&str) -> bool,
) -> SasePattern {
    let mut predicate = item.filter.as_ref().map(|f| step_condition(f, is_alias));

    // Monotonic operators generate self-referencing CompareRef predicates:
    //   .increasing(temp) as r → where temp > r.temp  (Kleene+)
    //   .decreasing(temp) as r → where temp < r.temp  (Kleene+)
    if let Some(ref mono) = item.monotonic {
        let alias = item
            .alias
            .as_deref()
            .unwrap_or(&item.event_type)
            .to_string();
        let mono_pred = monotonic_predicate(mono, alias);
        // Combine with existing predicate if any
        predicate = Some(match predicate {
            Some(existing) => Predicate::And(Box::new(existing), Box::new(mono_pred)),
            None => mono_pred,
        });
    }

    // The parser marks `-> NOT B` by prefixing the event type with `!`
    // (pest_parser.rs: `event_type = format!("!{event_type}")`). Reading that
    // marker is what turns the item into a negation; without it the `!` stayed
    // part of the name, so the state waited for an event type literally called
    // "!B", no event ever had it, and the pattern silently never completed.
    let negated = item.event_type.starts_with('!');
    let event_type = item
        .event_type
        .strip_prefix('!')
        .unwrap_or(&item.event_type)
        .to_string();

    let base = SasePattern::Event {
        event_type,
        predicate,
        alias: item.alias.clone(),
    };

    if negated {
        // A negated item takes no Kleene operator — "not B, repeated" has no
        // meaning the engine could act on, and the grammar does not offer it.
        return SasePattern::Not(Box::new(base));
    }

    match &item.kleene {
        Some(varpulis_core::ast::KleeneOp::Plus) => SasePattern::KleenePlus(Box::new(base)),
        Some(varpulis_core::ast::KleeneOp::Star) => SasePattern::KleeneStar(Box::new(base)),
        Some(varpulis_core::ast::KleeneOp::Optional) => {
            // Optional is equivalent to Or(base, empty match) — use KleeneStar for now
            SasePattern::KleeneStar(Box::new(base))
        }
        None => base,
    }
}

/// Extract all event type names from a `SasePatternExpr`.
pub fn extract_event_types_from_pattern_expr(
    expr: &varpulis_core::ast::SasePatternExpr,
) -> Vec<String> {
    let mut types = Vec::new();
    for item in expr.items() {
        // Strip the "!" prefix that NOT items use
        let name = item
            .event_type
            .strip_prefix('!')
            .unwrap_or(&item.event_type);
        if !types.iter().any(|t: &String| t == name) {
            types.push(name.to_string());
        }
    }
    types
}

/// Convert an AST expression to a Value (for predicates)
fn expr_to_value(expr: &varpulis_core::ast::Expr) -> Option<varpulis_core::Value> {
    use varpulis_core::ast::Expr;
    use varpulis_core::Value;

    match expr {
        Expr::Int(n) => Some(Value::Int(*n)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Str(s) => Some(Value::Str(s.clone().into())),
        Expr::Bool(b) => Some(Value::Bool(*b)),
        _ => None,
    }
}
