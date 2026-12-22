//! Compile-time analysis of which Kleene aliases a sequence pipeline references.
//!
//! When a Kleene/sequence match completes, `pipeline.rs` can build several
//! per-alias structures for the emitted `SequenceMatch` event:
//!
//! - `_events_{alias}`: a `Value::Array` of `Value::Map`, one deep-cloned map
//!   per captured event. This is O(events) memory per match and, because a
//!   Kleene closure emits one incremental match per event, O(events²) over a
//!   run — the source of the OOM this module exists to avoid.
//! - `_agg_{sum,avg,min,max}_{alias}_{field}` and `_agg_distinct_{alias}_{field}`:
//!   per-field aggregates, another O(events) scan per match.
//!
//! The evaluator (`evaluator.rs`) only ever reads those structures through a
//! small, fixed set of syntactic forms:
//!
//! - the `_events_{alias}` array via positional index `alias[i]`, via
//!   `collect(alias.field)`, via bare `collect(alias)`, or via a window
//!   aggregate the match does not carry, `stddev(alias.field)`;
//! - the aggregates via `sum|avg|min|max|distinct_count(alias.field)`.
//!
//! So we can walk the downstream operators at compile time, record which
//! aliases appear in each form, and let the builder skip everything unused.
//! A function of the program that they call reads the match event too: its
//! body is walked with them, and those of the functions it calls.
//!
//! **Correctness bias:** over-inclusion is safe (we build something nothing
//! reads); under-inclusion drops a field a pipeline reads and is a bug. The
//! walk is therefore exhaustive and conservative — the `match` arms carry no
//! `_` wildcard so that adding a new [`RuntimeOp`] or [`Expr`] variant is a
//! compile error here rather than a silent miss.

use rustc_hash::{FxHashMap, FxHashSet};
use varpulis_core::ast::{Arg, Expr};
use varpulis_core::span::Spanned;
use varpulis_core::Stmt;

use super::types::{RuntimeOp, SequenceMatchConfig, UserFunction};

/// What the walk has found so far.
#[derive(Default)]
struct Needs<'a> {
    cfg: SequenceMatchConfig,
    /// The functions called by name, in the order found.
    calls: Vec<&'a str>,
}

/// Analyze the downstream operators of a sequence stream and return which
/// aliases need the expensive per-alias structures built.
///
/// `ops` is the operator list *after* the `Sequence` op (at both call sites in
/// `compilation.rs` the analysis runs before `runtime_ops.insert(0, …)`, so the
/// slice already contains exactly the downstream ops), or every operator of a
/// join. `functions` are the program's.
pub(super) fn analyze_downstream_alias_needs(
    ops: &[RuntimeOp],
    functions: &FxHashMap<String, UserFunction>,
) -> SequenceMatchConfig {
    let mut needs = Needs::default();
    for op in ops {
        visit_op(op, &mut needs);
    }
    // Each body once, through any chain of calls.
    let mut walked = FxHashSet::default();
    while let Some(name) = needs.calls.pop() {
        if let Some(function) = functions.get(name).filter(|_| walked.insert(name)) {
            visit_body(&function.body, &mut needs);
        }
    }
    let mut cfg = needs.cfg;
    // The match goes out as it is by a `.to()`, and to the streams below at
    // the end, unless an `.emit()` comes first.
    let first = ops.iter().find(|op| {
        matches!(
            op,
            RuntimeOp::Emit(_) | RuntimeOp::EmitExpr(_) | RuntimeOp::To(_)
        )
    });
    cfg.all_timestamps = matches!(first, None | Some(RuntimeOp::To(_)));
    cfg
}

/// The aliases a match carries `_events_{alias}` or `_agg_*` for because the
/// operators after a place of the pipeline read them, those before it not.
#[derive(Debug, Clone)]
pub(super) struct AskedAfter {
    events: Vec<Box<str>>,
    aggs: Vec<Box<str>>,
}

impl AskedAfter {
    /// Those of the place at the end of `ops`, which starts with the
    /// `Sequence` that makes the matches: `None` when there are none.
    /// `functions` are the program's.
    pub(super) fn new(
        ops: &[RuntimeOp],
        functions: &FxHashMap<String, UserFunction>,
    ) -> Option<Self> {
        let (RuntimeOp::Sequence(carried), before) = ops.split_first()? else {
            return None;
        };
        let read = analyze_downstream_alias_needs(before, functions);
        let alone = |carried: &FxHashSet<String>, read: &FxHashSet<String>| -> Vec<Box<str>> {
            let alone = carried.difference(read);
            alone.map(|alias| alias.as_str().into()).collect()
        };
        let asked = Self {
            events: alone(
                &carried.aliases_needing_events,
                &read.aliases_needing_events,
            ),
            aggs: alone(&carried.aliases_needing_aggs, &read.aliases_needing_aggs),
        };
        (!asked.events.is_empty() || !asked.aggs.is_empty()).then_some(asked)
    }

    /// Whether the match's field `name` is one of theirs: `_events_{alias}`,
    /// or `_agg_{function}_{alias}_{field}`. No alias is another followed by
    /// `_` (E047), so the one an aggregate names is read without a doubt.
    pub(super) fn names(&self, name: &str) -> bool {
        if let Some(of) = name.strip_prefix("_events_") {
            return self.events.iter().any(|alias| **alias == *of);
        }
        let aggregate = name.strip_prefix("_agg_");
        aggregate
            .and_then(|name| name.split_once('_'))
            .is_some_and(|(_function, of)| {
                let field = |alias: &str| of.strip_prefix(alias)?.strip_prefix('_');
                self.aggs.iter().any(|alias| field(alias).is_some())
            })
    }
}

/// Extract the inner expression from a function argument (positional or named).
#[inline]
fn arg_expr(arg: &Arg) -> &Expr {
    match arg {
        Arg::Positional(e) | Arg::Named(_, e) => e,
    }
}

/// Walk every expression carried by a single operator.
///
/// Every [`RuntimeOp`] variant is listed explicitly (no `_` arm) so a new
/// variant forces a decision here instead of silently escaping the analysis.
fn visit_op<'a>(op: &'a RuntimeOp, needs: &mut Needs<'a>) {
    match op {
        // --- Operators carrying user expressions we must walk ------------------
        RuntimeOp::WhereExpr(expr) | RuntimeOp::Having(expr) | RuntimeOp::Process(expr) => {
            visit_expr(expr, needs);
        }
        RuntimeOp::Select(config) => {
            for (_, expr) in &config.fields {
                visit_expr(expr, needs);
            }
        }
        RuntimeOp::EmitExpr(config) => {
            for (_, expr) in &config.fields {
                visit_expr(expr, needs);
            }
        }
        RuntimeOp::Print(config) => {
            for expr in &config.exprs {
                visit_expr(expr, needs);
            }
        }
        RuntimeOp::Pattern(config) => visit_expr(&config.matcher, needs),

        // --- Operators with no downstream-readable expressions -----------------
        // `WhereClosure` is an opaque boxed `Fn` and cannot be introspected; a
        // sequence filter compiled to a closure never reads the `_events_`/`_agg_`
        // structures (it filters raw captured events), so skipping it is safe.
        // `Emit` only carries source-field names / literals, not expressions,
        // and so does the topic of a `To`.
        RuntimeOp::WhereClosure(_)
        | RuntimeOp::To(_)
        | RuntimeOp::Window(_)
        | RuntimeOp::PartitionedWindow(_)
        | RuntimeOp::PartitionedSlidingCountWindow(_)
        | RuntimeOp::Aggregate(_)
        | RuntimeOp::PartitionedAggregate(_)
        | RuntimeOp::Emit(_)
        | RuntimeOp::Log(_)
        | RuntimeOp::Sequence(_)
        | RuntimeOp::TrendAggregate(_)
        | RuntimeOp::Score(_)
        | RuntimeOp::Alert(_) => {}
    }
}

/// Walk every expression of a function's body.
///
/// Every [`Stmt`] variant is listed explicitly (no `_` arm), as for the
/// operators.
fn visit_body<'a>(body: &'a [Spanned<Stmt>], needs: &mut Needs<'a>) {
    for stmt in body {
        match &stmt.node {
            Stmt::VarDecl { value, .. }
            | Stmt::ConstDecl { value, .. }
            | Stmt::Assignment { value, .. }
            | Stmt::Expr(value)
            | Stmt::Return(Some(value)) => visit_expr(value, needs),
            Stmt::Emit { fields, .. } => {
                for field in fields {
                    visit_expr(&field.value, needs);
                }
            }
            Stmt::If {
                cond,
                then_branch,
                elif_branches,
                else_branch,
            } => {
                visit_expr(cond, needs);
                visit_body(then_branch, needs);
                for (cond, branch) in elif_branches {
                    visit_expr(cond, needs);
                    visit_body(branch, needs);
                }
                visit_body(else_branch.as_deref().unwrap_or_default(), needs);
            }
            Stmt::For { iter, body, .. } => {
                visit_expr(iter, needs);
                visit_body(body, needs);
            }
            Stmt::While { cond, body } => {
                visit_expr(cond, needs);
                visit_body(body, needs);
            }
            // Statements that read nothing, and declarations, which do not
            // run in a body.
            Stmt::Return(None)
            | Stmt::Break
            | Stmt::Continue
            | Stmt::ConnectorDecl { .. }
            | Stmt::StreamDecl { .. }
            | Stmt::EventDecl { .. }
            | Stmt::TypeDecl { .. }
            | Stmt::FnDecl { .. }
            | Stmt::Config { .. }
            | Stmt::Import { .. }
            | Stmt::ImportWasmFn { .. }
            | Stmt::PatternDecl { .. }
            | Stmt::ContextDecl { .. } => {}
        }
    }
}

/// Recursively walk an expression tree, recording alias references and
/// recursing into every sub-expression.
///
/// Every [`Expr`] variant is listed explicitly (no `_` arm) so a new variant
/// forces a decision here instead of silently escaping the analysis.
fn visit_expr<'a>(expr: &'a Expr, needs: &mut Needs<'a>) {
    match expr {
        // `alias[i]` → positional access, resolved against `_events_{alias}`.
        Expr::Index {
            expr: container,
            index,
        } => {
            if let Expr::Ident(name) = container.as_ref() {
                needs.cfg.aliases_needing_events.insert(name.clone());
            }
            visit_expr(container, needs);
            visit_expr(index, needs);
        }

        // `collect(alias.field)` / `collect(alias)` read the `_events_{alias}`
        // array; `sum|avg|min|max|distinct_count(alias.field)` read the
        // `_agg_*` aggregates. Anything else recurses normally.
        Expr::Call { func, args } => {
            if let Expr::Ident(fname) = func.as_ref() {
                needs.calls.push(fname);
                if let Some(first) = args.first() {
                    let arg = arg_expr(first);
                    match fname.as_str() {
                        "collect" => match arg {
                            Expr::Member { expr: obj, .. } => {
                                if let Expr::Ident(name) = obj.as_ref() {
                                    needs.cfg.aliases_needing_events.insert(name.clone());
                                }
                            }
                            // `collect(alias)` without a member returns the whole
                            // array (see evaluator). Detect it too — over-include
                            // rather than under-include.
                            Expr::Ident(name) => {
                                needs.cfg.aliases_needing_events.insert(name.clone());
                            }
                            _ => {}
                        },
                        // `stddev(alias.field)` and the other window
                        // aggregates the match does not carry read the
                        // events the alias took (M24).
                        name if super::evaluator::CLOSURE_AGGREGATES.contains(&name) => {
                            if let Expr::Member { expr: obj, .. } = arg {
                                if let Expr::Ident(name) = obj.as_ref() {
                                    needs.cfg.aliases_needing_events.insert(name.clone());
                                }
                            }
                        }
                        "sum" | "avg" | "min" | "max" | "distinct_count" => {
                            if let Expr::Member { expr: obj, .. } = arg {
                                if let Expr::Ident(name) = obj.as_ref() {
                                    needs.cfg.aliases_needing_aggs.insert(name.clone());
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            visit_expr(func, needs);
            for a in args {
                visit_expr(arg_expr(a), needs);
            }
        }

        // Leaves: nothing to recurse into. A bare `Ident(alias)` does NOT read
        // any `_events_`/`_agg_` structure (the evaluator resolves it from
        // bindings/event data), so it triggers no inclusion.
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_)
        | Expr::Ident(_) => {}

        // Composite variants: recurse into every sub-expression.
        Expr::Array(items) => {
            for e in items {
                visit_expr(e, needs);
            }
        }
        Expr::Map(entries) => {
            for (_, e) in entries {
                visit_expr(e, needs);
            }
        }
        Expr::Binary { left, right, .. } => {
            visit_expr(left, needs);
            visit_expr(right, needs);
        }
        Expr::Unary { expr: inner, .. } => visit_expr(inner, needs),
        // `alias.timestamp` reads the captured event's time, which the match
        // event carries only for the aliases recorded here.
        Expr::Member {
            expr: inner,
            member,
        }
        | Expr::OptionalMember {
            expr: inner,
            member,
        } => {
            // `alias.timestamp`, `first(alias).timestamp`,
            // `last(alias).timestamp` and `alias[i].timestamp` read a
            // captured event's time, which the match event carries only for
            // the aliases recorded here; and `.event_type` its type.
            let aliases = match member.as_str() {
                "timestamp" => Some(&mut needs.cfg.timestamp_aliases),
                "event_type" => Some(&mut needs.cfg.event_type_aliases),
                _ => None,
            };
            if let Some(aliases) = aliases {
                match inner.as_ref() {
                    Expr::Ident(name) => {
                        aliases.insert(name.clone());
                    }
                    Expr::Index {
                        expr: container, ..
                    } => {
                        if let Expr::Ident(name) = container.as_ref() {
                            aliases.insert(name.clone());
                        }
                    }
                    Expr::Call { args, .. } => {
                        for arg in args {
                            if let Expr::Ident(name) = arg_expr(arg) {
                                aliases.insert(name.clone());
                            }
                        }
                    }
                    _ => {}
                }
            }
            visit_expr(inner, needs);
        }
        Expr::Slice {
            expr: inner,
            start,
            end,
        } => {
            visit_expr(inner, needs);
            if let Some(s) = start {
                visit_expr(s, needs);
            }
            if let Some(e) = end {
                visit_expr(e, needs);
            }
        }
        Expr::Lambda { body, .. } => visit_expr(body, needs),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            visit_expr(cond, needs);
            visit_expr(then_branch, needs);
            visit_expr(else_branch, needs);
        }
        Expr::Coalesce {
            expr: inner,
            default,
        } => {
            visit_expr(inner, needs);
            visit_expr(default, needs);
        }
        Expr::Range { start, end, .. } => {
            visit_expr(start, needs);
            visit_expr(end, needs);
        }
        Expr::Block { stmts, result } => {
            for (_, _, value, _) in stmts {
                visit_expr(value, needs);
            }
            visit_expr(result, needs);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ident(name: &str) -> Expr {
        Expr::Ident(name.to_string())
    }

    fn member(obj: Expr, m: &str) -> Expr {
        Expr::Member {
            expr: Box::new(obj),
            member: m.to_string(),
        }
    }

    fn call(fname: &str, arg: Expr) -> Expr {
        Expr::Call {
            func: Box::new(ident(fname)),
            args: vec![Arg::Positional(arg)],
        }
    }

    fn analyze(expr: &Expr) -> SequenceMatchConfig {
        let mut needs = Needs::default();
        visit_expr(expr, &mut needs);
        needs.cfg
    }

    #[test]
    fn index_marks_events() {
        // tick[0]
        let e = Expr::Index {
            expr: Box::new(ident("tick")),
            index: Box::new(Expr::Int(0)),
        };
        let cfg = analyze(&e);
        assert!(cfg.aliases_needing_events.contains("tick"));
        assert!(cfg.aliases_needing_aggs.is_empty());
    }

    #[test]
    fn alias_timestamp_marks_time() {
        // b.timestamp - a.timestamp
        let cfg = analyze(&Expr::Binary {
            op: varpulis_core::ast::BinOp::Sub,
            left: Box::new(member(ident("b"), "timestamp")),
            right: Box::new(member(ident("a"), "timestamp")),
        });
        assert!(cfg.timestamp_aliases.contains("a"));
        assert!(cfg.timestamp_aliases.contains("b"));
        assert!(cfg.aliases_needing_events.is_empty());
        // a.k reads a field the match event always carries.
        assert!(analyze(&member(ident("a"), "k"))
            .timestamp_aliases
            .is_empty());
        // first(b).timestamp and b[0].timestamp
        let cfg = analyze(&member(call("first", ident("b")), "timestamp"));
        assert!(cfg.timestamp_aliases.contains("b"));
        let cfg = analyze(&member(
            Expr::Index {
                expr: Box::new(ident("c")),
                index: Box::new(Expr::Int(0)),
            },
            "timestamp",
        ));
        assert!(cfg.timestamp_aliases.contains("c"));
    }

    #[test]
    fn alias_event_type_marks_the_type() {
        let cfg = analyze(&member(ident("t"), "event_type"));
        assert!(cfg.event_type_aliases.contains("t"));
        assert!(cfg.timestamp_aliases.is_empty());
        let cfg = analyze(&member(call("last", ident("b")), "event_type"));
        assert!(cfg.event_type_aliases.contains("b"));
    }

    #[test]
    fn a_stream_without_emit_passes_on_every_time() {
        // Its match events go on as they are: any alias's time may be read.
        assert!(analyze_downstream_alias_needs(&[], &FxHashMap::default()).all_timestamps);
    }

    /// What the body of a function reads of a step is built for a stream that
    /// calls it, through any chain of calls, whatever statement reads it; and
    /// not for one that does not.
    #[test]
    fn a_functions_body_marks_what_it_reads() {
        let function = |body: Vec<Stmt>| UserFunction {
            name: String::new(),
            params: Vec::new(),
            return_type: None,
            body: body.into_iter().map(Spanned::dummy).collect(),
        };
        let time_of = |alias: &str| member(ident(alias), "timestamp");
        let block = |stmt: Stmt| vec![Spanned::dummy(stmt)];
        let call_of = |name: &str| Expr::Call {
            func: Box::new(ident(name)),
            args: Vec::new(),
        };
        let all = Stmt::If {
            cond: time_of("a"),
            then_branch: block(Stmt::Return(Some(time_of("b")))),
            elif_branches: vec![(time_of("c"), block(Stmt::Expr(time_of("d"))))],
            else_branch: Some(block(Stmt::While {
                cond: time_of("e"),
                body: block(Stmt::For {
                    var: "x".to_string(),
                    iter: time_of("f"),
                    body: block(Stmt::Assignment {
                        name: "y".to_string(),
                        value: time_of("g"),
                    }),
                }),
            })),
        };
        let functions: FxHashMap<String, UserFunction> = [
            (
                "outer",
                function(vec![Stmt::Return(Some(call_of("inner")))]),
            ),
            // `inner` calls `outer` back: each is walked once.
            ("inner", function(vec![all, Stmt::Expr(call_of("outer"))])),
            (
                "other",
                function(vec![Stmt::Return(Some(time_of("unread")))]),
            ),
        ]
        .into_iter()
        .map(|(name, function)| (name.to_string(), function))
        .collect();
        let read = |name: &str| {
            let ops = [RuntimeOp::WhereExpr(call_of(name))];
            let mut read: Vec<String> = analyze_downstream_alias_needs(&ops, &functions)
                .timestamp_aliases
                .into_iter()
                .collect();
            read.sort();
            read
        };
        assert_eq!(read("outer"), ["a", "b", "c", "d", "e", "f", "g"]);
        assert_eq!(read("other"), ["unread"]);
        assert!(read("a_builtin").is_empty());
    }

    #[test]
    fn collect_member_marks_events() {
        // collect(tick.price)
        let cfg = analyze(&call("collect", member(ident("tick"), "price")));
        assert!(cfg.aliases_needing_events.contains("tick"));
    }

    #[test]
    fn collect_bare_marks_events() {
        // collect(tick)
        let cfg = analyze(&call("collect", ident("tick")));
        assert!(cfg.aliases_needing_events.contains("tick"));
    }

    #[test]
    fn aggs_mark_aggs_only() {
        for f in ["sum", "avg", "min", "max", "distinct_count"] {
            let cfg = analyze(&call(f, member(ident("tick"), "price")));
            assert!(cfg.aliases_needing_aggs.contains("tick"), "func {f}");
            assert!(
                cfg.aliases_needing_events.is_empty(),
                "func {f} should not need events"
            );
        }
    }

    #[test]
    fn count_first_last_len_need_nothing() {
        // count(tick), first(tick), last(tick) read always-built scalars.
        for f in ["count", "first", "last"] {
            let cfg = analyze(&call(f, ident("tick")));
            assert!(cfg.aliases_needing_events.is_empty(), "func {f}");
            assert!(cfg.aliases_needing_aggs.is_empty(), "func {f}");
        }
        // tick.LEN reads _count_{alias} (always built).
        let cfg = analyze(&member(ident("tick"), "LEN"));
        assert!(cfg.aliases_needing_events.is_empty());
        assert!(cfg.aliases_needing_aggs.is_empty());
    }

    #[test]
    fn bare_ident_needs_nothing() {
        let cfg = analyze(&ident("tick"));
        assert!(cfg.aliases_needing_events.is_empty());
        assert!(cfg.aliases_needing_aggs.is_empty());
    }

    #[test]
    fn nested_collect_inside_user_call_is_found() {
        // myfunc(collect(tick.price))
        let inner = call("collect", member(ident("tick"), "price"));
        let outer = Expr::Call {
            func: Box::new(ident("myfunc")),
            args: vec![Arg::Positional(inner)],
        };
        let cfg = analyze(&outer);
        assert!(cfg.aliases_needing_events.contains("tick"));
    }

    #[test]
    fn deep_nesting_binary_if_index() {
        // if cond then tick[i] else sum(other.v)
        let e = Expr::If {
            cond: Box::new(Expr::Bool(true)),
            then_branch: Box::new(Expr::Index {
                expr: Box::new(ident("tick")),
                index: Box::new(ident("i")),
            }),
            else_branch: Box::new(call("sum", member(ident("other"), "v"))),
        };
        let cfg = analyze(&e);
        assert!(cfg.aliases_needing_events.contains("tick"));
        assert!(cfg.aliases_needing_aggs.contains("other"));
    }

    /// The fields a match carries for the operators after a place of the
    /// pipeline alone are known there by their names, those a function they
    /// call reads among them.
    #[test]
    fn the_fields_that_only_later_operators_read_are_known_by_name() {
        let listed = UserFunction {
            name: "listed".to_string(),
            params: Vec::new(),
            return_type: None,
            body: vec![Spanned::dummy(Stmt::Return(Some(call(
                "collect",
                ident("c"),
            ))))],
        };
        let functions = FxHashMap::from_iter([("listed".to_string(), listed)]);
        let needs = |ops: &[RuntimeOp]| analyze_downstream_alias_needs(ops, &functions);
        let reads = |function: &str, alias: &str| {
            RuntimeOp::WhereExpr(call(function, member(ident(alias), "x")))
        };
        let before = || vec![reads("sum", "a"), reads("collect", "b")];
        let mut all = before();
        all.extend([reads("collect", "a"), reads("max", "b"), reads("avg", "a")]);
        all.push(RuntimeOp::WhereExpr(Expr::Call {
            func: Box::new(ident("listed")),
            args: Vec::new(),
        }));
        let mut ops = vec![RuntimeOp::Sequence(needs(&all))];
        ops.extend(before());
        let later = AskedAfter::new(&ops, &functions).unwrap();
        for name in [
            "_events_a",
            "_events_c",
            "_agg_max_b_x",
            "_agg_distinct_b_x_y",
            "_agg_skipped_b_x",
        ] {
            assert!(later.names(name), "{name}");
        }
        for name in [
            // The operators before the place read these.
            "_events_b",
            "_agg_avg_a_x",
            // Those of another alias, and fields every match carries.
            "_events_ab",
            "_agg_sum_ab_x",
            "_count_b",
            "_last_a",
            "b_x",
        ] {
            assert!(!later.names(name), "{name}");
        }
        // The operators after the place read no more than those before it.
        ops[0] = RuntimeOp::Sequence(needs(&before()));
        assert!(AskedAfter::new(&ops, &functions).is_none());
    }
}
