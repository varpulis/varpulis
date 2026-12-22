//! Compile-time analysis of which Kleene aliases a sequence pipeline references.
//!
//! When a Kleene/sequence match completes, `pipeline.rs` can build several
//! per-alias structures for the match event:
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
//!
//! The time and the type of a captured event are no fields of it. The match
//! event has them as `alias_timestamp` and `alias_event_type` for the aliases
//! an operator reads them of, by that name or as `alias.timestamp`, and for
//! all of them when it goes out whole. The maps above have them, whatever
//! other operators the stream has, where something reads the name off one:
//! `b[0].event_type`, `kind(first(b))` with a function that returns
//! `e.event_type`, `collect(b).map(e => e.event_type)`. The streams that read
//! the match may too: `Engine::find_internals` asks this of theirs.
//!
//! **Correctness bias:** over-inclusion is safe (we build something nothing
//! reads); under-inclusion drops a field a pipeline reads and is a bug. The
//! walk is therefore exhaustive and conservative — the `match` arms carry no
//! `_` wildcard so that adding a new [`RuntimeOp`] or [`Expr`] variant is a
//! compile error here rather than a silent miss.

use rustc_hash::{FxHashMap, FxHashSet};
use varpulis_core::ast::{Arg, Expr};

use super::types::{EmitSource, RuntimeOp, SequenceMatchConfig, UserFunction};
use crate::aggregation::Aggregator;

/// Analyze the downstream operators of a sequence stream and return which
/// aliases need the expensive per-alias structures built.
///
/// `ops` is the operator list *after* the `Sequence` op (at both call sites in
/// `compilation.rs` the analysis runs before `runtime_ops.insert(0, …)`, so the
/// slice already contains exactly the downstream ops). `aliases` are the steps
/// of the pattern, and `functions` those of the program, which an operator may
/// give an event that a step took.
pub(super) fn analyze_downstream_alias_needs(
    ops: &[RuntimeOp],
    aliases: &[&str],
    functions: &FxHashMap<String, UserFunction>,
) -> SequenceMatchConfig {
    let mut walk = Walk {
        aliases,
        ..Walk::default()
    };
    for op in ops {
        walk.op(op);
    }
    let Walk {
        mut cfg,
        values,
        mut of_values,
        ..
    } = walk;
    if !values.is_empty() {
        of_values.follow(functions);
        if of_values.time {
            cfg.in_the_maps.times.extend(values.iter().cloned());
        }
        if of_values.ty {
            cfg.in_the_maps.types.extend(values);
        }
    }
    // The match goes out as it is by a `.to()` or on a line, and to the
    // streams below at the end, unless an operator that makes events of its
    // own comes first.
    let first = ops.iter().find(|op| op.takes_whole() || op.makes_events());
    cfg.whole = first.is_none_or(RuntimeOp::takes_whole);
    cfg
}

/// Extract the inner expression from a function argument (positional or named).
#[inline]
fn arg_expr(arg: &Arg) -> &Expr {
    match arg {
        Arg::Positional(e) | Arg::Named(_, e) => e,
    }
}

/// The step whose event `expr` gives as a value, `first(b)`, `last(b)` or
/// `b[0]`.
fn event_of(expr: &Expr) -> Option<&str> {
    let of = match expr {
        Expr::Index { expr, .. } => expr.as_ref(),
        Expr::Call { args, .. } => arg_expr(args.first()?),
        _ => return None,
    };
    match of {
        Expr::Ident(name) => Some(name),
        _ => None,
    }
}

/// What is read off a value whose origin the expression does not say: the
/// parameter of a lambda or of a function, an element of a list. It may be an
/// event a step took.
#[derive(Default)]
struct OfValues {
    /// `timestamp` is.
    time: bool,
    /// `event_type` is.
    ty: bool,
    /// The functions called, whose bodies may.
    calls: Vec<String>,
}

impl OfValues {
    /// `name` is read off one, `e.name`, or written as a key,
    /// `e["name"]`, `get(e, "name")`.
    fn read(&mut self, name: &str) {
        match name {
            "timestamp" => self.time = true,
            "event_type" => self.ty = true,
            _ => {}
        }
    }

    /// What the bodies of the functions called read, and of those they call.
    fn follow(&mut self, functions: &FxHashMap<String, UserFunction>) {
        let mut seen: FxHashSet<String> = FxHashSet::default();
        while let Some(name) = self.calls.pop() {
            let Some(function) = functions.get(&name) else {
                continue;
            };
            if seen.insert(name) {
                for stmt in &function.body {
                    stmt.node.each_expr(&mut |e| self.in_a_body(e));
                }
            }
        }
    }

    fn in_a_body(&mut self, expr: &Expr) {
        match expr {
            Expr::Member { member, .. } | Expr::OptionalMember { member, .. } => self.read(member),
            Expr::Str(key) => self.read(key),
            Expr::Call { func, .. } => self.call(func),
            _ => {}
        }
        expr.each_child(&mut |child| self.in_a_body(child));
    }

    fn call(&mut self, func: &Expr) {
        if let Expr::Ident(name) = func {
            self.calls.push(name.clone());
        }
    }
}

/// The walk of a stream's operators, with what it has found.
#[derive(Default)]
struct Walk<'a> {
    cfg: SequenceMatchConfig,
    aliases: &'a [&'a str],
    /// The aliases whose events the stream takes as values, `first(b)`,
    /// `b[0]`, `collect(b)`, and does not read a field of there and then.
    values: FxHashSet<String>,
    of_values: OfValues,
}

impl Walk<'_> {
    /// Walk every expression carried by a single operator.
    ///
    /// Every [`RuntimeOp`] variant is listed explicitly (no `_` arm) so a new
    /// variant forces a decision here instead of silently escaping the analysis.
    fn op(&mut self, op: &RuntimeOp) {
        match op {
            // --- Operators carrying user expressions we must walk --------------
            RuntimeOp::WhereExpr(expr) | RuntimeOp::Having(expr) | RuntimeOp::Process(expr) => {
                self.expr(expr);
            }
            RuntimeOp::Select(config) => {
                for (_, expr) in &config.fields {
                    self.expr(expr);
                }
            }
            RuntimeOp::EmitExpr(config) => {
                for (_, expr) in &config.fields {
                    self.expr(expr);
                }
            }
            RuntimeOp::Print(config) => {
                for expr in &config.exprs {
                    self.expr(expr);
                }
            }
            RuntimeOp::Pattern(config) => self.expr(&config.matcher),
            RuntimeOp::Aggregate(state) => self.arguments(&state.aggregator_template),
            RuntimeOp::PartitionedAggregate(state) => self.arguments(&state.aggregator_template),

            // --- Operators that read names of the match and no expression ------
            RuntimeOp::Emit(config) => {
                for (_, source) in &config.fields {
                    if let EmitSource::Field(name) = source {
                        self.name(name);
                    }
                }
            }
            RuntimeOp::Log(config) => {
                if let Some(name) = &config.data_field {
                    self.name(name);
                }
            }
            RuntimeOp::Alert(config) => {
                if let Some(text) = &config.message_template {
                    text.split(['{', '}']).for_each(|name| self.name(name));
                }
            }
            RuntimeOp::Score(config) => {
                for name in &config.input_fields {
                    self.name(name);
                }
            }

            // --- Operators that read nothing of a match that it may lack -------
            // `WhereClosure` is an opaque boxed `Fn` and cannot be introspected; a
            // sequence filter compiled to a closure never reads the `_events_`/`_agg_`
            // structures (it filters raw captured events), so skipping it is safe.
            // A `To` takes the match whole, its topic's names with it, and the key
            // of a window is that of the pattern, a field of the events.
            RuntimeOp::WhereClosure(_)
            | RuntimeOp::To(_)
            | RuntimeOp::Window(_)
            | RuntimeOp::PartitionedWindow(_)
            | RuntimeOp::PartitionedSlidingCountWindow(_)
            | RuntimeOp::Sequence(_)
            | RuntimeOp::TrendAggregate(_) => {}
        }
    }

    /// The name `name` is read off the match, or off a value that may be one:
    /// `a_timestamp` and `a_event_type` are the time and the type of the step
    /// `a`.
    fn name(&mut self, name: &str) {
        for alias in self.aliases {
            let of_it = name.strip_prefix(alias);
            if let Some(field) = of_it.and_then(|rest| rest.strip_prefix('_')) {
                self.cfg.on_the_match.read(alias, field);
            }
        }
    }

    /// The arguments of the aggregates, read on each event of a window: they
    /// read the time and the type of a captured event. The events themselves
    /// and their aggregates are not carried for them, and `check` refuses
    /// such a read (E053).
    fn arguments(&mut self, aggregator: &Aggregator) {
        let events = self.cfg.aliases_needing_events.clone();
        let aggs = self.cfg.aliases_needing_aggs.clone();
        aggregator.each_read(&mut |e| self.expr(e));
        self.cfg.aliases_needing_events = events;
        self.cfg.aliases_needing_aggs = aggs;
    }

    /// Recursively walk an expression tree, recording alias references and
    /// recursing into every sub-expression.
    fn expr(&mut self, expr: &Expr) {
        self.walk(expr, false);
    }

    /// [`Self::expr`]; `off`: a field is read off what `expr` gives, there
    /// and then.
    ///
    /// Every [`Expr`] variant is listed explicitly (no `_` arm) so a new variant
    /// forces a decision here instead of silently escaping the analysis.
    fn walk(&mut self, expr: &Expr, off: bool) {
        match expr {
            // `alias[i]` → positional access, resolved against `_events_{alias}`.
            Expr::Index {
                expr: container,
                index,
            } => {
                if let Expr::Ident(name) = container.as_ref() {
                    self.cfg.aliases_needing_events.insert(name.clone());
                    self.value(name, off);
                }
                self.expr(container);
                self.expr(index);
            }

            // `collect(alias.field)` / `collect(alias)` read the `_events_{alias}`
            // array; `sum|avg|min|max|distinct_count(alias.field)` read the
            // `_agg_*` aggregates. Anything else recurses normally.
            Expr::Call { func, args } => {
                self.of_values.call(func);
                if let (Expr::Ident(fname), Some(first)) = (func.as_ref(), args.first()) {
                    self.call(fname, arg_expr(first), off);
                }
                match func.as_ref() {
                    // `receiver.method(...)`: the receiver is a value.
                    Expr::Member { expr: receiver, .. } => self.expr(receiver),
                    func => self.expr(func),
                }
                for a in args {
                    self.expr(arg_expr(a));
                }
            }

            // A key, of a value that may be an event a step took, or a match
            // in the window of a `.pattern()`.
            Expr::Str(key) => {
                self.of_values.read(key);
                self.name(key);
            }

            // A bare `Ident(alias)` does NOT read any `_events_`/`_agg_`
            // structure (the evaluator resolves it from bindings/event data).
            Expr::Ident(name) => self.name(name),

            // Leaves: nothing to recurse into.
            Expr::Null
            | Expr::Bool(_)
            | Expr::Int(_)
            | Expr::Float(_)
            | Expr::Duration(_)
            | Expr::Timestamp(_) => {}

            // Composite variants: recurse into every sub-expression.
            Expr::Array(items) => {
                for e in items {
                    self.expr(e);
                }
            }
            Expr::Map(entries) => {
                for (_, e) in entries {
                    self.expr(e);
                }
            }
            Expr::Binary { left, right, .. } => {
                self.expr(left);
                self.expr(right);
            }
            Expr::Unary { expr: inner, .. } => self.expr(inner),
            Expr::Member {
                expr: inner,
                member,
            }
            | Expr::OptionalMember {
                expr: inner,
                member,
            } => {
                self.member(inner, member);
                self.walk(inner, true);
            }
            Expr::Slice {
                expr: inner,
                start,
                end,
            } => {
                self.expr(inner);
                if let Some(s) = start {
                    self.expr(s);
                }
                if let Some(e) = end {
                    self.expr(e);
                }
            }
            Expr::Lambda { body, .. } => self.expr(body),
            Expr::If {
                cond,
                then_branch,
                else_branch,
            } => {
                self.expr(cond);
                self.expr(then_branch);
                self.expr(else_branch);
            }
            Expr::Coalesce {
                expr: inner,
                default,
            } => {
                self.expr(inner);
                self.expr(default);
            }
            Expr::Range { start, end, .. } => {
                self.expr(start);
                self.expr(end);
            }
            Expr::Block { stmts, result } => {
                for (_, _, value, _) in stmts {
                    self.expr(value);
                }
                self.expr(result);
            }
        }
    }

    /// An event or the events of `alias` are given, as a value unless a
    /// field is read `off` them there and then.
    fn value(&mut self, alias: &str, off: bool) {
        if !off {
            self.values.insert(alias.to_string());
        }
    }

    /// The call `fname(arg, ...)`, what it gives read as [`Self::walk`] says.
    fn call(&mut self, fname: &str, arg: &Expr, off: bool) {
        // `f(alias.field)`, or `f(alias)`.
        let (of_field, whole) = match arg {
            Expr::Member { expr: obj, member } => match obj.as_ref() {
                Expr::Ident(name) => (Some((name, member)), None),
                _ => (None, None),
            },
            Expr::Ident(name) => (None, Some(name)),
            _ => (None, None),
        };
        // `collect(alias.field)` reads the events the alias took, and so do
        // `stddev(alias.field)` and the other window aggregates the match
        // does not carry (M24).
        if fname == "collect" || super::evaluator::CLOSURE_AGGREGATES.contains(&fname) {
            if let Some((alias, field)) = of_field {
                self.cfg.aliases_needing_events.insert(alias.clone());
                self.cfg.in_the_maps.read(alias, field);
            }
        }
        match (fname, of_field, whole) {
            // `collect(alias)` without a member returns the whole array (see
            // evaluator).
            ("collect", _, Some(alias)) => {
                self.cfg.aliases_needing_events.insert(alias.clone());
                self.value(alias, off);
            }
            ("first" | "last", _, Some(alias)) => self.value(alias, off),
            ("sum" | "avg" | "min" | "max" | "distinct_count", Some((alias, _)), _) => {
                self.cfg.aliases_needing_aggs.insert(alias.clone());
            }
            _ => {}
        }
    }

    /// `inner.member`. `alias.timestamp` reads a captured event's time, which
    /// the match event has for the aliases recorded here alone, and
    /// `alias.event_type` its type; `first(alias).timestamp`,
    /// `last(alias).timestamp` and `alias[i].timestamp` read them in the map of
    /// the event. Off anything else, the two may read those of any event the
    /// stream takes as a value.
    fn member(&mut self, inner: &Expr, member: &str) {
        self.name(member);
        let known = |name: &str| self.aliases.contains(&name);
        match inner {
            Expr::Ident(name) if known(name) => self.cfg.on_the_match.read(name, member),
            _ => match event_of(inner) {
                Some(name) if known(name) => self.cfg.in_the_maps.read(name, member),
                _ => self.of_values.read(member),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::types::TimesAndTypes;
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

    /// What a match with the steps `a`, `b` and `c` must carry for a stream
    /// that only filters on `expr`, in a program with no function.
    fn analyze(expr: &Expr) -> SequenceMatchConfig {
        let ops = [RuntimeOp::WhereExpr(expr.clone())];
        analyze_downstream_alias_needs(&ops, &["a", "b", "c"], &FxHashMap::default())
    }

    /// The steps whose time, and those whose type, are held there, in order.
    fn sorted(held: &TimesAndTypes) -> [Vec<&str>; 2] {
        [&held.times, &held.types].map(|aliases| {
            let mut aliases: Vec<&str> = aliases.iter().map(String::as_str).collect();
            aliases.sort_unstable();
            aliases
        })
    }

    /// What the match of a pattern `A as a -> all B as b -> C as c` carries
    /// for `operators` after it, in a program with functions.
    fn carried(operators: &str) -> SequenceMatchConfig {
        let vpl = format!(
            "connector Out = console()\n\n\
             fn kind(e: any) -> any:\n    return e.event_type\n\n\
             fn time(e: any) -> any:\n    let at = e[\"timestamp\"]\n    return at\n\n\
             fn same(e: any) -> any:\n    return e\n\n\
             fn through(e: any) -> any:\n    if true:\n        return kind(e)\n    \
             return through(e)\n\n\
             stream S = A as a -> all B as b -> C as c\n    .within(1m)\n    {operators}\n"
        );
        let program = varpulis_parser::parse(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
        let mut engine = super::super::Engine::new_sync();
        engine
            .load(&program)
            .unwrap_or_else(|e| panic!("{e}\n{vpl}"));
        let stream = engine.streams.remove("S").unwrap();
        match stream.operations.into_iter().next() {
            Some(RuntimeOp::Sequence(config)) => config,
            _ => panic!("no sequence first:\n{vpl}"),
        }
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

    /// The time and the type of a step's event are fields of the match for the
    /// steps they are read of, as `a.timestamp` or as `a_timestamp`, wherever
    /// an operator reads a name; and in no map.
    #[test]
    fn the_match_has_the_times_and_the_types_read_by_name() {
        for (operators, times, types) in [
            (
                ".emit(x: b.timestamp - a.timestamp)",
                vec!["a", "b"],
                vec![],
            ),
            (
                ".emit(x: b_timestamp - a_timestamp)",
                vec!["a", "b"],
                vec![],
            ),
            (".emit(x: a.event_type)", vec![], vec!["a"]),
            // An `.emit()` of names alone holds no expression.
            (
                ".emit(x: a_timestamp, y: c_event_type)",
                vec!["a"],
                vec!["c"],
            ),
            (
                ".where(a_event_type == \"A\")\n    .emit(x: 1)",
                vec![],
                vec!["a"],
            ),
            (".select(x: a_timestamp)", vec!["a"], vec![]),
            (".print(a_timestamp)\n    .emit(x: 1)", vec!["a"], vec![]),
            (
                ".log(data: b_event_type)\n    .emit(x: 1)",
                vec![],
                vec!["b"],
            ),
            (
                ".alert(message: \"{a_event_type} at {a_timestamp}\")\n    .emit(x: 1)",
                vec!["a"],
                vec!["a"],
            ),
            (
                ".window(2)\n    .aggregate(x: last(a_timestamp), y: last(c.event_type), \
                 sum: sum(b.v))",
                vec!["a"],
                vec!["c"],
            ),
            (
                ".window(2)\n    .aggregate(x: max(b_timestamp) - min(a_timestamp))",
                vec!["a", "b"],
                vec![],
            ),
            (
                ".window(2)\n    .pattern(p: es => es[0].a_timestamp > 0 and \
                 get(es[0], \"a_event_type\") == \"A\")\n    .emit(x: 1)",
                vec!["a"],
                vec!["a"],
            ),
            // Fields of the step.
            (".emit(x: a.v, y: a_v)", vec![], vec![]),
        ] {
            let config = carried(operators);
            assert_eq!(sorted(&config.on_the_match), [times, types], "{operators}");
            let none: [Vec<&str>; 2] = [vec![], vec![]];
            assert_eq!(sorted(&config.in_the_maps), none, "{operators}");
            for alias in ["a", "b", "c"] {
                assert!(
                    !config.aliases_needing_events.contains(alias),
                    "{operators}"
                );
                assert!(!config.aliases_needing_aggs.contains(alias), "{operators}");
            }
        }
    }

    /// A match goes out whole when nothing makes an event of its own before
    /// its end, a `.to()` or a line that names nothing.
    #[test]
    fn a_match_goes_out_whole_unless_an_operator_makes_an_event_first() {
        for (operators, whole) in [
            ("", true),
            (".where(a.v > 1)", true),
            (".emit()", true),
            (".window(2)", true),
            (".to(Out)\n    .emit(x: 1)", true),
            (".where(a.v > 1)\n    .print()\n    .emit(x: 1)", true),
            (".log(level: \"warn\")\n    .select(x: 1)", true),
            (".print(a.v)\n    .emit(x: 1)", false),
            (".log(data: a_v)\n    .emit(x: 1)", false),
            (".alert(message: \"{a_v}\")\n    .emit(x: 1)", false),
            (".emit(x: 1)\n    .to(Out)", false),
            (".emit(x: a.v + 1)\n    .print()", false),
            (".select(x: a.v)", false),
            (".select(x: a.v)\n    .emit()", false),
            (
                ".window(2)\n    .aggregate(n: count())\n    .to(Out)",
                false,
            ),
        ] {
            assert_eq!(carried(operators).whole, whole, "{operators}");
        }
    }

    /// The map of an event has its time or its type when something reads that
    /// name off one: at once, in a function called with it, in a lambda, by a
    /// key. A match that goes out whole has no more in its maps.
    #[test]
    fn an_event_taken_as_a_value_has_what_is_read_off_one() {
        for (operators, times, types) in [
            (".emit(x: first(b).timestamp)", vec!["b"], vec![]),
            (".emit(x: b[0].event_type)", vec![], vec!["b"]),
            (".emit(x: collect(b.event_type))", vec![], vec!["b"]),
            (
                ".to(Out)\n    .emit(x: last(a).event_type)",
                vec![],
                vec!["a"],
            ),
            (
                ".emit(x: collect(b).map(e => same(e).event_type))",
                vec![],
                vec!["b"],
            ),
            (".emit(x: kind(first(b)))", vec![], vec!["b"]),
            (".emit(x: through(b[0]))", vec![], vec!["b"]),
            (".emit(x: time(last(b)))", vec!["b"], vec![]),
            (
                ".emit(x: collect(b).map(e => e.event_type))",
                vec![],
                vec!["b"],
            ),
            (".emit(x: get(b[0], \"timestamp\"))", vec!["b"], vec![]),
            (
                ".where(kind(first(a)) == \"A\")\n    .emit(x: time(collect(b)[0]))",
                vec!["a", "b"],
                vec!["a", "b"],
            ),
            // Nothing asks it of the event, or only a field is read off it.
            (".emit(x: keys(b[0]))", vec![], vec![]),
            (".emit(x: first(b))", vec![], vec![]),
            (".emit(x: first(b), y: b.timestamp)", vec![], vec![]),
            (".to(Out)\n    .emit(x: first(b))", vec![], vec![]),
            (".select(x: collect(b))", vec![], vec![]),
            (".print()", vec![], vec![]),
            (
                ".emit(x: first(b).v, y: kind({\"event_type\": 1}))",
                vec![],
                vec![],
            ),
        ] {
            let config = carried(operators);
            assert_eq!(sorted(&config.in_the_maps), [times, types], "{operators}");
        }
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
}
