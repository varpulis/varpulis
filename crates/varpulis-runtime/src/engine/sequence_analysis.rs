//! The names of which a program reads every event a step took.
//!
//! A match holds the events of its steps ([`varpulis_core::parts`]), and one
//! that waits in a window holds them until the window closes. The first
//! event of a step, the last and their number are all that `b.x`, `count(b)`,
//! `first(b)` and `last(b)` read. `b[1]`, `collect(b)` and `sum(b.x)` read
//! every one.
//!
//! The question is asked once, as a program is loaded, of the whole of it and
//! by the name alone: a match goes on as it is to the streams below, and the
//! body of a function reads that of whatever stream calls it. A name too
//! many costs memory; one missed would lose a value.

use rustc_hash::FxHashSet;
use varpulis_core::ast::{Arg, Expr, Program, Stmt, StreamOp};

use super::evaluator::steps::reads_every_event;

/// The names of which an expression of `program` reads every event a step
/// took. A name that no step has may be among them.
pub(super) fn read_whole(program: &Program) -> FxHashSet<&str> {
    let mut names = FxHashSet::default();
    for stmt in &program.statements {
        match &stmt.node {
            Stmt::StreamDecl { source, ops, .. } => {
                for expr in source.expressions() {
                    walk(expr, &mut names);
                }
                for op in ops {
                    let walk = match op {
                        StreamOp::Aggregate(_) => walk_aggregate,
                        _ => walk,
                    };
                    for expr in op.expressions() {
                        walk(expr, &mut names);
                    }
                }
            }
            Stmt::PatternDecl { expr, .. } => {
                for condition in expr.items().into_iter().filter_map(|i| i.filter.as_ref()) {
                    walk(condition, &mut names);
                }
            }
            Stmt::FnDecl { body, .. } => {
                for stmt in body {
                    stmt.node
                        .each_expr(stmt.span, &mut |expr, _| walk(expr, &mut names));
                }
            }
            // Any other statement evaluates its expressions on no match.
            _ => {}
        }
    }
    names
}

/// Add to `names` the name of which `expr` may be the events: `b`, or `m.b`
/// by the alias `m` of a source, or of a step that took the match.
fn insert<'e>(expr: &'e Expr, names: &mut FxHashSet<&'e str>) {
    match expr {
        // `m.b` as an event, which the load writes `m.b.`.
        Expr::Member { expr, member } if member.is_empty() => insert(expr, names),
        Expr::Member { expr: of, member } | Expr::OptionalMember { expr: of, member }
            if matches!(**of, Expr::Ident(_)) =>
        {
            names.insert(member);
        }
        _ => walk(expr, names),
    }
}

/// [`walk`] for an item of an `.aggregate()`: its functions are over the
/// matches of a window, and read of each what their arguments do. `sum(b.x)`
/// adds the `b.x` of each match.
fn walk_aggregate<'e>(expr: &'e Expr, names: &mut FxHashSet<&'e str>) {
    match expr {
        Expr::Call { args, .. } => {
            for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                walk(arg, names);
            }
        }
        Expr::Binary { left, right, .. } => {
            walk_aggregate(left, names);
            walk_aggregate(right, names);
        }
        _ => walk(expr, names),
    }
}

/// Add to `names` each name that `expr` reads otherwise than as `b.x`,
/// `count(b)`, `first(b)` or `last(b)`.
fn walk<'e>(expr: &'e Expr, names: &mut FxHashSet<&'e str>) {
    match expr {
        Expr::Ident(name) => {
            names.insert(name);
        }
        Expr::Member { expr: of, .. } | Expr::OptionalMember { expr: of, .. }
            if matches!(**of, Expr::Ident(_)) => {}
        Expr::Index { expr: of, index } => {
            insert(of, names);
            walk(index, names);
        }
        Expr::Call { func, args } => {
            let function = match func.as_ref() {
                Expr::Ident(function) => function.as_str(),
                method => {
                    walk(method, names);
                    ""
                }
            };
            for (i, Arg::Positional(arg) | Arg::Named(_, arg)) in args.iter().enumerate() {
                match arg {
                    Expr::Ident(_)
                        if matches!(function, "count" | "first" | "last") && args.len() == 1 => {}
                    // Of `s.b`, the step is `s` or `b`.
                    Expr::Member { expr: of, .. } | Expr::OptionalMember { expr: of, .. }
                        if i == 0 && reads_every_event(function) =>
                    {
                        insert(of, names);
                        insert(arg, names);
                    }
                    _ => walk(arg, names),
                }
            }
        }
        _ => expr.each_child(&mut |child| walk(child, names)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names of `program`, those that `b` is among.
    fn whole(program: &str) -> bool {
        let program = varpulis_parser::parse(program).expect("parses");
        read_whole(&program).contains("b")
    }

    fn emitted(expr: &str) -> String {
        format!("stream S = A as a -> all B as b\n    .emit(x: {expr})\n")
    }

    #[test]
    fn the_first_the_last_and_the_count_do_not_need_every_event() {
        for expr in [
            "b.x",
            "b?.x",
            "b.LEN",
            "b.x.y",
            "count(b)",
            "first(b)",
            "last(b)",
            "first(b).x",
            "f(last(b))",
            "f(b.x)",
            "[b.x, count(b)]",
            "a.x",
            "m.b.x",
            "count(m.b)",
            "first(m.b).x",
        ] {
            assert!(!whole(&emitted(expr)), "{expr}");
        }
    }

    #[test]
    fn any_other_read_of_a_step_needs_every_event() {
        for expr in [
            "b[0]",
            "b[1].x",
            "b[a.i].x",
            "collect(b)",
            "collect(b.x)",
            "collect(b).map(x => x.v)",
            "sum(b.x)",
            "avg(b.x) + 1",
            "min(b.x)",
            "max(b.x)",
            "distinct_count(b.x)",
            "count_distinct(b.x)",
            "stddev(b.x)",
            "median(b.x)",
            "percentile(b.x, 0.9)",
            "ema(b.x, 3)",
            "a.xs.map(x => sum(b.x))",
            "if a.x > 1 then b[0].x else 0",
            "first(b[0])",
            // By the alias of the source of a stream that reads the matches.
            "m.b[1].x",
            "collect(m.b)",
            "sum(m.b.x)",
            // Read as an event of the step, or not: a name too many costs
            // nothing but memory.
            "b",
            "b[0:2]",
        ] {
            assert!(whole(&emitted(expr)), "{expr}");
        }
    }

    /// The function of an `.aggregate()` is over the window's matches, and
    /// `b.x` is what it reads of each.
    #[test]
    fn an_aggregate_reads_of_each_match_what_its_argument_does() {
        let aggregated = |expr: &str| {
            whole(&format!(
                "stream S = A as a -> all B as b\n    .window(5)\n    .aggregate(x: {expr})\n"
            ))
        };
        for expr in [
            "sum(b.x)",
            "max(b.x) - min(b.x)",
            "count_distinct(b.x)",
            "sum(count(b))",
            "first(first(b).x)",
        ] {
            assert!(!aggregated(expr), "{expr}");
        }
        for expr in ["sum(sum(b.x))", "1 + max(b[1].x)", "collect(b)"] {
            assert!(aggregated(expr), "{expr}");
        }
    }

    /// Wherever the program reads it: the match goes on to other streams,
    /// and a function reads that of the stream that calls it.
    #[test]
    fn a_step_is_read_from_anywhere_in_the_program() {
        const M: &str = "stream M = A as a -> all B as b\n\n";
        for read in [
            "stream S = M\n    .where(sum(b.x) > 1)\n    .emit(k: a.k)\n",
            "stream S = M\n    .window(5)\n    .aggregate(m: max(sum(b.x)))\n    .emit(m: m)\n",
            "stream S = M\n    .select(xs: collect(b.x))\n",
            "stream S = M\n    .print(b[0].x)\n",
            "stream S = M where sum(b.x) > 1 as m -> C as c\n    .emit(k: m.a_k)\n",
            "pattern P = M where sum(b.x) > 1 as m -> C as c within 1m\n\nstream S = P\n    .emit(k: m.a_k)\n",
            "fn total() -> float:\n    var t = 0.0\n    if a.k == 1:\n        t := sum(b.x)\n    return t\n",
        ] {
            assert!(whole(&format!("{M}{read}")), "{read}");
        }
        assert!(!whole(&format!(
            "{M}stream S = M\n    .where(count(b) > 1)\n    .emit(x: b.x, n: b.LEN, f: first(b).x)\n"
        )));
    }
}
