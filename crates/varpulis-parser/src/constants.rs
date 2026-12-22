//! Top-level constants, visible to the expressions streams evaluate.
//!
//! `let threshold = 100` then `.where(x > threshold)` used to read a field
//! named `threshold` from the event: the engine evaluated stream expressions
//! with no program variables in scope, and `const` values were not loaded at
//! all. So the rule compared `x` with nothing (no alert), or with whatever an
//! event carried under that name. A detection written with named thresholds
//! checked "ok" and never did what it said.
//!
//! A top-level `let` or `const` whose value folds to a literal now replaces
//! the name wherever a stream evaluates an expression. Arithmetic on
//! durations and numbers folds too (`const W = 2 * 5s` is `10s`), so a
//! constant reads the same in `.within(W)` as in `.within(2 * 5s)`. Constants are gathered
//! first, in order (one may use an earlier one), so a stream can use a
//! constant declared below it. The name is left alone where something closer
//! binds it: a sequence alias, a lambda parameter, a block's own `let`, and
//! the function position of a call. A `var` is never substituted, since its
//! value can change.
//!
//! The same holds in a function's body, in the branches of a merge, in a
//! join's `on`, and in every operator (`.select()`, `.pattern()`, `.fork()`
//! paths, ...), and in the parameters of a `connector`, of a `.from()` and of
//! a `.to()`. A function's parameters and the names its body assigns are its
//! own; a merge branch's and a join source's name are the stream's. These read
//! the constant's name as a field before, so
//! `fn f(v) return v + T` had no value, and a merge branch `.where(x > T)`
//! dropped every event.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};

use varpulis_core::ast::*;
use varpulis_core::floats::Floats;
use varpulis_core::span::Spanned;

use crate::error::{ParseError, ParseResult};
use crate::pest_parser::MAX_EXPRESSION_DEPTH;

/// The most nodes the program's constants may hold together.
///
/// One constant may hold two copies of another: `const k1 = [k0, k0]`,
/// `const k2 = [k1, k1]` doubles at each line, so the values are bounded as
/// they are built. A use in a stream is not counted: it copies a value the
/// program already holds, so a list of 10 000 indicators read by 100
/// streams is fine.
const MAX_CONSTANT_NODES: usize = 1_000_000;

/// Substitute top-level constants into stream expressions.
///
/// Refused, at the declaration or the statement that would hold it: a
/// constant deeper than [`MAX_EXPRESSION_DEPTH`] (`const k1 = [k0]`,
/// `const k2 = [k1]`, ... nests one level per line, and the passes after the
/// parse recurse once per level: a deep enough one overflowed the stack), an
/// expression that a substituted constant makes deeper than that, and
/// constants that hold more than [`MAX_CONSTANT_NODES`] together.
pub(crate) fn propagate(program: Program) -> ParseResult<Program> {
    let mut substitution = Substitution {
        known: HashMap::new(),
        nodes: Cell::new(0),
        counting: Cell::new(true),
        overflow: Cell::new(None),
    };
    let mut floats = Floats::default();
    floats.add(&program);
    gather(&program.statements, &floats, &mut substitution)?;
    substitution.counting.set(false);
    if substitution.known.is_empty() {
        return Ok(program);
    }
    let mut statements = Vec::with_capacity(program.statements.len());
    for s in program.statements {
        let node = stmt(s.node, &substitution);
        substitution.check(s.span.start)?;
        statements.push(Spanned::new(node, s.span));
    }
    Ok(Program { statements })
}

/// A constant's literal value, measured once.
struct Constant {
    value: Expr,
    /// Levels of nesting, the value itself included.
    depth: usize,
    /// Nodes it holds.
    nodes: usize,
}

/// What a substitution would have exceeded.
#[derive(Clone)]
enum Overflow {
    /// The named constant, substituted where it is used, nests too deep.
    Deep(String),
    /// The constants would hold more than [`MAX_CONSTANT_NODES`].
    Large,
}

/// The constants known so far, and what substituting them has cost.
struct Substitution {
    known: HashMap<String, Constant>,
    /// Nodes the constants built so far hold.
    nodes: Cell<usize>,
    /// Building constants, whose copies count in `nodes`.
    counting: Cell<bool>,
    /// The first limit a substitution would have exceeded; it was not made.
    overflow: Cell<Option<Overflow>>,
}

impl Substitution {
    /// The value of the constant `name` for a use `depth` levels deep, or
    /// `None` when it is not a constant or the copy would exceed a limit
    /// (recorded in `overflow`).
    fn value(&self, name: &str, depth: usize) -> Option<Expr> {
        let constant = self.known.get(name)?;
        // The value takes the place of the name, at its level.
        let overflow = if depth - 1 + constant.depth > MAX_EXPRESSION_DEPTH {
            Some(Overflow::Deep(name.to_string()))
        } else if self.counting.get() && self.nodes.get() + constant.nodes > MAX_CONSTANT_NODES {
            Some(Overflow::Large)
        } else {
            None
        };
        if let Some(overflow) = overflow {
            let first = self.overflow.take().unwrap_or(overflow);
            self.overflow.set(Some(first));
            return None;
        }
        if self.counting.get() {
            self.nodes.set(self.nodes.get() + constant.nodes);
        }
        Some(constant.value.clone())
    }

    /// The error for a limit exceeded by the statement at `position`.
    fn check(&self, position: usize) -> ParseResult<()> {
        let message = match self.overflow.take() {
            None => return Ok(()),
            Some(Overflow::Deep(name)) => format!(
                "Expression nesting exceeds maximum of {MAX_EXPRESSION_DEPTH} levels \
                 once constant `{name}` is substituted"
            ),
            Some(Overflow::Large) => format!(
                "The constants declared up to here hold more than {MAX_CONSTANT_NODES} nodes"
            ),
        };
        Err(ParseError::InvalidToken { position, message })
    }
}

/// The top-level `let` and `const` values that are literals once the earlier
/// constants are in, each as its declared type holds it: 5.0 for
/// `const N: float = 5` ([`Floats`]). A name declared `var` anywhere is left
/// out.
fn gather(
    statements: &[Spanned<Stmt>],
    floats: &Floats,
    substitution: &mut Substitution,
) -> ParseResult<()> {
    let mutable: HashSet<&str> = statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::VarDecl {
                mutable: true,
                name,
                ..
            } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    for s in statements {
        let (name, ty, value) = match &s.node {
            Stmt::VarDecl {
                mutable: false,
                name,
                ty,
                value,
            }
            | Stmt::ConstDecl { name, ty, value } => (name, ty, value),
            _ => continue,
        };
        if mutable.contains(name.as_str()) {
            continue;
        }
        let value = expr(value.clone(), substitution, &HashSet::new(), 1);
        substitution.check(s.span.start)?;
        let value = crate::optimize::fold_expr(value);
        // Arithmetic on a duration, or on an integer and a float, which the
        // optimizer leaves as written, is evaluated by the rule a duration
        // argument is read with: `const W = 2 * 5s` holds `10s`.
        let mut value = match measure(&value) {
            Some(_) => value,
            None => varpulis_core::validate::args::literal(&value).unwrap_or(value),
        };
        if let Some(ty) = ty {
            floats.hold_literal(&mut value, ty);
        }
        match measure(&value) {
            Some((depth, nodes)) => {
                if depth > MAX_EXPRESSION_DEPTH {
                    substitution
                        .overflow
                        .set(Some(Overflow::Deep(name.clone())));
                    substitution.check(s.span.start)?;
                }
                substitution.known.insert(
                    name.clone(),
                    Constant {
                        value,
                        depth,
                        nodes,
                    },
                );
            }
            None => {
                substitution.known.remove(name);
            }
        }
    }
    Ok(())
}

/// The depth and node count of a literal, or `None` for anything else.
fn measure(e: &Expr) -> Option<(usize, usize)> {
    let all = |items: &mut dyn Iterator<Item = &Expr>| {
        let (mut depth, mut nodes) = (0, 1);
        for item in items {
            let (d, n) = measure(item)?;
            depth = depth.max(d);
            nodes += n;
        }
        Some((depth + 1, nodes))
    };
    match e {
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_) => Some((1, 1)),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } if matches!(**expr, Expr::Int(_) | Expr::Float(_)) => Some((2, 2)),
        Expr::Array(items) => all(&mut items.iter()),
        Expr::Map(entries) => all(&mut entries.iter().map(|(_, v)| v)),
        _ => None,
    }
}

fn stmt(node: Stmt, sub: &Substitution) -> Stmt {
    match node {
        Stmt::StreamDecl {
            name,
            type_annotation,
            source,
            ops,
            op_spans,
        } => {
            let bound = bound_by_stream(&source, &ops);
            Stmt::StreamDecl {
                name,
                type_annotation,
                source: stream_source(source, sub, &bound),
                ops: ops
                    .into_iter()
                    .map(|op| stream_op(op, sub, &bound))
                    .collect(),
                op_spans,
            }
        }
        Stmt::PatternDecl {
            name,
            expr: pattern,
            within,
            partition_by,
        } => {
            // Every step binds its type and alias for the whole pattern,
            // whichever `and` / `or` it sits in.
            let bound: HashSet<String> = pattern
                .items()
                .into_iter()
                .flat_map(|i| [Some(i.event_type.clone()), i.alias.clone()])
                .flatten()
                .collect();
            Stmt::PatternDecl {
                name,
                expr: pattern_expr(pattern, sub, &bound),
                within: within.map(|w| expr(w, sub, &bound, 1)),
                partition_by: partition_by.map(|p| expr(p, sub, &bound, 1)),
            }
        }
        // A function a stream calls reads the constants too. Its parameters
        // and its own variables win over a constant of the same name, in
        // the whole body: they share one scope at run time.
        Stmt::FnDecl {
            name,
            params,
            ret,
            body,
        } => {
            let mut bound: HashSet<String> = params.iter().map(|p| p.name.clone()).collect();
            locals(&body, &mut bound);
            Stmt::FnDecl {
                name,
                params,
                ret,
                body: block(body, sub, &bound, 1),
            }
        }
        Stmt::ConnectorDecl {
            name,
            connector_type,
            params,
        } => Stmt::ConnectorDecl {
            name,
            connector_type,
            params: connector_params(params, sub, &HashSet::new()),
        },
        other => other,
    }
}

/// The parameters of a connector, a `.from()` or a `.to()`, each constant
/// they name replaced by its value.
fn connector_params(
    params: Vec<ConnectorParam>,
    sub: &Substitution,
    bound: &HashSet<String>,
) -> Vec<ConnectorParam> {
    params
        .into_iter()
        .map(|param| ConnectorParam {
            name: param.name,
            value: config_value(param.value, sub, bound, 1),
        })
        .collect()
}

/// [`expr`] for the value of a parameter.
fn config_value(
    value: ConfigValue,
    sub: &Substitution,
    bound: &HashSet<String>,
    depth: usize,
) -> ConfigValue {
    let all = |values: Vec<ConfigValue>| {
        values
            .into_iter()
            .map(|value| config_value(value, sub, bound, depth + 1))
            .collect()
    };
    match value {
        ConfigValue::Ident(name) if !bound.contains(&name) => {
            let constant = sub.value(&name, depth).and_then(config_literal);
            constant.unwrap_or(ConfigValue::Ident(name))
        }
        ConfigValue::Array(items) => ConfigValue::Array(all(items)),
        ConfigValue::Concat(parts) => ConfigValue::Concat(all(parts)),
        other => other,
    }
}

/// A constant's literal as the value of a parameter, or `None` for `null`
/// and a timestamp, which a parameter cannot hold: the name then stays, and
/// the validator refuses it (E061), as the name of a constant that is no
/// literal.
fn config_literal(literal: Expr) -> Option<ConfigValue> {
    Some(match literal {
        Expr::Bool(b) => ConfigValue::Bool(b),
        Expr::Int(n) => ConfigValue::Int(n),
        Expr::Float(f) => ConfigValue::Float(f),
        Expr::Str(s) => ConfigValue::Str(s),
        Expr::Duration(ns) => ConfigValue::Duration(ns),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match *expr {
            Expr::Int(n) => ConfigValue::Int(n.checked_neg()?),
            Expr::Float(f) => ConfigValue::Float(-f),
            _ => return None,
        },
        Expr::Array(items) => ConfigValue::Array(
            items
                .into_iter()
                .map(config_literal)
                .collect::<Option<_>>()?,
        ),
        Expr::Map(entries) => ConfigValue::Map(
            entries
                .into_iter()
                .map(|(key, value)| Some((key, config_literal(value)?)))
                .collect::<Option<_>>()?,
        ),
        _ => return None,
    })
}

/// The names a function body binds: its variables, its loop variables, and
/// what it assigns to.
fn locals(body: &[Spanned<Stmt>], bound: &mut HashSet<String>) {
    for s in body {
        match &s.node {
            Stmt::VarDecl { name, .. }
            | Stmt::ConstDecl { name, .. }
            | Stmt::Assignment { name, .. } => {
                bound.insert(name.clone());
            }
            Stmt::For { var, body, .. } => {
                bound.insert(var.clone());
                locals(body, bound);
            }
            Stmt::While { body, .. } => locals(body, bound),
            Stmt::If {
                then_branch,
                elif_branches,
                else_branch,
                ..
            } => {
                locals(then_branch, bound);
                for (_, branch) in elif_branches {
                    locals(branch, bound);
                }
                if let Some(branch) = else_branch {
                    locals(branch, bound);
                }
            }
            _ => {}
        }
    }
}

/// The statements of a function body, constants substituted. `depth` is
/// how deep the block sits in its declaration.
fn block(
    body: Vec<Spanned<Stmt>>,
    sub: &Substitution,
    bound: &HashSet<String>,
    depth: usize,
) -> Vec<Spanned<Stmt>> {
    body.into_iter()
        .map(|s| Spanned::new(body_stmt(s.node, sub, bound, depth), s.span))
        .collect()
}

fn body_stmt(node: Stmt, sub: &Substitution, bound: &HashSet<String>, depth: usize) -> Stmt {
    let e = |x: Expr| expr(x, sub, bound, depth);
    let inner = |b: Vec<Spanned<Stmt>>| block(b, sub, bound, depth + 1);
    match node {
        Stmt::Expr(x) => Stmt::Expr(e(x)),
        Stmt::VarDecl {
            mutable,
            name,
            ty,
            value,
        } => Stmt::VarDecl {
            mutable,
            name,
            ty,
            value: e(value),
        },
        Stmt::ConstDecl { name, ty, value } => Stmt::ConstDecl {
            name,
            ty,
            value: e(value),
        },
        Stmt::Assignment { name, value } => Stmt::Assignment {
            name,
            value: e(value),
        },
        Stmt::Return(value) => Stmt::Return(value.map(e)),
        Stmt::Emit { event_type, fields } => Stmt::Emit {
            event_type,
            fields: fields
                .into_iter()
                .map(|f| NamedArg {
                    name: f.name,
                    value: e(f.value),
                })
                .collect(),
        },
        Stmt::If {
            cond,
            then_branch,
            elif_branches,
            else_branch,
        } => Stmt::If {
            cond: e(cond),
            then_branch: inner(then_branch),
            elif_branches: elif_branches
                .into_iter()
                .map(|(c, b)| (e(c), inner(b)))
                .collect(),
            else_branch: else_branch.map(inner),
        },
        Stmt::For { var, iter, body } => Stmt::For {
            var,
            iter: e(iter),
            body: inner(body),
        },
        Stmt::While { cond, body } => Stmt::While {
            cond: e(cond),
            body: inner(body),
        },
        other => other,
    }
}

/// The steps' filters of a pattern, constants substituted, at every depth.
fn pattern_expr(
    pattern: SasePatternExpr,
    sub: &Substitution,
    bound: &HashSet<String>,
) -> SasePatternExpr {
    let all = |parts: Vec<SasePatternExpr>| -> Vec<SasePatternExpr> {
        parts
            .into_iter()
            .map(|p| pattern_expr(p, sub, bound))
            .collect()
    };
    match pattern {
        SasePatternExpr::Seq(items) => SasePatternExpr::Seq(
            items
                .into_iter()
                .map(|mut item| {
                    item.filter = item.filter.take().map(|f| expr(f, sub, bound, 1));
                    item
                })
                .collect(),
        ),
        SasePatternExpr::FollowedBy(parts) => SasePatternExpr::FollowedBy(all(parts)),
        SasePatternExpr::And(parts) => SasePatternExpr::And(all(parts)),
        SasePatternExpr::Or(parts) => SasePatternExpr::Or(all(parts)),
    }
}

/// Names a stream binds itself: its source and its aliases.
fn bound_by_stream(source: &StreamSource, ops: &[StreamOp]) -> HashSet<String> {
    let mut bound = HashSet::new();
    match source {
        StreamSource::Ident(name) => {
            bound.insert(name.clone());
        }
        StreamSource::IdentWithAlias { name, alias } => {
            bound.insert(name.clone());
            bound.insert(alias.clone());
        }
        StreamSource::IdentWithFilterAndAlias { name, alias, .. }
        | StreamSource::AllWithAlias { name, alias } => {
            bound.insert(name.clone());
            bound.extend(alias.clone());
        }
        StreamSource::Sequence(decl) => {
            for step in &decl.steps {
                bound.insert(step.alias.clone());
                bound.insert(step.event_type.clone());
            }
        }
        // A branch and a joined stream are read by their names
        // (`A.symbol == B.symbol`).
        StreamSource::Merge(decls) => {
            for decl in decls {
                bound.insert(decl.name.clone());
                bound.insert(decl.source.clone());
            }
        }
        StreamSource::Join(clauses) => {
            for clause in clauses {
                bound.insert(clause.name.clone());
                bound.insert(clause.source.clone());
            }
        }
        _ => {}
    }
    for op in ops {
        if let StreamOp::FollowedBy(clause) | StreamOp::Not(clause) = op {
            bound.insert(clause.event_type.clone());
            bound.extend(clause.alias.clone());
        }
    }
    bound
}

fn stream_source(
    source: StreamSource,
    sub: &Substitution,
    bound: &HashSet<String>,
) -> StreamSource {
    match source {
        StreamSource::IdentWithFilterAndAlias {
            name,
            filter,
            alias,
        } => StreamSource::IdentWithFilterAndAlias {
            name,
            filter: expr(filter, sub, bound, 1),
            alias,
        },
        StreamSource::Sequence(mut decl) => {
            for step in &mut decl.steps {
                step.filter = step.filter.take().map(|f| expr(f, sub, bound, 1));
            }
            StreamSource::Sequence(decl)
        }
        StreamSource::Timer(decl) => StreamSource::Timer(TimerDecl {
            interval: expr(decl.interval, sub, bound, 1),
            initial_delay: decl
                .initial_delay
                .map(|d| Box::new(expr(*d, sub, bound, 1))),
        }),
        StreamSource::Merge(decls) => StreamSource::Merge(
            decls
                .into_iter()
                .map(|mut decl| {
                    decl.filter = decl.filter.take().map(|f| expr(f, sub, bound, 1));
                    decl
                })
                .collect(),
        ),
        StreamSource::Join(clauses) => StreamSource::Join(
            clauses
                .into_iter()
                .map(|mut clause| {
                    clause.on = clause.on.take().map(|on| expr(on, sub, bound, 1));
                    clause
                })
                .collect(),
        ),
        StreamSource::FromConnector {
            event_type,
            connector_name,
            params,
        } => StreamSource::FromConnector {
            event_type,
            connector_name,
            params: connector_params(params, sub, bound),
        },
        other => other,
    }
}

fn stream_op(op: StreamOp, sub: &Substitution, bound: &HashSet<String>) -> StreamOp {
    let e = |x: Expr| expr(x, sub, bound, 1);
    let args = |a: Vec<NamedArg>| {
        a.into_iter()
            .map(|arg| NamedArg {
                name: arg.name,
                value: expr(arg.value, sub, bound, 1),
            })
            .collect()
    };
    match op {
        StreamOp::Where(x) => StreamOp::Where(e(x)),
        StreamOp::Filter(x) => StreamOp::Filter(e(x)),
        StreamOp::Having(x) => StreamOp::Having(e(x)),
        StreamOp::PartitionBy(x) => StreamOp::PartitionBy(e(x)),
        StreamOp::Within(x) => StreamOp::Within(e(x)),
        StreamOp::Limit(x) => StreamOp::Limit(e(x)),
        StreamOp::AllowedLateness(x) => StreamOp::AllowedLateness(e(x)),
        StreamOp::Emit {
            output_type,
            fields,
            target_context,
        } => StreamOp::Emit {
            output_type,
            fields: args(fields),
            target_context,
        },
        StreamOp::Tap(a) => StreamOp::Tap(args(a)),
        StreamOp::Watermark(a) => StreamOp::Watermark(args(a)),
        StreamOp::Log(a) => StreamOp::Log(args(a)),
        StreamOp::Print(xs) => StreamOp::Print(xs.into_iter().map(e).collect()),
        StreamOp::Select(items) => StreamOp::Select(
            items
                .into_iter()
                .map(|item| match item {
                    SelectItem::Alias(name, x) => SelectItem::Alias(name, e(x)),
                    field => field,
                })
                .collect(),
        ),
        StreamOp::Aggregate(items) => StreamOp::Aggregate(
            items
                .into_iter()
                .map(|item| AggItem {
                    alias: item.alias,
                    expr: e(item.expr),
                })
                .collect(),
        ),
        StreamOp::Window(w) => StreamOp::Window(WindowArgs {
            duration: e(w.duration),
            sliding: w.sliding.map(e),
            policy: w.policy,
            session_gap: w.session_gap.map(e),
            lag: w.lag.map(e),
        }),
        StreamOp::FollowedBy(mut clause) => {
            clause.filter = clause.filter.take().map(e);
            StreamOp::FollowedBy(clause)
        }
        StreamOp::Not(mut clause) => {
            clause.filter = clause.filter.take().map(e);
            StreamOp::Not(clause)
        }
        StreamOp::Process(x) => StreamOp::Process(e(x)),
        StreamOp::On(x) => StreamOp::On(e(x)),
        StreamOp::Map(x) => StreamOp::Map(e(x)),
        StreamOp::OnError(x) => StreamOp::OnError(e(x)),
        StreamOp::ToExpr(x) => StreamOp::ToExpr(e(x)),
        StreamOp::Distinct(x) => StreamOp::Distinct(x.map(e)),
        StreamOp::OrderBy(items) => StreamOp::OrderBy(
            items
                .into_iter()
                .map(|item| OrderItem {
                    expr: e(item.expr),
                    descending: item.descending,
                })
                .collect(),
        ),
        StreamOp::Pattern(def) => StreamOp::Pattern(PatternDef {
            name: def.name,
            matcher: e(def.matcher),
        }),
        StreamOp::Concurrent(a) => StreamOp::Concurrent(args(a)),
        StreamOp::Alert(a) => StreamOp::Alert(args(a)),
        StreamOp::Fork(paths) => StreamOp::Fork(
            paths
                .into_iter()
                .map(|path| ForkPath {
                    name: path.name,
                    ops: path
                        .ops
                        .into_iter()
                        .map(|op| stream_op(op, sub, bound))
                        .collect(),
                })
                .collect(),
        ),
        StreamOp::TrendAggregate(items) => StreamOp::TrendAggregate(
            items
                .into_iter()
                .map(|item| TrendAggItem {
                    alias: item.alias,
                    func: item.func,
                    arg: item.arg.map(e),
                })
                .collect(),
        ),
        StreamOp::Enrich(spec) => StreamOp::Enrich(EnrichSpec {
            connector_name: spec.connector_name,
            key_expr: Box::new(e(*spec.key_expr)),
            fields: spec.fields,
            cache_ttl: spec.cache_ttl.map(e),
            timeout: spec.timeout.map(e),
            fallback: spec.fallback.map(e),
        }),
        StreamOp::To {
            connector_name,
            params,
        } => StreamOp::To {
            connector_name,
            params: connector_params(params, sub, bound),
        },
        // No expression: settings.
        other @ (StreamOp::Collect
        | StreamOp::Any(_)
        | StreamOp::All
        | StreamOp::First
        | StreamOp::Context(_)
        | StreamOp::Score(_)
        | StreamOp::Forecast
        | StreamOp::SelectionMode(_)
        | StreamOp::EmissionMode(_)) => other,
    }
}

/// Substitute the constants of `sub` into `e`, except the names in `bound`.
/// `e` is `depth` levels deep in its statement.
fn expr(e: Expr, sub: &Substitution, bound: &HashSet<String>, depth: usize) -> Expr {
    let go = |x: Expr| expr(x, sub, bound, depth + 1);
    let boxed = |x: Box<Expr>| Box::new(expr(*x, sub, bound, depth + 1));
    match e {
        Expr::Ident(name) if !bound.contains(&name) => {
            sub.value(&name, depth).unwrap_or(Expr::Ident(name))
        }
        Expr::Binary { op, left, right } => Expr::Binary {
            op,
            left: boxed(left),
            right: boxed(right),
        },
        Expr::Unary { op, expr: inner } => Expr::Unary {
            op,
            expr: boxed(inner),
        },
        // The function position names a function, not a value: `lower(x)`
        // stays a call even if the program also has a constant `lower`.
        Expr::Call { func, args } => Expr::Call {
            func: match *func {
                Expr::Ident(name) => Box::new(Expr::Ident(name)),
                other => Box::new(go(other)),
            },
            args: args
                .into_iter()
                .map(|a| match a {
                    Arg::Positional(x) => Arg::Positional(go(x)),
                    Arg::Named(n, x) => Arg::Named(n, go(x)),
                })
                .collect(),
        },
        Expr::Member {
            expr: object,
            member,
        } => Expr::Member {
            expr: boxed(object),
            member,
        },
        Expr::OptionalMember {
            expr: object,
            member,
        } => Expr::OptionalMember {
            expr: boxed(object),
            member,
        },
        Expr::Index {
            expr: object,
            index,
        } => Expr::Index {
            expr: boxed(object),
            index: boxed(index),
        },
        Expr::Slice {
            expr: object,
            start,
            end,
        } => Expr::Slice {
            expr: boxed(object),
            start: start.map(boxed),
            end: end.map(boxed),
        },
        Expr::Array(items) => Expr::Array(items.into_iter().map(go).collect()),
        Expr::Map(entries) => Expr::Map(entries.into_iter().map(|(k, v)| (k, go(v))).collect()),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => Expr::If {
            cond: boxed(cond),
            then_branch: boxed(then_branch),
            else_branch: boxed(else_branch),
        },
        Expr::Coalesce { expr: x, default } => Expr::Coalesce {
            expr: boxed(x),
            default: boxed(default),
        },
        Expr::Range {
            start,
            end,
            inclusive,
        } => Expr::Range {
            start: boxed(start),
            end: boxed(end),
            inclusive,
        },
        // A lambda's parameters shadow constants of the same name in its body.
        Expr::Lambda { params, body } => {
            let mut inner = bound.clone();
            inner.extend(params.iter().cloned());
            let body = Box::new(expr(*body, sub, &inner, depth + 1));
            Expr::Lambda { params, body }
        }
        // So does a block's own `let`, from where it is bound on.
        Expr::Block { stmts, result } => {
            let mut inner = bound.clone();
            let stmts = stmts
                .into_iter()
                .map(|(name, ty, value, mutable)| {
                    let value = expr(value, sub, &inner, depth + 1);
                    inner.insert(name.clone());
                    (name, ty, value, mutable)
                })
                .collect();
            let result = Box::new(expr(*result, sub, &inner, depth + 1));
            Expr::Block { stmts, result }
        }
        literal => literal,
    }
}
