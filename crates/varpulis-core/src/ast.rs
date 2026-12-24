//! Abstract Syntax Tree for VPL

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::span::{Span, Spanned};
use crate::types::Type;

/// A complete VPL program
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Program {
    /// The top-level statements that make up the program.
    pub statements: Vec<Spanned<Stmt>>,
}

impl Program {
    /// Calls `f` with each expression of the program, at any depth, and where
    /// it is written: the place of its operator, or of its statement.
    pub(crate) fn each_expr<'p>(&'p self, f: &mut dyn FnMut(&'p Expr, Span)) {
        fn inside<'p>(e: &'p Expr, span: Span, f: &mut dyn FnMut(&'p Expr, Span)) {
            f(e, span);
            e.each_child(&mut |child| inside(child, span, f));
        }
        let mut each = |e: &'p Expr, span: Span| inside(e, span, f);
        for Spanned { node, span } in &self.statements {
            match node {
                Stmt::FnDecl { body, .. } => {
                    for stmt in body {
                        stmt.node.each_expr(stmt.span, &mut each);
                    }
                }
                Stmt::StreamDecl {
                    source,
                    ops,
                    op_spans,
                    ..
                } => {
                    for e in source.expressions() {
                        each(e, *span);
                    }
                    for (i, op) in ops.iter().enumerate() {
                        for e in op.expressions() {
                            each(e, op_spans.get(i).copied().unwrap_or(*span));
                        }
                    }
                }
                Stmt::PatternDecl {
                    expr,
                    within,
                    partition_by,
                    ..
                } => {
                    let filters = expr.items().into_iter().filter_map(|i| i.filter.as_ref());
                    for e in filters.chain(within).chain(partition_by) {
                        each(e, *span);
                    }
                }
                _ => node.each_expr(*span, &mut each),
            }
        }
    }

    /// [`Self::each_expr`], to change them: what an expression holds comes
    /// before it, so that `f` does not see what it writes.
    pub(crate) fn each_expr_mut(&mut self, f: &mut dyn FnMut(&mut Expr)) {
        fn inside(e: &mut Expr, f: &mut dyn FnMut(&mut Expr)) {
            e.each_child_mut(&mut |child| inside(child, f));
            f(e);
        }
        let mut each = |e: &mut Expr| inside(e, f);
        for Spanned { node, .. } in &mut self.statements {
            match node {
                Stmt::FnDecl { body, .. } => {
                    for stmt in body {
                        stmt.node.each_expr_mut(&mut each);
                    }
                }
                Stmt::StreamDecl { source, ops, .. } => {
                    source.expressions_mut().into_iter().for_each(&mut each);
                    for op in ops {
                        op.expressions_mut().into_iter().for_each(&mut each);
                    }
                }
                Stmt::PatternDecl {
                    expr,
                    within,
                    partition_by,
                    ..
                } => {
                    expr.each_filter_mut(&mut each);
                    within.iter_mut().chain(partition_by).for_each(&mut each);
                }
                _ => node.each_expr_mut(&mut each),
            }
        }
    }
}

/// Top-level statement
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Stmt {
    /// Connector declaration: `connector MyMqtt = mqtt (host: "localhost", port: 1883)`
    ConnectorDecl {
        /// Connector name.
        name: String,
        /// Connector protocol type (e.g., `"mqtt"`, `"kafka"`).
        connector_type: String,
        /// Connection parameters.
        params: Vec<ConnectorParam>,
    },
    /// Stream declaration: `stream X = Y` or `stream X = Y.where(...)`
    StreamDecl {
        /// Stream name.
        name: String,
        /// Optional type annotation for the stream.
        type_annotation: Option<Type>,
        /// Event source for this stream.
        source: StreamSource,
        /// Chained stream operations.
        ops: Vec<StreamOp>,
        /// Per-operation source spans (parallel to `ops`). Empty when spans unavailable.
        #[serde(default)]
        op_spans: Vec<crate::span::Span>,
    },
    /// Event declaration: `event X: ...`
    EventDecl {
        /// Event type name.
        name: String,
        /// Parent event type if this event extends another.
        extends: Option<String>,
        /// Fields declared on this event type.
        fields: Vec<Field>,
    },
    /// Type declaration: alias (`type X = Y`) or struct (`type X: field: T`).
    TypeDecl {
        /// Type name.
        name: String,
        /// The aliased type (alias form only).
        ty: Option<Type>,
        /// Struct fields (struct form only).
        fields: Vec<Field>,
    },
    /// Variable declaration: `let x = ...` or `var x = ...`
    VarDecl {
        /// Whether the variable can be reassigned.
        mutable: bool,
        /// Variable name.
        name: String,
        /// Optional type annotation.
        ty: Option<Type>,
        /// Initial value expression.
        value: Expr,
    },
    /// Constant declaration: `const X = ...`
    ConstDecl {
        /// Constant name.
        name: String,
        /// Optional type annotation.
        ty: Option<Type>,
        /// Constant value expression.
        value: Expr,
    },
    /// Function declaration: `fn x(...) -> T: ...`
    FnDecl {
        /// Function name.
        name: String,
        /// Function parameters.
        params: Vec<Param>,
        /// Optional return type.
        ret: Option<Type>,
        /// Function body statements.
        body: Vec<Spanned<Self>>,
    },
    /// Configuration block with name (e.g., `config mqtt { ... }`)
    ///
    /// **Deprecated:** Use `connector` declarations instead.
    /// ```vpl
    /// connector MyMqtt = mqtt (
    ///     broker: "localhost",
    ///     port: 1883,
    ///     topic: "events/#"
    /// )
    /// ```
    Config {
        /// Configuration block name.
        name: String,
        /// Configuration key-value items.
        items: Vec<ConfigItem>,
    },
    /// Import statement
    Import {
        /// Module path to import.
        path: String,
        /// Optional import alias.
        alias: Option<String>,
    },
    /// Import a WASM function as a UDF.
    /// Syntax: `import fn name(param: type, ...) -> return_type from "path.wasm"`
    ImportWasmFn {
        /// Function name (registered in UdfRegistry).
        name: String,
        /// Typed parameters.
        params: Vec<Param>,
        /// Return type (None defaults to Any).
        ret: Option<Type>,
        /// Path to the WASM module file.
        wasm_path: String,
    },
    /// Expression statement
    Expr(Expr),
    /// If statement
    If {
        /// Condition expression.
        cond: Expr,
        /// Statements to execute when the condition is true.
        then_branch: Vec<Spanned<Self>>,
        /// Optional else-if branches (condition, body pairs).
        elif_branches: Vec<(Expr, Vec<Spanned<Self>>)>,
        /// Optional else branch.
        else_branch: Option<Vec<Spanned<Self>>>,
    },
    /// For loop
    For {
        /// Loop variable name.
        var: String,
        /// Iterable expression.
        iter: Expr,
        /// Loop body statements.
        body: Vec<Spanned<Self>>,
    },
    /// While loop
    While {
        /// Loop condition.
        cond: Expr,
        /// Loop body statements.
        body: Vec<Spanned<Self>>,
    },
    /// Return statement
    Return(Option<Expr>),
    /// Break statement
    Break,
    /// Continue statement
    Continue,
    /// Emit event statement: `emit EventType(field1: expr1, field2: expr2)`
    Emit {
        /// Event type to emit.
        event_type: String,
        /// Named field values for the emitted event.
        fields: Vec<NamedArg>,
    },
    /// Variable assignment: `name := value`
    Assignment {
        /// Variable name to assign.
        name: String,
        /// New value expression.
        value: Expr,
    },
    /// SASE+ Pattern declaration: `pattern Name = SEQ(A, B+) within 1h partition by user_id`
    PatternDecl {
        /// Pattern name.
        name: String,
        /// SASE+ pattern expression.
        expr: SasePatternExpr,
        /// Optional time window constraint.
        within: Option<Expr>,
        /// Optional partition key expression.
        partition_by: Option<Expr>,
    },
    /// Context declaration: `context name (cores: [0, 1])`
    ContextDecl {
        /// Context name.
        name: String,
        /// Optional CPU core affinity list.
        cores: Option<Vec<usize>>,
    },
}

impl Stmt {
    /// Calls `f` with each expression that the statement, written at `span`,
    /// evaluates in a function's body, and the place of the statement that
    /// has it: this one, or one in its blocks.
    #[doc(hidden)]
    pub fn each_expr<'s>(&'s self, span: Span, f: &mut dyn FnMut(&'s Expr, Span)) {
        fn block<'s>(body: &'s [Spanned<Stmt>], f: &mut dyn FnMut(&'s Expr, Span)) {
            for stmt in body {
                stmt.node.each_expr(stmt.span, f);
            }
        }
        match self {
            Self::VarDecl { value, .. }
            | Self::ConstDecl { value, .. }
            | Self::Assignment { value, .. }
            | Self::Expr(value)
            | Self::Return(Some(value)) => f(value, span),
            Self::If {
                cond,
                then_branch,
                elif_branches,
                else_branch,
            } => {
                f(cond, span);
                block(then_branch, f);
                for (cond, branch) in elif_branches {
                    f(cond, span);
                    block(branch, f);
                }
                block(else_branch.as_deref().unwrap_or_default(), f);
            }
            Self::For { iter, body, .. } => {
                f(iter, span);
                block(body, f);
            }
            Self::While { cond, body } => {
                f(cond, span);
                block(body, f);
            }
            Self::Emit { fields, .. } => fields.iter().for_each(|field| f(&field.value, span)),
            // These evaluate nothing, and a declaration in a body does not
            // run.
            Self::Return(None)
            | Self::Break
            | Self::Continue
            | Self::StreamDecl { .. }
            | Self::EventDecl { .. }
            | Self::TypeDecl { .. }
            | Self::FnDecl { .. }
            | Self::ConnectorDecl { .. }
            | Self::Config { .. }
            | Self::Import { .. }
            | Self::ImportWasmFn { .. }
            | Self::PatternDecl { .. }
            | Self::ContextDecl { .. } => {}
        }
    }

    /// [`Self::each_expr`], to change them.
    pub(crate) fn each_expr_mut(&mut self, f: &mut dyn FnMut(&mut Expr)) {
        fn block(body: &mut [Spanned<Stmt>], f: &mut dyn FnMut(&mut Expr)) {
            for stmt in body {
                stmt.node.each_expr_mut(f);
            }
        }
        match self {
            Self::VarDecl { value, .. }
            | Self::ConstDecl { value, .. }
            | Self::Assignment { value, .. }
            | Self::Expr(value)
            | Self::Return(Some(value)) => f(value),
            Self::If {
                cond,
                then_branch,
                elif_branches,
                else_branch,
            } => {
                f(cond);
                block(then_branch, f);
                for (cond, branch) in elif_branches {
                    f(cond);
                    block(branch, f);
                }
                block(else_branch.as_deref_mut().unwrap_or_default(), f);
            }
            Self::For { iter, body, .. } => {
                f(iter);
                block(body, f);
            }
            Self::While { cond, body } => {
                f(cond);
                block(body, f);
            }
            Self::Emit { fields, .. } => fields.iter_mut().for_each(|field| f(&mut field.value)),
            _ => {}
        }
    }
}

/// Connector parameter: `host: "localhost"` or `port: 1883`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectorParam {
    /// Parameter name.
    pub name: String,
    /// Parameter value.
    pub value: ConfigValue,
}

/// SASE+ Pattern Expression for complex event processing.
///
/// Patterns are produced by the arrow syntax (`A -> all B as bs -> C`),
/// with `and` (both, any order) and `or` (either) combining steps:
/// `A -> (B and C) -> D`. A pattern without `and`/`or` is always a [`Seq`],
/// the only form older programs and plans hold.
///
/// [`Seq`]: SasePatternExpr::Seq
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SasePatternExpr {
    /// Sequence: A -> B -> C (or a single item, degenerate sequence)
    Seq(Vec<SasePatternItem>),
    /// A sequence one of whose steps is an `and` or an `or`:
    /// `A -> (B or C) -> D`. Each element is a step, in order.
    FollowedBy(Vec<SasePatternExpr>),
    /// `A and B and C`: every operand, in any order.
    And(Vec<SasePatternExpr>),
    /// `A or B or C`: any one operand.
    Or(Vec<SasePatternExpr>),
}

impl SasePatternExpr {
    /// Every item of the pattern, in source order.
    pub fn items(&self) -> Vec<&SasePatternItem> {
        let mut out = Vec::new();
        self.collect_items(&mut out);
        out
    }

    fn collect_items<'a>(&'a self, out: &mut Vec<&'a SasePatternItem>) {
        match self {
            Self::Seq(items) => out.extend(items.iter()),
            Self::FollowedBy(parts) | Self::And(parts) | Self::Or(parts) => {
                for p in parts {
                    p.collect_items(out);
                }
            }
        }
    }

    /// Calls `f` with the condition of each item, in source order, to change
    /// it.
    fn each_filter_mut(&mut self, f: &mut dyn FnMut(&mut Expr)) {
        match self {
            Self::Seq(items) => items
                .iter_mut()
                .filter_map(|i| i.filter.as_mut())
                .for_each(f),
            Self::FollowedBy(parts) | Self::And(parts) | Self::Or(parts) => {
                for part in parts {
                    part.each_filter_mut(f);
                }
            }
        }
    }
}

impl StreamSource {
    /// The expressions the source holds: a filter, the steps' filters and
    /// bounds, a timer's period and delay, the branches' filters and the
    /// joins' conditions.
    pub fn expressions(&self) -> Vec<&Expr> {
        match self {
            Self::IdentWithFilterAndAlias { filter, .. } => vec![filter],
            Self::Sequence(decl) => {
                let mut out: Vec<&Expr> = decl.timeout.iter().map(|t| &**t).collect();
                for step in &decl.steps {
                    out.extend(step.filter.iter());
                    out.extend(step.timeout.iter().map(|t| &**t));
                }
                out
            }
            Self::Timer(decl) => {
                let mut out = vec![&decl.interval];
                out.extend(decl.initial_delay.iter().map(|d| &**d));
                out
            }
            Self::Merge(decls) => decls.iter().filter_map(|d| d.filter.as_ref()).collect(),
            Self::Join(clauses) => clauses.iter().filter_map(|c| c.on.as_ref()).collect(),
            Self::Ident(_)
            | Self::IdentWithAlias { .. }
            | Self::AllWithAlias { .. }
            | Self::FromConnector { .. } => Vec::new(),
        }
    }

    /// [`StreamSource::expressions`], to change them.
    pub fn expressions_mut(&mut self) -> Vec<&mut Expr> {
        match self {
            Self::IdentWithFilterAndAlias { filter, .. } => vec![filter],
            Self::Sequence(decl) => {
                let mut out: Vec<&mut Expr> = decl.timeout.iter_mut().map(|t| &mut **t).collect();
                for step in &mut decl.steps {
                    out.extend(step.filter.iter_mut());
                    out.extend(step.timeout.iter_mut().map(|t| &mut **t));
                }
                out
            }
            Self::Timer(decl) => {
                let mut out = vec![&mut decl.interval];
                out.extend(decl.initial_delay.iter_mut().map(|d| &mut **d));
                out
            }
            Self::Merge(decls) => {
                let filters = decls.iter_mut().filter_map(|d| d.filter.as_mut());
                filters.collect()
            }
            Self::Join(clauses) => clauses.iter_mut().filter_map(|c| c.on.as_mut()).collect(),
            Self::Ident(_)
            | Self::IdentWithAlias { .. }
            | Self::AllWithAlias { .. }
            | Self::FromConnector { .. } => Vec::new(),
        }
    }
}

impl StreamOp {
    /// The expressions the operator holds, those of the operators nested in
    /// it included (a `.fork()` path's). The topic of a `.to()` is one where
    /// it reads a path, and none where strings and names make it.
    pub fn expressions(&self) -> Vec<&Expr> {
        fn named(args: &[NamedArg]) -> Vec<&Expr> {
            args.iter().map(|a| &a.value).collect()
        }
        match self {
            Self::Where(e)
            | Self::Having(e)
            | Self::PartitionBy(e)
            | Self::Limit(e)
            | Self::Map(e)
            | Self::Filter(e)
            | Self::ToExpr(e)
            | Self::Process(e)
            | Self::OnError(e)
            | Self::On(e)
            | Self::Within(e)
            | Self::AllowedLateness(e) => vec![e],
            Self::Select(items) => items
                .iter()
                .filter_map(|item| match item {
                    SelectItem::Alias(_, e) => Some(e),
                    SelectItem::Field(_) => None,
                })
                .collect(),
            Self::Window(w) => [
                Some(&w.duration),
                w.sliding.as_ref(),
                w.policy.as_ref(),
                w.session_gap.as_ref(),
                w.lag.as_ref(),
            ]
            .into_iter()
            .flatten()
            .collect(),
            Self::Aggregate(items) => items.iter().map(|item| &item.expr).collect(),
            Self::OrderBy(items) => items.iter().map(|item| &item.expr).collect(),
            Self::Distinct(e) => e.iter().collect(),
            Self::Tap(args)
            | Self::Log(args)
            | Self::Concurrent(args)
            | Self::Watermark(args)
            | Self::Alert(args) => named(args),
            Self::Emit { fields, .. } => named(fields),
            Self::Print(exprs) => exprs.iter().collect(),
            Self::Pattern(def) => vec![&def.matcher],
            Self::FollowedBy(clause) | Self::Not(clause) => clause.filter.iter().collect(),
            Self::Fork(paths) => paths
                .iter()
                .flat_map(|path| path.ops.iter().flat_map(Self::expressions))
                .collect(),
            Self::TrendAggregate(items) => {
                items.iter().filter_map(|item| item.arg.as_ref()).collect()
            }
            Self::Enrich(spec) => {
                let mut out = vec![&*spec.key_expr];
                out.extend(
                    [&spec.cache_ttl, &spec.timeout, &spec.fallback]
                        .into_iter()
                        .filter_map(Option::as_ref),
                );
                out
            }
            Self::To { params, .. } => {
                let held = params.iter().filter_map(|param| match &param.value {
                    ConfigValue::Expr(e) => Some(&**e),
                    _ => None,
                });
                held.collect()
            }
            Self::Collect
            | Self::Any(_)
            | Self::All
            | Self::First
            | Self::Context(_)
            | Self::Score(_)
            | Self::Forecast
            | Self::SelectionMode(_)
            | Self::EmissionMode(_) => Vec::new(),
        }
    }
}

impl StreamOp {
    /// [`StreamOp::expressions`], to change them.
    pub fn expressions_mut(&mut self) -> Vec<&mut Expr> {
        fn named(args: &mut [NamedArg]) -> Vec<&mut Expr> {
            args.iter_mut().map(|a| &mut a.value).collect()
        }
        match self {
            Self::Where(e)
            | Self::Having(e)
            | Self::PartitionBy(e)
            | Self::Limit(e)
            | Self::Map(e)
            | Self::Filter(e)
            | Self::ToExpr(e)
            | Self::Process(e)
            | Self::OnError(e)
            | Self::On(e)
            | Self::Within(e)
            | Self::AllowedLateness(e) => vec![e],
            Self::Select(items) => items
                .iter_mut()
                .filter_map(|item| match item {
                    SelectItem::Alias(_, e) => Some(e),
                    SelectItem::Field(_) => None,
                })
                .collect(),
            Self::Window(w) => [
                Some(&mut w.duration),
                w.sliding.as_mut(),
                w.policy.as_mut(),
                w.session_gap.as_mut(),
                w.lag.as_mut(),
            ]
            .into_iter()
            .flatten()
            .collect(),
            Self::Aggregate(items) => items.iter_mut().map(|item| &mut item.expr).collect(),
            Self::OrderBy(items) => items.iter_mut().map(|item| &mut item.expr).collect(),
            Self::Distinct(e) => e.iter_mut().collect(),
            Self::Tap(args)
            | Self::Log(args)
            | Self::Concurrent(args)
            | Self::Watermark(args)
            | Self::Alert(args) => named(args),
            Self::Emit { fields, .. } => named(fields),
            Self::Print(exprs) => exprs.iter_mut().collect(),
            Self::Pattern(def) => vec![&mut def.matcher],
            Self::FollowedBy(clause) | Self::Not(clause) => clause.filter.iter_mut().collect(),
            Self::Fork(paths) => paths
                .iter_mut()
                .flat_map(|path| path.ops.iter_mut().flat_map(Self::expressions_mut))
                .collect(),
            Self::TrendAggregate(items) => items
                .iter_mut()
                .filter_map(|item| item.arg.as_mut())
                .collect(),
            Self::Enrich(spec) => {
                let mut out = vec![&mut *spec.key_expr];
                out.extend(
                    [&mut spec.cache_ttl, &mut spec.timeout, &mut spec.fallback]
                        .into_iter()
                        .filter_map(Option::as_mut),
                );
                out
            }
            Self::To { params, .. } => {
                let held = params
                    .iter_mut()
                    .filter_map(|param| match &mut param.value {
                        ConfigValue::Expr(e) => Some(&mut **e),
                        _ => None,
                    });
                held.collect()
            }
            Self::Collect
            | Self::Any(_)
            | Self::All
            | Self::First
            | Self::Context(_)
            | Self::Score(_)
            | Self::Forecast
            | Self::SelectionMode(_)
            | Self::EmissionMode(_) => Vec::new(),
        }
    }
}

/// Item in a SASE+ sequence with optional Kleene operator
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SasePatternItem {
    /// Event type name
    pub event_type: String,
    /// Optional alias for the event
    pub alias: Option<String>,
    /// Kleene operator: None, Plus (+), Star (*), Optional (?)
    pub kleene: Option<KleeneOp>,
    /// Optional filter condition
    pub filter: Option<Expr>,
    /// Monotonic operator: .increasing(field) / .decreasing(field)
    pub monotonic: Option<MonotonicOp>,
}

/// Kleene operators for SASE+ patterns
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KleeneOp {
    /// One or more (+)
    Plus,
    /// Zero or more (*)
    Star,
    /// Zero or one (?)
    Optional,
}

/// Monotonic operators: syntactic sugar for self-referencing Kleene predicates
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MonotonicOp {
    /// .increasing(field) — each value > previous
    Increasing(String),
    /// .decreasing(field) — each value < previous
    Decreasing(String),
}

impl MonotonicOp {
    /// The field whose values rise or fall.
    pub(crate) fn field(&self) -> &str {
        match self {
            Self::Increasing(field) | Self::Decreasing(field) => field,
        }
    }
}

/// Stream source
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum StreamSource {
    /// Reference to existing stream with optional alias
    Ident(String),
    /// Event type with optional alias: `EventType as alias`
    IdentWithAlias {
        /// Event type or stream name.
        name: String,
        /// Alias for the source.
        alias: String,
    },
    /// Source event type with inline filter and optional alias.
    /// Example: `EventType where status == "failed" as f1`
    IdentWithFilterAndAlias {
        /// Event type or stream name.
        name: String,
        /// Inline filter expression.
        filter: Expr,
        /// Optional alias for the source.
        alias: Option<String>,
    },
    /// Event type with all quantifier and optional alias: `all EventType as alias`
    AllWithAlias {
        /// Event type name.
        name: String,
        /// Optional alias for the source.
        alias: Option<String>,
    },
    /// From connector: `EventType.from(Connector, topic: "...", qos: 1)`
    FromConnector {
        /// Event type to receive from the connector.
        event_type: String,
        /// Connector name to read from.
        connector_name: String,
        /// Additional connector parameters.
        params: Vec<ConnectorParam>,
    },
    /// Merge multiple streams
    Merge(Vec<InlineStreamDecl>),
    /// Join multiple streams
    Join(Vec<JoinClause>),
    /// Sequence construct: `sequence(step1: Event1, step2: Event2 where cond, ...)`
    Sequence(SequenceDecl),
    /// Periodic timer source: `timer(5s)` or `timer(5s, initial_delay: 1s)`
    Timer(TimerDecl),
}

/// Timer declaration for periodic event generation
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimerDecl {
    /// Interval between timer fires (duration expression)
    pub interval: Expr,
    /// Optional initial delay before first fire
    pub initial_delay: Option<Box<Expr>>,
}

/// Sequence declaration for temporal event correlation
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SequenceDecl {
    /// Whether to match all first events or just one
    pub match_all: bool,
    /// Global timeout for the sequence
    pub timeout: Option<Box<Expr>>,
    /// Named steps in the sequence
    pub steps: Vec<SequenceStepDecl>,
}

/// A single step in a sequence declaration
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SequenceStepDecl {
    /// Alias for the captured event
    pub alias: String,
    /// Event type to match
    pub event_type: String,
    /// Optional filter condition
    pub filter: Option<Expr>,
    /// Optional timeout for this step
    pub timeout: Option<Box<Expr>>,
}

/// Inline stream declaration used in merge/join
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InlineStreamDecl {
    /// Name alias for this inline stream.
    pub name: String,
    /// Source event type or stream name.
    pub source: String,
    /// Optional filter condition for this source.
    pub filter: Option<Expr>,
}

/// Join type for stream correlation
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinType {
    /// Inner join (default): the matches, one event of each source.
    #[default]
    Inner,
    /// Left join: the matches, and each event of the first source that is in
    /// none, once, alone.
    Left,
    /// Right join: the matches, and each event of the second source that is in
    /// none.
    Right,
    /// Full join: the matches, and each event of either source that is in none.
    Full,
}

/// Join clause
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinClause {
    /// Name alias for this join source.
    pub name: String,
    /// Source event type or stream name.
    pub source: String,
    /// Optional join condition expression.
    pub on: Option<Expr>,
    /// Type of join (inner, left, right, full).
    #[serde(default)]
    pub join_type: JoinType,
}

/// Stream operation (method call on stream)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum StreamOp {
    /// Filter: `.where(cond)`
    Where(Expr),
    /// Projection: `.select(fields)`
    Select(Vec<SelectItem>),
    /// Window: `.window(duration, ...)`
    Window(WindowArgs),
    /// Aggregation: `.aggregate(...)`
    Aggregate(Vec<AggItem>),
    /// Having: `.having(cond)` - filter after aggregation
    Having(Expr),
    /// Partitioning: `.partition_by(key)`
    PartitionBy(Expr),
    /// Ordering: `.order_by(...)`
    OrderBy(Vec<OrderItem>),
    /// Limit: `.limit(n)`
    Limit(Expr),
    /// Distinct: `.distinct(expr?)`
    Distinct(Option<Expr>),
    /// Map: `.map(fn)`
    Map(Expr),
    /// Filter with lambda: `.filter(fn)`
    Filter(Expr),
    /// Tap for observability: `.tap(...)`
    Tap(Vec<NamedArg>),
    /// Print a line on stderr: `.print(...)` or `.print("message", expr)`
    Print(Vec<Expr>),
    /// Log with level: `.log(level: "info", message: "...", data: expr)`
    Log(Vec<NamedArg>),
    /// Emit output: `.emit(fields...)` or `.emit as Type (fields...)`
    Emit {
        /// Optional type cast: `.emit as Alert (...)`
        output_type: Option<String>,
        /// Field mappings
        fields: Vec<NamedArg>,
        /// Optional target context for cross-context emit: `.emit(context: ctx_name, ...)`
        target_context: Option<String>,
    },
    /// Send to connector: `.to(Connector, topic: "...", method: "POST")`
    To {
        /// Target connector name.
        connector_name: String,
        /// Sink parameters (topic, method, etc.).
        params: Vec<ConnectorParam>,
    },
    /// Send to destination (legacy): `.to(target)`
    ToExpr(Expr),
    /// Pattern matching: `.pattern(...)`
    Pattern(PatternDef),
    /// Concurrent processing: `.concurrent(...)`
    Concurrent(Vec<NamedArg>),
    /// Process with function: `.process(fn)`
    Process(Expr),
    /// Error handler: `.on_error(fn)`
    OnError(Expr),
    /// Collect results: `.collect()`
    Collect,
    /// Join condition: `.on(expr)`
    On(Expr),
    /// Followed-by sequence: `-> EventType where condition as alias`
    FollowedBy(FollowedByClause),
    /// Timeout constraint: `.within(duration)`
    Within(Expr),
    /// Negation: `.not(EventType where condition)`
    Not(FollowedByClause),
    /// Fork into multiple parallel paths: `.fork(path1: ..., path2: ...)`
    Fork(Vec<ForkPath>),
    /// Wait for any path to complete: `.any()` or `.any(n)` for at least n
    Any(Option<usize>),
    /// Wait for all paths to complete: `.all()`
    All,
    /// Wait for first path to complete: `.first()`
    First,
    /// Assign stream to a context: `.context(name)`
    Context(String),
    /// Watermark configuration: `.watermark(out_of_order: 10s)`
    Watermark(Vec<NamedArg>),
    /// Allowed lateness for late data: `.allowed_lateness(30s)`
    AllowedLateness(Expr),
    /// Trend aggregation over Kleene patterns (Hamlet engine):
    /// `.trend_aggregate(count: count_trends(), events: count_events(rising))`
    TrendAggregate(Vec<TrendAggItem>),
    /// ONNX model scoring: `.score(model: "path.onnx", inputs: [...], outputs: [...])`
    Score(ScoreSpec),
    /// `.forecast(...)`, which the engine refuses at load (E090) until it is
    /// rewritten. Its arguments are read past, whatever they are.
    Forecast,
    /// External connector enrichment: `.enrich(WeatherAPI, key: t.city, fields: [forecast, humidity], cache_ttl: 5m)`
    Enrich(EnrichSpec),
    /// Alert notification: `.alert(webhook: "https://...", message: "Alert: {field}")`
    Alert(Vec<NamedArg>),
    /// SASE+ selection mode: `.strict()`, `.stnm()`, or `.stam()`.
    /// Controls how runs are spawned and which events extend them.
    SelectionMode(SelectionMode),
    /// SASE+ emission mode: `.each()`, `.longest()`, or `.subsets()`.
    /// Controls how many MatchResults each completed run produces.
    EmissionMode(EmissionMode),
}

/// SASE+ selection strategy. See `crates/varpulis-sase/src/types.rs::SelectionStrategy`
/// for the runtime equivalent. Mirrored here so the parser/AST don't depend on sase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SelectionMode {
    /// Strict contiguity — events must be adjacent in the stream
    Strict,
    /// Skip-till-next-match — one maximal non-overlapping match per anchor
    Stnm,
    /// Skip-till-any-match — overlapping runs from every anchor (paper-correct)
    Stam,
}

/// SASE+ emission mode. See `crates/varpulis-sase/src/types.rs::EmissionMode`
/// for the runtime equivalent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EmissionMode {
    /// Emit on every Kleene event extension (default for non-monotonic)
    Each,
    /// Emit once with the longest captured sequence (default for `.increasing()`/`.decreasing()`)
    Longest,
    /// Emit one match per non-empty subset of the Kleene capture (paper-correct STAM verbose)
    Subsets,
}

/// A path in a fork construct
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForkPath {
    /// Name of the path
    pub name: String,
    /// Sequence of operations for this path
    pub ops: Vec<StreamOp>,
}

/// Item in a trend_aggregate operation
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrendAggItem {
    /// Output alias for the aggregation result
    pub alias: String,
    /// Aggregation function name: "count_trends", "count_events", "sum_trends", etc.
    pub func: String,
    /// Optional argument (field reference for sum/avg/min/max, alias for count_events)
    pub arg: Option<Expr>,
}

/// Specification for ONNX model scoring
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScoreSpec {
    /// Path to the ONNX model file.
    pub model_path: String,
    /// Input tensor names to feed from event fields.
    pub inputs: Vec<String>,
    /// Output tensor names to extract as event fields.
    pub outputs: Vec<String>,
    /// Enable GPU acceleration (default: false)
    #[serde(default)]
    pub gpu: bool,
    /// Batch size for inference (default: 1, >1 enables batch mode)
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// GPU device ID (default: 0)
    #[serde(default)]
    pub device_id: i32,
}

const fn default_batch_size() -> usize {
    1
}

/// Specification for external connector enrichment
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnrichSpec {
    /// Name of the connector to use for lookups
    pub connector_name: String,
    /// Expression to evaluate as the lookup key
    pub key_expr: Box<Expr>,
    /// Fields to extract from the enrichment response
    pub fields: Vec<String>,
    /// Cache TTL (optional, duration expression)
    pub cache_ttl: Option<Expr>,
    /// Timeout for the enrichment request (optional, duration expression)
    pub timeout: Option<Expr>,
    /// Fallback value when lookup fails (optional)
    pub fallback: Option<Expr>,
}

/// Followed-by clause for temporal sequences
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FollowedByClause {
    /// Event type to match
    pub event_type: String,
    /// Optional filter condition
    pub filter: Option<Expr>,
    /// Optional alias for captured event
    pub alias: Option<String>,
    /// Whether to match all events (true) or just one (false)
    pub match_all: bool,
    /// Monotonic operator: .increasing(field) / .decreasing(field)
    pub monotonic: Option<MonotonicOp>,
}

/// Select item in projection
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SelectItem {
    /// Simple field reference
    Field(String),
    /// Aliased expression: `alias: expr`
    Alias(String, Expr),
}

/// Aggregation item
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AggItem {
    /// Output field name for the aggregation result.
    pub alias: String,
    /// Aggregation expression (e.g., `avg(temperature)`).
    pub expr: Expr,
}

/// Order item
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderItem {
    /// Expression to sort by.
    pub expr: Expr,
    /// Whether to sort in descending order.
    pub descending: bool,
}

/// Window arguments
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowArgs {
    /// Window duration (tumbling window size).
    pub duration: Expr,
    /// Optional slide interval for sliding windows.
    pub sliding: Option<Expr>,
    /// Optional eviction policy expression.
    pub policy: Option<Expr>,
    /// Session window gap duration (syntax: `.window(session: 5m)`)
    pub session_gap: Option<Expr>,
    /// A join's lag (syntax: `.window(1m, lag: 5m)`): an event comes too
    /// late when it is older than the newest clock less the lag and the
    /// window. One window when absent.
    #[serde(default)]
    pub lag: Option<Expr>,
}

/// Pattern definition
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PatternDef {
    /// Pattern name.
    pub name: String,
    /// Matcher expression for the pattern.
    pub matcher: Expr,
}

/// Named argument: `name: value`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NamedArg {
    /// Argument name.
    pub name: String,
    /// Argument value expression.
    pub value: Expr,
}

/// Field in event declaration
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    /// Field name.
    pub name: String,
    /// Field type.
    pub ty: Type,
    /// Whether the field is optional.
    pub optional: bool,
}

/// Function parameter
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Param {
    /// Parameter name.
    pub name: String,
    /// Parameter type.
    pub ty: Type,
}

/// Expression
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Expr {
    /// Null literal.
    Null,
    /// Boolean literal.
    Bool(bool),
    /// Integer literal.
    Int(i64),
    /// Floating-point literal.
    Float(f64),
    /// String literal.
    Str(Arc<str>),
    /// Duration literal in nanoseconds.
    Duration(u64),
    /// Timestamp literal in nanoseconds since epoch.
    Timestamp(i64),

    /// Array literal: `[1, 2, 3]`.
    Array(Vec<Self>),
    /// Map literal: `{key: value, ...}`.
    Map(Vec<(String, Self)>),

    /// Identifier reference.
    Ident(String),

    /// Binary operation: `left op right`.
    Binary {
        /// The binary operator.
        op: BinOp,
        /// Left operand.
        left: Box<Self>,
        /// Right operand.
        right: Box<Self>,
    },

    /// Unary operation: `op expr`.
    Unary {
        /// The unary operator.
        op: UnaryOp,
        /// Operand expression.
        expr: Box<Self>,
    },

    /// Member access: `expr.member`.
    Member {
        /// Object expression.
        expr: Box<Self>,
        /// Member name to access.
        member: String,
    },

    /// Optional member access: `expr?.member`.
    OptionalMember {
        /// Object expression (may be null).
        expr: Box<Self>,
        /// Member name to access.
        member: String,
    },

    /// Index access: `expr[index]`.
    Index {
        /// Collection expression.
        expr: Box<Self>,
        /// Index expression.
        index: Box<Self>,
    },

    /// Slice: `expr[start:end]`.
    Slice {
        /// Collection expression.
        expr: Box<Self>,
        /// Optional start index.
        start: Option<Box<Self>>,
        /// Optional end index.
        end: Option<Box<Self>>,
    },

    /// Function call: `func(args)`.
    Call {
        /// Function expression to call.
        func: Box<Self>,
        /// Arguments to the function.
        args: Vec<Arg>,
    },

    /// Lambda: `x => expr` or `(x, y) => expr`.
    Lambda {
        /// Lambda parameter names.
        params: Vec<String>,
        /// Lambda body expression.
        body: Box<Self>,
    },

    /// Conditional expression: `if cond then a else b`.
    If {
        /// Condition expression.
        cond: Box<Self>,
        /// Value when true.
        then_branch: Box<Self>,
        /// Value when false.
        else_branch: Box<Self>,
    },

    /// Null coalescing: `expr ?? default`.
    Coalesce {
        /// Expression that may be null.
        expr: Box<Self>,
        /// Fallback value when expr is null.
        default: Box<Self>,
    },

    /// Range: `start..end` or `start..=end`.
    Range {
        /// Range start.
        start: Box<Self>,
        /// Range end.
        end: Box<Self>,
        /// Whether the end is inclusive (`..=`).
        inclusive: bool,
    },

    /// A lambda's block, `x => { ... }`: its `let` and `var` declarations,
    /// then the expression that gives its value.
    Block {
        /// Local bindings: (name, optional type, value, is_mutable).
        stmts: Vec<(String, Option<Type>, Self, bool)>,
        /// Final expression that produces the block's value.
        result: Box<Self>,
    },
}

impl Expr {
    /// Whether the expression reads `name` as a variable: `name`, `name.f`,
    /// `name[0].f`, at any depth. Lambda parameters that shadow it count too;
    /// the answer errs on the side of "it does".
    pub fn mentions_name(&self, name: &str) -> bool {
        match self {
            Self::Ident(ident) => {
                ident == name
                    || (ident.starts_with(name) && ident.as_bytes().get(name.len()) == Some(&b'.'))
            }
            Self::Null
            | Self::Bool(_)
            | Self::Int(_)
            | Self::Float(_)
            | Self::Str(_)
            | Self::Duration(_)
            | Self::Timestamp(_) => false,
            Self::Array(items) => items.iter().any(|e| e.mentions_name(name)),
            Self::Map(entries) => entries.iter().any(|(_, e)| e.mentions_name(name)),
            Self::Binary { left, right, .. } => {
                left.mentions_name(name) || right.mentions_name(name)
            }
            Self::Unary { expr, .. }
            | Self::Member { expr, .. }
            | Self::OptionalMember { expr, .. } => expr.mentions_name(name),
            Self::Index { expr, index } => expr.mentions_name(name) || index.mentions_name(name),
            Self::Slice { expr, start, end } => {
                expr.mentions_name(name)
                    || start.as_ref().is_some_and(|e| e.mentions_name(name))
                    || end.as_ref().is_some_and(|e| e.mentions_name(name))
            }
            Self::Call { func, args } => {
                func.mentions_name(name)
                    || args.iter().any(|a| match a {
                        Arg::Positional(e) | Arg::Named(_, e) => e.mentions_name(name),
                    })
            }
            Self::Lambda { body, .. } => body.mentions_name(name),
            Self::If {
                cond,
                then_branch,
                else_branch,
            } => {
                cond.mentions_name(name)
                    || then_branch.mentions_name(name)
                    || else_branch.mentions_name(name)
            }
            Self::Coalesce { expr, default } => {
                expr.mentions_name(name) || default.mentions_name(name)
            }
            Self::Range { start, end, .. } => start.mentions_name(name) || end.mentions_name(name),
            Self::Block { stmts, result } => {
                stmts.iter().any(|(_, _, e, _)| e.mentions_name(name)) || result.mentions_name(name)
            }
        }
    }

    /// Calls `f` with each expression this one holds directly: a call's
    /// function, then its arguments, a lambda's body, the values of a
    /// block, then its result.
    #[doc(hidden)]
    pub fn each_child<'e>(&'e self, f: &mut dyn FnMut(&'e Self)) {
        match self {
            Self::Null
            | Self::Bool(_)
            | Self::Int(_)
            | Self::Float(_)
            | Self::Str(_)
            | Self::Duration(_)
            | Self::Timestamp(_)
            | Self::Ident(_) => {}
            Self::Array(items) => items.iter().for_each(f),
            Self::Map(entries) => entries.iter().for_each(|(_, value)| f(value)),
            Self::Binary { left, right, .. } => {
                f(left);
                f(right);
            }
            Self::Unary { expr, .. }
            | Self::Member { expr, .. }
            | Self::OptionalMember { expr, .. } => f(expr),
            Self::Index { expr, index } => {
                f(expr);
                f(index);
            }
            Self::Slice { expr, start, end } => {
                f(expr);
                for bound in [start, end].into_iter().flatten() {
                    f(bound);
                }
            }
            Self::Call { func, args } => {
                f(func);
                for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                    f(arg);
                }
            }
            Self::Lambda { body, .. } => f(body),
            Self::If {
                cond,
                then_branch,
                else_branch,
            } => {
                f(cond);
                f(then_branch);
                f(else_branch);
            }
            Self::Coalesce { expr, default } => {
                f(expr);
                f(default);
            }
            Self::Range { start, end, .. } => {
                f(start);
                f(end);
            }
            Self::Block { stmts, result } => {
                for (_, _, value, _) in stmts {
                    f(value);
                }
                f(result);
            }
        }
    }

    /// [`each_child`](Self::each_child), to change them.
    #[doc(hidden)]
    pub fn each_child_mut(&mut self, f: &mut dyn FnMut(&mut Self)) {
        match self {
            Self::Null
            | Self::Bool(_)
            | Self::Int(_)
            | Self::Float(_)
            | Self::Str(_)
            | Self::Duration(_)
            | Self::Timestamp(_)
            | Self::Ident(_) => {}
            Self::Array(items) => items.iter_mut().for_each(f),
            Self::Map(entries) => entries.iter_mut().for_each(|(_, value)| f(value)),
            Self::Binary { left, right, .. } => {
                f(left);
                f(right);
            }
            Self::Unary { expr, .. }
            | Self::Member { expr, .. }
            | Self::OptionalMember { expr, .. } => f(expr),
            Self::Index { expr, index } => {
                f(expr);
                f(index);
            }
            Self::Slice { expr, start, end } => {
                f(expr);
                for bound in [start, end].into_iter().flatten() {
                    f(bound);
                }
            }
            Self::Call { func, args } => {
                f(func);
                for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                    f(arg);
                }
            }
            Self::Lambda { body, .. } => f(body),
            Self::If {
                cond,
                then_branch,
                else_branch,
            } => {
                f(cond);
                f(then_branch);
                f(else_branch);
            }
            Self::Coalesce { expr, default } => {
                f(expr);
                f(default);
            }
            Self::Range { start, end, .. } => {
                f(start);
                f(end);
            }
            Self::Block { stmts, result } => {
                for (_, _, value, _) in stmts {
                    f(value);
                }
                f(result);
            }
        }
    }

    /// Whether the expression reads the event a pattern captured as
    /// `alias`: `alias.field`, `alias?.field`, `alias[i]`, at any depth.
    ///
    /// A bare `alias` is not a read of the alias: inside a step, the
    /// evaluator takes a bare name for a field of the event. The pattern
    /// engine asks it of the conditions it holds as expressions, and the
    /// validator asks it of a step's condition to know a trend as the
    /// engine does (E017).
    pub fn reads_alias(&self, alias: &str) -> bool {
        let mut found = false;
        self.alias_reads(alias, &mut |_| found = true);
        found
    }

    /// Calls `f` with each field the expression reads from the event
    /// captured as `alias` (`alias.field`, `alias?.field`, the older
    /// `alias.field` written as one name), and with `None` for a read of the
    /// alias as a whole (`alias[0]`).
    pub fn alias_reads(&self, alias: &str, f: &mut dyn FnMut(Option<&str>)) {
        let is_alias = |e: &Self| matches!(e, Self::Ident(name) if name == alias);
        match self {
            Self::Ident(name) => {
                if let Some(field) = name
                    .strip_prefix(alias)
                    .and_then(|rest| rest.strip_prefix('.'))
                {
                    f(Some(field));
                }
            }
            Self::Member {
                expr: object,
                member,
            }
            | Self::OptionalMember {
                expr: object,
                member,
            } => {
                if is_alias(object) {
                    f(Some(member));
                } else {
                    object.alias_reads(alias, f);
                }
            }
            Self::Index {
                expr: object,
                index,
            } => {
                if is_alias(object) {
                    f(None);
                } else {
                    object.alias_reads(alias, f);
                }
                index.alias_reads(alias, f);
            }
            Self::Null
            | Self::Bool(_)
            | Self::Int(_)
            | Self::Float(_)
            | Self::Str(_)
            | Self::Duration(_)
            | Self::Timestamp(_) => {}
            Self::Array(items) => {
                for item in items {
                    item.alias_reads(alias, f);
                }
            }
            Self::Map(entries) => {
                for (_, value) in entries {
                    value.alias_reads(alias, f);
                }
            }
            Self::Binary { left, right, .. } => {
                left.alias_reads(alias, f);
                right.alias_reads(alias, f);
            }
            Self::Unary { expr: inner, .. } | Self::Lambda { body: inner, .. } => {
                inner.alias_reads(alias, f);
            }
            Self::Slice {
                expr: object,
                start,
                end,
            } => {
                object.alias_reads(alias, f);
                for bound in [start, end].into_iter().flatten() {
                    bound.alias_reads(alias, f);
                }
            }
            Self::Call { func, args } => {
                func.alias_reads(alias, f);
                for arg in args {
                    let (Arg::Positional(e) | Arg::Named(_, e)) = arg;
                    e.alias_reads(alias, f);
                }
            }
            Self::If {
                cond,
                then_branch,
                else_branch,
            } => {
                cond.alias_reads(alias, f);
                then_branch.alias_reads(alias, f);
                else_branch.alias_reads(alias, f);
            }
            Self::Coalesce {
                expr: inner,
                default,
            } => {
                inner.alias_reads(alias, f);
                default.alias_reads(alias, f);
            }
            Self::Range { start, end, .. } => {
                start.alias_reads(alias, f);
                end.alias_reads(alias, f);
            }
            Self::Block { stmts, result } => {
                for (_, _, value, _) in stmts {
                    value.alias_reads(alias, f);
                }
                result.alias_reads(alias, f);
            }
        }
    }

    /// Whether the expression calls a function anywhere (a method call is a
    /// call). The pattern engine holds a step's condition that calls one as
    /// a whole expression, for the evaluator.
    pub fn calls_a_function(&self) -> bool {
        match self {
            Self::Call { .. } => true,
            Self::Null
            | Self::Bool(_)
            | Self::Int(_)
            | Self::Float(_)
            | Self::Str(_)
            | Self::Duration(_)
            | Self::Timestamp(_)
            | Self::Ident(_) => false,
            Self::Array(items) => items.iter().any(Self::calls_a_function),
            Self::Map(entries) => entries.iter().any(|(_, e)| e.calls_a_function()),
            Self::Binary { left, right, .. } => left.calls_a_function() || right.calls_a_function(),
            Self::Unary { expr, .. }
            | Self::Member { expr, .. }
            | Self::OptionalMember { expr, .. } => expr.calls_a_function(),
            Self::Index { expr, index } => expr.calls_a_function() || index.calls_a_function(),
            Self::Slice { expr, start, end } => {
                expr.calls_a_function()
                    || start.as_deref().is_some_and(Self::calls_a_function)
                    || end.as_deref().is_some_and(Self::calls_a_function)
            }
            Self::Lambda { body, .. } => body.calls_a_function(),
            Self::If {
                cond,
                then_branch,
                else_branch,
            } => {
                cond.calls_a_function()
                    || then_branch.calls_a_function()
                    || else_branch.calls_a_function()
            }
            Self::Coalesce { expr, default } => {
                expr.calls_a_function() || default.calls_a_function()
            }
            Self::Range { start, end, .. } => start.calls_a_function() || end.calls_a_function(),
            Self::Block { stmts, result } => {
                stmts.iter().any(|(_, _, e, _)| e.calls_a_function()) || result.calls_a_function()
            }
        }
    }

    /// Every name [`Expr::mentions_name`] holds for, found in one walk:
    /// each name the expression reads, and for `a.b.c` also `a` and `a.b`.
    /// They are pushed on `names`, a name once for each place that reads
    /// it. Returns the nodes walked, counted without overflow.
    pub fn read_names<'e>(&'e self, names: &mut Vec<&'e str>) -> usize {
        let walk = |e: &'e Self, names: &mut Vec<&'e str>| e.read_names(names);
        1usize.saturating_add(match self {
            Self::Ident(ident) => {
                names.push(ident);
                names.extend(ident.match_indices('.').map(|(at, _)| &ident[..at]));
                0
            }
            Self::Null
            | Self::Bool(_)
            | Self::Int(_)
            | Self::Float(_)
            | Self::Str(_)
            | Self::Duration(_)
            | Self::Timestamp(_) => 0,
            Self::Array(items) => items
                .iter()
                .map(|e| walk(e, names))
                .fold(0, usize::saturating_add),
            Self::Map(entries) => entries
                .iter()
                .map(|(_, e)| walk(e, names))
                .fold(0, usize::saturating_add),
            Self::Binary { left, right, .. } => {
                walk(left, names).saturating_add(walk(right, names))
            }
            Self::Unary { expr, .. }
            | Self::Member { expr, .. }
            | Self::OptionalMember { expr, .. } => walk(expr, names),
            Self::Index { expr, index } => walk(expr, names).saturating_add(walk(index, names)),
            Self::Slice { expr, start, end } => walk(expr, names)
                .saturating_add(start.as_deref().map_or(0, |e| walk(e, names)))
                .saturating_add(end.as_deref().map_or(0, |e| walk(e, names))),
            Self::Call { func, args } => {
                let func = walk(func, names);
                args.iter()
                    .map(|a| match a {
                        Arg::Positional(e) | Arg::Named(_, e) => walk(e, names),
                    })
                    .fold(func, usize::saturating_add)
            }
            Self::Lambda { body, .. } => walk(body, names),
            Self::If {
                cond,
                then_branch,
                else_branch,
            } => walk(cond, names)
                .saturating_add(walk(then_branch, names))
                .saturating_add(walk(else_branch, names)),
            Self::Coalesce { expr, default } => {
                walk(expr, names).saturating_add(walk(default, names))
            }
            Self::Range { start, end, .. } => walk(start, names).saturating_add(walk(end, names)),
            Self::Block { stmts, result } => stmts
                .iter()
                .map(|(_, _, e, _)| walk(e, names))
                .fold(0, usize::saturating_add)
                .saturating_add(walk(result, names)),
        })
    }
}

/// Function argument
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Arg {
    /// Positional argument.
    Positional(Expr),
    /// Named argument: `name: value`.
    Named(String, Expr),
}

/// Binary operator
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BinOp {
    /// Addition (`+`).
    Add,
    /// Subtraction (`-`).
    Sub,
    /// Multiplication (`*`).
    Mul,
    /// Division (`/`).
    Div,
    /// Modulo (`%`).
    Mod,
    /// Exponentiation (`**`).
    Pow,

    /// Equality (`==`).
    Eq,
    /// Inequality (`!=`).
    NotEq,
    /// Less than (`<`).
    Lt,
    /// Less than or equal (`<=`).
    Le,
    /// Greater than (`>`).
    Gt,
    /// Greater than or equal (`>=`).
    Ge,
    /// Membership test (`in`).
    In,
    /// Negated membership test (`not in`).
    NotIn,
    /// Type identity test (`is`).
    Is,

    /// Logical AND (`and`).
    And,
    /// Logical OR (`or`).
    Or,
    /// Logical XOR (`xor`).
    Xor,

    /// Temporal followed-by operator (`->`).
    FollowedBy,

    /// Bitwise AND (`&`).
    BitAnd,
    /// Bitwise OR (`|`).
    BitOr,
    /// Bitwise XOR (`^`).
    BitXor,
    /// Left shift (`<<`).
    Shl,
    /// Right shift (`>>`).
    Shr,
}

impl BinOp {
    /// Returns the operator's source-level string representation.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Sub => "-",
            Self::Mul => "*",
            Self::Div => "/",
            Self::Mod => "%",
            Self::Pow => "**",
            Self::Eq => "==",
            Self::NotEq => "!=",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
            Self::In => "in",
            Self::NotIn => "not in",
            Self::Is => "is",
            Self::And => "and",
            Self::Or => "or",
            Self::Xor => "xor",
            Self::FollowedBy => "->",
            Self::BitAnd => "&",
            Self::BitOr => "|",
            Self::BitXor => "^",
            Self::Shl => "<<",
            Self::Shr => ">>",
        }
    }
}

/// Unary operator
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum UnaryOp {
    /// Arithmetic negation (`-`).
    Neg,
    /// Logical negation (`not`).
    Not,
    /// Bitwise complement (`~`).
    BitNot,
}

impl UnaryOp {
    /// Returns the operator's source-level string representation.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Neg => "-",
            Self::Not => "not",
            Self::BitNot => "~",
        }
    }
}

/// Configuration item
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ConfigItem {
    /// Simple key-value pair.
    Value(String, ConfigValue),
    /// Nested configuration block.
    Nested(String, Vec<Self>),
}

/// Configuration value
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ConfigValue {
    /// Boolean value.
    Bool(bool),
    /// Integer value.
    Int(i64),
    /// Floating-point value.
    Float(f64),
    /// String value.
    Str(String),
    /// Duration value in nanoseconds.
    Duration(u64),
    /// Identifier reference.
    Ident(String),
    /// Array of configuration values.
    Array(Vec<Self>),
    /// Map of key-value pairs.
    Map(Vec<(String, Self)>),
    /// String concatenation: `"prefix-" + field_name + "-suffix"`
    /// Elements are `Str` or `Ident`, or the value of a top-level constant.
    Concat(Vec<Self>),
    /// An expression that is none of the above. The topic of a `.to()` can be
    /// one: a path, `Order.region`, alone or joined by `+` to strings, names
    /// and paths. Any other, and one in another parameter, is refused when the
    /// program loads (E061).
    Expr(Box<Expr>),
}

impl ConfigValue {
    /// Get value as string (works for Str and Ident)
    pub fn as_string(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s),
            Self::Ident(s) => Some(s),
            _ => None,
        }
    }

    /// Get value as i64. A float gives the integer it truncates to, toward
    /// zero, when it is finite and within the integers, and `None`
    /// otherwise ([`crate::arith::whole`]).
    pub const fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            Self::Float(f) => crate::arith::whole(*f),
            _ => None,
        }
    }

    /// Get value as f64
    pub const fn as_float(&self) -> Option<f64> {
        match self {
            Self::Float(f) => Some(*f),
            Self::Int(i) => Some(*i as f64),
            _ => None,
        }
    }

    /// Get value as bool
    pub const fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// The value as an event holds one: a list is a list, and a duration a
    /// duration. A name written without quotes is its own text, an
    /// expression too, and a concatenation the texts of its parts, joined.
    pub fn to_value(&self) -> crate::Value {
        use crate::Value;
        match self {
            Self::Bool(b) => Value::Bool(*b),
            Self::Int(n) => Value::Int(*n),
            Self::Float(f) => Value::Float(*f),
            Self::Duration(ns) => Value::Duration(*ns),
            Self::Str(_) | Self::Ident(_) | Self::Concat(_) | Self::Expr(_) => {
                Value::from(self.to_text())
            }
            Self::Array(items) => Value::array(items.iter().map(Self::to_value).collect()),
            Self::Map(entries) => {
                let entries = entries.iter();
                Value::map(
                    entries
                        .map(|(key, value)| (key.as_str().into(), value.to_value()))
                        .collect(),
                )
            }
        }
    }

    /// The value as one text: a string as it is, a number or a boolean as
    /// VPL's `to_string` writes it, and a duration, a list, a map or an
    /// expression as a program writes it (`5s`, `["a", "b"]`). A name written
    /// without quotes is its own text, and a concatenation the texts of its
    /// parts, joined.
    pub fn to_text(&self) -> String {
        match self {
            Self::Bool(b) => b.to_string(),
            Self::Int(n) => n.to_string(),
            Self::Float(f) => f.to_string(),
            Self::Str(s) | Self::Ident(s) => s.clone(),
            Self::Concat(parts) => parts.iter().map(Self::to_text).collect(),
            Self::Duration(_) | Self::Array(_) | Self::Map(_) | Self::Expr(_) => {
                crate::validate::args::render(&self.to_expr())
            }
        }
    }

    /// The literal an expression writes for this value.
    fn to_expr(&self) -> Expr {
        match self {
            Self::Bool(b) => Expr::Bool(*b),
            Self::Int(n) => Expr::Int(*n),
            Self::Float(f) => Expr::Float(*f),
            Self::Duration(ns) => Expr::Duration(*ns),
            Self::Str(_) | Self::Ident(_) | Self::Concat(_) => Expr::Str(self.to_text().into()),
            Self::Array(items) => Expr::Array(items.iter().map(Self::to_expr).collect()),
            Self::Map(entries) => Expr::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), value.to_expr()))
                    .collect(),
            ),
            Self::Expr(e) => (**e).clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ident(name: &str) -> Expr {
        Expr::Ident(name.to_string())
    }

    #[test]
    fn read_names_finds_the_names_mentions_name_holds_for() {
        let expr = Expr::Call {
            func: Box::new(ident("f")),
            args: vec![
                Arg::Positional(Expr::Member {
                    expr: Box::new(ident("a.b")),
                    member: "c".to_string(),
                }),
                Arg::Named(
                    "k".to_string(),
                    Expr::Lambda {
                        params: vec!["x".to_string()],
                        body: Box::new(Expr::Binary {
                            op: BinOp::Add,
                            left: Box::new(ident("x")),
                            right: Box::new(Expr::Index {
                                expr: Box::new(ident("m")),
                                index: Box::new(Expr::Str("s".into())),
                            }),
                        }),
                    },
                ),
                Arg::Positional(Expr::Block {
                    stmts: vec![("v".to_string(), None, ident(".w"), false)],
                    result: Box::new(Expr::If {
                        cond: Box::new(ident("p")),
                        then_branch: Box::new(Expr::Slice {
                            expr: Box::new(ident("q")),
                            start: Some(Box::new(ident("r"))),
                            end: None,
                        }),
                        else_branch: Box::new(Expr::Coalesce {
                            expr: Box::new(ident("t")),
                            default: Box::new(Expr::Range {
                                start: Box::new(ident("u")),
                                end: Box::new(Expr::Int(1)),
                                inclusive: false,
                            }),
                        }),
                    }),
                }),
            ],
        };
        let mut names = Vec::new();
        let nodes = expr.read_names(&mut names);
        assert_eq!(nodes, 22);
        for name in [
            "f", "a", "a.b", "c", "k", "x", "m", "s", "v", "w", "", "p", "q", "r", "t", "u", "b",
            "zz",
        ] {
            assert_eq!(
                names.contains(&name),
                expr.mentions_name(name),
                "{name:?} in {names:?}"
            );
        }
    }

    #[test]
    fn a_config_float_is_an_integer_when_finite_and_within_the_integers() {
        assert_eq!(ConfigValue::Float(2.9).as_int(), Some(2));
        assert_eq!(ConfigValue::Float(-2.9).as_int(), Some(-2));
        assert_eq!(ConfigValue::Int(7).as_int(), Some(7));
        for f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 9.3e18, -9.3e18] {
            assert_eq!(ConfigValue::Float(f).as_int(), None, "{f}");
        }
    }
}
