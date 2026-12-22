//! Semantic check implementations for Pass 1 and Pass 2.

use std::collections::HashMap;

use super::args;
use super::builtins::{
    self, ParamContext, AGGREGATE_FUNCTIONS, AGGREGATE_REQUIRES_FIELD, AGGREGATE_REQUIRES_TWO_ARGS,
    ALERT_PARAMS, LOG_PARAMS, WATERMARK_PARAMS,
};
use super::scope::*;
use super::suggest::{did_you_mean, suggest};
use super::{RelatedSpan, Severity, Validator};
use crate::ast::*;
use crate::span::Span;

// ---------------------------------------------------------------------------
// Pass 1: Declaration Collection
// ---------------------------------------------------------------------------

/// Upper bound on a count-based window, mirroring the engine's own limit in
/// `varpulis-runtime`. Kept in sync deliberately: the validator must not accept
/// a program the engine will refuse to compile.
const MAX_COUNT_WINDOW_EVENTS: u64 = 10_000_000;

pub fn pass1_declarations(v: &mut Validator, program: &Program) {
    for stmt in &program.statements {
        let span = stmt.span;
        match &stmt.node {
            Stmt::EventDecl { name, fields, .. } => {
                if let Some(prev) = v.symbols.events.get(name) {
                    v.emit_with_related(
                        Severity::Error,
                        span,
                        "E001",
                        format!("duplicate event type '{name}'"),
                        vec![RelatedSpan {
                            span: prev.span,
                            message: "previously declared here".to_string(),
                        }],
                    );
                } else {
                    v.symbols.events.insert(
                        name.clone(),
                        EventInfo {
                            span,
                            field_names: fields.iter().map(|f| f.name.clone()).collect(),
                        },
                    );
                }
            }
            Stmt::StreamDecl { name, .. } => {
                if let Some(prev) = v.symbols.streams.get(name) {
                    v.emit_with_related(
                        Severity::Error,
                        span,
                        "E002",
                        format!("duplicate stream '{name}'"),
                        vec![RelatedSpan {
                            span: prev.span,
                            message: "previously declared here".to_string(),
                        }],
                    );
                } else {
                    v.symbols.streams.insert(name.clone(), StreamInfo { span });
                }
            }
            Stmt::FnDecl { name, params, .. } => {
                if let Some(prev) = v.symbols.functions.get(name) {
                    v.emit_with_related(
                        Severity::Error,
                        span,
                        "E003",
                        format!("duplicate function '{name}'"),
                        vec![RelatedSpan {
                            span: prev.span,
                            message: "previously declared here".to_string(),
                        }],
                    );
                } else {
                    v.symbols.functions.insert(
                        name.clone(),
                        FunctionInfo {
                            span,
                            param_count: params.len(),
                        },
                    );
                }
            }
            Stmt::ConnectorDecl {
                name,
                connector_type,
                ..
            } => {
                if let Some(prev) = v.symbols.connectors.get(name) {
                    v.emit_with_related(
                        Severity::Error,
                        span,
                        "E004",
                        format!("duplicate connector '{name}'"),
                        vec![RelatedSpan {
                            span: prev.span,
                            message: "previously declared here".to_string(),
                        }],
                    );
                } else {
                    v.symbols.connectors.insert(
                        name.clone(),
                        ConnectorInfo {
                            span,
                            connector_type: connector_type.clone(),
                        },
                    );
                }
            }
            Stmt::ContextDecl { name, .. } => {
                if let Some(prev) = v.symbols.contexts.get(name) {
                    v.emit_with_related(
                        Severity::Error,
                        span,
                        "E005",
                        format!("duplicate context '{name}'"),
                        vec![RelatedSpan {
                            span: prev.span,
                            message: "previously declared here".to_string(),
                        }],
                    );
                } else {
                    v.symbols
                        .contexts
                        .insert(name.clone(), ContextInfo { span });
                }
            }
            Stmt::PatternDecl { name, .. } => {
                if let Some(prev) = v.symbols.patterns.get(name) {
                    v.emit_with_related(
                        Severity::Error,
                        span,
                        "E006",
                        format!("duplicate pattern '{name}'"),
                        vec![RelatedSpan {
                            span: prev.span,
                            message: "previously declared here".to_string(),
                        }],
                    );
                } else {
                    v.symbols
                        .patterns
                        .insert(name.clone(), PatternInfo { span });
                }
            }
            Stmt::VarDecl { name, mutable, .. } => {
                v.symbols.variables.insert(
                    name.clone(),
                    VarInfo {
                        span,
                        mutable: *mutable,
                    },
                );
            }
            Stmt::ConstDecl { name, .. } => {
                v.symbols.variables.insert(
                    name.clone(),
                    VarInfo {
                        span,
                        mutable: false,
                    },
                );
            }
            Stmt::TypeDecl { name, fields, .. } => {
                if let Some(prev) = v.symbols.types.get(name) {
                    v.emit_with_related(
                        Severity::Error,
                        span,
                        "E007",
                        format!("duplicate type alias '{name}'"),
                        vec![RelatedSpan {
                            span: prev.span,
                            message: "previously declared here".to_string(),
                        }],
                    );
                } else {
                    v.symbols.types.insert(
                        name.clone(),
                        TypeInfo {
                            span,
                            fields: fields
                                .iter()
                                .map(|f| (f.name.clone(), f.ty.clone()))
                                .collect(),
                        },
                    );
                }
            }
            _ => {}
        }
    }
}

// ---------------------------------------------------------------------------
// Pass 2: Semantic Checks
// ---------------------------------------------------------------------------

pub fn pass2_semantic(v: &mut Validator, program: &Program) {
    for stmt in &program.statements {
        let span = stmt.span;
        match &stmt.node {
            Stmt::StreamDecl {
                source,
                ops,
                op_spans,
                ..
            } => {
                check_stream_source(v, source, span);
                check_stream_ops(v, ops, op_spans, source, span);
                super::at_load::check_stream(v, program, source, ops, op_spans, span);
                super::at_load::check_closure_end(v, program, source, ops, op_spans, span);
                super::names::check_stream(v, program, source, ops, op_spans, span);
            }
            Stmt::ConnectorDecl {
                connector_type,
                params,
                ..
            } => {
                if !builtins::is_known_connector_type(connector_type) {
                    let known: Vec<&str> = builtins::KNOWN_CONNECTOR_TYPES.to_vec();
                    let suggestion = did_you_mean(connector_type, &known);
                    v.emit_with_hint(
                        Severity::Error,
                        span,
                        "E008",
                        format!("unknown connector type '{connector_type}'"),
                        format!(
                            "known types: {}{}",
                            builtins::KNOWN_CONNECTOR_TYPES.join(", "),
                            suggestion
                        ),
                    );
                } else {
                    check_connector_params(
                        v,
                        params,
                        connector_type,
                        ParamContext::Both,
                        "connector declaration",
                        span,
                    );
                }
                check_param_values(v, params, ParamContext::Both, span);
            }
            Stmt::PatternDecl {
                name, expr, within, ..
            } => {
                check_sase_pattern_refs(v, expr, span);
                super::names::check_pattern_decl(v, expr, span);
                if let Some(within) = within {
                    super::at_load::duration(
                        v,
                        within,
                        &format!("pattern {name} = ... within {{}}"),
                        span,
                    );
                }
            }
            Stmt::Assignment { name, value } => {
                check_assignment(v, name, span);
                check_expr_functions(v, value, span);
            }
            Stmt::VarDecl { value, .. } | Stmt::ConstDecl { value, .. } => {
                check_expr_functions(v, value, span);
            }
            _ => {}
        }
    }
    super::at_load::check_unread_streams(v, program);
    super::at_load::check_pattern_partitions(v, program);
    super::names::check_stream_circles(v, program);
    super::session_reads::check_session_reads(v, program);
    super::names::check_result_types(v, program);
    super::names::check_stream_pattern_names(v, program);
}

// ---------------------------------------------------------------------------
// Assignment mutability checks
// ---------------------------------------------------------------------------

fn check_assignment(v: &mut Validator, name: &str, span: Span) {
    if let Some(var_info) = v.symbols.variables.get(name) {
        if !var_info.mutable {
            let decl_snippet = v
                .snippet(var_info.span)
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("");
            let context = if decl_snippet.is_empty() {
                String::new()
            } else {
                format!(" (from: {})", decl_snippet.trim())
            };
            v.emit_with_related(
                Severity::Error,
                span,
                "E040",
                format!("cannot assign to immutable variable '{name}'{context}"),
                vec![RelatedSpan {
                    span: var_info.span,
                    message: "declared as immutable here — use 'var' instead of 'let'".to_string(),
                }],
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Stream source checks
// ---------------------------------------------------------------------------

fn check_stream_source(v: &mut Validator, source: &StreamSource, span: Span) {
    match source {
        StreamSource::Ident(name) => {
            check_source_name(v, name, span);
        }
        StreamSource::IdentWithAlias { name, .. }
        | StreamSource::IdentWithFilterAndAlias { name, .. }
        | StreamSource::AllWithAlias { name, .. } => {
            check_source_name(v, name, span);
        }
        StreamSource::FromConnector {
            connector_name,
            params,
            ..
        } => {
            if !v.symbols.connectors.contains_key(connector_name) {
                let suggestion = did_you_mean(connector_name, &v.symbols.connector_names());
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    "E030",
                    format!("undefined connector '{connector_name}'"),
                    format!("declare it with: connector {connector_name} = type (...){suggestion}"),
                );
            } else {
                let connector_type = v.symbols.connectors[connector_name].connector_type.clone();
                check_connector_params(
                    v,
                    params,
                    &connector_type,
                    ParamContext::Source,
                    ".from()",
                    span,
                );
            }
            check_param_values(v, params, ParamContext::Source, span);
        }
        StreamSource::Merge(inline_streams) => {
            for s in inline_streams {
                check_source_name(v, &s.source, span);
            }
        }
        StreamSource::Join(clauses) => {
            for c in clauses {
                check_source_name(v, &c.source, span);
            }
        }
        StreamSource::Sequence(seq) => {
            for step in &seq.steps {
                check_source_name(v, &step.event_type, span);
            }
        }
        StreamSource::Timer(_) => {}
    }
}

fn check_source_name(v: &mut Validator, name: &str, span: Span) {
    // A program that declares no event type is open: the engine takes any
    // name it does not know as an event type, so there is nothing to check a
    // name against (a converted Sigma rule, a rule over whatever a bus
    // carries). Declaring one event type closes it, and from then on an
    // undeclared name is most likely a typo.
    if v.symbols.events.is_empty() {
        return;
    }
    if !v.symbols.events.contains_key(name)
        && !v.symbols.streams.contains_key(name)
        && !v.symbols.patterns.contains_key(name)
        && !v.made_types.contains(name)
    {
        let suggestion = did_you_mean(name, &v.symbols.source_names());
        v.emit_with_hint(
            Severity::Error,
            span,
            "E033",
            format!("undefined event type or stream '{name}'"),
            format!("declare it with `event {name}:` and its fields, or `stream {name} = ...`{suggestion}"),
        );
    }
}

// ---------------------------------------------------------------------------
// Stream operations checks
// ---------------------------------------------------------------------------

fn check_stream_ops(
    v: &mut Validator,
    ops: &[StreamOp],
    op_spans: &[Span],
    source: &StreamSource,
    span: Span,
) {
    let mut seen_aggregate = false;
    let mut seen_window = false;
    let mut in_sequence = is_sequence_source(source);
    // Build alias → event type mapping for field reference validation
    let mut alias_to_event: HashMap<String, String> = HashMap::new();
    match source {
        StreamSource::Ident(name) if v.symbols.events.contains_key(name) => {
            // Direct source: bare name can be used as qualifier
            alias_to_event.insert(name.clone(), name.clone());
        }
        StreamSource::Ident(_) => {}
        StreamSource::IdentWithAlias { name, alias } => {
            alias_to_event.insert(alias.clone(), name.clone());
        }
        StreamSource::IdentWithFilterAndAlias { name, alias, .. } => {
            if let Some(a) = alias {
                alias_to_event.insert(a.clone(), name.clone());
            } else {
                alias_to_event.insert(name.clone(), name.clone());
            }
        }
        StreamSource::AllWithAlias { name, alias } => {
            if let Some(a) = alias {
                alias_to_event.insert(a.clone(), name.clone());
            } else {
                alias_to_event.insert(name.clone(), name.clone());
            }
        }
        StreamSource::FromConnector { event_type, .. } => {
            alias_to_event.insert(event_type.clone(), event_type.clone());
        }
        StreamSource::Merge(inline_streams) => {
            for s in inline_streams {
                // source is the event type name; name is the inline stream alias
                alias_to_event.insert(s.name.clone(), s.source.clone());
                // Also add source as bare name for unaliased lookups
                if s.name != s.source {
                    alias_to_event.insert(s.source.clone(), s.source.clone());
                }
            }
        }
        StreamSource::Join(clauses) => {
            for c in clauses {
                alias_to_event.insert(c.source.clone(), c.source.clone());
            }
        }
        StreamSource::Sequence(seq) => {
            for step in &seq.steps {
                alias_to_event.insert(step.alias.clone(), step.event_type.clone());
            }
        }
        _ => {}
    }
    for op in ops {
        if let StreamOp::FollowedBy(clause) = op {
            if let Some(alias) = &clause.alias {
                alias_to_event.insert(alias.clone(), clause.event_type.clone());
            } else {
                alias_to_event.insert(clause.event_type.clone(), clause.event_type.clone());
            }
        }
    }

    // Collect valid bare field names from all source event types
    let mut bare_fields: Vec<String> = Vec::new();
    for event_name in alias_to_event.values() {
        if let Some(fields) = v.symbols.event_field_names(event_name) {
            for f in fields {
                if !bare_fields.contains(f) {
                    bare_fields.push(f.clone());
                }
            }
        }
    }

    // Track which built-in variables are available based on ops
    let mut has_enrich = ops.iter().any(|op| matches!(op, StreamOp::Enrich(_)));

    if let StreamSource::IdentWithFilterAndAlias { filter, .. } = source {
        check_regex_literals(v, filter, span);
        check_expr_functions(v, filter, span);
    }

    for (op_idx, op) in ops.iter().enumerate() {
        // Use per-operation op_span if available, fall back to stream declaration op_span
        let op_span = op_spans.get(op_idx).copied().unwrap_or(span);
        for expr in op_expressions(op) {
            check_regex_literals(v, expr, op_span);
            // A function the engine does not know answers nothing: the rule
            // would load, run and never fire (E050).
            check_expr_functions(v, expr, op_span);
        }
        match op {
            // --- Unimplemented operations (E090) ---
            StreamOp::Map(_) => {
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".map() is not implemented".to_string(),
                    "use .select() with expressions instead".to_string(),
                );
            }
            StreamOp::Filter(_) => {
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".filter() is not a stream operation".to_string(),
                    "use .where(<condition>); `arr.filter(x => ...)` on an array \
                     value is unrelated and still works"
                        .to_string(),
                );
            }
            StreamOp::Concurrent(ref args) => {
                // `.concurrent()` never ran anything concurrently — it built a
                // thread pool and then passed events straight through. The
                // engine now refuses it at compile time; `varpulis check` says
                // so first, like it does for every other unimplemented operator.
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".concurrent() is not yet implemented".to_string(),
                    "use .partition_by() with `--workers N`, or a `context` block, \
                     for parallelism"
                        .to_string(),
                );

                // Validate parameters
                for arg in args {
                    if !crate::validate::builtins::CONCURRENT_PARAMS.contains(&arg.name.as_str()) {
                        v.emit(
                            Severity::Error,
                            op_span,
                            "E091",
                            format!(
                                ".concurrent() unknown parameter '{}'; expected one of: {}",
                                arg.name,
                                crate::validate::builtins::CONCURRENT_PARAMS.join(", ")
                            ),
                        );
                    }
                }

                // Validate workers value if present
                for arg in args {
                    if arg.name == "workers" {
                        if let crate::ast::Expr::Int(n) = &arg.value {
                            if *n < 1 || *n > 128 {
                                v.emit(
                                    Severity::Error,
                                    op_span,
                                    "E091",
                                    format!(
                                        ".concurrent(workers: {n}) out of range; must be 1–128"
                                    ),
                                );
                            }
                        }
                    }
                }

                // Check that no stateful ops follow .concurrent()
                let mut found_concurrent = false;
                for sop in ops {
                    if std::ptr::eq(sop, op) {
                        found_concurrent = true;
                        continue;
                    }
                    if found_concurrent {
                        let op_name = match sop {
                            StreamOp::Window { .. } => Some("Window"),
                            StreamOp::Aggregate(_) => Some("Aggregate"),
                            StreamOp::FollowedBy(_) => Some("Sequence"),
                            StreamOp::TrendAggregate(_) => Some("TrendAggregate"),
                            StreamOp::Distinct(_) => Some("Distinct"),
                            _ => None,
                        };
                        if let Some(name) = op_name {
                            v.emit(
                                Severity::Error,
                                op_span,
                                "E091",
                                format!(
                                    ".concurrent() cannot be followed by stateful .{}() operator",
                                    name.to_lowercase()
                                ),
                            );
                            break;
                        }
                    }
                }
            }
            StreamOp::OnError(_) => {
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".on_error() is not yet implemented".to_string(),
                    "handle errors in your .where() or .select() logic".to_string(),
                );
            }
            StreamOp::Collect => {
                v.emit(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".collect() is not yet implemented".to_string(),
                );
            }
            StreamOp::Fork(_) => {
                v.emit(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".fork() is not yet implemented".to_string(),
                );
            }
            StreamOp::Any(_) => {
                v.emit(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".any() is not yet implemented".to_string(),
                );
            }
            StreamOp::All => {
                v.emit(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".all() is not yet implemented".to_string(),
                );
            }
            StreamOp::First => {
                v.emit(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".first() is not yet implemented".to_string(),
                );
            }
            StreamOp::Distinct(_) => {
                v.emit(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".distinct() is not yet implemented".to_string(),
                );
            }
            StreamOp::OrderBy(_) => {
                v.emit(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".order_by() is not yet implemented".to_string(),
                );
            }
            StreamOp::Limit(_) => {
                v.emit(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".limit() is not yet implemented".to_string(),
                );
            }
            StreamOp::ToExpr(_) => {
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".to(expr) is not supported".to_string(),
                    "use .to(ConnectorName, ...) with a declared connector".to_string(),
                );
            }

            // --- Operation ordering ---
            StreamOp::Having(expr) => {
                if !seen_aggregate {
                    v.emit_with_hint(
                        Severity::Error,
                        op_span,
                        "E010",
                        ".having() used without a prior .aggregate()".to_string(),
                        "add .aggregate(...) before .having()".to_string(),
                    );
                }
                check_boolean_expr(v, expr, ".having()", op_span);
                check_expr_field_refs(v, expr, &alias_to_event, op_span);
            }
            StreamOp::Aggregate(items) => {
                if seen_aggregate {
                    v.emit(
                        Severity::Error,
                        op_span,
                        "E011",
                        "duplicate .aggregate() — only one aggregation per stream is allowed"
                            .to_string(),
                    );
                }
                if !seen_window {
                    let follows = ops
                        .iter()
                        .any(|op| matches!(op, StreamOp::Window(_)));
                    let hint = if follows {
                        "write it after the window"
                    } else {
                        "add a window before it: `.window(5m)`, or `.window(100)` for a count"
                    };
                    v.emit_with_hint(
                        Severity::Error,
                        op_span,
                        "E093",
                        ".aggregate() without a prior .window(): it is over the events of a window"
                            .to_string(),
                        hint.to_string(),
                    );
                }
                seen_aggregate = true;
                check_aggregate_items(v, items, op_span);
                // Aggregate output fields become available to downstream ops
                for item in items {
                    if !bare_fields.contains(&item.alias) {
                        bare_fields.push(item.alias.clone());
                    }
                }
            }
            StreamOp::Window(args) => {
                if seen_window {
                    v.emit(
                        Severity::Error,
                        op_span,
                        "E012",
                        "duplicate .window() — only one window per stream is allowed".to_string(),
                    );
                }
                // A count window's size is used verbatim as a pre-allocated
                // buffer capacity, so an absurd literal kills the process on
                // first run rather than failing to load. The engine rejects it
                // at compile time; report it here too so `varpulis check`
                // agrees with what running the program will do.
                if let Some(Expr::Int(count)) = super::args::literal(&args.duration) {
                    if count <= 0 {
                        v.emit(
                            Severity::Error,
                            op_span,
                            "E013",
                            format!("window size must be positive, got {count}"),
                        );
                    } else if count as u64 > MAX_COUNT_WINDOW_EVENTS {
                        v.emit_with_hint(
                            Severity::Error,
                            op_span,
                            "E013",
                            format!(
                                "window size {count} exceeds the maximum of \
                                 {MAX_COUNT_WINDOW_EVENTS} events"
                            ),
                            "use a time-based window (e.g. .window(5m)) for long horizons"
                                .to_string(),
                        );
                    }
                }
                seen_window = true;
            }
            StreamOp::PartitionBy(expr) => {
                if seen_window {
                    v.emit_with_hint(
                        Severity::Warning,
                        op_span,
                        "W002",
                        ".partition_by() after .window() — partitioning should come before windowing".to_string(),
                        "move .partition_by() before .window() for correct behavior".to_string(),
                    );
                }
                // A partition key is resolved per *incoming* event, so only a
                // field name — or the same field written with the step alias
                // that binds it — has a meaning the engine can honour. Anything
                // else used to be silently dropped, leaving a global window and
                // an unpartitioned pattern engine; the engine now refuses it, so
                // `varpulis check` must say so too rather than passing a program
                // that will not load.
                if !matches!(
                    expr,
                    crate::ast::Expr::Ident(_)
                        | crate::ast::Expr::Member { .. }
                        | crate::ast::Expr::OptionalMember { .. }
                ) {
                    v.emit_with_hint(
                        Severity::Error,
                        op_span,
                        "E092",
                        ".partition_by() requires a field name, not a computed expression"
                            .to_string(),
                        "derive the value into a field with .select() or .emit() first, \
                         then .partition_by() that field"
                            .to_string(),
                    );
                }
                check_bare_ident_refs(
                    v,
                    expr,
                    &bare_fields,
                    &alias_to_event,
                    has_enrich,
                    ".partition_by()",
                    op_span,
                );
            }
            StreamOp::Within(expr) => {
                if let StreamSource::Ident(pattern) = source {
                    if v.symbols.patterns.contains_key(pattern) {
                        v.emit_with_hint(
                            Severity::Error,
                            op_span,
                            "E020",
                            format!(
                                "`.within()` on a stream that reads pattern '{pattern}' is \
                                 not read"
                            ),
                            format!(
                                "the pattern's own `within` bounds it: write `within ...` in \
                                 `pattern {pattern} = ...`"
                            ),
                        );
                    }
                }
                if !in_sequence && !matches!(source, StreamSource::Ident(p) if v.symbols.patterns.contains_key(p)) {
                    v.emit_with_hint(
                        Severity::Error,
                        op_span,
                        "E020",
                        ".within() used outside a sequence context".to_string(),
                        ".within() requires a sequence source or -> (followed_by) operators"
                            .to_string(),
                    );
                }
                super::at_load::duration(v, expr, ".within({})", op_span);
            }

            // --- Sequence tracking ---
            StreamOp::FollowedBy(clause) | StreamOp::Not(clause) => {
                check_source_name(v, &clause.event_type, op_span);
                if clause.match_all {
                    // An unbounded Kleene closure is not unbounded: SASE+ stops
                    // accumulating at MAX_KLEENE_EVENTS, because the ZDD it
                    // builds enumerates up to 2^n combinations. Events past the
                    // cap are dropped from the run, so any count derived from
                    // the closure plateaus. This used to happen with no push, no
                    // log and no mark on the emitted match — a rule whose header
                    // promised "3, 15, or 1000 failures, identically" stopped
                    // counting at 21 and never said so.
                    v.emit_with_hint(
                        Severity::Warning,
                        op_span,
                        "W003",
                        format!(
                            "`all {}` accumulates at most {} events per match",
                            clause.event_type,
                            crate::validate::MAX_KLEENE_EVENTS,
                        ),
                        "past the cap the closure stops accumulating, so counts \
                         derived from it are a floor and .each() emits no further \
                         matches for that run; under .longest()/.subsets() the match \
                         carries `_kleene_truncated` with the number dropped"
                            .to_string(),
                    );
                }
                in_sequence = true;
            }

            // --- Parameter validation ---
            StreamOp::Log(args) => {
                check_named_params(v, args, LOG_PARAMS, ".log()", op_span);
            }
            StreamOp::Alert(args) => {
                check_named_params(v, args, ALERT_PARAMS, ".alert()", op_span);
            }
            StreamOp::Watermark(args) => {
                check_named_params(v, args, WATERMARK_PARAMS, ".watermark()", op_span);
            }

            // --- Name resolution ---
            StreamOp::To {
                connector_name,
                params,
            } => {
                if !v.symbols.connectors.contains_key(connector_name) {
                    let suggestion = did_you_mean(connector_name, &v.symbols.connector_names());
                    // Include existing connector types in hint for context
                    let available = v
                        .symbols
                        .connectors
                        .values()
                        .map(|c| c.connector_type.as_str())
                        .collect::<Vec<_>>();
                    let avail_hint = if available.is_empty() {
                        String::new()
                    } else {
                        format!(" (declared connector types: {})", available.join(", "))
                    };
                    v.emit_with_hint(
                        Severity::Error,
                        op_span,
                        "E030",
                        format!("undefined connector '{connector_name}'"),
                        format!(
                            "declare it with: connector {connector_name} = type (...){suggestion}{avail_hint}"
                        ),
                    );
                } else {
                    let connector_type =
                        v.symbols.connectors[connector_name].connector_type.clone();
                    check_connector_params(
                        v,
                        params,
                        &connector_type,
                        ParamContext::Sink,
                        ".to()",
                        op_span,
                    );
                }
                check_param_values(v, params, ParamContext::Sink, op_span);
            }
            StreamOp::Context(name) => {
                if !v.symbols.contexts.contains_key(name) {
                    let suggestion = did_you_mean(name, &v.symbols.context_names());
                    v.emit_with_hint(
                        Severity::Error,
                        op_span,
                        "E031",
                        format!("undefined context '{name}'"),
                        format!("declare it with: context {name} (cores: [0, 1]){suggestion}"),
                    );
                }
            }

            // --- Expression type checks ---
            StreamOp::Where(expr) => {
                check_boolean_expr(v, expr, ".where()", op_span);
                check_expr_field_refs(v, expr, &alias_to_event, op_span);
                check_bare_ident_refs(
                    v,
                    expr,
                    &bare_fields,
                    &alias_to_event,
                    has_enrich,
                    ".where()",
                    op_span,
                );
            }
            StreamOp::AllowedLateness(expr) => {
                super::at_load::duration(v, expr, ".allowed_lateness({})", op_span);
            }

            // --- Emit field validation ---
            StreamOp::Emit {
                output_type,
                fields,
                ..
            } => {
                for field in fields {
                    check_expr_field_refs(v, &field.value, &alias_to_event, op_span);
                }
                if let Some(type_name) = output_type {
                    if let Some(event_info) = v.symbols.events.get(type_name) {
                        // Validate that emitted type is a known event
                        let _ = &event_info.field_names; // field_names used for future field-level validation
                    } else if !v.symbols.is_declared(type_name) {
                        let suggestion = did_you_mean(type_name, &v.symbols.all_names());
                        v.emit_with_hint(
                            Severity::Error,
                            op_span,
                            "E034",
                            format!(".emit as '{type_name}' references an undeclared type"),
                            format!("declare it with `event {type_name}:` and its fields{suggestion}"),
                        );
                    }
                }
            }

            // --- Enrich connector validation ---
            StreamOp::Enrich(spec) => {
                if !v.symbols.connectors.contains_key(&spec.connector_name) {
                    let suggestion =
                        did_you_mean(&spec.connector_name, &v.symbols.connector_names());
                    v.emit_with_hint(
                        Severity::Error,
                        op_span,
                        "E030",
                        format!("undefined connector '{}'", spec.connector_name),
                        format!(
                            "declare it with: connector {} = type (...){}",
                            spec.connector_name, suggestion
                        ),
                    );
                } else {
                    let connector_type = &v.symbols.connectors[&spec.connector_name].connector_type;
                    if !builtins::ENRICH_COMPATIBLE_TYPES.contains(&connector_type.as_str()) {
                        v.emit_with_hint(
                            Severity::Error,
                            op_span,
                            "E032",
                            format!(
                                ".enrich() is not compatible with '{}' connector type '{}'",
                                spec.connector_name, connector_type
                            ),
                            format!(
                                ".enrich() requires a request-response connector ({})",
                                builtins::ENRICH_COMPATIBLE_TYPES.join(", ")
                            ),
                        );
                    }
                }
                if spec.fields.is_empty() {
                    v.emit_with_hint(
                        Severity::Warning,
                        op_span,
                        "W032",
                        ".enrich() has no fields specified".to_string(),
                        "add fields: [field1, field2] to extract data from the enrichment response"
                            .to_string(),
                    );
                }
            }

            StreamOp::TrendAggregate(items) => {
                // What it computes is not what trend-aggregation.md
                // describes: the count ignores the closure's condition, the
                // start condition and `partition_by`, and comes out after
                // every event. Refused until it is rewritten from the
                // tutorial's definitions.
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".trend_aggregate() is refused until it is rewritten: what it computes is \
                     not what the trend aggregation tutorial describes"
                        .to_string(),
                    "emit each match instead: `count(r)`, `sum(r.x)` and the other aggregates \
                     of a closure read the match"
                        .to_string(),
                );
                // Trend aggregate output fields become available to downstream ops
                for item in items {
                    if !bare_fields.contains(&item.alias) {
                        bare_fields.push(item.alias.clone());
                    }
                }
            }

            // `.pattern(p: A -> B)` parses, and nothing evaluates it: the
            // engine refuses it at load, and the editor says so here.
            StreamOp::Pattern(def) => {
                if !matches!(def.matcher, Expr::Lambda { .. }) {
                    v.emit_with_hint(
                        Severity::Error,
                        op_span,
                        "E014",
                        format!(
                            ".pattern({}: ...) takes a condition on the events it sees, \
                             not a sequence of event types",
                            def.name
                        ),
                        "write `events => condition` (e.g. `events => len(events) > 3`); \
                         a sequence is a stream of its own: `stream S = A as a -> B ...`"
                            .to_string(),
                    );
                }
            }

            StreamOp::Forecast => {
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    "E090",
                    ".forecast() is not available: it is refused until it is rewritten"
                        .to_string(),
                    "to be warned before a pattern ends, write a stream on its first steps: \
                     `A as a -> B as b` warns before the `C` of `A as a -> B as b -> C as c`"
                        .to_string(),
                );
                // What follows may read the fields it is written for: none of
                // its names is called unknown (W035).
                bare_fields.clear();
                has_enrich = false;
            }

            // --- Operations that need no extra validation ---
            StreamOp::Tap(_)
            | StreamOp::Print(_)
            | StreamOp::Select(_)
            | StreamOp::Process(_)
            | StreamOp::On(_)
            | StreamOp::Score(_)
            // SASE+ mode operators are validated by the runtime compiler;
            // they don't need pre-validation here.
            | StreamOp::SelectionMode(_)
            | StreamOp::EmissionMode(_) => {}
        }
    }
}

const fn is_sequence_source(source: &StreamSource) -> bool {
    matches!(source, StreamSource::Sequence(_))
}

// ---------------------------------------------------------------------------
// Field reference validation
// ---------------------------------------------------------------------------

/// Collect a member chain from nested `Expr::Member` expressions.
/// Returns `Some(("alias", ["field1", "field2", ...]))` for `alias.field1.field2`.
fn collect_member_chain(expr: &Expr) -> Option<(String, Vec<String>)> {
    match expr {
        Expr::Member {
            expr: inner,
            member,
        } => {
            if let Expr::Ident(root) = inner.as_ref() {
                Some((root.clone(), vec![member.clone()]))
            } else if let Some((root, mut chain)) = collect_member_chain(inner) {
                chain.push(member.clone());
                Some((root, chain))
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Walk an expression tree and warn about references to undeclared fields on known events.
fn check_expr_field_refs(
    v: &mut Validator,
    expr: &Expr,
    alias_to_event: &HashMap<String, String>,
    span: Span,
) {
    match expr {
        Expr::Member {
            expr: inner,
            member,
        } => {
            // Try to resolve the full member chain (e.g., alias.customer.address.city)
            if let Some((root, chain)) = collect_member_chain(expr) {
                if let Some(event_name) = alias_to_event.get(&root) {
                    // Validate the first field against the event.
                    // Skip `LEN` which is a special accessor for Kleene-bound
                    // aliases (returns the count of captured events).
                    if chain[0] != "LEN" {
                        if let Some(fields) = v.symbols.event_field_names(event_name) {
                            if !fields.is_empty() && !fields.iter().any(|f| f == &chain[0]) {
                                let suggestion = did_you_mean(
                                    &chain[0],
                                    &fields.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
                                );
                                v.emit_with_hint(
                                    Severity::Warning,
                                    span,
                                    "W034",
                                    format!(
                                        "reference to undeclared field '{}' on event '{event_name}'",
                                        chain[0]
                                    ),
                                    format!(
                                        "declared fields: {}{}",
                                        fields.join(", "),
                                        suggestion
                                    ),
                                );
                            }
                        }
                    }

                    // Validate deeper fields through struct type chain
                    // Find the type of the first field from the event declaration
                    let mut current_type_name: Option<String> = None;
                    if let Some(event_info) = v.symbols.events.get(event_name) {
                        // We only have field names in EventInfo, not types.
                        // Check if the event also has a matching struct type.
                        let _ = event_info;
                    }
                    // Also check if the event name itself is used as a type with fields
                    if let Some(type_info) = v.symbols.types.get(event_name) {
                        for (fname, fty) in &type_info.fields {
                            if fname == &chain[0] {
                                if let crate::types::Type::Named(ref n) = fty {
                                    current_type_name = Some(n.clone());
                                }
                                break;
                            }
                        }
                    }

                    // Walk remaining chain through struct types
                    for field in chain.iter().skip(1) {
                        let type_name = match current_type_name.take() {
                            Some(n) => n,
                            None => break,
                        };
                        // Clone the fields we need so we can call v.emit_with_hint later
                        let resolved = v.symbols.types.get(&type_name).map(|ti| {
                            let names: Vec<String> =
                                ti.fields.iter().map(|(n, _)| n.clone()).collect();
                            let next = ti.fields.iter().find_map(|(n, t)| {
                                if n == field {
                                    if let crate::types::Type::Named(ref tn) = t {
                                        Some(tn.clone())
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            });
                            (names, next)
                        });
                        match resolved {
                            Some((type_fields, next_type)) => {
                                if !type_fields.is_empty()
                                    && !type_fields.iter().any(|f| f == field)
                                {
                                    let suggestion = did_you_mean(
                                        field,
                                        &type_fields.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
                                    );
                                    v.emit_with_hint(
                                        Severity::Warning,
                                        span,
                                        "W034",
                                        format!(
                                            "reference to undeclared field '{field}' on type '{type_name}'"
                                        ),
                                        format!(
                                            "declared fields: {}{}",
                                            type_fields.join(", "),
                                            suggestion
                                        ),
                                    );
                                }
                                current_type_name = next_type;
                            }
                            None => break, // Type not found — skip
                        }
                    }
                }
            } else if let Expr::Ident(name) = inner.as_ref() {
                // Simple one-level access (fallback for non-chain expressions)
                if let Some(event_name) = alias_to_event.get(name) {
                    if let Some(fields) = v.symbols.event_field_names(event_name) {
                        if !fields.is_empty() && !fields.iter().any(|f| f == member) {
                            let suggestion = did_you_mean(
                                member,
                                &fields.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
                            );
                            v.emit_with_hint(
                                Severity::Warning,
                                span,
                                "W034",
                                format!(
                                    "reference to undeclared field '{member}' on event '{event_name}'"
                                ),
                                format!("declared fields: {}{}", fields.join(", "), suggestion),
                            );
                        }
                    }
                }
            }
            // Also recurse into inner expression for nested checks
            check_expr_field_refs(v, inner, alias_to_event, span);
        }
        Expr::Binary { left, right, .. } => {
            check_expr_field_refs(v, left, alias_to_event, span);
            check_expr_field_refs(v, right, alias_to_event, span);
        }
        Expr::Unary { expr: inner, .. } => {
            check_expr_field_refs(v, inner, alias_to_event, span);
        }
        Expr::Call { func, args } => {
            check_expr_field_refs(v, func, alias_to_event, span);
            for arg in args {
                match arg {
                    Arg::Positional(e) | Arg::Named(_, e) => {
                        check_expr_field_refs(v, e, alias_to_event, span);
                    }
                }
            }
        }
        Expr::OptionalMember { expr: inner, .. } => {
            check_expr_field_refs(v, inner, alias_to_event, span);
        }
        Expr::Index { expr: e, index } => {
            check_expr_field_refs(v, e, alias_to_event, span);
            check_expr_field_refs(v, index, alias_to_event, span);
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            check_expr_field_refs(v, cond, alias_to_event, span);
            check_expr_field_refs(v, then_branch, alias_to_event, span);
            check_expr_field_refs(v, else_branch, alias_to_event, span);
        }
        Expr::Coalesce { expr: e, default } => {
            check_expr_field_refs(v, e, alias_to_event, span);
            check_expr_field_refs(v, default, alias_to_event, span);
        }
        Expr::Array(elems) => {
            for e in elems {
                check_expr_field_refs(v, e, alias_to_event, span);
            }
        }
        // Leaves — no recursion needed
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Bare identifier validation
// ---------------------------------------------------------------------------

/// Walk an expression and warn about bare identifiers that don't match any
/// known event field, alias, variable, or built-in variable.
///
/// This catches typos like `.where(temprature > 30)` when the field is `temperature`.
fn check_bare_ident_refs(
    v: &mut Validator,
    expr: &Expr,
    bare_fields: &[String],
    alias_to_event: &HashMap<String, String>,
    has_enrich: bool,
    context: &str,
    span: Span,
) {
    // Skip validation when we have no field information (can't tell valid from invalid)
    if bare_fields.is_empty() && !has_enrich {
        return;
    }

    match expr {
        Expr::Ident(name) => {
            // Skip if it's a known alias (e.g., `a` in `a.field`)
            if alias_to_event.contains_key(name) {
                return;
            }
            // Skip if it's a known bare event field
            if bare_fields.iter().any(|f| f == name) {
                return;
            }
            // Skip if it's a declared variable/constant
            if v.symbols.variables.contains_key(name) {
                return;
            }
            // Skip if it's a built-in function name
            if builtins::is_known_function(name) {
                return;
            }
            // Skip boolean literals and common constants
            if matches!(name.as_str(), "true" | "false" | "null") {
                return;
            }
            // Skip enrich built-in variables
            if has_enrich && builtins::ENRICH_BUILTIN_VARS.contains(&name.as_str()) {
                return;
            }
            // Unknown identifier — likely a typo
            let mut candidates: Vec<&str> = bare_fields.iter().map(|s| s.as_str()).collect();
            for alias in alias_to_event.keys() {
                candidates.push(alias);
            }
            if has_enrich {
                candidates.extend(builtins::ENRICH_BUILTIN_VARS);
            }
            let suggestion = did_you_mean(name, &candidates);
            v.emit_with_hint(
                Severity::Warning,
                span,
                "W035",
                format!("unknown field '{name}' in {context}"),
                format!("available fields: {}{}", candidates.join(", "), suggestion),
            );
        }
        // Skip member expressions — handled by check_expr_field_refs
        Expr::Member { .. } => {}
        // Recurse into sub-expressions
        Expr::Binary { left, right, .. } => {
            check_bare_ident_refs(
                v,
                left,
                bare_fields,
                alias_to_event,
                has_enrich,
                context,
                span,
            );
            check_bare_ident_refs(
                v,
                right,
                bare_fields,
                alias_to_event,
                has_enrich,
                context,
                span,
            );
        }
        Expr::Unary { expr: inner, .. } => {
            check_bare_ident_refs(
                v,
                inner,
                bare_fields,
                alias_to_event,
                has_enrich,
                context,
                span,
            );
        }
        Expr::Call { args, .. } => {
            // Don't recurse into func (it's a function name ident), only args
            for arg in args {
                match arg {
                    Arg::Positional(e) | Arg::Named(_, e) => {
                        check_bare_ident_refs(
                            v,
                            e,
                            bare_fields,
                            alias_to_event,
                            has_enrich,
                            context,
                            span,
                        );
                    }
                }
            }
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            check_bare_ident_refs(
                v,
                cond,
                bare_fields,
                alias_to_event,
                has_enrich,
                context,
                span,
            );
            check_bare_ident_refs(
                v,
                then_branch,
                bare_fields,
                alias_to_event,
                has_enrich,
                context,
                span,
            );
            check_bare_ident_refs(
                v,
                else_branch,
                bare_fields,
                alias_to_event,
                has_enrich,
                context,
                span,
            );
        }
        Expr::Index { expr: e, index } => {
            check_bare_ident_refs(v, e, bare_fields, alias_to_event, has_enrich, context, span);
            check_bare_ident_refs(
                v,
                index,
                bare_fields,
                alias_to_event,
                has_enrich,
                context,
                span,
            );
        }
        // Leaves and other nodes — no bare ident checking needed
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Expression type checks
// ---------------------------------------------------------------------------

fn check_boolean_expr(v: &mut Validator, expr: &Expr, context: &str, span: Span) {
    match expr {
        // Literal non-bools are errors
        Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Array(_)
        | Expr::Map(_)
        | Expr::Null
        | Expr::Duration(_)
        | Expr::Timestamp(_) => {
            v.emit_with_hint(
                Severity::Error,
                span,
                "E060",
                format!(
                    "{} condition must be a boolean expression, got {} literal",
                    context,
                    literal_type_name(expr)
                ),
                "use a comparison like field > value or a boolean expression".to_string(),
            );
        }
        // Bare identifier is not a boolean condition (except true/false)
        Expr::Ident(name) if !matches!(name.as_str(), "true" | "false") => {
            v.emit_with_hint(
                Severity::Warning,
                span,
                "W061",
                format!(
                    "{context} condition is a bare identifier '{name}', expected a boolean expression"
                ),
                format!(
                    "use a comparison like {name} > value or {name} == value"
                ),
            );
        }
        // Member access alone is not a boolean condition
        Expr::Member {
            expr: inner,
            member,
        } => {
            if let Expr::Ident(obj) = inner.as_ref() {
                v.emit_with_hint(
                    Severity::Warning,
                    span,
                    "W061",
                    format!(
                        "{context} condition is a field access '{obj}.{member}', expected a boolean expression"
                    ),
                    format!(
                        "use a comparison like {obj}.{member} > value or {obj}.{member} == value"
                    ),
                );
            }
        }
        // Arithmetic expressions are suspicious
        Expr::Binary { op, .. }
            if matches!(
                op,
                BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod | BinOp::Pow
            ) =>
        {
            v.emit_with_hint(
                Severity::Warning,
                span,
                "W060",
                format!(
                    "{} condition is an arithmetic expression ({}), expected boolean",
                    context,
                    op.as_str()
                ),
                "use a comparison operator (==, !=, <, >, <=, >=)".to_string(),
            );
        }
        _ => {} // Bool literal, comparison, logical, call — all ok
    }
}

const fn literal_type_name(expr: &Expr) -> &'static str {
    match expr {
        Expr::Int(_) => "integer",
        Expr::Float(_) => "float",
        Expr::Str(_) => "string",
        Expr::Bool(_) => "boolean",
        Expr::Null => "null",
        Expr::Duration(_) => "duration",
        Expr::Timestamp(_) => "timestamp",
        Expr::Array(_) => "array",
        Expr::Map(_) => "map",
        _ => "expression",
    }
}

// ---------------------------------------------------------------------------
// Connector parameter validation
// ---------------------------------------------------------------------------

fn check_connector_params(
    v: &mut Validator,
    params: &[ConnectorParam],
    connector_type: &str,
    ctx: builtins::ParamContext,
    op_name: &str,
    span: Span,
) {
    let schema = match builtins::connector_params_for_type(connector_type) {
        Some(s) => s,
        None => return, // unknown connector type — skip validation for forward compat
    };

    let valid_names: Vec<&str> = schema
        .iter()
        .filter(|p| p.valid_in(ctx))
        .map(|p| p.name)
        .collect();

    for param in params {
        // Look up in full schema (any context)
        let def = schema.iter().find(|d| d.name == param.name);
        match def {
            None => {
                // Unknown parameter name
                let suggestion = did_you_mean(&param.name, &valid_names);
                v.emit_with_hint(
                    Severity::Warning,
                    span,
                    "W080",
                    format!(
                        "unknown parameter '{}' for {} connector in {}",
                        param.name, connector_type, op_name
                    ),
                    format!("valid parameters: {}{}", valid_names.join(", "), suggestion),
                );
            }
            Some(def) => {
                // Check context validity
                if !def.valid_in(ctx) {
                    let ctx_name = match ctx {
                        builtins::ParamContext::Source => "source (.from())",
                        builtins::ParamContext::Sink => "sink (.to())",
                        builtins::ParamContext::Both => "both",
                    };
                    v.emit_with_hint(
                        Severity::Warning,
                        span,
                        "W080",
                        format!(
                            "parameter '{}' is not valid in {} context",
                            param.name, ctx_name
                        ),
                        format!(
                            "'{}' is only valid for {}",
                            param.name,
                            match def.context {
                                builtins::ParamContext::Source => ".from() (source)",
                                builtins::ParamContext::Sink => ".to() (sink)",
                                builtins::ParamContext::Both => "both",
                            }
                        ),
                    );
                }

                // Check type match
                let text = |value: &crate::ast::ConfigValue| value.as_string().is_some();
                let type_ok = match def.param_type {
                    // `check_param_values` says what a topic is.
                    _ if param.name == TOPIC => true,
                    // A concatenation joins strings.
                    builtins::ParamType::Str => match &param.value {
                        crate::ast::ConfigValue::Concat(parts) => parts.iter().all(text),
                        value => text(value),
                    },
                    builtins::ParamType::Int => {
                        matches!(param.value, crate::ast::ConfigValue::Int(_))
                    }
                    builtins::ParamType::Bool => {
                        matches!(param.value, crate::ast::ConfigValue::Bool(_))
                    }
                    builtins::ParamType::StrArray => {
                        matches!(param.value, crate::ast::ConfigValue::Array(_))
                    }
                };
                if !type_ok {
                    let expected = match def.param_type {
                        builtins::ParamType::Str => "string",
                        builtins::ParamType::Int => "integer",
                        builtins::ParamType::Bool => "boolean",
                        builtins::ParamType::StrArray => "array of strings",
                    };
                    v.emit_with_hint(
                        Severity::Warning,
                        span,
                        "W081",
                        format!("parameter '{}' expects {} value", param.name, expected),
                        format!("{}: {}", def.name, def.description),
                    );
                }
            }
        }
    }

    // Check for missing required parameters
    for def in schema.iter().filter(|p| p.required && p.valid_in(ctx)) {
        if !params.iter().any(|p| p.name == def.name) {
            v.emit_with_hint(
                Severity::Error,
                span,
                "E009",
                format!(
                    "missing required parameter '{}' for {} {}",
                    def.name, connector_type, op_name
                ),
                def.description.to_string(),
            );
        }
    }
}

/// The parameter that names a topic.
const TOPIC: &str = "topic";

/// What the parameters of a `connector`, a `.from()` or a `.to()` hold is
/// read when the program loads: one that holds nothing the engine can read
/// is refused at its place (E061), whatever the connector's type.
fn check_param_values(v: &mut Validator, params: &[ConnectorParam], ctx: ParamContext, span: Span) {
    let refused: Vec<(usize, String)> = params
        .iter()
        .enumerate()
        .filter_map(|(i, param)| Some((i, refused_value(v, param)?)))
        .collect();
    if refused.is_empty() {
        return;
    }
    let names: Vec<&str> = params.iter().map(|param| param.name.as_str()).collect();
    let at = super::outputs::written_at(v, &names, span);
    for (i, why) in refused {
        let holds = match ctx {
            _ if params[i].name != TOPIC => {
                "a parameter holds a string, a number, a boolean, a duration, or a list or a map \
                 of them, written there or as the value of a constant"
            }
            ParamContext::Sink => {
                "a topic is a string, a number or a boolean, a field of the event \
                 (`topic: region`), or strings and fields joined by `+` \
                 (`topic: \"events-\" + region`)"
            }
            _ => "a topic is a string, a number or a boolean, or strings joined by `+`",
        };
        v.emit_with_hint(Severity::Error, at[i], "E061", why, holds.to_string());
    }
}

/// Why the engine cannot read the value of `param`: a topic that is the topic
/// of no event ([`args::topic_parts`]), and in any parameter a `null` or the
/// name of a constant that is no literal a program writes there (null, a
/// timestamp, what a call gives, joined strings). Such a name would be read
/// as a text, or as a field of the event.
fn refused_value(v: &Validator, param: &ConnectorParam) -> Option<String> {
    let why = match unread_name(v, &param.value) {
        Some(name) if name != args::NULL => {
            format!("the constant `{name}` is not a literal a parameter can hold")
        }
        _ if param.name == TOPIC => return args::topic_parts(&param.value).err(),
        Some(_) => "a parameter cannot hold null".to_string(),
        None => return None,
    };
    let value = args::render_config(&param.value);
    Some(format!("`{}: {value}`: {why}", param.name))
}

/// The first name in `value` that is `null`, or a constant's: the parser put
/// the value of a constant in place of its name where a parameter can hold it.
fn unread_name<'p>(v: &Validator, value: &'p ConfigValue) -> Option<&'p str> {
    match value {
        ConfigValue::Ident(name) => {
            let constant = v.symbols.variables.get(name).is_some_and(|c| !c.mutable);
            (constant || name == args::NULL).then_some(name)
        }
        ConfigValue::Array(values) | ConfigValue::Concat(values) => {
            values.iter().find_map(|value| unread_name(v, value))
        }
        ConfigValue::Map(entries) => entries.iter().find_map(|(_, value)| unread_name(v, value)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Named parameter validation
// ---------------------------------------------------------------------------

fn check_named_params(
    v: &mut Validator,
    args: &[NamedArg],
    valid: &[&str],
    context: &str,
    span: Span,
) {
    for arg in args {
        if !valid.contains(&arg.name.as_str()) {
            let suggestion = did_you_mean(&arg.name, valid);
            v.emit_with_hint(
                Severity::Error,
                span,
                "E080",
                format!("unknown parameter '{}' for {}", arg.name, context),
                format!("valid parameters: {}{}", valid.join(", "), suggestion),
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Aggregate validation
// ---------------------------------------------------------------------------

fn check_aggregate_items(v: &mut Validator, items: &[AggItem], span: Span) {
    for item in items {
        match &item.expr {
            Expr::Call { func, args } => {
                if let Some(func_name) = extract_ident(func) {
                    if !builtins::is_aggregate_function(&func_name)
                        && !v.host.knows_aggregate(&func_name)
                    {
                        let suggestion = did_you_mean(&func_name, AGGREGATE_FUNCTIONS);
                        v.emit_with_hint(
                            Severity::Error,
                            span,
                            "E070",
                            format!(
                                "unknown aggregate function '{}' in alias '{}'",
                                func_name, item.alias
                            ),
                            format!(
                                "known aggregate functions: {}{}",
                                AGGREGATE_FUNCTIONS.join(", "),
                                suggestion
                            ),
                        );
                        continue;
                    }

                    // Check functions that require a field argument
                    if AGGREGATE_REQUIRES_FIELD.contains(&func_name.as_str()) && args.is_empty() {
                        v.emit_with_hint(
                            Severity::Error,
                            span,
                            "E071",
                            format!("aggregate function '{func_name}' requires a field argument"),
                            format!("usage: {func_name}(field_name)"),
                        );
                    }

                    // Check functions that require two arguments
                    if AGGREGATE_REQUIRES_TWO_ARGS.contains(&func_name.as_str()) && args.len() < 2 {
                        let (second, usage) = if func_name == "percentile" {
                            ("a quantile from 0 to 1", "percentile(x, 0.95)")
                        } else {
                            ("a period of events", "ema(x, 12)")
                        };
                        v.emit_with_hint(
                            Severity::Error,
                            span,
                            "E072",
                            format!(
                                "aggregate function '{func_name}' requires two arguments: a value \
                                 and {second}"
                            ),
                            format!("usage: {usage}"),
                        );
                    }
                }
            }
            Expr::Ident(name) => {
                // Bare field reference without aggregate function
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    "E073",
                    format!(
                        "bare field reference '{name}' in aggregate without an aggregate function"
                    ),
                    format!(
                        "wrap in an aggregate function, e.g. last({name}), first({name}), or sum({name})"
                    ),
                );
            }
            _ => {
                // Complex expressions in aggregate are allowed (e.g. arithmetic)
            }
        }
    }
}

fn extract_ident(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Ident(name) => Some(name.clone()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// SASE pattern reference checks
// ---------------------------------------------------------------------------

fn check_sase_pattern_refs(v: &mut Validator, expr: &SasePatternExpr, span: Span) {
    check_pattern_combinators(v, expr, span, false);
    check_negated_steps(v, expr, span);
    check_where_joins_event(v, expr, span);
    for item in expr.items() {
        // Strip the "!" prefix used by negated arrow items (NOT EventType)
        let name = item
            .event_type
            .strip_prefix('!')
            .unwrap_or(&item.event_type);
        check_source_name(v, name, span);

        // Same cap, same warning, as the `-> all X` form in a stream body —
        // see the `StreamOp::FollowedBy` arm.
        if matches!(
            item.kleene,
            Some(crate::ast::KleeneOp::Plus | crate::ast::KleeneOp::Star)
        ) {
            v.emit_with_hint(
                Severity::Warning,
                span,
                "W003",
                format!(
                    "Kleene closure over '{}' accumulates at most {} events per match",
                    name,
                    crate::validate::MAX_KLEENE_EVENTS,
                ),
                "past the cap the closure stops accumulating, so counts derived from \
                 it are a floor and .each() emits no further matches for that run; \
                 under .longest()/.subsets() the match carries `_kleene_truncated` \
                 with the number dropped"
                    .to_string(),
            );
        }
    }
}

/// Where a negated step can stand (E038). `-> NOT B` is judged from the step
/// before it: up to the next step when there is one (`A -> NOT B -> C`), to
/// the pattern's `within` when it ends the pattern (`A -> NOT B`). A pattern
/// that starts with `NOT B` has no step to judge it from, and `all NOT B`
/// repeats nothing; the engine ran both as something else.
fn check_negated_steps(v: &mut Validator, expr: &SasePatternExpr, span: Span) {
    if let Some(name) = first_step(expr).and_then(|item| item.event_type.strip_prefix('!')) {
        v.emit_with_hint(
            Severity::Error,
            span,
            "E038",
            format!("the pattern starts with `NOT {name}`"),
            format!(
                "an absence is judged from the step before it: start with the event it \
                 follows (`X -> NOT {name}`, `X -> NOT {name} -> Y`)"
            ),
        );
    }
    for item in expr.items() {
        if let (Some(name), Some(_)) = (item.event_type.strip_prefix('!'), &item.kleene) {
            v.emit_with_hint(
                Severity::Error,
                span,
                "E038",
                format!("`all NOT {name}`"),
                format!(
                    "an absence is not repeated: write `-> NOT {name}`, which forbids every \
                     `{name}` until the next step, or until the `within` when it ends the \
                     pattern"
                ),
            );
        }
    }
}

/// The step a pattern starts with, when it is a single item.
fn first_step(expr: &SasePatternExpr) -> Option<&crate::ast::SasePatternItem> {
    match expr {
        SasePatternExpr::Seq(items) => items.first(),
        SasePatternExpr::FollowedBy(parts) => parts.first().and_then(first_step),
        // Inside `and` / `or` a `NOT` is E035.
        SasePatternExpr::And(_) | SasePatternExpr::Or(_) => None,
    }
}

/// `and` / `or` in a pattern: what the engine does not run (E035), aliases
/// that clash (E036) or refer to each other in a circle (E037), and what
/// runs but likely not as meant (W037).
fn check_pattern_combinators(
    v: &mut Validator,
    expr: &SasePatternExpr,
    span: Span,
    inside_combinator: bool,
) {
    match expr {
        SasePatternExpr::Seq(items) => {
            if !inside_combinator {
                return;
            }
            for item in items {
                if let Some(name) = item.event_type.strip_prefix('!') {
                    v.emit_with_hint(
                        Severity::Error,
                        span,
                        "E035",
                        format!("`NOT {name}` inside `and` / `or`"),
                        format!(
                            "an absence is a step of its own, after `->` (`X -> NOT {name}`), \
                             bounded by the pattern's `within`; inside `and` / `or` it has no \
                             meaning the engine runs"
                        ),
                    );
                } else if item.kleene.is_some() {
                    v.emit_with_hint(
                        Severity::Error,
                        span,
                        "E035",
                        format!("`all {}` inside `and` / `or`", item.event_type),
                        "a closure is a step of its own: put it before or after the `and` / \
                         `or` with `->`"
                            .to_string(),
                    );
                }
            }
        }
        SasePatternExpr::FollowedBy(parts) => {
            for (i, part) in parts.iter().enumerate() {
                check_pattern_combinators(v, part, span, inside_combinator);
                if let SasePatternExpr::Or(alternatives) = part {
                    check_partial_or_aliases(v, alternatives, &parts[i + 1..], span);
                }
            }
        }
        SasePatternExpr::Or(alternatives) => {
            for alt in alternatives {
                check_pattern_combinators(v, alt, span, true);
            }
        }
        SasePatternExpr::And(operands) => {
            for op in operands {
                check_pattern_combinators(v, op, span, true);
                if is_sequence(op) {
                    v.emit_with_hint(
                        Severity::Error,
                        span,
                        "E035",
                        "an `and` operand is a sequence".to_string(),
                        "`and` joins single events, in any order; write the sequence \
                         around it: `(A and B) -> C`, not `(A -> C) and B`"
                            .to_string(),
                    );
                } else if let SasePatternExpr::Or(alternatives) = op {
                    if !alternatives.iter().all(is_single_event_or) {
                        v.emit_with_hint(
                            Severity::Error,
                            span,
                            "E035",
                            "an `or` operand of an `and` has an alternative that is not a \
                             single event"
                                .to_string(),
                            "an operand of an `and` is one event, or an `or` of single events \
                             (`(A or B) and C`); write a sequence or an `and` of its own as a \
                             separate step, or split the pattern"
                                .to_string(),
                        );
                    }
                }
            }
            check_and_aliases(v, operands, span);
        }
    }
}

fn is_sequence(expr: &SasePatternExpr) -> bool {
    match expr {
        SasePatternExpr::Seq(items) => items.len() > 1,
        SasePatternExpr::FollowedBy(_) => true,
        SasePatternExpr::And(_) | SasePatternExpr::Or(_) => false,
    }
}

/// A single event, or an `or` of single events.
fn is_single_event_or(expr: &SasePatternExpr) -> bool {
    match expr {
        SasePatternExpr::Seq(items) => items.len() == 1,
        SasePatternExpr::Or(alternatives) => alternatives.iter().all(is_single_event_or),
        SasePatternExpr::FollowedBy(_) | SasePatternExpr::And(_) => false,
    }
}

/// The operands of one `and`, nested `and`s flattened, each with its
/// events: one, or one per alternative of an `or` operand.
fn and_operands<'a>(operands: &'a [SasePatternExpr], out: &mut Vec<Vec<&'a SasePatternItem>>) {
    for op in operands {
        match op {
            SasePatternExpr::And(inner) => and_operands(inner, out),
            other => out.push(other.items()),
        }
    }
}

fn check_and_aliases(v: &mut Validator, operands: &[SasePatternExpr], span: Span) {
    let mut ops = Vec::new();
    and_operands(operands, &mut ops);
    let aliases: Vec<Vec<&str>> = ops
        .iter()
        .map(|items| {
            let mut names: Vec<&str> = items.iter().filter_map(|i| i.alias.as_deref()).collect();
            names.sort_unstable();
            names.dedup();
            names
        })
        .collect();

    let mut seen: Vec<&str> = Vec::new();
    for names in &aliases {
        for &alias in names {
            if seen.contains(&alias) {
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    "E036",
                    format!("alias '{alias}' names two operands of one `and`"),
                    "each operand of an `and` is a different event; give each its own alias \
                     (the alternatives of an `or` may share one)"
                        .to_string(),
                );
            }
        }
        for &alias in names {
            if !seen.contains(&alias) {
                seen.push(alias);
            }
        }
    }

    // i -> j when a `where` of operand i reads an alias of operand j.
    let reads = |i: usize, j: usize| -> bool {
        i != j
            && aliases[j].iter().any(|alias| {
                ops[i]
                    .iter()
                    .any(|item| item.filter.as_ref().is_some_and(|f| f.mentions_name(alias)))
            })
    };
    let n = ops.len();
    // Small n: a cycle exists when some operand reaches itself.
    for (start, start_items) in ops.iter().enumerate() {
        let mut stack = vec![start];
        let mut visited = vec![false; n];
        while let Some(i) = stack.pop() {
            for (j, seen) in visited.iter_mut().enumerate() {
                if !reads(i, j) {
                    continue;
                }
                if j == start {
                    let Some(item) = start_items.first() else {
                        return;
                    };
                    v.emit_with_hint(
                        Severity::Error,
                        span,
                        "E037",
                        format!(
                            "the operands of an `and` refer to each other in a circle, \
                             through '{}'",
                            item.alias.as_deref().unwrap_or(&item.event_type)
                        ),
                        "an operand that reads another's alias is judged once that one has \
                         matched; in a circle none can be judged first. Keep the comparison \
                         on one side only"
                            .to_string(),
                    );
                    return;
                }
                if !*seen {
                    *seen = true;
                    stack.push(j);
                }
            }
        }
    }
}

/// Aliases that only some alternatives of an `or` bind, read by a later step.
fn check_partial_or_aliases(
    v: &mut Validator,
    alternatives: &[SasePatternExpr],
    later: &[SasePatternExpr],
    span: Span,
) {
    let bound: Vec<Vec<&str>> = alternatives
        .iter()
        .map(|alt| {
            alt.items()
                .iter()
                .filter_map(|i| i.alias.as_deref())
                .collect()
        })
        .collect();
    let mut partial: Vec<&str> = Vec::new();
    for aliases in &bound {
        for &alias in aliases {
            if !partial.contains(&alias) && bound.iter().any(|other| !other.contains(&alias)) {
                partial.push(alias);
            }
        }
    }
    let later_items: Vec<&SasePatternItem> = later.iter().flat_map(|p| p.items()).collect();
    for alias in partial {
        if later_items
            .iter()
            .any(|i| i.filter.as_ref().is_some_and(|f| f.mentions_name(alias)))
        {
            v.emit_with_hint(
                Severity::Warning,
                span,
                "W037",
                format!("alias '{alias}' is bound by only some alternatives of an `or`, and a later step reads it"),
                format!(
                    "after an alternative that does not bind it, '{alias}' has no value and \
                     the comparison fails; give every alternative the same alias \
                     (`(A as e or B as e) -> C where id == e.id`)"
                ),
            );
        }
    }
}

/// `A where x > 1 and B`: the `where` took `and B` as part of its filter.
/// Flagged when a filter reads a bare name that is a declared event type.
fn check_where_joins_event(v: &mut Validator, expr: &SasePatternExpr, span: Span) {
    fn bare_idents<'a>(e: &'a Expr, out: &mut Vec<&'a str>) {
        match e {
            Expr::Ident(name) => out.push(name),
            Expr::Binary { left, right, .. } => {
                bare_idents(left, out);
                bare_idents(right, out);
            }
            Expr::Unary { expr, .. } => bare_idents(expr, out),
            _ => {}
        }
    }
    for item in expr.items() {
        let Some(filter) = item.filter.as_ref() else {
            continue;
        };
        let mut names = Vec::new();
        bare_idents(filter, &mut names);
        if let Some(event) = names.iter().find(|n| v.symbols.events.contains_key(**n)) {
            v.emit_with_hint(
                Severity::Warning,
                span,
                "W038",
                format!(
                    "the `where` of '{}' reads `{event}`, an event type, as a value",
                    item.event_type
                        .strip_prefix('!')
                        .unwrap_or(&item.event_type)
                ),
                format!(
                    "a step's `where` takes `and` / `or` into its filter: to join `{event}` \
                     as a step, write `({} where ...) and {event}`, or end the step with its alias",
                    item.event_type
                        .strip_prefix('!')
                        .unwrap_or(&item.event_type)
                ),
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Function call checks (for expressions)
// ---------------------------------------------------------------------------

fn check_function_call(v: &mut Validator, name: &str, args_len: usize, span: Span) {
    // Check user-declared functions first (with arity)
    if let Some(func_info) = v.symbols.functions.get(name) {
        if args_len != func_info.param_count {
            v.emit_with_related(
                Severity::Error,
                span,
                "E051",
                format!(
                    "function '{}' expects {} argument(s), but {} provided",
                    name, func_info.param_count, args_len
                ),
                vec![RelatedSpan {
                    span: func_info.span,
                    message: "function declared here".to_string(),
                }],
            );
        }
        return;
    }

    // Check builtins
    if builtins::is_known_function(name) {
        return;
    }

    // Unknown function
    let mut candidates: Vec<&str> = builtins::BUILTIN_FUNCTIONS.to_vec();
    candidates.extend(builtins::AGGREGATE_FUNCTIONS);
    candidates.extend(v.symbols.function_names());
    let suggestion = suggest(name, &candidates);
    let hint = match suggestion {
        Some(s) => format!("did you mean '{s}'?"),
        None => "check the function name or declare it with fn".to_string(),
    };
    v.emit_with_hint(
        Severity::Error,
        span,
        "E050",
        format!("unknown function '{name}'"),
        hint,
    );
}

// ---------------------------------------------------------------------------
// Regular expressions — a pattern the engine cannot compile never matches
// ---------------------------------------------------------------------------

/// The expressions an operation evaluates against events.
fn op_expressions(op: &StreamOp) -> Vec<&Expr> {
    match op {
        StreamOp::Where(e) | StreamOp::Having(e) | StreamOp::Filter(e) => vec![e],
        StreamOp::Emit { fields, .. } | StreamOp::Tap(fields) | StreamOp::Log(fields) => {
            fields.iter().map(|f| &f.value).collect()
        }
        StreamOp::Select(items) => items
            .iter()
            .filter_map(|item| match item {
                SelectItem::Alias(_, e) => Some(e),
                SelectItem::Field(_) => None,
            })
            .collect(),
        StreamOp::FollowedBy(clause) | StreamOp::Not(clause) => clause.filter.iter().collect(),
        StreamOp::Pattern(def) => vec![&def.matcher],
        _ => Vec::new(),
    }
}

/// Report a `regex_match` whose pattern is a literal the engine cannot
/// compile (E052). At run time such a pattern makes every call answer "no
/// value", so the rule would load, run and never fire. The engine is Rust's
/// `regex` (linear time, no backtracking): look-around and back-references,
/// common in PCRE rules, are the usual reason.
fn check_regex_literals(v: &mut Validator, expr: &Expr, span: Span) {
    match expr {
        Expr::Call { func, args } => {
            let pattern = match (func.as_ref(), args.as_slice()) {
                (Expr::Ident(name), [_, Arg::Positional(Expr::Str(p))])
                    if name == "regex_match" =>
                {
                    Some(p)
                }
                (Expr::Member { member, .. }, [Arg::Positional(Expr::Str(p))])
                    if member == "regex_match" =>
                {
                    Some(p)
                }
                _ => None,
            };
            if let Some(pattern) = pattern {
                if let Err(e) = regex::Regex::new(pattern) {
                    // The regex crate's message ends with the reason on its
                    // own line, after the pattern and a caret under it.
                    let text = e.to_string();
                    let last = text.lines().last().unwrap_or(&text).trim();
                    let reason = last.strip_prefix("error: ").unwrap_or(last).to_string();
                    v.emit_with_hint(
                        Severity::Error,
                        span,
                        "E052",
                        format!("regex_match pattern does not compile: {reason}"),
                        "the engine is Rust's regex crate: no look-around, no back-references"
                            .to_string(),
                    );
                }
            }
            check_regex_literals(v, func, span);
            for arg in args {
                match arg {
                    Arg::Positional(e) | Arg::Named(_, e) => check_regex_literals(v, e, span),
                }
            }
        }
        Expr::Binary { left, right, .. } => {
            check_regex_literals(v, left, span);
            check_regex_literals(v, right, span);
        }
        Expr::Unary { expr: inner, .. }
        | Expr::Member { expr: inner, .. }
        | Expr::OptionalMember { expr: inner, .. } => check_regex_literals(v, inner, span),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            check_regex_literals(v, cond, span);
            check_regex_literals(v, then_branch, span);
            check_regex_literals(v, else_branch, span);
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Expression walking — validates function calls within expressions
// ---------------------------------------------------------------------------

/// Recursively walk an expression to validate function calls.
pub fn check_expr_functions(v: &mut Validator, expr: &Expr, span: Span) {
    match expr {
        Expr::Call { func, args } => {
            if let Some(name) = extract_ident(func) {
                check_function_call(v, &name, count_positional_args(args), span);
            }
            // Walk arguments
            for arg in args {
                match arg {
                    Arg::Positional(e) | Arg::Named(_, e) => check_expr_functions(v, e, span),
                }
            }
        }
        Expr::Binary { left, right, .. } => {
            check_expr_functions(v, left, span);
            check_expr_functions(v, right, span);
        }
        Expr::Unary { expr: inner, .. } => {
            check_expr_functions(v, inner, span);
        }
        Expr::Member { expr: inner, .. } | Expr::OptionalMember { expr: inner, .. } => {
            check_expr_functions(v, inner, span);
        }
        Expr::Index { expr: e, index } => {
            check_expr_functions(v, e, span);
            check_expr_functions(v, index, span);
        }
        Expr::Slice {
            expr: e,
            start,
            end,
        } => {
            check_expr_functions(v, e, span);
            if let Some(s) = start {
                check_expr_functions(v, s, span);
            }
            if let Some(e) = end {
                check_expr_functions(v, e, span);
            }
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            check_expr_functions(v, cond, span);
            check_expr_functions(v, then_branch, span);
            check_expr_functions(v, else_branch, span);
        }
        Expr::Coalesce { expr: e, default } => {
            check_expr_functions(v, e, span);
            check_expr_functions(v, default, span);
        }
        Expr::Array(elems) => {
            for e in elems {
                check_expr_functions(v, e, span);
            }
        }
        Expr::Map(entries) => {
            for (_, e) in entries {
                check_expr_functions(v, e, span);
            }
        }
        Expr::Lambda { body, .. } => {
            check_expr_functions(v, body, span);
        }
        Expr::Range { start, end, .. } => {
            check_expr_functions(v, start, span);
            check_expr_functions(v, end, span);
        }
        Expr::Block { stmts, result } => {
            for (_, _, val, _) in stmts {
                check_expr_functions(v, val, span);
            }
            check_expr_functions(v, result, span);
        }
        // Leaves — no recursion needed
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_)
        | Expr::Ident(_) => {}
    }
}

fn count_positional_args(args: &[Arg]) -> usize {
    args.iter()
        .filter(|a| matches!(a, Arg::Positional(_)))
        .count()
}
