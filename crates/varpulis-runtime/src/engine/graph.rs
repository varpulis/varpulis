//! Pipeline graph representation for the visual pipeline builder.
//!
//! Converts VPL programs to/from a graph of nodes and edges suitable for
//! rendering with Vue Flow (or any graph visualization library).

use serde::{Deserialize, Serialize};
use varpulis_core::ast::{
    ConnectorParam, Expr, Program, Stmt, StreamOp, StreamSource, UntilClause, WindowArgs,
};
use varpulis_core::validate::args::TOPIC;

// =============================================================================
// Graph Types
// =============================================================================

/// A pipeline represented as a directed graph of nodes and edges.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineGraph {
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<GraphEdge>,
}

/// A single node in the pipeline graph.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphNode {
    /// Unique identifier for this node.
    pub id: String,
    /// Human-readable label displayed in the UI.
    pub label: String,
    /// Node category. A program that loads has: "source", "filter" (a
    /// `.where()`), "select", "partition", "window", "aggregate", "having",
    /// "on", "sequence_step", "within", "not", "selection_mode",
    /// "emission_mode", "pattern", "process", "watermark",
    /// "allowed_lateness", "print", "log", "alert", "emit", "sink" (a
    /// `.to()`), and "score" in a build with the `onnx` feature.
    pub node_type: String,
    /// Operator-specific configuration (JSON object). The parameters of a
    /// `.from()` and a `.to()` are there by name, and the topic alone with its
    /// value: the others can hold a credential.
    #[serde(default)]
    pub config: serde_json::Value,
    /// Optional position hint for layout (x, y).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<(f64, f64)>,
}

/// A directed edge connecting two nodes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphEdge {
    /// Unique identifier for this edge.
    pub id: String,
    /// Source node id.
    pub source: String,
    /// Target node id.
    pub target: String,
}

// =============================================================================
// VPL → Graph Conversion
// =============================================================================

/// Convert a parsed VPL [`Program`] into a [`PipelineGraph`].
///
/// Each `StreamDecl` becomes a chain of nodes (source → op1 → op2 → …).
/// The nodes are auto-laid out vertically, one stream per column.
pub fn program_to_graph(program: &Program) -> PipelineGraph {
    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    let mut node_counter: usize = 0;
    let mut stream_col: usize = 0;

    for spanned_stmt in &program.statements {
        let stmt = &spanned_stmt.node;
        if let Stmt::StreamDecl {
            name, source, ops, ..
        } = stmt
        {
            let x = stream_col as f64 * 300.0;
            let mut y = 0.0_f64;
            let y_step = 100.0;

            // 1. Source node
            let source_id = next_id(&mut node_counter);
            let (source_label, source_type, source_config) = source_to_node_info(source, name);
            nodes.push(GraphNode {
                id: source_id.clone(),
                label: source_label,
                node_type: source_type,
                config: source_config,
                position: Some((x, y)),
            });
            y += y_step;

            let mut prev_id = source_id;

            // 2. Operator nodes
            for op in ops {
                let op_id = next_id(&mut node_counter);
                let (label, node_type, config) = op_to_node_info(op);
                nodes.push(GraphNode {
                    id: op_id.clone(),
                    label,
                    node_type,
                    config,
                    position: Some((x, y)),
                });
                edges.push(GraphEdge {
                    id: format!("e{}-{}", prev_id, op_id),
                    source: prev_id.clone(),
                    target: op_id.clone(),
                });
                prev_id = op_id;
                y += y_step;
            }

            stream_col += 1;
        }
    }

    PipelineGraph { nodes, edges }
}

fn next_id(counter: &mut usize) -> String {
    let id = format!("n{counter}");
    *counter += 1;
    id
}

/// The event that ends a closure: what a label writes after the closure, and its config.
fn end_of_a_closure(until: Option<&UntilClause>) -> (String, serde_json::Value) {
    until.map_or_else(Default::default, |end| {
        let config = serde_json::json!({
            "event_type": end.event_type,
            "has_filter": end.filter.is_some(),
        });
        (format!(" until {}", end.event_type), config)
    })
}

/// Extract node info from a [`StreamSource`].
fn source_to_node_info(
    source: &StreamSource,
    stream_name: &str,
) -> (String, String, serde_json::Value) {
    match source {
        StreamSource::Ident(name) => (
            format!("{stream_name} = {name}"),
            "source".to_string(),
            serde_json::json!({ "event_type": name, "stream_name": stream_name }),
        ),
        StreamSource::IdentWithAlias { name, alias } => (
            format!("{stream_name} = {name} as {alias}"),
            "source".to_string(),
            serde_json::json!({ "event_type": name, "alias": alias, "stream_name": stream_name }),
        ),
        StreamSource::IdentWithFilterAndAlias { name, alias, .. } => {
            let label = match alias {
                Some(a) => format!("{stream_name} = {name} where ... as {a}"),
                None => format!("{stream_name} = {name} where ..."),
            };
            (
                label,
                "source".to_string(),
                serde_json::json!({ "event_type": name, "has_filter": true, "alias": alias, "stream_name": stream_name }),
            )
        }
        StreamSource::AllWithAlias {
            name,
            alias,
            all_strict,
            until,
        } => {
            let all = if *all_strict { "all strict" } else { "all" };
            let (end, until) = end_of_a_closure(until.as_deref());
            let label = match alias {
                Some(a) => format!("{stream_name} = {all} {name} as {a}{end}"),
                None => format!("{stream_name} = {all} {name}{end}"),
            };
            (
                label,
                "source".to_string(),
                serde_json::json!({
                    "event_type": name,
                    "match_all": true,
                    "all_strict": all_strict,
                    "until": until,
                    "alias": alias,
                    "stream_name": stream_name,
                }),
            )
        }
        StreamSource::FromConnector {
            event_type,
            connector_name,
            params,
        } => (
            format!("{stream_name} = {event_type}.from({connector_name})"),
            "source".to_string(),
            serde_json::json!({
                "event_type": event_type,
                "connector": connector_name,
                "params": params_to_json(params),
                "stream_name": stream_name,
            }),
        ),
        StreamSource::Sequence(decl) => {
            let steps: Vec<String> = decl
                .steps
                .iter()
                .map(|s| {
                    if let Some(ref _filter) = s.filter {
                        format!("{}: {} where ...", s.alias, s.event_type)
                    } else {
                        format!("{}: {}", s.alias, s.event_type)
                    }
                })
                .collect();
            let label = format!("Sequence: {}", steps.join(" -> "));
            (
                label,
                "source".to_string(),
                serde_json::json!({
                    "source_type": "sequence",
                    "steps": decl.steps.iter().map(|s| serde_json::json!({
                        "alias": s.alias,
                        "event_type": s.event_type,
                        "has_filter": s.filter.is_some(),
                    })).collect::<Vec<_>>(),
                    "stream_name": stream_name,
                }),
            )
        }
        StreamSource::Merge(streams) => {
            let names: Vec<&str> = streams.iter().map(|s| s.source.as_str()).collect();
            (
                format!("Merge: {}", names.join(", ")),
                "source".to_string(),
                serde_json::json!({
                    "source_type": "merge",
                    "streams": streams.iter().map(|s| serde_json::json!({
                        "name": s.name,
                        "source": s.source,
                    })).collect::<Vec<_>>(),
                    "stream_name": stream_name,
                }),
            )
        }
        StreamSource::Join(clauses) => {
            let names: Vec<&str> = clauses.iter().map(|c| c.source.as_str()).collect();
            (
                format!("Join: {}", names.join(", ")),
                "source".to_string(),
                serde_json::json!({
                    "source_type": "join",
                    "clauses": clauses.iter().map(|c| serde_json::json!({
                        "name": c.name,
                        "source": c.source,
                    })).collect::<Vec<_>>(),
                    "stream_name": stream_name,
                }),
            )
        }
        StreamSource::Timer(decl) => (
            format!("{stream_name} = timer(...)"),
            "source".to_string(),
            serde_json::json!({
                "source_type": "timer",
                "stream_name": stream_name,
                "has_initial_delay": decl.initial_delay.is_some(),
            }),
        ),
    }
}

/// Extract node info from a [`StreamOp`].
fn op_to_node_info(op: &StreamOp) -> (String, String, serde_json::Value) {
    match op {
        StreamOp::Where(expr) => (
            format!(".where({})", expr_to_short_string(expr)),
            "filter".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::Select(items) => {
            let fields: Vec<String> = items
                .iter()
                .map(|item| match item {
                    varpulis_core::ast::SelectItem::Field(f) => f.clone(),
                    varpulis_core::ast::SelectItem::Alias(a, _) => a.clone(),
                })
                .collect();
            (
                format!(".select({})", fields.join(", ")),
                "select".to_string(),
                serde_json::json!({ "fields": fields }),
            )
        }
        StreamOp::Window(args) => {
            let label = window_label(args);
            (
                label,
                "window".to_string(),
                serde_json::json!({
                    "duration": expr_to_short_string(&args.duration),
                    "sliding": args.sliding.as_ref().map(expr_to_short_string),
                    "session_gap": args.session_gap.as_ref().map(expr_to_short_string),
                    "lag": args.lag.as_ref().map(expr_to_short_string),
                }),
            )
        }
        StreamOp::Aggregate(items) => {
            let fields: Vec<String> = items
                .iter()
                .map(|item| format!("{}: {}", item.alias, expr_to_short_string(&item.expr)))
                .collect();
            (
                format!(".aggregate({})", fields.join(", ")),
                "aggregate".to_string(),
                serde_json::json!({
                    "items": items.iter().map(|i| serde_json::json!({
                        "alias": i.alias,
                        "expr": expr_to_short_string(&i.expr),
                    })).collect::<Vec<_>>(),
                }),
            )
        }
        StreamOp::Having(expr) => (
            format!(".having({})", expr_to_short_string(expr)),
            "having".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::PartitionBy(expr) => (
            format!(".partition_by({})", expr_to_short_string(expr)),
            "partition".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::OrderBy(items) => {
            let descs: Vec<String> = items
                .iter()
                .map(|i| {
                    let e = expr_to_short_string(&i.expr);
                    if i.descending {
                        format!("{e} desc")
                    } else {
                        e
                    }
                })
                .collect();
            (
                format!(".order_by({})", descs.join(", ")),
                "order".to_string(),
                serde_json::json!({ "items": descs }),
            )
        }
        StreamOp::Limit(expr) => (
            format!(".limit({})", expr_to_short_string(expr)),
            "limit".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::Distinct(expr) => {
            let label = match expr {
                Some(e) => format!(".distinct({})", expr_to_short_string(e)),
                None => ".distinct()".to_string(),
            };
            (
                label,
                "distinct".to_string(),
                serde_json::json!({ "expr": expr.as_ref().map(expr_to_short_string) }),
            )
        }
        StreamOp::Map(expr) => (
            format!(".map({})", expr_to_short_string(expr)),
            "map".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::Filter(expr) => (
            format!(".filter({})", expr_to_short_string(expr)),
            "filter".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::Emit {
            output_type,
            fields,
            target_context,
        } => {
            let field_strs: Vec<String> = fields
                .iter()
                .map(|f| format!("{}: {}", f.name, expr_to_short_string(&f.value)))
                .collect();
            let label = match output_type {
                Some(t) => format!(".emit as {t}({})", field_strs.join(", ")),
                None => format!(".emit({})", field_strs.join(", ")),
            };
            (
                label,
                "emit".to_string(),
                serde_json::json!({
                    "output_type": output_type,
                    "fields": fields.iter().map(|f| serde_json::json!({
                        "name": f.name,
                        "expr": expr_to_short_string(&f.value),
                    })).collect::<Vec<_>>(),
                    "target_context": target_context,
                }),
            )
        }
        StreamOp::To {
            connector_name,
            params,
        } => (
            format!(".to({connector_name})"),
            "sink".to_string(),
            serde_json::json!({
                "connector": connector_name,
                "params": params_to_json(params),
            }),
        ),
        StreamOp::ToExpr(expr) => (
            format!(".to({})", expr_to_short_string(expr)),
            "sink".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::Alert(args) => {
            let arg_strs: Vec<String> = args
                .iter()
                .map(|a| format!("{}: {}", a.name, expr_to_short_string(&a.value)))
                .collect();
            (
                format!(".alert({})", arg_strs.join(", ")),
                "alert".to_string(),
                serde_json::json!({
                    "args": args.iter().map(|a| serde_json::json!({
                        "name": a.name,
                        "expr": expr_to_short_string(&a.value),
                    })).collect::<Vec<_>>(),
                }),
            )
        }
        StreamOp::FollowedBy(clause) => {
            // In the order that they are written in.
            let words = [
                (clause.each, "each "),
                (clause.strict, "strict "),
                (clause.match_all && clause.monotonic.is_none(), "all "),
                (clause.all_strict, "strict "),
            ];
            let words = words.iter().filter(|(there, _)| *there);
            let words: String = words.map(|(_, word)| *word).collect();
            let (end, until) = end_of_a_closure(clause.until.as_deref());
            let label = match &clause.alias {
                Some(a) => format!("-> {words}{} as {a}{end}", clause.event_type),
                None => format!("-> {words}{}{end}", clause.event_type),
            };
            (
                label,
                "sequence_step".to_string(),
                serde_json::json!({
                    "event_type": clause.event_type,
                    "alias": clause.alias,
                    "has_filter": clause.filter.is_some(),
                    "match_all": clause.match_all,
                    "each": clause.each,
                    "strict": clause.strict,
                    "all_strict": clause.all_strict,
                    "until": until,
                }),
            )
        }
        StreamOp::Within(expr) => (
            format!(".within({})", expr_to_short_string(expr)),
            "within".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::Not(clause) => (
            format!(".not({})", clause.event_type),
            "not".to_string(),
            serde_json::json!({
                "event_type": clause.event_type,
                "alias": clause.alias,
                "has_filter": clause.filter.is_some(),
            }),
        ),
        StreamOp::Print(exprs) => {
            let parts: Vec<String> = exprs.iter().map(expr_to_short_string).collect();
            (
                format!(".print({})", parts.join(", ")),
                "print".to_string(),
                serde_json::json!({ "exprs": parts }),
            )
        }
        StreamOp::Log(args) => (
            ".log(...)".to_string(),
            "log".to_string(),
            serde_json::json!({
                "args": args.iter().map(|a| serde_json::json!({
                    "name": a.name,
                    "expr": expr_to_short_string(&a.value),
                })).collect::<Vec<_>>(),
            }),
        ),
        StreamOp::Tap(args) => (
            ".tap(...)".to_string(),
            "tap".to_string(),
            serde_json::json!({
                "args": args.iter().map(|a| serde_json::json!({
                    "name": a.name,
                    "expr": expr_to_short_string(&a.value),
                })).collect::<Vec<_>>(),
            }),
        ),
        StreamOp::Pattern(def) => (
            format!(".pattern({})", def.name),
            "pattern".to_string(),
            serde_json::json!({ "name": def.name }),
        ),
        StreamOp::Score(spec) => (
            format!(".score(model: \"{}\")", spec.model_path),
            "score".to_string(),
            serde_json::json!({
                "model_path": spec.model_path,
                "inputs": spec.inputs,
                "outputs": spec.outputs,
                "gpu": spec.gpu,
                "batch_size": spec.batch_size,
            }),
        ),
        StreamOp::Forecast => (
            ".forecast(...)".to_string(),
            "forecast".to_string(),
            serde_json::json!({}),
        ),
        StreamOp::Enrich(spec) => (
            format!(".enrich({})", spec.connector_name),
            "enrich".to_string(),
            serde_json::json!({
                "connector": spec.connector_name,
                "key_expr": expr_to_short_string(&spec.key_expr),
                "fields": spec.fields,
                "cache_ttl": spec.cache_ttl.as_ref().map(expr_to_short_string),
            }),
        ),
        StreamOp::TrendAggregate(items) => {
            let parts: Vec<String> = items.iter().map(|i| i.alias.clone()).collect();
            (
                format!(".trend_aggregate({})", parts.join(", ")),
                "trend_aggregate".to_string(),
                serde_json::json!({
                    "items": items.iter().map(|i| serde_json::json!({
                        "alias": i.alias,
                        "func": i.func,
                        "has_arg": i.arg.is_some(),
                    })).collect::<Vec<_>>(),
                }),
            )
        }
        StreamOp::Fork(paths) => {
            let names: Vec<&str> = paths.iter().map(|p| p.name.as_str()).collect();
            (
                format!(".fork({})", names.join(", ")),
                "fork".to_string(),
                serde_json::json!({
                    "paths": names,
                }),
            )
        }
        StreamOp::Any(n) => (
            match n {
                Some(count) => format!(".any({count})"),
                None => ".any()".to_string(),
            },
            "any".to_string(),
            serde_json::json!({ "min_count": n }),
        ),
        StreamOp::All => (
            ".all()".to_string(),
            "all".to_string(),
            serde_json::json!({}),
        ),
        StreamOp::First => (
            ".first()".to_string(),
            "first".to_string(),
            serde_json::json!({}),
        ),
        StreamOp::Concurrent(args) => (
            ".concurrent(...)".to_string(),
            "concurrent".to_string(),
            serde_json::json!({
                "args": args.iter().map(|a| serde_json::json!({
                    "name": a.name,
                    "expr": expr_to_short_string(&a.value),
                })).collect::<Vec<_>>(),
            }),
        ),
        StreamOp::Process(expr) => (
            format!(".process({})", expr_to_short_string(expr)),
            "process".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::OnError(expr) => (
            format!(".on_error({})", expr_to_short_string(expr)),
            "on_error".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::Collect => (
            ".collect()".to_string(),
            "collect".to_string(),
            serde_json::json!({}),
        ),
        StreamOp::On(expr) => (
            format!(".on({})", expr_to_short_string(expr)),
            "on".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::Context(name) => (
            format!(".context({name})"),
            "context".to_string(),
            serde_json::json!({ "name": name }),
        ),
        StreamOp::Watermark(args) => (
            ".watermark(...)".to_string(),
            "watermark".to_string(),
            serde_json::json!({
                "args": args.iter().map(|a| serde_json::json!({
                    "name": a.name,
                    "expr": expr_to_short_string(&a.value),
                })).collect::<Vec<_>>(),
            }),
        ),
        StreamOp::AllowedLateness(expr) => (
            format!(".allowed_lateness({})", expr_to_short_string(expr)),
            "allowed_lateness".to_string(),
            serde_json::json!({ "expr": expr_to_short_string(expr) }),
        ),
        StreamOp::SelectionMode(m) => (
            format!(
                ".{}()",
                match m {
                    varpulis_core::ast::SelectionMode::Strict => "strict",
                    varpulis_core::ast::SelectionMode::Stnm => "stnm",
                    varpulis_core::ast::SelectionMode::Stam => "stam",
                }
            ),
            "selection_mode".to_string(),
            serde_json::json!({ "mode": format!("{m:?}") }),
        ),
        StreamOp::EmissionMode(m) => (
            format!(
                ".{}()",
                match m {
                    varpulis_core::ast::EmissionMode::Each => "each",
                    varpulis_core::ast::EmissionMode::Longest => "longest",
                    varpulis_core::ast::EmissionMode::Subsets => "subsets",
                }
            ),
            "emission_mode".to_string(),
            serde_json::json!({ "mode": format!("{m:?}") }),
        ),
        StreamOp::Latest => (
            ".latest()".to_string(),
            "latest".to_string(),
            serde_json::Value::Null,
        ),
    }
}

/// The parameters of a `.from()` or a `.to()` as a JSON array: the name of
/// each, and the value of the topic alone, since the others can hold a
/// credential.
fn params_to_json(params: &[ConnectorParam]) -> serde_json::Value {
    let param = |p: &ConnectorParam| {
        if p.name == TOPIC {
            serde_json::json!({ "name": p.name, "value": config_value_to_string(&p.value.held()) })
        } else {
            serde_json::json!({ "name": p.name })
        }
    };
    params.iter().map(param).collect()
}

/// Render a [`ConfigValue`] as a string.
fn config_value_to_string(cv: &varpulis_core::ast::ConfigValue) -> String {
    use varpulis_core::ast::ConfigValue;
    match cv {
        ConfigValue::Bool(b) => b.to_string(),
        ConfigValue::Int(i) => i.to_string(),
        ConfigValue::Float(f) => f.to_string(),
        ConfigValue::Str(s) => format!("\"{s}\""),
        ConfigValue::Ident(s) => s.clone(),
        ConfigValue::Duration(ns) => format_duration_ns(*ns),
        ConfigValue::Array(arr) => {
            let items: Vec<String> = arr.iter().map(config_value_to_string).collect();
            format!("[{}]", items.join(", "))
        }
        ConfigValue::Map(entries) => {
            let items: Vec<String> = entries
                .iter()
                .map(|(k, v)| format!("{k}: {}", config_value_to_string(v)))
                .collect();
            format!("{{{}}}", items.join(", "))
        }
        ConfigValue::Concat(parts) => {
            let items: Vec<String> = parts.iter().map(config_value_to_string).collect();
            items.join(" + ")
        }
        ConfigValue::Expr(_) => cv.to_text(),
    }
}

/// Create a window label from [`WindowArgs`].
fn window_label(args: &WindowArgs) -> String {
    let dur = expr_to_short_string(&args.duration);
    let lag = args
        .lag
        .as_ref()
        .map(|lag| format!(", lag: {}", expr_to_short_string(lag)))
        .unwrap_or_default();
    if let Some(ref session) = args.session_gap {
        format!(".window(session: {}{lag})", expr_to_short_string(session))
    } else if let Some(ref slide) = args.sliding {
        format!(
            ".window({dur}, slide: {}{lag})",
            expr_to_short_string(slide)
        )
    } else {
        format!(".window({dur}{lag})")
    }
}

/// Render an expression as a short human-readable string.
///
/// This is a best-effort formatter for use in graph node labels and configs.
/// It does not aim for round-trip fidelity but for readability.
fn expr_to_short_string(expr: &Expr) -> String {
    match expr {
        Expr::Null => "null".to_string(),
        Expr::Bool(b) => b.to_string(),
        Expr::Int(i) => i.to_string(),
        Expr::Float(f) => f.to_string(),
        Expr::Str(s) => format!("\"{s}\""),
        Expr::Duration(ns) => format_duration_ns(*ns),
        Expr::Timestamp(ns) => format!("@{ns}"),
        Expr::Ident(name) => name.clone(),
        Expr::Constant(constant) => expr_to_short_string(constant.written()),
        Expr::OfTimes { operation, .. } => expr_to_short_string(operation),
        Expr::Array(items) => {
            let parts: Vec<String> = items.iter().map(expr_to_short_string).collect();
            format!("[{}]", parts.join(", "))
        }
        Expr::Map(entries) => {
            let parts: Vec<String> = entries
                .iter()
                .map(|(k, v)| format!("{k}: {}", expr_to_short_string(v)))
                .collect();
            format!("{{{}}}", parts.join(", "))
        }
        Expr::Binary { op, left, right } => {
            format!(
                "{} {} {}",
                expr_to_short_string(left),
                op.as_str(),
                expr_to_short_string(right)
            )
        }
        Expr::Unary { op, expr } => {
            format!("{}{}", op.as_str(), expr_to_short_string(expr))
        }
        // An event, read by its name alone.
        Expr::Member { expr: e, member } if member.is_empty() => match e.as_ref() {
            Expr::Ident(name) if name.is_empty() => "the event".to_string(),
            e => expr_to_short_string(e),
        },
        Expr::Member { expr: e, member } => {
            format!("{}.{member}", expr_to_short_string(e))
        }
        Expr::OptionalMember { expr: e, member } => {
            format!("{}?.{member}", expr_to_short_string(e))
        }
        Expr::Index { expr: e, index } => {
            format!(
                "{}[{}]",
                expr_to_short_string(e),
                expr_to_short_string(index)
            )
        }
        Expr::Slice {
            expr: e,
            start,
            end,
        } => {
            let s = start
                .as_ref()
                .map(|s| expr_to_short_string(s))
                .unwrap_or_default();
            let en = end
                .as_ref()
                .map(|e| expr_to_short_string(e))
                .unwrap_or_default();
            format!("{}[{s}:{en}]", expr_to_short_string(e))
        }
        Expr::Call { func, args } => {
            let arg_strs: Vec<String> = args
                .iter()
                .map(|a| match a {
                    varpulis_core::ast::Arg::Positional(e) => expr_to_short_string(e),
                    varpulis_core::ast::Arg::Named(n, e) => {
                        format!("{n}: {}", expr_to_short_string(e))
                    }
                })
                .collect();
            format!("{}({})", expr_to_short_string(func), arg_strs.join(", "))
        }
        Expr::Lambda { params, body } => {
            if params.len() == 1 {
                format!("{} => {}", params[0], expr_to_short_string(body))
            } else {
                format!("({}) => {}", params.join(", "), expr_to_short_string(body))
            }
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            format!(
                "if {} then {} else {}",
                expr_to_short_string(cond),
                expr_to_short_string(then_branch),
                expr_to_short_string(else_branch)
            )
        }
        Expr::Coalesce { expr: e, default } => {
            format!(
                "{} ?? {}",
                expr_to_short_string(e),
                expr_to_short_string(default)
            )
        }
        Expr::Range {
            start,
            end,
            inclusive,
        } => {
            let op = if *inclusive { "..=" } else { ".." };
            format!(
                "{}{op}{}",
                expr_to_short_string(start),
                expr_to_short_string(end)
            )
        }
        Expr::Block { stmts, result } => {
            if stmts.is_empty() {
                expr_to_short_string(result)
            } else {
                format!("{{ ... {} }}", expr_to_short_string(result))
            }
        }
    }
}

/// Format a duration in nanoseconds to a human-readable string.
fn format_duration_ns(ns: u64) -> String {
    const NS_PER_MS: u64 = 1_000_000;
    const NS_PER_SEC: u64 = 1_000_000_000;
    const NS_PER_MIN: u64 = NS_PER_SEC * 60;
    const NS_PER_HOUR: u64 = NS_PER_MIN * 60;
    const NS_PER_DAY: u64 = NS_PER_HOUR * 24;

    if ns == 0 {
        return "0s".to_string();
    }
    if ns.is_multiple_of(NS_PER_DAY) {
        return format!("{}d", ns / NS_PER_DAY);
    }
    if ns.is_multiple_of(NS_PER_HOUR) {
        return format!("{}h", ns / NS_PER_HOUR);
    }
    if ns.is_multiple_of(NS_PER_MIN) {
        return format!("{}m", ns / NS_PER_MIN);
    }
    if ns.is_multiple_of(NS_PER_SEC) {
        return format!("{}s", ns / NS_PER_SEC);
    }
    if ns.is_multiple_of(NS_PER_MS) {
        return format!("{}ms", ns / NS_PER_MS);
    }
    format!("{ns}ns")
}

// =============================================================================
// Graph → VPL Generation (best-effort)
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_vpl(source: &str) -> Program {
        varpulis_parser::parse(source).expect("Failed to parse VPL")
    }

    /// A join's lag is in the node of its window.
    #[test]
    fn a_joins_lag_is_in_its_window_node() {
        let program = parse_vpl(
            "stream J = join(A, B)\n    .on(A.k == B.k)\n    .window(1m, lag: 5m)\n    \
             .emit(k: A.k)\n",
        );
        let graph = program_to_graph(&program);
        let window = graph
            .nodes
            .iter()
            .find(|n| n.node_type == "window")
            .expect("a window node");
        assert_eq!(window.label, ".window(1m, lag: 5m)");
        assert_eq!(window.config["lag"], "5m");
    }

    #[test]
    fn test_simple_filter_pipeline_to_graph() {
        let vpl = r"
            stream HighTemp = SensorReading
                .where(temperature > 100)
                .emit(sensor: sensor_id, temp: temperature)
        ";
        let program = parse_vpl(vpl);
        let graph = program_to_graph(&program);

        // Should have 3 nodes: source, filter, emit
        assert_eq!(graph.nodes.len(), 3);
        // Should have 2 edges: source->filter, filter->emit
        assert_eq!(graph.edges.len(), 2);

        assert_eq!(graph.nodes[0].node_type, "source");
        assert_eq!(graph.nodes[1].node_type, "filter");
        assert_eq!(graph.nodes[2].node_type, "emit");

        // Check edge connectivity
        assert_eq!(graph.edges[0].source, graph.nodes[0].id);
        assert_eq!(graph.edges[0].target, graph.nodes[1].id);
        assert_eq!(graph.edges[1].source, graph.nodes[1].id);
        assert_eq!(graph.edges[1].target, graph.nodes[2].id);
    }

    #[test]
    fn test_sequence_pipeline_to_graph() {
        let vpl = r"
            stream FraudDetect = Login as a
                -> Purchase as b
                .within(5m)
                .where(a.user_id == b.user_id)
                .emit(user: a.user_id, amount: b.amount)
        ";
        let program = parse_vpl(vpl);
        let graph = program_to_graph(&program);

        // Should have nodes: source, followed_by, within, filter, emit
        assert!(graph.nodes.len() >= 4);
        assert_eq!(graph.nodes[0].node_type, "source");

        // Check that we have a sequence_step node
        let has_seq_step = graph.nodes.iter().any(|n| n.node_type == "sequence_step");
        assert!(has_seq_step, "Should have a sequence_step node");
    }

    /// A step says the words that stand before it, and which are there.
    #[test]
    fn a_step_after_words_is_drawn_with_them() {
        let drawn = |vpl: &str| -> Vec<(String, Vec<&str>)> {
            let graph = program_to_graph(&parse_vpl(vpl));
            let steps = graph.nodes.iter();
            let steps = steps.filter(|n| matches!(&*n.node_type, "source" | "sequence_step"));
            let words = ["each", "strict", "match_all", "all_strict"];
            steps
                .map(|n| {
                    let there = words.iter().filter(|word| n.config[**word] == true);
                    (n.label.clone(), there.copied().collect())
                })
                .collect()
        };
        let of = |label: &str, words: &[&'static str]| (label.to_string(), words.to_vec());
        assert_eq!(
            drawn(
                "stream S = Login as l -> each Download as d -> strict Upload -> Logout\n    \
                 .within(5m)\n",
            ),
            [
                of("S = Login as l", &[]),
                of("-> each Download as d", &["each"]),
                of("-> strict Upload", &["strict"]),
                of("-> Logout", &[]),
            ]
        );
        assert_eq!(
            drawn(
                "stream S = all strict Login as l -> all Download as d -> strict all Upload as u\n    \
                 -> all strict Share -> strict all strict Delete as x -> Tick.increasing(n) as t\n    \
                 .within(5m)\n",
            ),
            [
                of("S = all strict Login as l", &["match_all", "all_strict"]),
                of("-> all Download as d", &["match_all"]),
                of("-> strict all Upload as u", &["strict", "match_all"]),
                of("-> all strict Share", &["match_all", "all_strict"]),
                of("-> strict all strict Delete as x", &["strict", "match_all", "all_strict"]),
                of("-> Tick as t", &["match_all"]),
            ]
        );
    }

    /// A closure says the event that ends it, in its label and in its config.
    #[test]
    fn a_closure_is_drawn_with_its_end() {
        let graph = program_to_graph(&parse_vpl(
            "stream S = all Login as l until Logout -> all strict Download until Upload where n > 1\n    \
             -> all Share as s -> Delete\n    .within(5m)\n",
        ));
        let steps = graph.nodes.iter();
        let steps = steps.filter(|n| matches!(&*n.node_type, "source" | "sequence_step"));
        let end = |event_type: &str, has_filter: bool| serde_json::json!({ "event_type": event_type, "has_filter": has_filter });
        let none = serde_json::Value::Null;
        assert_eq!(
            steps
                .map(|n| (n.label.as_str(), &n.config["until"]))
                .collect::<Vec<_>>(),
            [
                ("S = all Login as l until Logout", &end("Logout", false)),
                ("-> all strict Download until Upload", &end("Upload", true)),
                ("-> all Share as s", &none),
                ("-> Delete", &none),
            ]
        );
    }

    #[test]
    fn test_window_aggregate_pipeline_to_graph() {
        let vpl = r"
            stream AvgTemp = SensorReading
                .window(1m)
                .aggregate(avg_temp: avg(temperature), count: count())
                .emit(avg_temp: avg_temp, count: count)
        ";
        let program = parse_vpl(vpl);
        let graph = program_to_graph(&program);

        assert_eq!(graph.nodes.len(), 4);
        assert_eq!(graph.nodes[0].node_type, "source");
        assert_eq!(graph.nodes[1].node_type, "window");
        assert_eq!(graph.nodes[2].node_type, "aggregate");
        assert_eq!(graph.nodes[3].node_type, "emit");
    }

    #[test]
    fn test_sink_pipeline_to_graph() {
        #[allow(clippy::needless_raw_string_hashes)]
        let vpl = r#"
            connector MyKafka = kafka(brokers: "localhost:9092")
            stream Output = SensorReading
                .where(temperature > 50)
                .to(MyKafka, topic: "alerts")
        "#;
        let program = parse_vpl(vpl);
        let graph = program_to_graph(&program);

        // Connector decl is not a stream, only the stream decl produces nodes
        assert_eq!(graph.nodes.len(), 3);
        let sink_node = graph.nodes.iter().find(|n| n.node_type == "sink");
        assert!(sink_node.is_some(), "Should have a sink node");

        let sink = sink_node.unwrap();
        assert_eq!(
            sink.config.get("connector").and_then(|v| v.as_str()),
            Some("MyKafka")
        );
    }

    /// The parameters of a `.from()` and a `.to()` are there by name. The
    /// topic has its value; a password, a token and an address do not.
    #[test]
    fn of_a_connectors_parameters_the_topic_alone_has_its_value() {
        let program = parse_vpl(
            "connector Bus = nats(url: \"nats://ana:hidden@h\")\n\n\
             stream S = A.from(Bus, topic: \"in\", password: \"hidden\")\n    \
             .emit(v: v)\n    \
             .to(Bus, token: \"hidden\", topic: \"out-\" + v, url: \"nats://ana:hidden@h\")\n",
        );
        let graph = program_to_graph(&program);
        let params = |node_type: &str| {
            let node = graph.nodes.iter().find(|n| n.node_type == node_type);
            node.expect("the node").config["params"].clone()
        };
        assert_eq!(
            params("source"),
            serde_json::json!([{"name": "topic", "value": "\"in\""}, {"name": "password"}])
        );
        assert_eq!(
            params("sink"),
            serde_json::json!([
                {"name": "token"},
                {"name": "topic", "value": "\"out-\" + v"},
                {"name": "url"}
            ])
        );
        let drawn = serde_json::to_string(&graph).unwrap();
        assert!(!drawn.contains("hidden"), "{drawn}");
    }

    #[test]
    fn test_multiple_streams_to_graph() {
        let vpl = r"
            stream Hot = SensorReading
                .where(temperature > 100)
                .emit(sensor: sensor_id)

            stream Cold = SensorReading
                .where(temperature < 0)
                .emit(sensor: sensor_id)
        ";
        let program = parse_vpl(vpl);
        let graph = program_to_graph(&program);

        // 2 streams x 3 nodes each = 6 nodes, 2 streams x 2 edges = 4 edges
        assert_eq!(graph.nodes.len(), 6);
        assert_eq!(graph.edges.len(), 4);
    }

    #[test]
    fn test_graph_positions_auto_layout() {
        let vpl = r"
            stream A = Event1
                .where(x > 1)

            stream B = Event2
                .where(y > 2)
        ";
        let program = parse_vpl(vpl);
        let graph = program_to_graph(&program);

        // First stream: x=0, second stream: x=300
        let (x0, _) = graph.nodes[0].position.unwrap();
        let (x2, _) = graph.nodes[2].position.unwrap();
        assert!((x0 - 0.0).abs() < f64::EPSILON);
        assert!((x2 - 300.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_empty_program_produces_empty_graph() {
        let vpl = "# just a comment\n";
        // Empty programs may not parse, but let's handle it gracefully
        if let Ok(program) = varpulis_parser::parse(vpl) {
            let graph = program_to_graph(&program);
            assert!(graph.nodes.is_empty());
            assert!(graph.edges.is_empty());
        }
    }

    #[test]
    fn test_expr_to_short_string_basic() {
        assert_eq!(expr_to_short_string(&Expr::Int(42)), "42");
        assert_eq!(expr_to_short_string(&Expr::Float(1.5)), "1.5");
        assert_eq!(
            expr_to_short_string(&Expr::Str("hello".into())),
            "\"hello\""
        );
        assert_eq!(expr_to_short_string(&Expr::Bool(true)), "true");
        assert_eq!(expr_to_short_string(&Expr::Null), "null");
        assert_eq!(expr_to_short_string(&Expr::Ident("x".into())), "x");
    }

    #[test]
    fn test_format_duration_ns() {
        assert_eq!(format_duration_ns(60_000_000_000), "1m");
        assert_eq!(format_duration_ns(5_000_000_000), "5s");
        assert_eq!(format_duration_ns(3_600_000_000_000), "1h");
        assert_eq!(format_duration_ns(86_400_000_000_000), "1d");
        assert_eq!(format_duration_ns(500_000_000), "500ms");
        assert_eq!(format_duration_ns(0), "0s");
    }
}
