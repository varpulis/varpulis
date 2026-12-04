//! Program compilation: stream registration, operator compilation, and join key extraction.
//!
//! This module contains the `impl Engine` methods that compile VPL stream declarations
//! into runtime stream definitions, including SASE+ pattern compilation, Hamlet
//! aggregator setup, and PST forecaster construction.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Duration;
use rustc_hash::FxHashMap;
use tracing::{debug, info, warn};
use varpulis_core::ast::{Expr, StreamOp, StreamSource};

use super::types::{
    AlertConfig, EmitConfig, EmitExprConfig, EmitSource, EnrichConfig, FieldAggregateInfo,
    ForecastConfig, LogConfig, MergeSource, PartitionedAggregatorState,
    PartitionedSlidingCountWindowState, PartitionedWindowState, PatternConfig, PrintConfig,
    RuntimeOp, RuntimeSource, SelectConfig, SourceBinding, StreamDefinition, TimerConfig, ToConfig,
    TrendAggregateConfig, WindowType,
};
use super::{compiler, pattern_analyzer, Engine};
use crate::aggregation::Aggregator;
use crate::join::JoinBuffer;
use crate::sase::SaseEngine;
use crate::window::{
    CountWindow, PartitionedSessionWindow, PartitionedSlidingWindow, PartitionedTumblingWindow,
    SessionWindow, SlidingCountWindow, SlidingWindow, TumblingWindow,
};

/// Upper bound on a count-based window, i.e. `.window(N)`.
///
/// `N` becomes a `Vec` capacity that is allocated up front, so it is attacker
/// controlled whenever a VPL file is: the playground and the pipeline-create
/// routes both compile submitted source. Ten million events is far beyond any
/// real detection window and still only tens of megabytes if genuinely filled.
const MAX_COUNT_WINDOW_EVENTS: u64 = 10_000_000;

/// Whether a sequence step naming this stream can read the stream's source
/// directly, with the stream's filter as the step's predicate: only when the
/// stream does nothing but filter, once. Read that way, a window or an
/// aggregate would give the step its raw events instead of its results, and
/// a second `.where()` would be lost.
fn filters_only(stream: &StreamDefinition) -> bool {
    matches!(stream.operations.as_slice(), [] | [RuntimeOp::WhereExpr(_)])
}

/// An argument `at_load::resolve` leaves as a literal that is not one: a
/// host that built the operators itself. Refused, where a default used to
/// stand in for it.
fn not_read(what: &str, expr: &Expr) -> super::error::EngineError {
    super::error::EngineError::Compilation(format!(
        "{what} `{}` is not a value the engine reads at load",
        varpulis_core::validate::args::render(expr)
    ))
}

impl Engine {
    pub(super) fn register_stream(
        &mut self,
        name: &str,
        source: &StreamSource,
        ops: &[StreamOp],
    ) -> Result<(), super::error::EngineError> {
        let declared = super::types::Declared {
            source: source.clone(),
            ops: ops.to_vec(),
            pattern: match source {
                StreamSource::Ident(pattern) => self
                    .patterns
                    .get(pattern)
                    .map(|p| (p.expr.clone(), p.within.clone(), p.partition_by.clone())),
                _ => None,
            },
        };
        // Every argument read at load evaluated, or the load refused; a
        // `.where()` before the first `->` made the first step's condition.
        let (source, mut ops) = super::at_load::resolve(name, source, ops)?;
        // A `.where()` after a named pattern's last step, on that step: the
        // pattern this stream runs.
        let completed = match &source {
            StreamSource::Ident(pattern) => self
                .patterns
                .get(pattern)
                .and_then(|p| super::at_load::completing_pattern(&p.expr, &mut ops)),
            _ => None,
        };
        let (source, ops) = (&source, ops.as_slice());
        // Extract context assignments from stream ops
        #[allow(unused_variables)]
        for (emit_idx, op) in ops.iter().enumerate() {
            match op {
                #[cfg(feature = "async-runtime")]
                StreamOp::Context(ctx_name) => {
                    self.context_map
                        .assign_stream(name.to_string(), ctx_name.clone());
                }
                #[cfg(not(feature = "async-runtime"))]
                StreamOp::Context(_) => {
                    // Context assignments require async-runtime
                }
                #[cfg(feature = "async-runtime")]
                StreamOp::Emit {
                    target_context: Some(ctx),
                    ..
                } => {
                    self.context_map.add_cross_context_emit(
                        name.to_string(),
                        emit_idx,
                        ctx.clone(),
                    );
                }
                StreamOp::Watermark(args) => {
                    // Configure per-source watermark tracking for this stream
                    self.enable_watermark_tracking();
                    let mut max_ooo = Duration::seconds(0);
                    for arg in args {
                        if arg.name == "out_of_order" {
                            if let varpulis_core::ast::Expr::Duration(ns) = &arg.value {
                                max_ooo = Duration::nanoseconds(*ns as i64);
                            }
                        }
                    }
                    // The stream's windows close this much later on the
                    // program's event clock.
                    self.window_out_of_order.insert(name.to_string(), max_ooo);
                    let source_et = match source {
                        StreamSource::Ident(s) => Some(s.as_str()),
                        StreamSource::IdentWithAlias { name: et, .. }
                        | StreamSource::IdentWithFilterAndAlias { name: et, .. } => {
                            Some(et.as_str())
                        }
                        StreamSource::FromConnector { event_type, .. } => Some(event_type.as_str()),
                        _ => None,
                    };
                    if let Some(et) = source_et {
                        self.register_watermark_source(et, max_ooo);
                    }
                }
                StreamOp::AllowedLateness(expr) => {
                    // Configure late-data handling for this stream
                    let lateness_ns = match expr {
                        varpulis_core::ast::Expr::Duration(ns) => *ns as i64,
                        _ => 0,
                    };
                    self.late_data_configs.insert(
                        name.to_string(),
                        super::types::LateDataConfig {
                            allowed_lateness: Duration::nanoseconds(lateness_ns),
                            side_output_stream: None,
                        },
                    );
                }
                _ => {}
            }
        }

        // Check if we have sequence operations and build SASE+ engine
        let (runtime_ops, sase_engine, sequence_event_types, hamlet_aggregator, pst_forecaster) =
            self.compile_ops_with_sequences(source, completed.as_ref(), ops)?;

        // Mapping from event_type to source name (for join streams)
        let mut event_type_to_source: FxHashMap<String, String> = FxHashMap::default();

        let runtime_source = match source {
            StreamSource::FromConnector {
                event_type,
                connector_name,
                params,
            } => {
                // EventType.from(Connector, topic: "...", ...)
                // Register for the event type, connector info will be used at runtime
                info!(
                    "Registering stream {} from connector {} for event type {}",
                    name, connector_name, event_type
                );
                let topic_override = params
                    .iter()
                    .find(|p| p.name == "topic")
                    .and_then(|p| p.value.as_string().map(|s| s.to_string()));
                let extra_params: HashMap<String, String> = params
                    .iter()
                    .filter(|p| p.name != "topic")
                    .filter_map(|p| {
                        let val = match &p.value {
                            varpulis_core::ast::ConfigValue::Str(s) => s.clone(),
                            varpulis_core::ast::ConfigValue::Ident(s) => s.clone(),
                            varpulis_core::ast::ConfigValue::Int(i) => i.to_string(),
                            varpulis_core::ast::ConfigValue::Bool(b) => b.to_string(),
                            varpulis_core::ast::ConfigValue::Float(f) => f.to_string(),
                            _ => return None,
                        };
                        Some((p.name.clone(), val))
                    })
                    .collect();
                self.source_bindings.push(SourceBinding {
                    connector_name: connector_name.clone(),
                    event_type: event_type.clone(),
                    topic_override,
                    extra_params,
                });
                self.router.add_route(event_type, name);
                RuntimeSource::EventType(event_type.clone())
            }
            StreamSource::Ident(stream_name) => {
                // Check if this refers to a named SASE+ pattern
                if self.patterns.contains_key(stream_name) {
                    let event_types = compiler::extract_event_types_from_pattern_expr(
                        &self.patterns[stream_name].expr,
                    );
                    for et in &event_types {
                        self.router.add_route(et, name);
                    }
                    let first_type = event_types.first().cloned().unwrap_or_default();
                    RuntimeSource::EventType(first_type)
                } else {
                    // Regular stream reference
                    self.router.add_route(stream_name, name);
                    RuntimeSource::Stream(stream_name.clone())
                }
            }
            StreamSource::IdentWithAlias {
                name: event_type, ..
            }
            | StreamSource::IdentWithFilterAndAlias {
                name: event_type, ..
            } => {
                // Register for the event type (alias is handled in sequence)
                self.router.add_route(event_type, name);
                RuntimeSource::EventType(event_type.clone())
            }
            StreamSource::AllWithAlias {
                name: event_type, ..
            } => {
                // Register for the event type (all + alias handled in sequence)
                self.router.add_route(event_type, name);
                RuntimeSource::EventType(event_type.clone())
            }
            StreamSource::Sequence(decl) => {
                // Register for all event types in the sequence
                for step in &decl.steps {
                    self.router.add_route(&step.event_type, name);
                }
                // Use first event type as the primary source
                let first_type = decl
                    .steps
                    .first()
                    .map(|s| s.event_type.clone())
                    .unwrap_or_default();
                RuntimeSource::EventType(first_type)
            }
            StreamSource::Join(clauses) => {
                let sources: Vec<String> = clauses.iter().map(|c| c.source.clone()).collect();
                info!(
                    "Registering join stream {} from sources: {:?}",
                    name, sources
                );
                // For join sources, we register based on whether the source is a derived stream or an event type
                // - Derived streams (with operations like aggregate, window, etc.) output events with stream name as event_type
                // - Simple event streams need to receive the raw event type
                for source in &sources {
                    if let Some(stream_def) = self.streams.get(source) {
                        // Source is a registered stream
                        // Check if it has any transforming operations (aggregate, window, select, etc.)
                        let has_operations = !stream_def.operations.is_empty();

                        if has_operations {
                            // Derived stream with operations - register for the stream name
                            // because its output events have event_type = stream name
                            info!(
                                "Join source '{}' is a derived stream, registering for stream name",
                                source
                            );
                            self.router.add_route(source, name);
                            event_type_to_source.insert(source.clone(), source.clone());
                        } else {
                            // Simple passthrough stream - register for underlying event type
                            let event_type = match &stream_def.source {
                                RuntimeSource::EventType(et) => et.clone(),
                                RuntimeSource::Stream(s) => s.clone(),
                                _ => source.clone(),
                            };
                            info!(
                                "Join source '{}' is a passthrough stream, registering for event type '{}'",
                                source, event_type
                            );
                            self.router.add_route(&event_type, name);
                            event_type_to_source.insert(event_type, source.clone());
                        }
                    } else {
                        // Source stream not yet registered, assume it's an event type name
                        info!(
                            "Join source '{}' not found as stream, treating as event type",
                            source
                        );
                        self.router.add_route(source, name);
                        event_type_to_source.insert(source.clone(), source.clone());
                    }
                }
                RuntimeSource::Join(sources)
            }
            StreamSource::Merge(decls) => {
                let merge_sources: Vec<MergeSource> = decls
                    .iter()
                    .map(|d| MergeSource {
                        name: d.name.clone(),
                        event_type: d.source.clone(),
                        filter: d.filter.clone(),
                    })
                    .collect();

                // Register for all source event types
                for ms in &merge_sources {
                    self.router.add_route(&ms.event_type, name);
                }

                info!(
                    "Registering merge stream {} with {} sources",
                    name,
                    merge_sources.len()
                );
                RuntimeSource::Merge(merge_sources)
            }
            StreamSource::Timer(decl) => {
                // Extract interval from duration expression
                let varpulis_core::ast::Expr::Duration(interval_ns) = decl.interval else {
                    return Err(not_read("the period of timer()", &decl.interval));
                };

                // Extract optional initial delay
                let initial_delay_ns = match decl.initial_delay.as_deref() {
                    None => None,
                    Some(varpulis_core::ast::Expr::Duration(ns)) => Some(*ns),
                    Some(other) => return Err(not_read("the initial_delay of timer()", other)),
                };

                // Create timer event type based on stream name
                let timer_event_type = format!("Timer_{name}");

                // Register this stream to receive timer events
                self.router.add_route(&timer_event_type, name);

                info!(
                    "Registering timer stream {} with interval {}ms{}",
                    name,
                    interval_ns / 1_000_000,
                    initial_delay_ns
                        .map(|d| format!(", initial_delay {}ms", d / 1_000_000))
                        .unwrap_or_default()
                );

                RuntimeSource::Timer(TimerConfig {
                    interval_ns,
                    initial_delay_ns,
                    timer_event_type,
                })
            }
        };

        // Register for all event types in sequence (avoid duplicates)
        for event_type in &sequence_event_types {
            self.router.add_route(event_type, name);
        }
        if !sequence_event_types.is_empty() {
            debug!(
                "Stream {} registered for sequence event types: {:?}",
                name, sequence_event_types
            );
        }

        // Create JoinBuffer for Join sources
        let join_buffer = if let StreamSource::Join(clauses) = source {
            let join_sources: Vec<String> = clauses.iter().map(|c| c.source.clone()).collect();
            let join_keys = self.extract_join_keys(clauses, ops);
            // The validator refuses a join without one (E013).
            let window_duration = self.extract_window_duration(ops).ok_or_else(|| {
                super::error::EngineError::Compilation(format!(
                    "stream '{name}': a join needs a time window, `.window(<duration>)`: it \
                     keeps each side's events for that long"
                ))
            })?;
            let join_type = clauses.first().map(|c| c.join_type).unwrap_or_default();

            debug!(
                "Creating JoinBuffer for stream {} ({:?}) with sources {:?}, keys {:?}, window {:?}",
                name, join_type, join_sources, join_keys, window_duration
            );

            Some(
                JoinBuffer::new(join_sources, join_keys, window_duration).with_join_type(join_type),
            )
        } else {
            None
        };

        // Log source description before moving
        let source_desc = runtime_source.describe();

        // Build enrichment provider if any .enrich() ops reference a connector (async-runtime only)
        #[cfg(feature = "async-runtime")]
        let enrichment = {
            let enrich_op = runtime_ops.iter().find_map(|op| {
                if let RuntimeOp::Enrich(config) = op {
                    Some(config)
                } else {
                    None
                }
            });
            if let Some(config) = enrich_op {
                if let Some(conn_config) = self.connectors.get(&config.connector_name) {
                    let provider =
                        crate::enrichment::create_provider(conn_config).map_err(|e| {
                            super::error::EngineError::Compilation(format!(
                                "Failed to create enrichment provider: {e}"
                            ))
                        })?;
                    let cache_ttl = config.cache_ttl_ns.map_or(
                        std::time::Duration::from_mins(5),
                        std::time::Duration::from_nanos,
                    );
                    let cache = crate::enrichment::EnrichmentCache::new(cache_ttl);
                    Some((
                        Arc::from(provider) as Arc<dyn crate::enrichment::EnrichmentProvider>,
                        Arc::new(cache),
                    ))
                } else {
                    warn!(
                        "Connector '{}' not found for .enrich() in stream '{}'",
                        config.connector_name, name
                    );
                    None
                }
            } else {
                None
            }
        };

        self.window_close_order = None;
        self.lateness_sources = None;
        self.streams.insert(
            name.to_string(),
            StreamDefinition {
                name: name.to_string(),
                name_arc: Arc::from(name),
                source: runtime_source,
                operations: runtime_ops,
                sase_engine,
                join_buffer,
                event_type_to_source,
                hamlet_aggregator,
                shared_hamlet_ref: None,
                pst_forecaster,
                last_raw_event: None,
                filters_without_value: 0,
                calls_cut: 0,
                values_left_out: 0,
                #[cfg(feature = "async-runtime")]
                enrichment,
                #[cfg(feature = "async-runtime")]
                buffer_config: None,
                declared,
            },
        );

        info!("Registered stream: {} (source: {})", name, source_desc);
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    pub(super) fn compile_ops_with_sequences(
        &self,
        source: &StreamSource,
        completed: Option<&varpulis_core::ast::SasePatternExpr>,
        ops: &[StreamOp],
    ) -> Result<
        (
            Vec<RuntimeOp>,
            Option<SaseEngine>,
            Vec<String>,
            Option<crate::hamlet::HamletAggregator>,
            Option<crate::pst::PatternMarkovChain>,
        ),
        super::error::EngineError,
    > {
        let mut runtime_ops = Vec::new();
        let mut sequence_event_types: Vec<String> = Vec::new();
        let mut partition_key: Option<String> = None;

        // How this stream's SASE `.within()` bounds are measured. Event time is
        // the default (see `SaseTimeSemantics`); `.watermark(out_of_order: ...)`
        // only widens the tolerance.
        let sase_time = SaseTimeSemantics::resolve(ops);

        // For SASE+ pattern compilation
        // The condition of an `all` first step: a `.where()` before the
        // first `->`, which `at_load::resolve` leaves there only for an
        // `all` source, whose syntax has no place for one.
        let mut first_step_condition: Option<Expr> = None;
        let mut seen_arrow = false;
        let has_arrow = ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
        let mut followed_by_clauses: Vec<varpulis_core::ast::FollowedByClause> = Vec::new();
        let mut negation_clauses: Vec<varpulis_core::ast::FollowedByClause> = Vec::new();
        let mut global_within: Option<std::time::Duration> = None;

        // For Hamlet trend aggregation
        let mut trend_agg_items: Option<Vec<varpulis_core::ast::TrendAggItem>> = None;
        let mut within_expr_for_hamlet: Option<varpulis_core::ast::Expr> = None;

        // For PST forecasting
        let mut forecast_spec: Option<varpulis_core::ast::ForecastSpec> = None;
        let mut forecast_insert_idx: Option<usize> = None;

        // For SASE+ explicit selection / emission mode operators
        let mut selection_mode_override: Option<varpulis_core::ast::SelectionMode> = None;
        let mut emission_mode_override: Option<varpulis_core::ast::EmissionMode> = None;

        // Prepend inline filter from IdentWithFilterAndAlias source — but ONLY
        // for non-sequence streams. For sequence patterns, the filter becomes a
        // SASE predicate on the first step (handled in compiler.rs), not a
        // stream-level WhereExpr that would block ALL events including later steps.
        let has_sequence_ops = ops.iter().any(|op| {
            matches!(
                op,
                StreamOp::FollowedBy(_) | StreamOp::Not(_) | StreamOp::Within(_)
            )
        });
        if let StreamSource::IdentWithFilterAndAlias { filter, .. } = source {
            if !has_sequence_ops {
                runtime_ops.push(RuntimeOp::WhereExpr(filter.clone()));
            }
        }

        // Helper closure to resolve a stream/event name to the underlying event type
        let resolve_event_type = |name: &str| -> String {
            match self.streams.get(name) {
                // A stream that only filters is read at its source, its
                // filter becoming the step's predicate.
                Some(stream_def) if filters_only(stream_def) => match &stream_def.source {
                    RuntimeSource::EventType(et) => et.clone(),
                    RuntimeSource::Stream(s) => s.clone(),
                    _ => name.to_string(),
                },
                // Any other stream is read by what it outputs, under its own
                // name; an event type is itself.
                _ => name.to_string(),
            }
        };

        // Collect sequence event types from source (with stream resolution)
        // Only add source event types when there are actual sequence operations
        // (followedBy, not, within). Without this guard, a derived stream like
        // `HighTempAlert = Temperatures .where(...)` would incorrectly register
        // for the underlying event type (TemperatureReading) in addition to the
        // stream name (Temperatures), causing duplicate processing.
        let has_sequence_ops = ops.iter().any(|op| {
            matches!(
                op,
                StreamOp::FollowedBy(_) | StreamOp::Not(_) | StreamOp::Within(_)
            )
        });

        match source {
            StreamSource::Sequence(decl) => {
                for step in &decl.steps {
                    let resolved = resolve_event_type(&step.event_type);
                    if !sequence_event_types.contains(&resolved) {
                        sequence_event_types.push(resolved);
                    }
                }
            }
            StreamSource::Ident(name) if self.patterns.contains_key(name) => {
                // Named pattern reference - extract event types from pattern
                let event_types =
                    compiler::extract_event_types_from_pattern_expr(&self.patterns[name].expr);
                for et in event_types {
                    let resolved = resolve_event_type(&et);
                    if !sequence_event_types.contains(&resolved) {
                        sequence_event_types.push(resolved);
                    }
                }
            }
            StreamSource::Ident(name) if has_sequence_ops => {
                // Initial source for a sequence pattern - resolve to underlying event type
                let resolved = resolve_event_type(name);
                if !sequence_event_types.contains(&resolved) {
                    sequence_event_types.push(resolved);
                }
            }
            StreamSource::IdentWithAlias { name, .. }
            | StreamSource::IdentWithFilterAndAlias { name, .. }
            | StreamSource::AllWithAlias { name, .. }
                if has_sequence_ops =>
            {
                let resolved = resolve_event_type(name);
                if !sequence_event_types.contains(&resolved) {
                    sequence_event_types.push(resolved);
                }
            }
            _ => {}
        }

        // Every alias this stream's pattern binds: the source alias, each
        // `-> Event as alias` step, and — for a named-pattern reference — the
        // aliases the pattern declaration binds. Used by `.partition_by()` to
        // decide whether `alias.field` names a real step.
        let mut pattern_aliases: Vec<String> = Vec::new();
        {
            let mut candidates: Vec<&String> = Vec::new();
            match source {
                StreamSource::Sequence(decl) => {
                    candidates.extend(decl.steps.iter().map(|s| &s.alias));
                }
                StreamSource::IdentWithAlias { alias, .. } => candidates.push(alias),
                StreamSource::IdentWithFilterAndAlias { alias, .. }
                | StreamSource::AllWithAlias { alias, .. } => {
                    candidates.extend(alias.as_ref());
                }
                StreamSource::Ident(name) => {
                    if let Some(p) = self.patterns.get(name) {
                        candidates
                            .extend(p.expr.items().into_iter().filter_map(|i| i.alias.as_ref()));
                    }
                }
                _ => {}
            }
            for op in ops {
                if let StreamOp::FollowedBy(clause) = op {
                    candidates.extend(clause.alias.as_ref());
                }
            }
            for c in candidates {
                if !pattern_aliases.contains(c) {
                    pattern_aliases.push(c.clone());
                }
            }
        }

        for op in ops {
            match op {
                StreamOp::Where(condition) if has_arrow && !seen_arrow => {
                    first_step_condition = Some(super::at_load::and(
                        first_step_condition.take(),
                        condition.clone(),
                    ));
                    continue;
                }
                StreamOp::FollowedBy(clause) => {
                    seen_arrow = true;
                    // Store raw clause for SASE+ compilation
                    followed_by_clauses.push(clause.clone());
                    // Resolve event type for routing registration
                    let resolved = resolve_event_type(&clause.event_type);
                    if !sequence_event_types.contains(&resolved) {
                        sequence_event_types.push(resolved);
                    }
                    continue;
                }
                StreamOp::Within(expr) => {
                    // A literal by now: `at_load::resolve` evaluated it.
                    let varpulis_core::ast::Expr::Duration(duration_ns) = *expr else {
                        return Err(not_read(".within()", expr));
                    };
                    global_within = Some(std::time::Duration::from_nanos(duration_ns));
                    within_expr_for_hamlet = Some(expr.clone());
                    continue;
                }
                StreamOp::Not(clause) => {
                    // Store negation clause for SASE+ engine
                    negation_clauses.push(clause.clone());
                    // Add negation event type to sequence event types so it gets routed
                    let resolved = resolve_event_type(&clause.event_type);
                    if !sequence_event_types.contains(&resolved) {
                        sequence_event_types.push(resolved);
                    }
                    continue;
                }
                StreamOp::TrendAggregate(items) => {
                    trend_agg_items = Some(items.clone());
                    continue;
                }
                StreamOp::Forecast(spec) => {
                    forecast_spec = Some(spec.clone());
                    // Record current position so Forecast op is inserted here,
                    // BEFORE any subsequent .emit()/.where() ops.
                    forecast_insert_idx = Some(runtime_ops.len());
                    continue;
                }
                StreamOp::SelectionMode(mode) => {
                    selection_mode_override = Some(*mode);
                    continue;
                }
                StreamOp::EmissionMode(mode) => {
                    emission_mode_override = Some(*mode);
                    continue;
                }
                StreamOp::Enrich(spec) => {
                    // The timeout and the cache's time to live are read
                    // once, as every duration argument is (the validator
                    // refuses what this refuses): a timeout that was not a
                    // duration literal was 5 seconds, a time to live none.
                    let read = |written: &str, e: &varpulis_core::ast::Expr| {
                        varpulis_core::validate::args::duration_ns(e).map_err(|why| {
                            super::error::EngineError::Compilation(format!(
                                "`{}`: {why}",
                                written.replace("{}", &varpulis_core::validate::args::render(e))
                            ))
                        })
                    };
                    let timeout_ns = match &spec.timeout {
                        // A timeout of zero times every lookup out, as the
                        // validator says (E081).
                        Some(e) => match read(".enrich(..., timeout: {})", e)? {
                            0 => {
                                return Err(super::error::EngineError::Compilation(format!(
                                    "`.enrich(..., timeout: {})`: every lookup would time out",
                                    varpulis_core::validate::args::render(e)
                                )))
                            }
                            ns => ns,
                        },
                        None => 5_000_000_000u64,
                    };
                    let cache_ttl_ns = spec
                        .cache_ttl
                        .as_ref()
                        .map(|e| read(".enrich(..., cache_ttl: {})", e))
                        .transpose()?;
                    // The grammar takes a literal; each kind is a value.
                    let fallback = spec.fallback.as_ref().map(|e| match e {
                        varpulis_core::ast::Expr::Str(s) => varpulis_core::Value::str(s.as_str()),
                        varpulis_core::ast::Expr::Int(i) => varpulis_core::Value::Int(*i),
                        varpulis_core::ast::Expr::Float(f) => varpulis_core::Value::Float(*f),
                        varpulis_core::ast::Expr::Bool(b) => varpulis_core::Value::Bool(*b),
                        varpulis_core::ast::Expr::Duration(ns) => {
                            varpulis_core::Value::Duration(*ns)
                        }
                        varpulis_core::ast::Expr::Timestamp(ns) => {
                            varpulis_core::Value::Timestamp(*ns)
                        }
                        _ => varpulis_core::Value::Null,
                    });
                    runtime_ops.push(RuntimeOp::Enrich(EnrichConfig {
                        connector_name: spec.connector_name.clone(),
                        key_expr: (*spec.key_expr).clone(),
                        fields: spec.fields.clone(),
                        cache_ttl_ns,
                        timeout_ns,
                        fallback,
                    }));
                    continue;
                }
                StreamOp::Score(spec) => {
                    #[cfg(feature = "onnx")]
                    {
                        let gpu_config = if spec.gpu {
                            Some(crate::scoring::GpuConfig {
                                provider: crate::scoring::GpuProvider::Cuda {
                                    device_id: spec.device_id,
                                },
                                batch_size: spec.batch_size.max(1),
                            })
                        } else if spec.batch_size > 1 {
                            Some(crate::scoring::GpuConfig {
                                provider: crate::scoring::GpuProvider::Cpu,
                                batch_size: spec.batch_size,
                            })
                        } else {
                            None
                        };

                        let model = crate::scoring::OnnxModel::load(
                            &spec.model_path,
                            spec.inputs.clone(),
                            spec.outputs.clone(),
                            gpu_config,
                        )
                        .map_err(|e| {
                            super::error::EngineError::Compilation(format!(
                                "Failed to load ONNX model: {e}"
                            ))
                        })?;
                        runtime_ops.push(RuntimeOp::Score(super::types::ScoreConfig {
                            model: std::sync::Arc::new(model),
                            input_fields: spec.inputs.clone(),
                            output_fields: spec.outputs.clone(),
                            batch_size: spec.batch_size.max(1),
                        }));
                        continue;
                    }
                    #[cfg(not(feature = "onnx"))]
                    return Err(super::error::EngineError::Compilation(format!(
                        ".score() operator requires the 'onnx' feature. \
                         Rebuild with: cargo build --features onnx (model: {})",
                        spec.model_path
                    )));
                }
                StreamOp::Context(_) => {
                    // Context assignment is metadata, not a runtime operation.
                    // Handled by the engine's load() method via context_map.
                    continue;
                }
                StreamOp::Watermark(_) | StreamOp::AllowedLateness(_) => {
                    // Handled in register_stream() as metadata ops
                    continue;
                }
                _ => {}
            }

            // Handle non-sequence operations
            match op {
                StreamOp::Window(args) => {
                    // Check for session window first
                    if let Some(ref gap_expr) = args.session_gap {
                        let varpulis_core::ast::Expr::Duration(gap_ns) = *gap_expr else {
                            return Err(not_read(".window(session: ...)", gap_expr));
                        };
                        let gap = Duration::nanoseconds(gap_ns as i64);
                        if let Some(ref key) = partition_key {
                            let w = PartitionedSessionWindow::new(key.clone(), gap);
                            runtime_ops.push(RuntimeOp::Window(WindowType::PartitionedSession(w)));
                        } else {
                            let w = SessionWindow::new(gap);
                            runtime_ops.push(RuntimeOp::Window(WindowType::Session(w)));
                        }
                    } else {
                        // Check if this is a count-based or time-based window
                        match &args.duration {
                            varpulis_core::ast::Expr::Int(count) => {
                                // Count-based window.
                                //
                                // The count is used verbatim as a `Vec`
                                // capacity, allocated eagerly. An absurd value
                                // from a VPL file therefore either overflows
                                // the capacity computation or fails the
                                // allocation outright — and an allocation
                                // failure aborts the process rather than
                                // unwinding, so neither the playground's
                                // execution timeout nor a `catch_unwind` can
                                // intervene. Reject it loudly at compile time
                                // instead: `varpulis check` used to answer
                                // "Syntax OK" for an input that killed the
                                // process on first run.
                                if *count <= 0 {
                                    return Err(super::error::EngineError::Compilation(format!(
                                        "window size must be positive, got {count}"
                                    )));
                                }
                                if *count as u64 > MAX_COUNT_WINDOW_EVENTS {
                                    return Err(super::error::EngineError::Compilation(format!(
                                        "window size {count} exceeds the maximum of \
                                         {MAX_COUNT_WINDOW_EVENTS} events"
                                    )));
                                }
                                let count = *count as usize;

                                // Get slide amount if specified (default to window size for tumbling)
                                let slide = match args.sliding.as_ref() {
                                    None => None,
                                    Some(varpulis_core::ast::Expr::Int(n)) if *n > 0 => {
                                        Some(*n as usize)
                                    }
                                    Some(other) => {
                                        return Err(not_read(".window(N, sliding: ...)", other))
                                    }
                                };

                                // If we have a partition key, use partitioned window
                                if let Some(ref key) = partition_key {
                                    if let Some(slide_size) = slide {
                                        // Partitioned sliding count window
                                        runtime_ops.push(RuntimeOp::PartitionedSlidingCountWindow(
                                            PartitionedSlidingCountWindowState::new(
                                                key.clone(),
                                                count,
                                                slide_size,
                                            ),
                                        ));
                                    } else {
                                        // Partitioned tumbling count window
                                        runtime_ops.push(RuntimeOp::PartitionedWindow(
                                            PartitionedWindowState::new(key.clone(), count),
                                        ));
                                    }
                                } else if let Some(slide_size) = slide {
                                    runtime_ops.push(RuntimeOp::Window(WindowType::SlidingCount(
                                        SlidingCountWindow::new(count, slide_size),
                                    )));
                                } else {
                                    runtime_ops.push(RuntimeOp::Window(WindowType::Count(
                                        CountWindow::new(count),
                                    )));
                                }
                            }
                            varpulis_core::ast::Expr::Duration(ns) => {
                                // Time-based window
                                let duration = Duration::nanoseconds(*ns as i64);
                                let sliding = match args.sliding.as_ref() {
                                    None => None,
                                    Some(varpulis_core::ast::Expr::Duration(ns)) => {
                                        Some(Duration::nanoseconds(*ns as i64))
                                    }
                                    Some(other) => {
                                        return Err(not_read(".window(sliding: ...)", other))
                                    }
                                };
                                // Judged in event time, with or without
                                // `.watermark()`, which only holds the clock
                                // that closes the windows back.
                                let wt = match (&partition_key, sliding) {
                                    (Some(key), Some(slide)) => WindowType::PartitionedSliding(
                                        PartitionedSlidingWindow::new(key.clone(), duration, slide),
                                    ),
                                    (Some(key), None) => WindowType::PartitionedTumbling(
                                        PartitionedTumblingWindow::new(key.clone(), duration),
                                    ),
                                    (None, Some(slide)) => {
                                        WindowType::Sliding(SlidingWindow::new(duration, slide))
                                    }
                                    (None, None) => {
                                        WindowType::Tumbling(TumblingWindow::new(duration))
                                    }
                                };
                                runtime_ops.push(RuntimeOp::Window(wt));
                            }
                            other => return Err(not_read(".window()", other)),
                        }
                    } // close else (non-session)
                }
                StreamOp::PartitionBy(expr) => {
                    // The grammar accepts a full expression here. Only two forms
                    // have a meaning the engine can honour, because a partition
                    // key is resolved per *incoming* event, before any alias is
                    // bound:
                    //
                    //   .partition_by(field)        — the field, on every event
                    //   .partition_by(alias.field)  — the same field, written
                    //                                 with the step that first
                    //                                 binds it (the form our own
                    //                                 docs publish)
                    //
                    // Anything else used to be dropped on the floor, leaving a
                    // global window and an *unpartitioned* SASE engine — for a
                    // detection rule, kill-chain steps correlating across
                    // different users and hosts. It is now refused.
                    match expr {
                        varpulis_core::ast::Expr::Ident(field) => {
                            partition_key = Some(field.clone());
                        }
                        varpulis_core::ast::Expr::Member { expr: base, member } => {
                            let varpulis_core::ast::Expr::Ident(alias) = base.as_ref() else {
                                return Err(super::error::EngineError::Compilation(format!(
                                    ".partition_by() takes a field name or `alias.field`, not \
                                     a nested expression ({expr:?}) — partition keys are \
                                     resolved per incoming event"
                                )));
                            };
                            if !pattern_aliases.iter().any(|a| a == alias) {
                                return Err(super::error::EngineError::Compilation(format!(
                                    ".partition_by({alias}.{member}) names '{alias}', which is \
                                     not a step alias of this pattern (known aliases: {}) — use \
                                     .partition_by({member}) to partition on the field itself",
                                    if pattern_aliases.is_empty() {
                                        "none".to_string()
                                    } else {
                                        pattern_aliases.join(", ")
                                    }
                                )));
                            }
                            // `alias.field` and `field` denote the same key: the
                            // alias only says which step the reader should think
                            // of it as coming from.
                            partition_key = Some(member.clone());
                        }
                        other => {
                            return Err(super::error::EngineError::Compilation(format!(
                                ".partition_by() requires a field name (e.g. \
                                 .partition_by(user_id)) or an alias-qualified field (e.g. \
                                 .partition_by(login.user_id)); got {other:?}. A computed \
                                 partition key is not supported — derive the value into a \
                                 field with .emit() or .select() first, then partition on it"
                            )));
                        }
                    }
                }
                StreamOp::Aggregate(items) => {
                    let mut aggregator = Aggregator::new();
                    for item in items {
                        // A field the aggregator cannot compute is an error
                        // of the program. It used to be left out of every
                        // result with only a log line, so `.where()` and
                        // `.emit()` after it read a field that never came.
                        let Some((func, field)) =
                            compiler::compile_agg_expr_with_udfs(&item.expr, &self.udf_registry)
                        else {
                            let hint = match item.expr {
                                varpulis_core::ast::Expr::Ident(_)
                                | varpulis_core::ast::Expr::Member { .. } => {
                                    ". A field has a value per event: last(...) or \
                                     first(...) says which one"
                                }
                                _ => "",
                            };
                            return Err(super::error::EngineError::Compilation(format!(
                                ".aggregate() cannot compute `{}`: a field there is an \
                                 aggregate function (count, sum, avg, min, max, first, last, \
                                 stddev, ema, median, p50, p95, p99, percentile, \
                                 count_distinct), a literal, or +, -, *, / between \
                                 aggregates and numbers, as in `(max(x) - min(x)) * 8`{hint}",
                                item.alias
                            )));
                        };
                        aggregator = aggregator.add(item.alias.clone(), func, field);
                    }

                    // A window and its aggregator. The aggregator may take
                    // a large window through its columnar path (`arrow`),
                    // and gives the same result: the window is the same in
                    // every build.
                    if let Some(ref key) = partition_key {
                        runtime_ops.push(RuntimeOp::PartitionedAggregate(
                            PartitionedAggregatorState::new(key.clone(), aggregator),
                        ));
                    } else {
                        runtime_ops.push(RuntimeOp::Aggregate(
                            crate::engine::types::AggregatorState::new(aggregator),
                        ));
                    }
                }
                StreamOp::Select(items) => {
                    let fields: Vec<(std::sync::Arc<str>, varpulis_core::ast::Expr)> = items
                        .iter()
                        .map(|item| match item {
                            varpulis_core::ast::SelectItem::Field(name) => (
                                std::sync::Arc::from(name.as_str()),
                                varpulis_core::ast::Expr::Ident(name.clone()),
                            ),
                            varpulis_core::ast::SelectItem::Alias(name, expr) => {
                                (std::sync::Arc::from(name.as_str()), expr.clone())
                            }
                        })
                        .collect();
                    runtime_ops.push(RuntimeOp::Select(SelectConfig { fields }));
                }
                StreamOp::Emit {
                    output_type,
                    fields: args,
                    target_context,
                } => {
                    // `.emit as Alert(...)` emits `Alert` events: the type
                    // was checked, then the stream's name was used.
                    let event_type = output_type.as_deref().map(std::sync::Arc::<str>::from);
                    // Split on what the *fast* op can represent, not on what the
                    // slow one can. `RuntimeOp::Emit` carries literals and field
                    // references as separate, unambiguous things
                    // (`EmitSource`), so it stays usable for the common
                    // `.emit(rule: "x", host: Hostname)` shape; anything that
                    // needs evaluation goes to `EmitExpr`. Crucially, both paths
                    // now agree on what a quoted string means, so adding an
                    // arithmetic item to an `.emit()` no longer changes the
                    // meaning of its other items.
                    let has_complex_expr = args.iter().any(|arg| {
                        !matches!(
                            &arg.value,
                            varpulis_core::ast::Expr::Str(_)
                                | varpulis_core::ast::Expr::Int(_)
                                | varpulis_core::ast::Expr::Float(_)
                                | varpulis_core::ast::Expr::Bool(_)
                                | varpulis_core::ast::Expr::Ident(_)
                        )
                    });

                    if has_complex_expr {
                        // Use EmitExpr for complex expressions with function evaluation
                        let fields: Vec<(std::sync::Arc<str>, varpulis_core::ast::Expr)> = args
                            .iter()
                            .map(|arg| (std::sync::Arc::from(arg.name.as_str()), arg.value.clone()))
                            .collect();
                        runtime_ops.push(RuntimeOp::EmitExpr(EmitExprConfig {
                            fields,
                            target_context: target_context.clone(),
                            event_type,
                        }));
                    } else {
                        // Literals and field references, kept apart.
                        let fields: Vec<(std::sync::Arc<str>, EmitSource)> = args
                            .iter()
                            .filter_map(|arg| {
                                let source = match &arg.value {
                                    varpulis_core::ast::Expr::Str(s) => {
                                        EmitSource::Literal(varpulis_core::Value::str(s.as_str()))
                                    }
                                    varpulis_core::ast::Expr::Int(n) => {
                                        EmitSource::Literal(varpulis_core::Value::Int(*n))
                                    }
                                    varpulis_core::ast::Expr::Float(x) => {
                                        EmitSource::Literal(varpulis_core::Value::Float(*x))
                                    }
                                    varpulis_core::ast::Expr::Bool(b) => {
                                        EmitSource::Literal(varpulis_core::Value::Bool(*b))
                                    }
                                    varpulis_core::ast::Expr::Ident(s) => {
                                        EmitSource::Field(s.clone())
                                    }
                                    _ => return None,
                                };
                                Some((std::sync::Arc::from(arg.name.as_str()), source))
                            })
                            .collect();
                        runtime_ops.push(RuntimeOp::Emit(EmitConfig {
                            fields,
                            target_context: target_context.clone(),
                            event_type,
                        }));
                    }
                }
                StreamOp::Print(exprs) => {
                    runtime_ops.push(RuntimeOp::Print(PrintConfig {
                        exprs: exprs.clone(),
                    }));
                }
                StreamOp::Log(args) => {
                    let mut level = "info".to_string();
                    let mut message = None;
                    let mut data_field = None;

                    for arg in args {
                        match arg.name.as_str() {
                            "level" => {
                                if let varpulis_core::ast::Expr::Str(s) = &arg.value {
                                    level = s.clone();
                                }
                            }
                            "message" => {
                                if let varpulis_core::ast::Expr::Str(s) = &arg.value {
                                    message = Some(s.clone());
                                }
                            }
                            "data" => {
                                if let varpulis_core::ast::Expr::Ident(s) = &arg.value {
                                    data_field = Some(s.clone());
                                }
                            }
                            _ => {}
                        }
                    }

                    runtime_ops.push(RuntimeOp::Log(LogConfig {
                        level,
                        message,
                        data_field,
                    }));
                }
                StreamOp::Alert(args) => {
                    let mut webhook_url = None;
                    let mut message_template = None;

                    for arg in args {
                        match arg.name.as_str() {
                            "webhook" => {
                                if let varpulis_core::ast::Expr::Str(s) = &arg.value {
                                    webhook_url = Some(s.clone());
                                }
                            }
                            "message" => {
                                if let varpulis_core::ast::Expr::Str(s) = &arg.value {
                                    message_template = Some(s.clone());
                                }
                            }
                            _ => {}
                        }
                    }

                    runtime_ops.push(RuntimeOp::Alert(AlertConfig {
                        webhook_url,
                        message_template,
                    }));
                }
                StreamOp::Where(expr) => {
                    // Store expression for runtime evaluation with user functions
                    runtime_ops.push(RuntimeOp::WhereExpr(expr.clone()));
                }
                StreamOp::Pattern(def) => {
                    // `.pattern(p: A -> B)` and the `and`/`or`/`not` forms
                    // over event types parse, and nothing evaluates them:
                    // they let every event through, then dropped every one.
                    if !matches!(def.matcher, varpulis_core::ast::Expr::Lambda { .. }) {
                        return Err(super::error::EngineError::Compilation(format!(
                            ".pattern({}: ...) takes a condition on the events it sees, \
                             written `events => condition` (e.g. `events => len(events) > 3`); \
                             a sequence of event types is written with `->` as a stream \
                             (`stream S = A as a -> B ...`), not inside .pattern()",
                            def.name
                        )));
                    }
                    runtime_ops.push(RuntimeOp::Pattern(PatternConfig {
                        name: def.name.clone(),
                        matcher: def.matcher.clone(),
                    }));
                }
                StreamOp::Having(expr) => {
                    // Having filter - applied after aggregation
                    runtime_ops.push(RuntimeOp::Having(expr.clone()));
                }
                StreamOp::To {
                    connector_name,
                    params,
                } => {
                    let topic_param = params.iter().find(|p| p.name == "topic");
                    let (topic_spec, sink_key) = if let Some(tp) = topic_param {
                        match &tp.value {
                            // Static string topic — current behavior
                            varpulis_core::ast::ConfigValue::Str(s) => {
                                let key = format!("{connector_name}::{s}");
                                (Some(super::types::TopicSpec::Static(s.clone())), key)
                            }
                            // Bare identifier — dynamic field reference
                            varpulis_core::ast::ConfigValue::Ident(field) => (
                                Some(super::types::TopicSpec::Dynamic(Expr::Ident(field.clone()))),
                                connector_name.clone(),
                            ),
                            // Concatenation — dynamic expression
                            varpulis_core::ast::ConfigValue::Concat(parts) => {
                                let expr = build_concat_expr(parts);
                                (
                                    Some(super::types::TopicSpec::Dynamic(expr)),
                                    connector_name.clone(),
                                )
                            }
                            _ => (None, connector_name.clone()),
                        }
                    } else {
                        (None, connector_name.clone())
                    };
                    let extra_params: HashMap<String, String> = params
                        .iter()
                        .filter(|p| p.name != "topic")
                        .filter_map(|p| {
                            let val = match &p.value {
                                varpulis_core::ast::ConfigValue::Str(s) => s.clone(),
                                varpulis_core::ast::ConfigValue::Ident(s) => s.clone(),
                                varpulis_core::ast::ConfigValue::Int(i) => i.to_string(),
                                varpulis_core::ast::ConfigValue::Bool(b) => b.to_string(),
                                varpulis_core::ast::ConfigValue::Float(f) => f.to_string(),
                                _ => return None,
                            };
                            Some((p.name.clone(), val))
                        })
                        .collect();
                    runtime_ops.push(RuntimeOp::To(ToConfig {
                        connector_name: connector_name.clone(),
                        topic: topic_spec,
                        sink_key,
                        extra_params,
                    }));
                }
                StreamOp::Process(expr) => {
                    runtime_ops.push(RuntimeOp::Process(expr.clone()));
                }
                StreamOp::On(_) => {
                    // Join condition - handled by extract_join_keys(), not a runtime op
                }
                StreamOp::Filter(_) => {
                    // `varpulis check` has always refused `.filter()` with
                    // E090 "not implemented — use .where() instead", while the
                    // engine quietly compiled it as an alias for `.where()`.
                    // The two disagreed, and the direction of the disagreement
                    // meant `varpulis check` rejected programs that ran
                    // correctly.
                    //
                    // Refusing rather than blessing the alias, because the
                    // name is taken: `arr.filter(x => cond)` is a documented
                    // array builtin with lambda syntax, and `StreamOp::Filter`
                    // is still described in the AST as "Filter with lambda:
                    // `.filter(fn)`" — a form the parser does not accept. One
                    // spelling for a stream predicate keeps `.filter()` free
                    // for the lambda form that comment anticipates. No shipped
                    // `.vpl` uses it.
                    return Err(super::error::EngineError::Compilation(
                        concat!(
                            ".filter() is not a stream operation — use ",
                            ".where(<condition>). (`arr.filter(x => ...)` on an ",
                            "array value is unrelated and still works.)"
                        )
                        .into(),
                    ));
                }
                // Refused at check (E090). `.limit(n)` passed the stream's
                // first n events since the load and nothing after, a restart
                // started the count again, and `.distinct()` kept the
                // 100 000 keys seen last: neither is what the names promise
                // over an unbounded stream.
                StreamOp::Distinct(_) | StreamOp::Limit(_) | StreamOp::First => {
                    return Err(super::error::EngineError::Compilation(format!(
                        "{} is not yet implemented",
                        stream_op_name(op)
                    )));
                }
                StreamOp::Map(_) => {
                    return Err(super::error::EngineError::Compilation(
                        ".map() is not supported — use .emit() for field projection or .process() for arbitrary transformation"
                            .into(),
                    ));
                }
                StreamOp::Tap(_) => {
                    return Err(super::error::EngineError::Compilation(
                        ".tap() is not yet implemented — use .print() or .log() for debugging"
                            .into(),
                    ));
                }
                StreamOp::Collect => {
                    return Err(super::error::EngineError::Compilation(
                        ".collect() is not yet implemented — use .window() with .aggregate() for batching"
                            .into(),
                    ));
                }
                StreamOp::OnError(_) => {
                    return Err(super::error::EngineError::Compilation(
                        ".on_error() is not yet implemented — errors are logged via tracing".into(),
                    ));
                }
                StreamOp::Fork(_) | StreamOp::Any(_) | StreamOp::All => {
                    return Err(super::error::EngineError::Compilation(
                        ".fork()/.any()/.all() are not yet implemented — use multiple streams for parallel processing"
                            .into(),
                    ));
                }
                StreamOp::Concurrent(_) => {
                    // `.concurrent()` never processed anything in parallel. It
                    // built a rayon thread pool per stream at load time, then
                    // the pipeline arm returned immediately for `len() <= 1`,
                    // the dispatcher never routed a `Concurrent` stream to the
                    // only path that passes more than one event at a time, and
                    // the "parallel" body was `.into_par_iter().map(|p| p)`.
                    // A cost with no effect, described as Production in one doc
                    // and unimplemented in two others.
                    return Err(super::error::EngineError::Compilation(
                        ".concurrent() is not yet implemented — use .partition_by() with \
                         `--workers N`, or a `context` block, for parallelism"
                            .into(),
                    ));
                }
                StreamOp::OrderBy(_) => {
                    return Err(super::error::EngineError::Compilation(
                        ".order_by() is not yet implemented — use .window() with .aggregate() for ordered output"
                            .into(),
                    ));
                }
                StreamOp::ToExpr(_) => {
                    return Err(super::error::EngineError::Compilation(
                        ".to(expr) is not supported — use .to(ConnectorName, topic: \"...\") instead"
                            .into(),
                    ));
                }
                other => {
                    return Err(super::error::EngineError::Compilation(format!(
                        "unsupported stream operation: {}",
                        stream_op_name(other)
                    )));
                }
            }
        }

        // Check if we're in trend aggregation mode (Hamlet) or detection mode (SASE)
        if let Some(ref agg_items) = trend_agg_items {
            return self.compile_hamlet_mode(
                source,
                agg_items,
                &followed_by_clauses,
                within_expr_for_hamlet.as_ref(),
                runtime_ops,
                sequence_event_types,
            );
        }

        // === Forecast Mode (PST + SASE) ===
        // If .forecast() is present, we need a sequence pattern (SASE engine)
        // and must not have .trend_aggregate()
        let mut pst_forecaster = None;

        // === Detection Mode (SASE) ===
        let sase_engine = self.compile_sase_detection(
            source,
            completed,
            first_step_condition.as_ref(),
            &followed_by_clauses,
            &negation_clauses,
            global_within,
            &mut partition_key,
            &mut runtime_ops,
            selection_mode_override,
            emission_mode_override,
            sase_time,
        )?;

        // === Build PST Forecaster if .forecast() specified ===
        if let Some(spec) = forecast_spec {
            pst_forecaster = self.compile_pst_forecaster(
                &spec,
                &sase_engine,
                global_within,
                &sequence_event_types,
                forecast_insert_idx,
                &mut runtime_ops,
            )?;
        }

        Ok((
            runtime_ops,
            sase_engine,
            sequence_event_types,
            None,
            pst_forecaster,
        ))
    }

    /// Compile Hamlet trend aggregation mode.
    ///
    /// Builds a `HamletAggregator` and `TrendAggregateConfig` from the parsed
    /// sequence pattern and `.trend_aggregate()` items. Returns the full 5-tuple
    /// so the caller can `return` it directly.
    #[allow(clippy::type_complexity)]
    fn compile_hamlet_mode(
        &self,
        source: &StreamSource,
        agg_items: &[varpulis_core::ast::TrendAggItem],
        followed_by_clauses: &[varpulis_core::ast::FollowedByClause],
        within_expr: Option<&varpulis_core::ast::Expr>,
        mut runtime_ops: Vec<RuntimeOp>,
        sequence_event_types: Vec<String>,
    ) -> Result<
        (
            Vec<RuntimeOp>,
            Option<SaseEngine>,
            Vec<String>,
            Option<crate::hamlet::HamletAggregator>,
            Option<crate::pst::PatternMarkovChain>,
        ),
        super::error::EngineError,
    > {
        let event_types = pattern_analyzer::extract_event_types(source, followed_by_clauses);
        let kleene_info = pattern_analyzer::extract_kleene_info(source, followed_by_clauses);
        let window_ms = pattern_analyzer::extract_within_ms(within_expr);

        // Build a type_indices map for aggregate function resolution
        let mut type_indices_map = std::collections::HashMap::new();

        // Build MergedTemplate via TemplateBuilder
        use crate::hamlet::template::TemplateBuilder;
        let mut builder = TemplateBuilder::new();
        let query_id: crate::greta::QueryId = 0;

        // Register event types as a sequence
        let type_strs: Vec<&str> = event_types.iter().map(|s| s.as_str()).collect();
        builder.add_sequence(query_id, &type_strs);

        // Build type_indices from the template after adding sequence
        // (TemplateBuilder registers types internally)
        let template_preview = builder.build();
        for et in &event_types {
            if let Some(idx) = template_preview.type_index(et) {
                type_indices_map.insert(et.clone(), idx);
            }
        }

        // Also map aliases to type indices
        // Source alias
        match source {
            StreamSource::IdentWithAlias { name, alias } => {
                if let Some(idx) = type_indices_map.get(name) {
                    type_indices_map.insert(alias.clone(), *idx);
                }
            }
            StreamSource::IdentWithFilterAndAlias {
                name,
                alias: Some(alias),
                ..
            } => {
                if let Some(idx) = type_indices_map.get(name) {
                    type_indices_map.insert(alias.clone(), *idx);
                }
            }
            StreamSource::AllWithAlias {
                name,
                alias: Some(alias),
            } => {
                if let Some(idx) = type_indices_map.get(name) {
                    type_indices_map.insert(alias.clone(), *idx);
                }
            }
            _ => {}
        }
        for clause in followed_by_clauses {
            if let Some(ref alias) = clause.alias {
                if let Some(idx) = type_indices_map.get(&clause.event_type) {
                    type_indices_map.insert(alias.clone(), *idx);
                }
            }
        }

        // Rebuild template with Kleene info
        let mut builder = TemplateBuilder::new();
        builder.add_sequence(query_id, &type_strs);

        for ki in &kleene_info {
            // The Kleene self-loop must be at the state AFTER consuming the
            // Kleene event type (the target of the forward transition), not
            // the source state. For a pattern A -> B+ -> C with types
            // [A, B, C], states are [s0, s1, s2, s3]:
            //   (s0,A)->s1, (s1,B)->s2, (s2,C)->s3
            // The B+ self-loop goes at s2: (s2,B)->s2
            let type_idx_in_seq = type_strs
                .iter()
                .position(|&t| t == ki.event_type)
                .unwrap_or(0);
            let state = (type_idx_in_seq + 1) as u16;
            builder.add_kleene(query_id, &ki.event_type, state);
        }

        let template = builder.build();

        // Create Hamlet aggregator
        let config = crate::hamlet::HamletConfig {
            window_ms,
            incremental: true,
            ..Default::default()
        };
        let mut aggregator = crate::hamlet::HamletAggregator::new(config, template);

        // Convert trend_agg_items to GretaAggregate list
        let fields: Vec<(String, crate::greta::GretaAggregate)> = agg_items
            .iter()
            .map(|item| {
                let agg = pattern_analyzer::trend_item_to_greta(item, &type_indices_map);
                (item.alias.clone(), agg)
            })
            .collect();

        // Use the first aggregate for the query registration
        let primary_aggregate = fields
            .first()
            .map_or(crate::greta::GretaAggregate::CountTrends, |(_, agg)| *agg);

        // Build Kleene types
        let kleene_types: smallvec::SmallVec<[u16; 4]> = kleene_info
            .iter()
            .filter_map(|ki| type_indices_map.get(&ki.event_type).copied())
            .collect();

        // Build event type indices
        let event_type_indices: smallvec::SmallVec<[u16; 4]> = event_types
            .iter()
            .filter_map(|et| type_indices_map.get(et).copied())
            .collect();

        aggregator.register_query(crate::hamlet::QueryRegistration {
            id: query_id,
            event_types: event_type_indices,
            kleene_types,
            aggregate: primary_aggregate,
        });

        // Build field aggregate info for runtime computation
        // Resolves alias.field references from sum_trends(alias.field) etc.
        let mut alias_to_event_type: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        match source {
            StreamSource::IdentWithAlias { name, alias } => {
                alias_to_event_type.insert(alias.clone(), name.clone());
            }
            StreamSource::IdentWithFilterAndAlias {
                name,
                alias: Some(alias),
                ..
            } => {
                alias_to_event_type.insert(alias.clone(), name.clone());
            }
            StreamSource::AllWithAlias {
                name,
                alias: Some(alias),
            } => {
                alias_to_event_type.insert(alias.clone(), name.clone());
            }
            _ => {}
        }
        for clause in followed_by_clauses {
            if let Some(ref alias) = clause.alias {
                alias_to_event_type.insert(alias.clone(), clause.event_type.clone());
            }
        }

        // A field aggregate that cannot be resolved to `alias.field` used to be
        // dropped here by `filter_map`, so `sum_trends(price)` produced no
        // output field at all — and `.emit(sum: total)` then fabricated the
        // literal string "total" for it. Refuse instead: the documented
        // signature is `sum_trends(alias.field)`, and every shipped example
        // writes it that way.
        let mut field_aggregates: Vec<FieldAggregateInfo> = Vec::new();
        for item in agg_items {
            let func = match item.func.as_str() {
                "sum_trends" => "sum",
                "avg_trends" => "avg",
                "min_trends" => "min",
                "max_trends" => "max",
                _ => continue,
            };
            let Some(Expr::Member { expr, member }) = &item.arg else {
                return Err(super::error::EngineError::Compilation(format!(
                    "{}() takes an alias-qualified field, e.g. {}(steps.duration); \
                     got {:?}. The alias must name a step of the pattern.",
                    item.func, item.func, item.arg
                )));
            };
            let Expr::Ident(alias) = expr.as_ref() else {
                return Err(super::error::EngineError::Compilation(format!(
                    "{}() takes an alias-qualified field, e.g. {}(steps.duration); \
                     the part before '.{member}' must be a step alias",
                    item.func, item.func
                )));
            };
            let event_type = alias_to_event_type
                .get(alias)
                .cloned()
                .unwrap_or_else(|| alias.clone());
            field_aggregates.push(FieldAggregateInfo {
                output_alias: item.alias.clone(),
                func: func.to_string(),
                event_type,
                field_name: member.clone(),
            });
        }

        // Build reverse map: type index → event type name
        let max_idx = type_indices_map.values().copied().max().unwrap_or(0) as usize;
        let mut type_index_to_name = vec![String::new(); max_idx + 1];
        // First pass: set aliases as fallback
        for (name, &idx) in &type_indices_map {
            let i = idx as usize;
            if i < type_index_to_name.len() && type_index_to_name[i].is_empty() {
                type_index_to_name[i] = name.clone();
            }
        }
        // Second pass: overwrite with real event type names
        for (name, &idx) in &type_indices_map {
            let i = idx as usize;
            if i < type_index_to_name.len() && event_types.contains(name) {
                type_index_to_name[i] = name.clone();
            }
        }

        // Insert TrendAggregate op at the beginning (replaces Sequence)
        runtime_ops.insert(
            0,
            RuntimeOp::TrendAggregate(TrendAggregateConfig {
                fields,
                query_id,
                field_aggregates,
                type_index_to_name,
                accumulated: Vec::new(),
                window_ms,
            }),
        );

        info!(
            "Created Hamlet aggregator for trend aggregation ({} event types, {} Kleene patterns)",
            event_types.len(),
            kleene_info.len()
        );

        Ok((
            runtime_ops,
            None,
            sequence_event_types,
            Some(aggregator),
            None,
        ))
    }

    /// Build the SASE+ detection engine from sequence patterns or named pattern references.
    ///
    /// Returns `Some(SaseEngine)` when the stream has followed-by clauses, a Sequence source,
    /// or references a named pattern. Returns `None` for non-sequence streams.
    /// A named pattern the engine cannot run is an error: the stream would
    /// otherwise load and never emit.
    #[allow(clippy::too_many_arguments)]
    fn compile_sase_detection(
        &self,
        source: &StreamSource,
        completed: Option<&varpulis_core::ast::SasePatternExpr>,
        first_step_condition: Option<&Expr>,
        followed_by_clauses: &[varpulis_core::ast::FollowedByClause],
        negation_clauses: &[varpulis_core::ast::FollowedByClause],
        global_within: Option<std::time::Duration>,
        partition_key: &mut Option<String>,
        runtime_ops: &mut Vec<RuntimeOp>,
        selection_mode: Option<varpulis_core::ast::SelectionMode>,
        emission_mode: Option<varpulis_core::ast::EmissionMode>,
        time_semantics: SaseTimeSemantics,
    ) -> Result<Option<SaseEngine>, super::error::EngineError> {
        let is_pattern_ref =
            matches!(source, StreamSource::Ident(name) if self.patterns.contains_key(name));

        // Create stream resolver for derived streams
        let stream_resolver = |name: &str| -> Option<compiler::DerivedStreamInfo> {
            let stream_def = self.streams.get(name)?;
            // Only a stream that does nothing but filter can be read at
            // its source; any other (a window, an aggregate, a second
            // filter...) is read by what it outputs, under its own name.
            if !filters_only(stream_def) {
                return None;
            }

            // Extract event type from the stream source
            let event_type = match &stream_def.source {
                RuntimeSource::EventType(et) => et.clone(),
                RuntimeSource::Stream(s) => s.clone(),
                _ => return None, // Join/Merge sources not supported as derived streams
            };

            // Find the first WhereExpr in operations (the stream's filter)
            let filter = stream_def.operations.iter().find_map(|op| {
                if let RuntimeOp::WhereExpr(expr) = op {
                    Some(expr.clone())
                } else {
                    None
                }
            });

            Some(compiler::DerivedStreamInfo { event_type, filter })
        };

        if !followed_by_clauses.is_empty() || matches!(source, StreamSource::Sequence(_)) {
            // Add Sequence operation marker at the beginning.
            // `runtime_ops` currently holds exactly the DOWNSTREAM ops (the
            // Sequence op is prepended below), so analyze them first to learn
            // which Kleene aliases are actually referenced and gate the
            // expensive per-alias build in pipeline.rs on the result.
            let seq_cfg = super::sequence_analysis::analyze_downstream_alias_needs(runtime_ops);
            runtime_ops.insert(0, RuntimeOp::Sequence(seq_cfg));

            // Compile to SASE+ pattern with stream resolution
            let aliases = compiler::sequence_aliases(source, followed_by_clauses);
            let is_alias = |name: &str| aliases.contains(&name);
            if let Some(pattern) = compiler::compile_to_sase_pattern_with_resolver(
                source,
                followed_by_clauses,
                negation_clauses,
                global_within,
                &stream_resolver,
            ) {
                let pattern = match first_step_condition {
                    Some(condition) => compiler::with_first_step_condition(
                        pattern,
                        compiler::step_condition(condition, &is_alias),
                    ),
                    None => pattern,
                };
                let mut engine = time_semantics.apply(SaseEngine::new(pattern));

                // Wire up expression evaluator for Predicate::Expr support
                engine.set_evaluator(std::sync::Arc::new(super::evaluator::RuntimeExprEvaluator));

                // Apply explicit partition_by to SASE engine (NOT auto-inferred keys,
                // which are high-cardinality join keys that would degrade SASE performance)
                if let Some(ref key) = partition_key {
                    engine = engine.with_partition_by(key.clone());
                }

                // Apply explicit selection / emission mode operators
                engine = apply_sase_modes(engine, selection_mode, emission_mode);

                // Add global negation conditions
                for clause in negation_clauses {
                    let (event_type, predicate) =
                        compiler::negation_condition(clause, &is_alias, &stream_resolver);
                    engine.add_negation(event_type, predicate);
                }
                refuse_never_ending(&engine)?;

                info!("Created SASE+ engine for sequence pattern");
                Ok(Some(engine))
            } else {
                // The `->` used to be dropped here, with a log line: the
                // stream never fired.
                Err(super::error::EngineError::Compilation(format!(
                    "the sequence after `{}` cannot be compiled: a sequence starts with an event \
                     type or a stream",
                    varpulis_core::validate::args::source_text(source)
                )))
            }
        } else if is_pattern_ref {
            // Named pattern reference: compile the pattern's SasePatternExpr directly
            let pattern_name = match source {
                StreamSource::Ident(name) => name,
                _ => unreachable!(),
            };
            let named_pattern = &self.patterns[pattern_name];

            // Extract within duration from the pattern declaration
            let within_duration = named_pattern.within.as_ref().and_then(|expr| {
                if let varpulis_core::ast::Expr::Duration(ns) = expr {
                    Some(std::time::Duration::from_nanos(*ns))
                } else {
                    None
                }
            });

            // Extract partition key from the pattern declaration. A stream
            // that partitions by another key is refused (the validator's
            // E015): the pattern's key used to replace it with no word.
            if let Some(varpulis_core::ast::Expr::Ident(field)) =
                named_pattern.partition_by.as_ref()
            {
                if let Some(key) = partition_key.as_ref().filter(|key| *key != field) {
                    return Err(super::error::EngineError::Compilation(format!(
                        "`.partition_by({key})` on a stream that reads pattern \
                         '{pattern_name}', which is partitioned by `{field}`: the engine runs \
                         one key"
                    )));
                }
                *partition_key = Some(field.clone());
            }

            // Add Sequence operation marker.
            // `runtime_ops` currently holds exactly the DOWNSTREAM ops, so
            // analyze them first to gate the expensive per-alias build.
            let seq_cfg = super::sequence_analysis::analyze_downstream_alias_needs(runtime_ops);
            runtime_ops.insert(0, RuntimeOp::Sequence(seq_cfg));

            // Compile the named pattern expression to a SASE pattern: the
            // stream's copy when a `.where()` after it completes its last
            // step (`at_load::completing_pattern`).
            let expr = completed.unwrap_or(&named_pattern.expr);
            if let Some(pattern) = compiler::compile_sase_pattern_expr(expr, within_duration) {
                let mut engine = time_semantics.apply(SaseEngine::new(pattern));

                // Wire up expression evaluator for Predicate::Expr support
                engine.set_evaluator(std::sync::Arc::new(super::evaluator::RuntimeExprEvaluator));

                if let Some(ref key) = partition_key {
                    engine = engine.with_partition_by(key.clone());
                }

                // Apply explicit selection / emission mode operators
                engine = apply_sase_modes(engine, selection_mode, emission_mode);

                // `.not(C)` on the stream cancels the pattern's runs, as it
                // does an inline sequence's.
                let aliases = compiler::pattern_aliases(&named_pattern.expr);
                let is_alias = |name: &str| aliases.iter().any(|alias| alias == name);
                for clause in negation_clauses {
                    let (event_type, predicate) =
                        compiler::negation_condition(clause, &is_alias, &stream_resolver);
                    engine.add_negation(event_type, predicate);
                }
                refuse_never_ending(&engine)?;

                info!("Created SASE+ engine from named pattern '{}'", pattern_name);
                Ok(Some(engine))
            } else {
                Err(super::error::EngineError::Compilation(format!(
                    "pattern '{pattern_name}' combines its steps in a way the engine does not \
                     run: an `and` operand must be one event or an `or` of single events \
                     (`varpulis check` explains, E035)"
                )))
            }
        } else {
            Ok(None)
        }
    }

    /// Build the PST Pattern Markov Chain forecaster from a `.forecast()` spec.
    ///
    /// Requires that a SASE engine was already compiled (sequence pattern must exist).
    /// Returns `Ok(Some(PatternMarkovChain))` on success, or an error if no SASE engine
    /// is available.
    fn compile_pst_forecaster(
        &self,
        spec: &varpulis_core::ast::ForecastSpec,
        sase_engine: &Option<SaseEngine>,
        global_within: Option<std::time::Duration>,
        sequence_event_types: &[String],
        forecast_insert_idx: Option<usize>,
        runtime_ops: &mut Vec<RuntimeOp>,
    ) -> Result<Option<crate::pst::PatternMarkovChain>, super::error::EngineError> {
        if sase_engine.is_none() {
            return Err(super::error::EngineError::Compilation(
                ".forecast() requires a sequence pattern (use -> followed-by operators)".into(),
            ));
        }

        // Each argument is read as written or the load is refused, as the
        // validator refuses it: one the engine could not read fell back to
        // the mode's default.
        use varpulis_core::ast::Expr;
        use varpulis_core::validate::args::{
            duration_ns, literal, render, whole_number, FORECAST_MAX_DEPTH,
        };
        let refuse = |written: String, takes: &str| {
            super::error::EngineError::Compilation(format!(
                "`.forecast({written})`: the engine does not read this value; it takes {takes}"
            ))
        };
        let mode_str = match &spec.mode {
            None => None,
            Some(Expr::Str(s)) if matches!(s.as_str(), "fast" | "balanced" | "accurate") => {
                Some(s.as_str())
            }
            Some(e) => {
                return Err(refuse(
                    format!("mode: {}", render(e)),
                    "\"fast\", \"balanced\" or \"accurate\"",
                ))
            }
        };

        // Mode presets: defaults that can be overridden by explicit params
        let (
            mode_confidence,
            mode_warmup,
            mode_max_depth,
            mode_hawkes,
            mode_conformal,
            mode_adaptive,
        ) = match mode_str {
            Some("fast") => (0.5, 50u64, 3usize, false, false, false),
            Some("accurate") => (0.5, 200, 5, true, true, true),
            // "balanced" or default
            _ => (0.5, 100, 3, true, true, true),
        };

        // Explicit params override the mode's defaults.
        let confidence = match &spec.confidence {
            None => mode_confidence,
            Some(e) => match literal(e) {
                Some(Expr::Float(f)) if (0.0..=1.0).contains(&f) => f,
                Some(Expr::Int(n @ 0..=1)) => n as f64,
                _ => {
                    return Err(refuse(
                        format!("confidence: {}", render(e)),
                        "a probability from 0 to 1",
                    ))
                }
            },
        };
        let horizon_ns = match &spec.horizon {
            None => global_within.map_or(300_000_000_000, |d| d.as_nanos() as u64),
            Some(e) => match duration_ns(e) {
                Ok(ns) if ns > 0 => ns,
                _ => {
                    return Err(refuse(
                        format!("horizon: {}", render(e)),
                        "a duration above zero",
                    ))
                }
            },
        };
        let whole = |name: &str, e: &Option<Expr>, takes: std::ops::RangeInclusive<i64>| match e {
            None => Ok(None),
            Some(e) => match literal(e) {
                Some(Expr::Int(n)) if takes.contains(&n) => Ok(Some(n)),
                _ => Err(refuse(
                    format!("{name}: {}", render(e)),
                    &whole_number(&takes),
                )),
            },
        };
        let warmup = whole("warmup", &spec.warmup, 0..=i64::MAX)?.map_or(mode_warmup, |n| n as u64);
        // A depth of 0 reads no context: the forecast is the frequency of
        // each next event, a model of order zero. The forecaster allocates
        // its context by the depth, so the bound keeps it a size the engine
        // sets.
        let max_depth = whole("max_depth", &spec.max_depth, 0..=FORECAST_MAX_DEPTH)?
            .map_or(mode_max_depth, |n| usize::try_from(n).unwrap_or(usize::MAX));
        let flag = |name: &str, e: &Option<Expr>, default: bool| match e {
            None => Ok(default),
            Some(Expr::Bool(b)) => Ok(*b),
            Some(e) => Err(refuse(
                format!("{name}: {}", render(e)),
                "`true` or `false`",
            )),
        };
        let hawkes = flag("hawkes", &spec.hawkes, mode_hawkes)?;
        let conformal = flag("conformal", &spec.conformal, mode_conformal)?;
        let adaptive_warmup = mode_adaptive && spec.warmup.is_none();

        // Build NFA transition map from SASE engine
        let sase = sase_engine.as_ref().unwrap();
        let nfa = sase.nfa();
        let num_states = nfa.states.len();
        let accept_states = nfa.accept_states.clone();

        // Collect event types and build transition map
        let pst_config = crate::pst::PSTConfig {
            max_depth,
            smoothing: 0.01,
            ..Default::default()
        };
        let pmc_config = crate::pst::PMCConfig {
            confidence_threshold: confidence,
            horizon_ns,
            warmup_events: warmup,
            max_simulation_steps: 1000,
            hawkes_enabled: hawkes,
            conformal_enabled: conformal,
            adaptive_warmup,
            ..Default::default()
        };

        // Build NFA transitions: for each state, map symbol_id -> next_state
        let mut nfa_transitions = vec![rustc_hash::FxHashMap::default(); num_states];
        let mut nfa_event_types: Vec<String> = Vec::new();

        // Register event types and build symbol map
        let mut temp_pst = crate::pst::PredictionSuffixTree::new(crate::pst::PSTConfig {
            max_depth,
            smoothing: 0.01,
            ..Default::default()
        });
        for et in sequence_event_types {
            temp_pst.register_symbol(et);
            if !nfa_event_types.contains(et) {
                nfa_event_types.push(et.clone());
            }
        }

        // Extract transitions from NFA states.
        // SASE run current_state means "this state's event was already matched".
        // The transition label is the NEXT state's event_type (what's needed
        // to advance from current_state to the next state).
        for state in &nfa.states {
            for &next in &state.transitions {
                let next_state = &nfa.states[next];
                if let Some(ref next_event_type) = next_state.event_type {
                    if let Some(sym_id) = temp_pst.symbol_id(next_event_type) {
                        nfa_transitions[state.id].insert(sym_id, next);
                    }
                }
            }
        }

        let pmc = crate::pst::PatternMarkovChain::new(
            &nfa_event_types,
            nfa_transitions,
            accept_states,
            num_states,
            pst_config,
            pmc_config,
        );

        // Insert Forecast op at the position where .forecast() appeared in the
        // VPL source (after Sequence but BEFORE any downstream .where()/.emit()).
        // It reads the raw event from `last_raw_event` (set before pipeline
        // execution) so it can learn from every event even when Sequence
        // clears current_events.
        let forecast_config = ForecastConfig {
            confidence_threshold: confidence,
            horizon_ns,
            warmup_events: warmup,
            max_depth,
            hawkes,
            conformal,
        };
        // Sequence was inserted at position 0 after forecast_insert_idx was
        // recorded, shifting all indices by 1.  Account for that offset.
        let insert_pos = forecast_insert_idx.map_or(runtime_ops.len(), |i| i + 1);
        runtime_ops.insert(insert_pos, RuntimeOp::Forecast(forecast_config));

        info!(
            "Created PST forecaster for pattern forecasting ({} event types, max_depth={}, warmup={}, mode={}, adaptive={})",
            nfa_event_types.len(),
            max_depth,
            warmup,
            mode_str.unwrap_or("balanced"),
            adaptive_warmup
        );

        Ok(Some(pmc))
    }

    /// Extract join keys from join clauses and operations
    /// Returns a map of source_name -> join_key_field
    pub(super) fn extract_join_keys(
        &self,
        clauses: &[varpulis_core::ast::JoinClause],
        ops: &[StreamOp],
    ) -> FxHashMap<String, String> {
        let mut join_keys: FxHashMap<String, String> = FxHashMap::default();

        // First check clauses for on conditions
        for clause in clauses {
            if let Some(ref on_expr) = clause.on {
                if let Some((source, field)) = self.extract_field_from_expr(on_expr, &clause.source)
                {
                    join_keys.insert(source, field);
                }
            }
        }

        // Then check operations for StreamOp::On
        for op in ops {
            if let StreamOp::On(expr) = op {
                // Parse expressions like: EMA12.symbol == EMA26.symbol
                // or: A.key == B.key and B.key == C.key
                self.extract_join_keys_from_expr(expr, &mut join_keys);
            }
        }

        // Normalize join key source names to match clause source names.
        // The .on() expression may use event type names (e.g., "Transaction") while
        // the clause sources use stream names (e.g., "Transactions").
        let clause_sources: Vec<String> = clauses.iter().map(|c| c.source.clone()).collect();
        let mut normalized_keys: FxHashMap<String, String> = FxHashMap::default();
        for (src, field) in &join_keys {
            if clause_sources.contains(src) {
                // Already matches a clause source
                normalized_keys.insert(src.clone(), field.clone());
            } else {
                // Try to find a clause source whose underlying event type matches
                let mut found = false;
                for clause in clauses {
                    if let Some(stream_def) = self.streams.get(&clause.source) {
                        let matches = match &stream_def.source {
                            RuntimeSource::EventType(et) => et == src,
                            RuntimeSource::Stream(s) => s == src,
                            _ => false,
                        };
                        if matches {
                            normalized_keys.insert(clause.source.clone(), field.clone());
                            found = true;
                            break;
                        }
                    }
                }
                if !found {
                    normalized_keys.insert(src.clone(), field.clone());
                }
            }
        }

        // If no join keys found, use "symbol" as default (common join key)
        if normalized_keys.is_empty() {
            for clause in clauses {
                normalized_keys.insert(clause.source.clone(), "symbol".to_string());
            }
        }

        normalized_keys
    }

    /// Extract join keys from an expression (e.g., EMA12.symbol == EMA26.symbol)
    fn extract_join_keys_from_expr(
        &self,
        expr: &varpulis_core::ast::Expr,
        keys: &mut FxHashMap<String, String>,
    ) {
        use varpulis_core::ast::{BinOp, Expr};

        if let Expr::Binary { op, left, right } = expr {
            match op {
                BinOp::Eq => {
                    // Extract source.field from both sides
                    if let (Some((src1, field1)), Some((src2, field2))) = (
                        self.extract_source_field(left),
                        self.extract_source_field(right),
                    ) {
                        keys.insert(src1, field1);
                        keys.insert(src2, field2);
                    }
                }
                BinOp::And => {
                    // Recursively process both sides for compound conditions
                    self.extract_join_keys_from_expr(left, keys);
                    self.extract_join_keys_from_expr(right, keys);
                }
                _ => {}
            }
        }
    }

    /// Extract source name and field name from an expression like EMA12.symbol
    fn extract_source_field(
        &self,
        expr_node: &varpulis_core::ast::Expr,
    ) -> Option<(String, String)> {
        use varpulis_core::ast::Expr;

        match expr_node {
            Expr::Member { expr, member } => {
                if let Expr::Ident(source) = expr.as_ref() {
                    return Some((source.clone(), member.clone()));
                }
            }
            Expr::Ident(name) => {
                // Simple identifier - might be just a field name
                // Return as field only, source will be inferred
                return Some((String::new(), name.clone()));
            }
            _ => {}
        }
        None
    }

    /// Extract a field from an expression for a specific source
    fn extract_field_from_expr(
        &self,
        expr: &varpulis_core::ast::Expr,
        source: &str,
    ) -> Option<(String, String)> {
        use varpulis_core::ast::{BinOp, Expr};

        if let Expr::Binary {
            op: BinOp::Eq,
            left,
            right,
        } = expr
        {
            // Check left side
            if let Some((src, field)) = self.extract_source_field(left) {
                if src == source || src.is_empty() {
                    return Some((source.to_string(), field));
                }
            }
            // Check right side
            if let Some((src, field)) = self.extract_source_field(right) {
                if src == source || src.is_empty() {
                    return Some((source.to_string(), field));
                }
            }
        }
        None
    }

    /// The size of a join's time window, which is how long it keeps each
    /// side's events. `None` without a `.window(<duration>)`: a join reads
    /// no count, slide or session gap.
    pub(super) fn extract_window_duration(&self, ops: &[StreamOp]) -> Option<Duration> {
        let window = ops.iter().find_map(|op| match op {
            StreamOp::Window(args) => Some(args),
            _ => None,
        })?;
        match (&window.duration, &window.sliding, &window.session_gap) {
            (varpulis_core::ast::Expr::Duration(ns), None, None) => {
                Some(Duration::nanoseconds(*ns as i64))
            }
            _ => None,
        }
    }
}

/// Build an `Expr` from a `ConfigValue::Concat` parts list.
///
/// Converts `["prefix-", field, "-suffix"]` into nested
/// `Expr::Binary { op: Add, left, right }` tree (left-associative).
fn build_concat_expr(parts: &[varpulis_core::ast::ConfigValue]) -> Expr {
    let mut iter = parts.iter().map(|p| match p {
        varpulis_core::ast::ConfigValue::Str(s) => Expr::Str(s.clone()),
        varpulis_core::ast::ConfigValue::Ident(f) => Expr::Ident(f.clone()),
        _ => Expr::Str(String::new()),
    });
    let first = iter.next().unwrap_or(Expr::Str(String::new()));
    iter.fold(first, |acc, part| Expr::Binary {
        op: varpulis_core::ast::BinOp::Add,
        left: Box::new(acc),
        right: Box::new(part),
    })
}

/// How a stream's SASE `.within()` bounds are measured.
///
/// Event time is the default: `.within(1h)` means "an hour of the events", not
/// "an hour of the reader's wall clock". Anything else makes every temporal
/// bound a function of replay speed, which is the wrong answer for the one
/// workflow -- replaying a log -- that the bounds exist for.
///
/// `VARPULIS_SASE_TIME=processing` restores the pre-fix wall-clock behaviour for
/// a deployment that depended on it.
#[derive(Debug, Clone, Copy)]
pub(super) struct SaseTimeSemantics {
    /// Set by the kill switch: measure WITHIN against arrival time instead.
    processing_time: bool,
    /// Out-of-orderness tolerance declared by `.watermark(out_of_order: ...)`.
    /// Holds the watermark back so a run stays alive long enough for a
    /// late-but-in-window event to complete it.
    max_out_of_orderness: std::time::Duration,
}

impl SaseTimeSemantics {
    /// Read the stream's operators (and the kill switch) to decide.
    fn resolve(ops: &[StreamOp]) -> Self {
        let processing_time = matches!(
            std::env::var("VARPULIS_SASE_TIME").as_deref(),
            Ok("processing")
        );

        let max_out_of_orderness = ops
            .iter()
            .find_map(|op| match op {
                StreamOp::Watermark(args) => {
                    args.iter()
                        .find_map(|arg| match (arg.name.as_str(), &arg.value) {
                            ("out_of_order", Expr::Duration(ns)) => {
                                Some(std::time::Duration::from_nanos(*ns))
                            }
                            _ => None,
                        })
                }
                _ => None,
            })
            .unwrap_or(std::time::Duration::ZERO);

        Self {
            processing_time,
            max_out_of_orderness,
        }
    }

    /// Configure a freshly-built engine.
    fn apply(self, engine: SaseEngine) -> SaseEngine {
        if self.processing_time {
            warn!(
                "VARPULIS_SASE_TIME=processing: .within() bounds are measured against \
                 wall-clock arrival time, not event timestamps"
            );
            return engine.with_processing_time();
        }
        let engine = engine.with_event_time();
        if self.max_out_of_orderness.is_zero() {
            engine
        } else {
            engine.with_max_out_of_orderness(self.max_out_of_orderness)
        }
    }
}

/// Refuse a closure that ends the pattern and that nothing ends: no
/// `within`, not a trend, and under `.strict()` no event it refuses (the
/// validator's E045). Under `.longest()` or `.subsets()` the stream would
/// never emit; under `.each()` its runs would never close.
fn refuse_never_ending(engine: &SaseEngine) -> Result<(), super::error::EngineError> {
    if engine.closure_never_ends() {
        return Err(super::error::EngineError::Compilation(
            "a closure that ends the pattern, with no `.within()`: nothing ends it, so under \
             `.longest()` or `.subsets()` the stream never emits, and under `.each()` its runs \
             never close. Add `.within(...)`"
                .to_string(),
        ));
    }
    Ok(())
}

/// Apply user-specified SASE+ selection and emission modes to a freshly-built
/// engine. AST-level enums are mapped to runtime-level enums.
fn apply_sase_modes(
    mut engine: SaseEngine,
    selection: Option<varpulis_core::ast::SelectionMode>,
    emission: Option<varpulis_core::ast::EmissionMode>,
) -> SaseEngine {
    if let Some(s) = selection {
        let runtime_strategy = match s {
            varpulis_core::ast::SelectionMode::Strict => {
                crate::sase::SelectionStrategy::StrictContiguous
            }
            varpulis_core::ast::SelectionMode::Stnm => {
                crate::sase::SelectionStrategy::SkipTillNextMatch
            }
            varpulis_core::ast::SelectionMode::Stam => {
                crate::sase::SelectionStrategy::SkipTillAnyMatch
            }
        };
        engine = engine.with_strategy(runtime_strategy);
    }
    if let Some(e) = emission {
        let runtime_mode = match e {
            varpulis_core::ast::EmissionMode::Each => crate::sase::EmissionMode::Each,
            varpulis_core::ast::EmissionMode::Longest => crate::sase::EmissionMode::Longest,
            varpulis_core::ast::EmissionMode::Subsets => crate::sase::EmissionMode::Subsets,
        };
        engine = engine.with_emission_mode(runtime_mode);
    }
    engine
}

pub(super) const fn stream_op_name(op: &StreamOp) -> &'static str {
    match op {
        StreamOp::Where(_) => ".where()",
        StreamOp::Select(_) => ".select()",
        StreamOp::Window(_) => ".window()",
        StreamOp::Aggregate(_) => ".aggregate()",
        StreamOp::Having(_) => ".having()",
        StreamOp::PartitionBy(_) => ".partition_by()",
        StreamOp::OrderBy(_) => ".order_by()",
        StreamOp::Limit(_) => ".limit()",
        StreamOp::Distinct(_) => ".distinct()",
        StreamOp::Map(_) => ".map()",
        StreamOp::Filter(_) => ".filter()",
        StreamOp::Tap(_) => ".tap()",
        StreamOp::Print(_) => ".print()",
        StreamOp::Log(_) => ".log()",
        StreamOp::Emit { .. } => ".emit()",
        StreamOp::To { .. } => ".to()",
        StreamOp::ToExpr(_) => ".to()",
        StreamOp::Pattern(_) => ".pattern()",
        StreamOp::Concurrent(_) => ".concurrent()",
        StreamOp::Process(_) => ".process()",
        StreamOp::OnError(_) => ".on_error()",
        StreamOp::Collect => ".collect()",
        StreamOp::On(_) => ".on()",
        StreamOp::FollowedBy(_) => "-> (followed_by)",
        StreamOp::Within(_) => ".within()",
        StreamOp::Not(_) => ".not()",
        StreamOp::Fork(_) => ".fork()",
        StreamOp::Any(_) => ".any()",
        StreamOp::All => ".all()",
        StreamOp::First => ".first()",
        StreamOp::Context(_) => ".context()",
        StreamOp::Watermark(_) => ".watermark()",
        StreamOp::AllowedLateness(_) => ".allowed_lateness()",
        StreamOp::TrendAggregate(_) => ".trend_aggregate()",
        StreamOp::Score(_) => ".score()",
        StreamOp::Forecast(_) => ".forecast()",
        StreamOp::Enrich(_) => ".enrich()",
        StreamOp::Alert(_) => ".alert()",
        StreamOp::SelectionMode(_) => ".selection_mode()",
        StreamOp::EmissionMode(_) => ".emission_mode()",
    }
}

/// Extract the common field name from a cross-alias equality expression.
/// For `a.id == b.id`, returns `Some("id")`.
/// Handles both `Binary { Eq, Member, Member }` and `And` combinations.
pub(super) fn extract_equality_join_key(expr: &varpulis_core::ast::Expr) -> Option<String> {
    use varpulis_core::ast::{BinOp, Expr};
    match expr {
        Expr::Binary {
            op: BinOp::Eq,
            left,
            right,
        } => {
            // Check for Member { Ident(alias_a), field } == Member { Ident(alias_b), field }
            if let (
                Expr::Member {
                    expr: left_expr,
                    member: left_field,
                },
                Expr::Member {
                    expr: right_expr,
                    member: right_field,
                },
            ) = (left.as_ref(), right.as_ref())
            {
                if left_field == right_field {
                    // Ensure they're different aliases (cross-alias join)
                    if let (Expr::Ident(left_alias), Expr::Ident(right_alias)) =
                        (left_expr.as_ref(), right_expr.as_ref())
                    {
                        if left_alias != right_alias {
                            return Some(left_field.clone());
                        }
                    }
                }
            }
            None
        }
        Expr::Binary {
            op: BinOp::And,
            left,
            right,
        } => {
            // Try left side first, then right
            extract_equality_join_key(left).or_else(|| extract_equality_join_key(right))
        }
        _ => None,
    }
}

// =============================================================================
// Topic-routing compilation tests
// =============================================================================
//
// Verify that the compiler maps `topic:` param variants to the correct
// `TopicSpec` enum values in the resulting `RuntimeOp::To(ToConfig)`.

#[cfg(test)]
mod topic_routing_tests {
    use varpulis_core::ast::{BinOp, Expr};

    use super::super::types::{RuntimeOp, TopicSpec};
    use crate::engine::Engine;

    #[test]
    fn static_topic_produces_static_spec() {
        let source = r#"
            connector Broker = kafka(brokers: "localhost:9092")
            stream Out = Input.to(Broker, topic: "events")
        "#;
        let mut engine = Engine::builder().build();
        let program = varpulis_parser::parse(source).expect("parse");
        engine.load(&program).expect("load");
        let stream = engine.streams.values().next().expect("stream");
        let to_config = stream
            .operations
            .iter()
            .find_map(|op| {
                if let RuntimeOp::To(c) = op {
                    Some(c)
                } else {
                    None
                }
            })
            .expect("To op");

        assert!(matches!(&to_config.topic, Some(TopicSpec::Static(s)) if s == "events"));
        assert_eq!(to_config.sink_key, "Broker::events");
        assert_eq!(to_config.connector_name, "Broker");
    }

    #[test]
    fn ident_topic_produces_dynamic_spec() {
        let source = r#"
            connector Broker = kafka(brokers: "localhost:9092")
            stream Out = Input.to(Broker, topic: category)
        "#;
        let mut engine = Engine::builder().build();
        let program = varpulis_parser::parse(source).expect("parse");
        engine.load(&program).expect("load");
        let stream = engine.streams.values().next().expect("stream");
        let to_config = stream
            .operations
            .iter()
            .find_map(|op| {
                if let RuntimeOp::To(c) = op {
                    Some(c)
                } else {
                    None
                }
            })
            .expect("To op");

        match &to_config.topic {
            Some(TopicSpec::Dynamic(Expr::Ident(field))) => {
                assert_eq!(field, "category");
            }
            other => panic!("Expected Dynamic(Ident), got {:?}", other.is_some()),
        }
        assert_eq!(to_config.sink_key, "Broker");
    }

    #[test]
    fn concat_topic_produces_dynamic_spec() {
        let source = r#"
            connector Broker = kafka(brokers: "localhost:9092")
            stream Out = Input.to(Broker, topic: "events-" + region)
        "#;
        let mut engine = Engine::builder().build();
        let program = varpulis_parser::parse(source).expect("parse");
        engine.load(&program).expect("load");
        let stream = engine.streams.values().next().expect("stream");
        let to_config = stream
            .operations
            .iter()
            .find_map(|op| {
                if let RuntimeOp::To(c) = op {
                    Some(c)
                } else {
                    None
                }
            })
            .expect("To op");

        match &to_config.topic {
            Some(TopicSpec::Dynamic(Expr::Binary { op, left, right })) => {
                assert!(matches!(op, BinOp::Add));
                assert!(matches!(left.as_ref(), Expr::Str(s) if s == "events-"));
                assert!(matches!(right.as_ref(), Expr::Ident(s) if s == "region"));
            }
            other => panic!("Expected Dynamic(Binary), got {:?}", other.is_some()),
        }
        assert_eq!(to_config.sink_key, "Broker");
    }

    #[test]
    fn concat_three_parts_produces_nested_binary() {
        let source = r#"
            connector Broker = kafka(brokers: "localhost:9092")
            stream Out = Input.to(Broker, topic: "tenant." + tenant_id + ".events")
        "#;
        let mut engine = Engine::builder().build();
        let program = varpulis_parser::parse(source).expect("parse");
        engine.load(&program).expect("load");
        let stream = engine.streams.values().next().expect("stream");
        let to_config = stream
            .operations
            .iter()
            .find_map(|op| {
                if let RuntimeOp::To(c) = op {
                    Some(c)
                } else {
                    None
                }
            })
            .expect("To op");

        // Should be: ("tenant." + tenant_id) + ".events"  -- left-associative
        match &to_config.topic {
            Some(TopicSpec::Dynamic(Expr::Binary { op, left, right })) => {
                assert!(matches!(op, BinOp::Add));
                assert!(matches!(right.as_ref(), Expr::Str(s) if s == ".events"));
                match left.as_ref() {
                    Expr::Binary {
                        op: inner_op,
                        left: inner_l,
                        right: inner_r,
                    } => {
                        assert!(matches!(inner_op, BinOp::Add));
                        assert!(matches!(inner_l.as_ref(), Expr::Str(s) if s == "tenant."));
                        assert!(matches!(inner_r.as_ref(), Expr::Ident(s) if s == "tenant_id"));
                    }
                    other => panic!("Expected nested Binary, got {:?}", other),
                }
            }
            other => panic!("Expected Dynamic(Binary), got {:?}", other.is_some()),
        }
    }

    #[test]
    fn no_topic_param_produces_none() {
        let source = r"
            connector out = console()
            stream Out = Input.to(out)
        ";
        let mut engine = Engine::builder().build();
        let program = varpulis_parser::parse(source).expect("parse");
        engine.load(&program).expect("load");
        let stream = engine.streams.values().next().expect("stream");
        let to_config = stream
            .operations
            .iter()
            .find_map(|op| {
                if let RuntimeOp::To(c) = op {
                    Some(c)
                } else {
                    None
                }
            })
            .expect("To op");

        assert!(to_config.topic.is_none());
        assert_eq!(to_config.connector_name, "out");
    }

    #[test]
    fn extra_params_preserved_alongside_topic() {
        let source = r#"
            connector Broker = kafka(brokers: "localhost:9092")
            stream Out = Input.to(Broker, topic: category, client_id: "myapp")
        "#;
        let mut engine = Engine::builder().build();
        let program = varpulis_parser::parse(source).expect("parse");
        engine.load(&program).expect("load");
        let stream = engine.streams.values().next().expect("stream");
        let to_config = stream
            .operations
            .iter()
            .find_map(|op| {
                if let RuntimeOp::To(c) = op {
                    Some(c)
                } else {
                    None
                }
            })
            .expect("To op");

        assert!(matches!(&to_config.topic, Some(TopicSpec::Dynamic(_))));
        assert_eq!(
            to_config.extra_params.get("client_id"),
            Some(&"myapp".to_string())
        );
    }
}
