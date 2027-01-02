//! # varpulis-engine
//!
//! The Varpulis complex-event-processing engine as a library for a process
//! that has **no async runtime**: no tokio, no broker client, no HTTP server.
//! You compile a VPL program, you feed it events, you get emits back, and you
//! decide where they go. Everything that reads or writes a network is the
//! host's, which is the point: the host already has its bus.
//!
//! This is the seam Vejas ADR-0031 attaches to. A `detect` unit there is a
//! [`Program`] driven from a supervisor thread: events come off a durable
//! consumer, go through [`Program::feed`], and every [`Emit`] is published on
//! the subject its `.to()` binding names before the input is acknowledged.
//!
//! ```no_run
//! use varpulis_engine::Program;
//!
//! let mut program = Program::compile(r#"
//!     event Order:
//!         id: str
//!         total: float
//!
//!     stream Large = Order
//!         .where(total > 250.0)
//!         .emit(order: id, total: total)
//! "#).unwrap();
//!
//! let emits = program.feed_json("Order", br#"{"id": "SO#1", "total": 347.0}"#).unwrap();
//! assert_eq!(emits.len(), 1);
//! assert_eq!(emits[0].stream, "Large");
//! ```
//!
//! ## What the engine does and does not do here
//!
//! - **Time is event time.** A payload's `@timestamp` (RFC 3339), else its
//!   `timestamp` (epoch milliseconds, or RFC 3339), else its `ts` (epoch
//!   milliseconds), is the event's time, as
//!   [`varpulis_core::decode::EventDecoder`] reads it; none of them means
//!   "now". Every `.within()` and window is evaluated against it, so replaying
//!   the same events yields the same emits. A host that knows a time for a
//!   payload, such as when its log wrote it, gives it with
//!   [`Program::feed_json_with_time`]: the time of a payload whose fields
//!   give none, or the time whatever they hold ([`TimeHint`]).
//! - **A live host says when each event came.** [`Program::feed_json_at`] and
//!   [`Program::feed_at`] take the arrival of an event: when the bus stored it,
//!   say. An event with no time takes it, and none is read at a later time,
//!   whatever clock stamped it. With [`Program::set_idle_grace`], a type that
//!   has gone silent holds back nothing past the grace. Silence is counted on
//!   the arrivals, up to that of the event at hand, or to the time
//!   [`Program::tick_at`] tells while nothing comes: a backlog read at once, and
//!   a program stopped and restored, give what the live run gives.
//! - **`connector`, `.from()` and `.to()` are declarations, not
//!   connections.** They are reported through [`Program::connectors`],
//!   [`Program::sources`] and [`Program::sinks`] for the host to honour, and
//!   each [`Emit`] says which `.to()` it goes by. Nothing in this crate opens
//!   a socket.
//! - **Timers run on the host's clock, if the host asks.** A `timer()`
//!   source has no thread, so a program with one compiles only through
//!   [`Program::compile_with`] and a [`CompileOptions::timer_clock`]: with
//!   [`TimerClock::Host`], [`Program::next_deadline`] says when a timer is
//!   next due and [`Program::fire_due`] fires what is due at the time the
//!   host gives; with [`TimerClock::EventTime`], the events fed move the
//!   timers' clock too. A clock that jumps several periods fires a timer
//!   once, not once per period missed. [`Program::compile`] refuses a
//!   `timer()` (E102), since nothing would fire it.
//! - **State lives in the [`Program`].** Windows, sequences and aggregates are
//!   in memory. [`Program::snapshot`] hands them to the host as bytes and
//!   [`Program::restore`] takes them back; when to take one, where to keep
//!   it and which position in the input it stands for is the host's
//!   contract, not this crate's.
//!
//! ## The guarantee this crate makes
//!
//! `cargo tree -p varpulis-engine` names no `tokio`, `reqwest`, `axum`,
//! `async-nats`, `rdkafka` or `arrow`. `scripts/check-engine-deps.py` asserts
//! it on every pull request, because a dependency that pulls one of them in
//! would compile without a word and undo the reason this crate exists.

#![forbid(unsafe_code)]

mod timers;

pub use chrono::{DateTime, Utc};
pub use timers::TimerClock;
pub use varpulis_core::decode::EventDecoder;
use varpulis_core::event_time::EventTime;
pub use varpulis_core::event_time::{TimeHint, TimeTaken};
use varpulis_core::validate::support::{check_engine_support, EngineSupport};
pub use varpulis_core::{Event, Value};
use varpulis_runtime::engine::graph::program_to_graph;
pub use varpulis_runtime::engine::graph::{GraphEdge, GraphNode, PipelineGraph};
pub use varpulis_runtime::engine::trace::TraceEntry;
use varpulis_runtime::engine::Output;
use varpulis_runtime::event_file::{other_event_type, WindowsTypes, NO_EVENT_TYPE_ERROR};
use varpulis_runtime::Engine;
pub use varpulis_runtime::{
    EngineError, EvalBudget, LossCounters, SinkBinding, SourceBinding, Waiting,
};

/// What can go wrong between a VPL string and an emit.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The VPL did not parse.
    #[error("VPL does not parse: {0}")]
    Parse(String),
    /// The VPL parsed but the semantic validator found errors: one line per
    /// diagnostic, `line:col: error[CODE] message`, with its hint.
    #[error("{0}")]
    Invalid(String),
    /// The program parsed but the engine refused to load it, or failed while
    /// processing.
    #[error("engine: {0}")]
    Engine(#[from] EngineError),
    /// A JSON payload could not become an event.
    #[error("event: {0}")]
    Event(String),
    /// A snapshot could not be taken or put back.
    #[error("snapshot: {0}")]
    Snapshot(String),
    /// A time the program cannot be moved to, by [`Program::fire_due`],
    /// [`Program::tick_at`] or the arrival of an event ([`Program::feed_at`]):
    /// outside what nanoseconds since the epoch hold in an `i64` (years 1677 to
    /// 2262).
    #[error("time: {0}")]
    Time(String),
}

/// How [`Program::compile_with`] loads a program.
///
/// ```
/// use varpulis_engine::{CompileOptions, Program, TimerClock};
///
/// let options = CompileOptions::new().timer_clock(TimerClock::Host);
/// let program = Program::compile_with("stream Beat = timer(5s)\n", &options).unwrap();
/// assert_eq!(program.timer_clock(), Some(TimerClock::Host));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct CompileOptions {
    /// What drives the program's `timer()` sources. `None`, the default,
    /// refuses a program with a timer (E102): nothing would fire it.
    pub timer_clock: Option<TimerClock>,
    /// What each evaluation of the program's expressions may spend, the
    /// initial values of its top-level variables included:
    /// [`EvalBudget::DEFAULT`] unless set.
    pub eval_budget: EvalBudget,
    /// What each input event may spend across the evaluations it causes:
    /// [`EvalBudget::EVENT_DEFAULT`] unless set.
    pub event_budget: EvalBudget,
}

impl Default for CompileOptions {
    fn default() -> Self {
        Self {
            timer_clock: None,
            eval_budget: EvalBudget::DEFAULT,
            event_budget: EvalBudget::EVENT_DEFAULT,
        }
    }
}

impl CompileOptions {
    /// The defaults: no timer clock, [`EvalBudget::DEFAULT`] for each
    /// evaluation and [`EvalBudget::EVENT_DEFAULT`] for each input event.
    pub fn new() -> Self {
        Self::default()
    }

    /// Let the program's `timer()` sources run, driven by `clock`. The host
    /// then calls [`Program::fire_due`] (and, under [`TimerClock::EventTime`],
    /// the events it feeds move the timers too).
    pub fn timer_clock(mut self, clock: TimerClock) -> Self {
        self.timer_clock = Some(clock);
        self
    }

    /// Evaluate the program's expressions under `budget` (see
    /// [`Program::set_eval_budget`]). A top-level variable whose initial
    /// value goes past it refuses the program.
    pub fn eval_budget(mut self, budget: EvalBudget) -> Self {
        self.eval_budget = budget;
        self
    }

    /// Handle each input event under `budget` (see
    /// [`Program::set_event_budget`]).
    pub fn event_budget(mut self, budget: EvalBudget) -> Self {
        self.event_budget = budget;
        self
    }
}

/// A compiled VPL program with its running state.
///
/// One `Program` is one unit of detection: feed it events in order, publish
/// what comes out. It is `Send`, so a host may move it into the thread that
/// owns its input.
pub struct Program {
    engine: Engine,
    streams: Vec<String>,
    /// See [`Program::event_types`].
    event_types: Vec<String>,
    /// How its streams read the events of Windows, for a payload with no type.
    windows: WindowsTypes,
    connectors: Vec<Connector>,
    sources: Vec<SourceBinding>,
    sinks: Vec<SinkBinding>,
    source_text: String,
    /// One decoder per program: its field-name cache makes a steady stream
    /// (the same schema on every payload) decode with no key allocations.
    decoder: EventDecoder,
    /// What [`Program::losses`] reports is counted since this `Program` was
    /// built, across restores: on [`Program::restore`] a pattern's counters
    /// take the snapshot's values, so what was counted before is carried
    /// here and the engine's value at the restore is the new base.
    losses_carried: LossCounters,
    losses_base: LossCounters,
    /// Events whose time fields held no time in an accepted form, given the
    /// host's fallback time ([`LossCounters::times_unreadable_replaced`]).
    times_unreadable_replaced: u64,
    /// The `timer()` sources and their schedules.
    timers: timers::Timers,
    /// What [`CompileOptions::timer_clock`] said.
    timer_clock: Option<TimerClock>,
    /// The validator's warnings, formatted (see [`Program::warnings`]).
    warnings: Vec<String>,
}

impl std::fmt::Debug for Program {
    /// Each source as its event type, its connector and its topic, and each
    /// sink as its stream, its connector and its topic. No other parameter
    /// the program writes is there, nor its connectors: one can be a
    /// credential.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sources = self.sources.iter();
        let sources = sources.map(|s| (&s.event_type, &s.connector_name, &s.topic_override));
        let sinks = self.sinks.iter();
        let sinks = sinks.map(|s| (&s.stream, &s.connector_name, &s.topic));
        f.debug_struct("Program")
            .field("sources", &sources.collect::<Vec<_>>())
            .field("sinks", &sinks.collect::<Vec<_>>())
            .field("vpl_bytes", &self.source_text.len())
            .finish_non_exhaustive()
    }
}

/// A connector the program declares, as
/// `connector Bus = nats(url: "nats://localhost:4222")` does.
///
/// Its `Debug` writes its parameters, and a credential among them
/// ([`Program::connectors`]).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Connector {
    /// The name a `.from()` or a `.to()` gives it by
    /// ([`SourceBinding::connector_name`], [`SinkBinding::connector_name`]).
    pub name: String,
    /// Its type, as the program writes it: `nats`, `kafka`, `http`.
    pub connector_type: String,
    /// Its parameters with their values, in the order written: a string, an
    /// integer, a float, a boolean or a duration as such, a list as a
    /// [`Value::Array`], a map as a [`Value::Map`]. A bare name the program
    /// declares as a constant is that constant's value, and the path to an
    /// entry of one (`BROKERS.eu`) that entry's, in a list and in a map too;
    /// any other name (`acks: all`) is its own text.
    pub params: Vec<(String, Value)>,
}

/// One event the program gives its host, with where the program said it goes.
///
/// A stream gives the host an event for each of its `.to()`s, taken where
/// that `.to()` stands: before what a later `.where()`, `.select()` or
/// `.emit()` does to it. Its results come once: by its last `.to()` when no
/// operator after it changes them, and with no `sink` when the stream has no
/// `.to()` but an `.emit()` or a `.process()`, or when operators go on after
/// its last `.to()` (`.to(Bus).where(x > 5)` gives `Bus` every event, and
/// what passes the `.where()` with no `sink`). An event a `.to()` takes comes
/// before what the operators after it make of it.
#[derive(Debug, Clone)]
pub struct Emit {
    /// The stream that gives it.
    pub stream: String,
    /// The `.to()` it goes by, with the topic of this event: the one the
    /// `.to()` names or computes for it, else the one its connector declares.
    /// `None` when it goes by none: a result the host may log, forward, or
    /// drop.
    ///
    /// An event whose computed topic has no value is not given by that
    /// `.to()`, and counts in [`LossCounters::outputs_without_topic`].
    pub sink: Option<SinkBinding>,
    /// The event itself. Its `event_type` is the stream name, the type the
    /// stream's `.emit as T` names, or, for an event a function's `emit`
    /// makes in the stream's `.process()`, the type that `emit` names,
    /// whatever `event_type` field it carries: the type streams read it by.
    pub event: Event,
}

impl Emit {
    /// The payload to publish for this event:
    /// `{"event_type": ..., "timestamp": ..., <fields>...}`, each key once.
    /// Its `event_type` is the `event_type` field the emit names, when it
    /// names one, and the event's type otherwise.
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.to_payload()).unwrap_or(serde_json::Value::Null)
    }

    /// The same payload as [`Emit::to_json`], as the bytes to publish: one
    /// serialisation, no intermediate tree. A host on a hot path wants this
    /// one.
    pub fn to_payload(&self) -> Vec<u8> {
        self.event.to_sink_payload()
    }
}

impl Program {
    /// Parse, validate and load a VPL program.
    ///
    /// Everything that can be rejected is rejected here — syntax, unknown
    /// event types, a `.filter()` the engine refuses, an argument the engine
    /// cannot read at load such as `.within(5)` — with the message
    /// `varpulis check` gives, since [`Program::check`] is this same call.
    ///
    /// So is every construct the language has and this engine does not run:
    /// `import`, `context`, `.enrich()` and `.alert(webhook: ...)` are
    /// refused with codes E100, E101, E103 and E104 rather than loaded and
    /// skipped, or failed on each event, and so is a `timer()` (E102):
    /// without a clock to drive it, it would never fire.
    /// [`Program::compile_with`] takes one.
    pub fn compile(vpl: &str) -> Result<Self, Error> {
        Self::compile_with(vpl, &CompileOptions::default())
    }

    /// [`Program::compile`], with `options`.
    ///
    /// With a [`CompileOptions::timer_clock`], a `timer()` is run (see
    /// [`Program::fire_due`]); one whose period or initial delay is not a
    /// duration literal, or whose period is zero, is still refused (E102).
    pub fn compile_with(vpl: &str, options: &CompileOptions) -> Result<Self, Error> {
        let program = parse(vpl)?;
        let support = if options.timer_clock.is_some() {
            EngineSupport::WITH_TIMERS
        } else {
            EngineSupport::WITHOUT_TIMER_CLOCK
        };
        let validation = varpulis_core::validate::validate(vpl, &program);
        let unsupported = check_engine_support(&program, support);
        if validation.has_errors() {
            // What the validator refuses, the engine would run otherwise
            // than written, or not at all: refused, with what it says (its
            // warnings too) and what this engine does not run.
            let refused = varpulis_core::validate::ValidationResult {
                diagnostics: validation
                    .diagnostics
                    .iter()
                    .chain(&unsupported.diagnostics)
                    .cloned()
                    .collect(),
            };
            return Err(Error::Invalid(refused.format(vpl).trim_end().to_string()));
        }
        let mut engine = Engine::new_sync();
        engine.set_eval_budget(options.eval_budget);
        engine.set_event_budget(options.event_budget);
        if unsupported.has_errors() {
            // A program refused for a construct is also reported for
            // anything else wrong with it.
            let mut msg = unsupported.format(vpl).trim_end().to_string();
            if let Some(e) = engine.error_beside(&program) {
                msg.push_str(&format!("\nerror: {e}"));
            }
            return Err(Error::Invalid(msg));
        }
        engine.load(&program)?;
        let warnings = validation.format(vpl).lines().map(str::to_string).collect();
        let streams = program.statements.iter().filter_map(stream_name).collect();
        let connectors = program.statements.iter().filter_map(declared).collect();
        let event_types = engine.types_from_outside();
        let windows = WindowsTypes::of(engine.types_read(), &event_types);
        let sources = engine.source_bindings().to_vec();
        let sinks = engine.sink_bindings();
        let timers =
            timers::Timers::new(engine.get_timers(), options.timer_clock.unwrap_or_default());
        if timers.follows_events() {
            engine.timers_go_by_events();
        }
        Ok(Self {
            engine,
            streams,
            event_types,
            windows,
            connectors,
            sources,
            sinks,
            source_text: vpl.to_string(),
            decoder: EventDecoder::new(),
            losses_carried: LossCounters::default(),
            losses_base: LossCounters::default(),
            times_unreadable_replaced: 0,
            timers,
            timer_clock: options.timer_clock,
            warnings,
        })
    }

    /// The validator's warnings on this program, formatted as
    /// [`Program::check_with_warnings`] gives them: what loads and runs, and
    /// likely not as meant (a stream whose results go nowhere, an unbounded
    /// closure).
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// [`Program::compile`] without keeping the result. Same verdict.
    pub fn check(vpl: &str) -> Result<(), Error> {
        Self::check_with_warnings(vpl).map(|_| ())
    }

    /// [`Program::check_with_warnings`] for a program to be compiled with
    /// `options`: the verdict of [`Program::compile_with`].
    pub fn check_with(vpl: &str, options: &CompileOptions) -> Result<Vec<String>, Error> {
        Self::compile_with(vpl, options).map(|program| program.warnings)
    }

    /// [`Program::check`], returning the validator's warnings as formatted
    /// lines (`line:col: warning[CODE] message`, then its hint).
    ///
    /// A check is the parse, the semantic validator (unknown event types when
    /// the program declares its events, unbounded closures, regular
    /// expressions that do not compile, ...) and a load into the engine:
    /// [`Program::compile`], whose verdict and message it gives.
    pub fn check_with_warnings(vpl: &str) -> Result<Vec<String>, Error> {
        Self::check_with(vpl, &CompileOptions::default())
    }

    /// The streams the program declares, in the order written.
    pub fn streams(&self) -> &[String] {
        &self.streams
    }

    /// The event types the program reads and does not make, in the order its
    /// streams read them: what a host has to feed it.
    ///
    /// The names of its streams are not there, nor the types that one of them
    /// makes (`.emit as`) or a timer. An event that a host feeds under such a
    /// type is read all the same.
    ///
    /// ```
    /// use varpulis_engine::Program;
    ///
    /// let program = Program::compile(
    ///     "stream Failed = WindowsSecurity .where(EventID == 4625)\n\
    ///      stream Then = Failed as f -> SysmonProcessCreate as p .within(1h)\n    .emit(image: p.Image)\n",
    /// )
    /// .unwrap();
    /// assert_eq!(program.event_types(), ["WindowsSecurity", "SysmonProcessCreate"]);
    /// ```
    pub fn event_types(&self) -> &[String] {
        &self.event_types
    }

    /// The types its streams read, those that the program makes too: what the
    /// reader of an event file is told
    /// ([`varpulis_runtime::StreamingEventReader::for_types`]).
    #[doc(hidden)]
    pub fn types_read(&self) -> &[String] {
        self.engine.types_read()
    }

    /// Whether a stream reads events of this type, one that the program also
    /// makes included.
    #[doc(hidden)]
    pub fn reads_type(&self, event_type: &str) -> bool {
        self.engine.reads_type(event_type)
    }

    /// The program as a graph, for a host that draws it: a node for the
    /// source and for each operator of each stream, in the order written, and
    /// an edge from each to the one after it. The parameters of a `.from()`
    /// and a `.to()` are there by name, and the topic alone with its value:
    /// what is secret in them is not drawn.
    pub fn graph(&self) -> Result<PipelineGraph, Error> {
        parse(&self.source_text).map(|program| program_to_graph(&program))
    }

    /// The connectors the program declares, in the order written: the
    /// addresses and the settings the host opens its connections with, as it
    /// decides.
    ///
    /// **They can hold a credential**: a password or a token written in the
    /// program is given like any other parameter. A host does not log them.
    pub fn connectors(&self) -> &[Connector] {
        &self.connectors
    }

    /// The `.from()` bindings, in the order written: what the host must
    /// subscribe to, and the event type each subject's payloads are decoded
    /// as.
    pub fn sources(&self) -> &[SourceBinding] {
        &self.sources
    }

    /// The `.to()` bindings, in the order written: where the host publishes
    /// what the program gives it. Each [`Emit`] holds its own.
    pub fn sinks(&self) -> &[SinkBinding] {
        &self.sinks
    }

    /// The VPL this program was compiled from.
    pub fn source_text(&self) -> &str {
        &self.source_text
    }

    /// What the program has let go of without an error: pattern runs not
    /// opened because a pattern held [`Program::max_runs`] runs already,
    /// events a `.where()`, a `.pattern()` matcher or a sequence step
    /// discarded because a condition had no value,
    /// evaluations cut because a user-function call nested past the
    /// runtime's limit, because they went past their budget of steps or
    /// bytes ([`Program::eval_budget`]) or past what their input event had
    /// left ([`Program::event_budget`]), or because a list or map nested
    /// too deep, and matches past what their input event had left (all in
    /// `calls_cut`), values left out of an `.emit()` or
    /// an aggregate because their expression had none (`values_left_out`),
    /// events a `.to()` did not give because the topic it computes had no
    /// value on them (`outputs_without_topic`),
    /// statements of a function body that decided on a value they lacked: an
    /// `if`, an `elif` or a `while` whose condition did not hold for want of
    /// a value (it was not `true` or `false`, or it was `false` because a
    /// part of an `and` or an `or` had none), a `for` over a range whose
    /// bound had no value as an integer or over a value that was not a list,
    /// a map or an integer, a `:=`, a `var`, a `let` or a `const` whose value
    /// had none (`statements_without_value`),
    /// timer periods skipped because the timers' clock jumped past them (see
    /// [`Program::fire_due`]), events with no usable time (`times_unreadable`),
    /// events whose time fields held no time in an accepted form and that
    /// took the host's time instead (`times_unreadable_replaced`, see
    /// [`Program::feed_json_with_time`]), events stamped more than a minute
    /// after they came (`times_ahead`, see [`Program::feed_at`]),
    /// events dropped for coming too late (`late_events`), events a join let
    /// go of while a match could still take them, past the number it holds
    /// of a key (`join_events_evicted`), events an `and` let go of while an
    /// operand could still take them, past the number a run holds
    /// (`and_events_evicted`), events a
    /// sequence's open run did not take because they are stamped before
    /// the run's latest event (`sequence_steps_out_of_order`), events a
    /// stream read before what was due before them, once as many as may
    /// were waiting (`events_read_early`, see
    /// [`Program::set_max_waiting`]), runs of a sequence that came behind
    /// others and went on, or ended, without all that was to come to them,
    /// for want of room or because an event came late (`late_runs_cut`),
    /// Windows events that streams read by
    /// two names and that took one (`events_by_one_name`, see
    /// [`Program::read_json`]), and payloads that a limit of an input cut
    /// (`inputs_cut`, see [`Program::feed_json`]).
    /// Plain counters, cheap to read on every batch; a host publishes them,
    /// since each one is a detection that may have been missed.
    ///
    /// They count what this process saw since the `Program` was built: a
    /// [`Program::restore`] neither resets them nor adds what the snapshot's
    /// program had counted. It counts the events it gives no usable time
    /// itself (`times_unreadable`): those the snapshot's runs hold stamped
    /// outside the clocks' range.
    pub fn losses(&self) -> LossCounters {
        let now = self.engine.loss_counters();
        // Each kind, carried plus counted since the base: kind by kind, so
        // a kind added to `LossCounters` is counted here too.
        let mut losses = self.losses_carried.zip_with(
            now.zip_with(self.losses_base, u64::saturating_sub),
            u64::saturating_add,
        );
        losses.timer_periods_skipped = self.timers.periods_skipped;
        losses.times_unreadable_replaced = self.times_unreadable_replaced;
        losses.inputs_cut = self.decoder.inputs_cut();
        losses.events_by_one_name = self.windows.by_one_name();
        losses
    }

    /// The cap on concurrent runs of each pattern, 10 000 by default; `None`
    /// when the program has no pattern. At the cap, runs past their `within` make
    /// room, but for those whose next event is on its way. Without room, a new run
    /// is not opened, and is counted in [`LossCounters::runs_dropped`]. For a
    /// partitioned pattern the cap is per partition.
    pub fn max_runs(&self) -> Option<usize> {
        self.engine.max_runs()
    }

    /// What each evaluation of the program's expressions may spend: a
    /// `.where()` on an event, the fields of an `.emit()` or of a
    /// `.select()` on an event, a `.process()` call, a sequence step's
    /// condition, the line `.print()` writes for an event, the text `.log()`
    /// writes, the topic a `.to()` computes for an event.
    /// [`EvalBudget::DEFAULT`] unless
    /// [`CompileOptions::eval_budget`] or [`Program::set_eval_budget`]
    /// changed it.
    pub fn eval_budget(&self) -> EvalBudget {
        self.engine.eval_budget()
    }

    /// What each input event may spend across the evaluations it causes:
    /// each event fed, each event a timer fires, each window or session time
    /// closes, each event an outer join gives alone.
    /// [`EvalBudget::EVENT_DEFAULT`] unless [`CompileOptions::event_budget`]
    /// or [`Program::set_event_budget`] changed it.
    pub fn event_budget(&self) -> EvalBudget {
        self.engine.event_budget()
    }

    /// Change [`Program::event_budget`], from the next input event on. Each
    /// evaluation an input event causes, in every stream it reaches, takes
    /// its steps from the input event's too, and each event they emit, held
    /// until the input event is done, its bytes, the values in its fields
    /// included. An evaluation starts with the lesser of its own budget and
    /// what the input event has left; one that goes past what the input
    /// event has left is cut, and counts in [`LossCounters::calls_cut`]. So
    /// does each match that the event completes and cannot pay for: a match
    /// takes a few dozen steps, and its bytes for as long as something holds it.
    pub fn set_event_budget(&mut self, budget: EvalBudget) {
        self.engine.set_event_budget(budget);
    }

    /// Change [`Program::eval_budget`], from the next evaluation on. Each
    /// statement run, loop pass, user-function call, and element a built-in
    /// function or the nesting check works through takes a step; each value
    /// built pays its bytes. An evaluation that goes past either is cut: it has
    /// no value, its `.emit()` emits nothing, and it counts in
    /// [`LossCounters::calls_cut`]. Bytes past `isize::MAX`, the most one
    /// allocation may take, are taken as `isize::MAX`.
    pub fn set_eval_budget(&mut self, budget: EvalBudget) {
        self.engine.set_eval_budget(budget);
    }

    /// Change [`Program::max_runs`]. Each open run costs memory (about
    /// 1.4 KB with its captured event), so the cap bounds the memory a
    /// pattern may take: `max_runs` runs for an unpartitioned pattern, and
    /// up to partitions × `max_runs` for a partitioned one, since the cap
    /// applies to each partition. Runs already open are kept.
    pub fn set_max_runs(&mut self, max: usize) {
        self.engine.set_max_runs(max);
    }

    /// The streams that have events to read, upstream first: for each, how
    /// many wait, since what time, and the type whose next events let it
    /// read on ([`Waiting::awaits`]). Empty when nothing waits.
    ///
    /// A stream reads what it is given in time order: an event waits while a
    /// window, an absence or an outer join above the stream can still give it
    /// something dated before that event, which it can until the clocks it goes
    /// by have passed its end. A type that stays quiet holds back what waits
    /// for it, but for the idle grace ([`Program::set_idle_grace`]) and for
    /// the number of events that may wait ([`Program::set_max_waiting`]). A
    /// host publishes these figures as it does [`Program::losses`]: an alert
    /// that waits is not raised yet.
    pub fn waiting(&self) -> Vec<Waiting> {
        self.engine.waiting()
    }

    /// How many events at most wait for a stream to read them, 10,000 unless
    /// [`Program::set_max_waiting`] changed it.
    pub fn max_waiting(&self) -> usize {
        self.engine.max_waiting()
    }

    /// Change [`Program::max_waiting`]. A stream that has more events to read
    /// stops waiting: it reads them all, then each as it comes, until the
    /// clock of the type it waited for moves, or the outer join it waited for
    /// has let go of the event it held first. What it reads so counts in
    /// [`LossCounters::events_read_early`], and a line in the log names the
    /// stream and what it waited for as it stops. With 0, no event waits.
    ///
    /// The event that ends a wait has all that waited read in its call, and so
    /// has the one that makes them too many: up to this number of events for
    /// each stream, each under the budget of its own input event. Most rules
    /// read 10,000 in a fraction of a second; a closure under `.longest()` that
    /// takes 9,900 of them reads them in about 5 seconds. A host whose calls
    /// must stay short sets a lower number, or an idle grace
    /// ([`Program::set_idle_grace`]).
    ///
    /// Each event that waits is kept in memory, once for all the streams that
    /// have yet to read it, and in the program's snapshots: about 1.1 KB for a
    /// small one, 11 MB for a stream where 10,000 wait.
    pub fn set_max_waiting(&mut self, max: usize) {
        self.engine.set_max_waiting(max);
    }

    /// Feed one event and return everything it caused to be emitted.
    ///
    /// An event stamped outside the range the clocks hold (years 1677 to
    /// 2262) has no usable time, as a payload whose time is there has none:
    /// it is marked `@time_unreadable`, counted in
    /// [`LossCounters::times_unreadable`] and placed by the engine.
    ///
    /// An integer in a field that the program declares `float` is taken as
    /// the float: `price / 2` is 2.5 on a price of 5.
    pub fn feed(&mut self, event: Event) -> Result<Vec<Emit>, Error> {
        self.feed_batch(vec![event])
    }

    /// Feed events in order and return everything they caused to be emitted:
    /// what [`Program::feed`] gives fed each of them in turn, in the same
    /// order.
    ///
    /// Under [`TimerClock::EventTime`], each event moves the timers' clock to
    /// its time when later, and a timer due at or before that time fires
    /// just before the event, what it emits coming first. An event with no
    /// usable time does not move the clock, nor does an event stamped
    /// outside the range [`Program::fire_due`] accepts (years 1677 to 2262),
    /// which has none (see [`Program::feed`]).
    pub fn feed_batch(&mut self, events: Vec<Event>) -> Result<Vec<Emit>, Error> {
        if !self.timers.follows_events() {
            return Ok(route(self.engine.process_batch_sync_outputs(events)?));
        }
        let mut emits = Vec::new();
        let mut run: Vec<Event> = Vec::with_capacity(events.len());
        for mut event in events {
            let fired = self.fired_by(&mut event, None);
            if !fired.is_empty() {
                if !run.is_empty() {
                    let run = std::mem::take(&mut run);
                    emits.extend(route(self.engine.process_batch_sync_outputs(run)?));
                }
                emits.extend(route(self.engine.process_batch_sync_outputs(fired)?));
            }
            run.push(event);
        }
        if !run.is_empty() {
            emits.extend(route(self.engine.process_batch_sync_outputs(run)?));
        }
        Ok(emits)
    }

    /// [`Program::feed`], for an event whose host knows when it came: when its
    /// bus stored it, say, which is the same however late the event is read, and
    /// each time it is.
    ///
    /// - Nothing happens after it has come. An event stamped later than
    ///   `arrival`, by a clock that is ahead, is read at `arrival`, and takes the
    ///   clock of its type no further. Stamped more than a minute later, it counts
    ///   in [`LossCounters::times_ahead`], and the log says so of the first, the
    ///   second, the fourth, and so on. An earlier time stands, however far back:
    ///   an event can come late.
    /// - With an idle grace ([`Program::set_idle_grace`]), silence is counted on
    ///   the arrivals: a type is silent from the arrival of its last event, and
    ///   one not read yet from that of the first event read. What the silence
    ///   closes by `arrival` closes first, as if [`Program::tick_at`] had been
    ///   called with it just before, then the event is read. So neither the
    ///   number of ticks between two events nor the speed at which a backlog is
    ///   read changes a result: only the call that returns it, and so its place
    ///   among those of other calls.
    ///
    /// Events are fed in the order they came, and each with its arrival: one
    /// that is fed without is read as if it came now. An arrival before the last
    /// one moves nothing back; but a host that reads one partition of its bus to
    /// the end before another tells that the types of the other are silent
    /// meanwhile, so it merges them by arrival.
    ///
    /// The clock of the machine counts for nothing. An arrival outside the range
    /// the clocks hold (years 1677 to 2262) is an [`Error::Time`], and nothing of
    /// the event is read.
    ///
    /// ```
    /// use std::time::Duration;
    /// use varpulis_engine::{DateTime, Event, Program};
    ///
    /// let at = |seconds: i64| DateTime::from_timestamp(1_764_583_200 + seconds, 0).unwrap();
    /// let mut program = Program::compile(
    ///     "stream PerMinute = Login\n    .window(1m)\n    .aggregate(logins: count())\n    .emit(logins: logins)\n",
    /// )
    /// .unwrap();
    /// program.set_idle_grace(Some(Duration::from_secs(10)));
    ///
    /// // The machine that stamped it is a day ahead.
    /// let login = Event::new("Login").with_timestamp(at(86_400));
    /// assert!(program.feed_at(login, at(0)).unwrap().is_empty());
    /// assert_eq!(program.losses().times_ahead, 1);
    ///
    /// // Nothing came since: the minute is over a grace later.
    /// assert!(program.tick_at(at(69)).unwrap().is_empty());
    /// assert_eq!(program.tick_at(at(70)).unwrap().len(), 1);
    /// ```
    pub fn feed_at(
        &mut self,
        mut event: Event,
        arrival: DateTime<Utc>,
    ) -> Result<Vec<Emit>, Error> {
        in_range(arrival, "clocks")?;
        // What a call that failed had given is not this one's.
        self.engine.take_outputs();
        if self.timers.follows_events() {
            let fired = self.fired_by(&mut event, Some(arrival));
            self.engine.process_batch_sync_at(fired, arrival)?;
        }
        self.engine.process_batch_sync_at(vec![event], arrival)?;
        Ok(route(self.engine.take_outputs()))
    }

    /// The timers due by the time of `event`, which is fed next and came at
    /// `arrival`, when the host says it: no timer fires for a later time. An
    /// event with no usable time does not move the timers' clock: the engine
    /// places it at a time it has read, or leaves it at its arrival.
    fn fired_by(&mut self, event: &mut Event, arrival: Option<DateTime<Utc>>) -> Vec<Event> {
        self.engine.hold_to_arrival(event, arrival);
        if event.time_unreadable() {
            return Vec::new();
        }
        self.timers.advance(event.timestamp)
    }

    /// When the next `timer()` of this program is due: the time to give
    /// [`Program::fire_due`] next. `None` when the program has no timer,
    /// when its timers have not started, which they do the first time
    /// [`Program::fire_due`] is called (or, under [`TimerClock::EventTime`],
    /// the first event is fed), or when each timer's next deadline is past
    /// the range the clocks hold (2262), where it never fires.
    pub fn next_deadline(&self) -> Option<DateTime<Utc>> {
        self.timers.next_deadline()
    }

    /// Advance the timers' clock to `now` and return what the timers that
    /// are due emit, with everything downstream of them.
    ///
    /// The first call starts the timers: a `timer(p, initial_delay: d)`
    /// first fires at `now + d + p`, then every `p`, and this call fires
    /// nothing. A live host calls it once when it starts, then whenever
    /// [`Program::next_deadline`] is reached; it may call it more often, or
    /// late. A `now` that is not later than the clock does nothing.
    ///
    /// Late by more than a period, a timer fires **once**, stamped with the
    /// latest deadline `now` has reached, and the periods before it are
    /// counted in [`LossCounters::timer_periods_skipped`]: a host that was
    /// paused for an hour gets one heartbeat, not 3 600. Its next deadline
    /// stays on its schedule, so calling late never makes it drift.
    ///
    /// The event a timer fires has the type `Timer_<stream>`, the deadline as
    /// its time and as a `timestamp` field (epoch milliseconds), and goes
    /// through the stream's operators like any other event. It is never late:
    /// a declared `.watermark()` judges the data, not the timers. The timers
    /// due together fire in time order, then in the order the program
    /// declares their streams, as one batch, which gives what their events
    /// give one at a time: a window that one of them closes gives its result
    /// before the next one fires.
    ///
    /// It tells no silence: with an idle grace, [`Program::tick`] and
    /// [`Program::tick_at`] do.
    ///
    /// A `now` outside what the timers can hold (nanoseconds since the epoch
    /// in an `i64`: years 1677 to 2262) is an [`Error::Time`], and the clock
    /// does not move.
    pub fn fire_due(&mut self, now: DateTime<Utc>) -> Result<Vec<Emit>, Error> {
        in_range(now, "timers")?;
        let fired = self.timers.advance(now);
        if fired.is_empty() {
            return Ok(Vec::new());
        }
        Ok(route(self.engine.process_fired_outputs(fired, now)?))
    }

    /// What moves the timers: the [`CompileOptions::timer_clock`] the
    /// program was compiled with, `None` when it was compiled without one
    /// (and so has no `timer()`).
    pub fn timer_clock(&self) -> Option<TimerClock> {
        self.timer_clock
    }

    /// Whether the program has a `timer()` source, and so whether its host
    /// has a clock to drive.
    pub fn has_timers(&self) -> bool {
        !self.timers.is_empty()
    }

    /// Decode a JSON payload into an event and feed it.
    ///
    /// `default_event_type` applies when the payload has no string
    /// `event_type`; a host passes the event type of the `.from()` binding the
    /// payload arrived on. The program keeps its [`EventDecoder`] and the
    /// decoder's interning cache, so this is the path a hot loop should take
    /// rather than [`event_from_json`].
    ///
    /// An event holds at most 1,024 fields, an object in it as many, a text
    /// 262,144 bytes and a list 10,000 elements, and values nest 32 levels
    /// ([`varpulis_core::limits`]). What a payload has past them does not
    /// come in, and the event is counted in [`LossCounters::inputs_cut`].
    /// The size of a payload is for the host to bound.
    pub fn feed_json(&mut self, default_event_type: &str, json: &[u8]) -> Result<Vec<Emit>, Error> {
        self.feed_json_with_time(default_event_type, json, TimeHint::None)
    }

    /// Decode a JSON payload that says its own type, without feeding it: for
    /// a host that has no type to give [`Program::feed_json`], or that feeds
    /// several payloads together ([`Program::feed_batch`]).
    ///
    /// The type is the text under `event_type`. Without one it is the text
    /// under `type`, or the name of a Windows event, which its `EventID` and
    /// its `Channel` give, as in a line of an event file
    /// ([`varpulis_runtime::event_file`]): the event's own name,
    /// `WinEvent5145`, or that of its log, `WindowsSecurity`, when that one is
    /// among [`Program::event_types`] and no stream reads the event's own. One
    /// that streams read by both counts in [`LossCounters::events_by_one_name`]
    /// when it is read. These stay fields of the event. A payload that says no
    /// type is an error, and so is one that is not a JSON object. The rest is
    /// read as [`Program::feed_json`] reads it, the event's time and the limits
    /// of an event included: one that a limit cuts counts in
    /// [`LossCounters::inputs_cut`] when it is read, whether the host then feeds
    /// it or not.
    ///
    /// A payload without a time is placed at the time of this call. Fed with its
    /// arrival ([`Program::feed_at`]) it takes that, and counts in
    /// [`LossCounters::times_ahead`] when it came more than a minute before it
    /// was read; [`Program::feed_json_at`] knows that it had none.
    ///
    /// ```
    /// use varpulis_engine::Program;
    ///
    /// let mut program = Program::compile(
    ///     "event Login:\n    user: str\n\nstream Logins = Login\n    .emit(user: user)\n",
    /// )
    /// .unwrap();
    /// let event = program.read_json(br#"{"event_type": "Login", "user": "ana"}"#).unwrap();
    /// assert_eq!(program.feed(event).unwrap().len(), 1);
    /// assert!(program.read_json(br#"{"user": "ana"}"#).is_err());
    /// ```
    pub fn read_json(&mut self, json: &[u8]) -> Result<Event, Error> {
        let windows = &mut self.windows;
        let read = self
            .decoder
            .decode_typed_by(json, TimeHint::None, |event| {
                other_event_type(event, windows)
            })
            .map_err(|e| Error::Event(e.to_string()))?;
        let (event, taken) = read.ok_or_else(|| Error::Event(NO_EVENT_TYPE_ERROR.to_string()))?;
        Ok(self.stamped(event, taken))
    }

    /// [`Program::read_json`], for a payload whose host knows when it came: an
    /// event with no time takes `arrival`. The type is the payload's
    /// `event_type`, else `default_event_type`, else what
    /// [`Program::read_json`] gives it. The host then feeds the event with the
    /// same arrival ([`Program::feed_at`]). An arrival outside the range the
    /// clocks hold (years 1677 to 2262) is an [`Error::Time`], and nothing of
    /// the payload is read.
    ///
    /// ```
    /// use varpulis_engine::{DateTime, Program};
    ///
    /// let mut program = Program::compile("stream Logins = Login\n    .emit(user: user)\n").unwrap();
    /// let came = DateTime::from_timestamp_millis(1_764_583_200_000).unwrap();
    /// let event = program
    ///     .read_json_at(None, br#"{"event_type": "Login", "user": "ana"}"#, came)
    ///     .unwrap();
    /// assert_eq!(event.timestamp, came, "no time field: when it came");
    /// assert_eq!(program.feed_at(event, came).unwrap().len(), 1);
    /// let event = program
    ///     .read_json_at(Some("Login"), br#"{"user": "bo"}"#, came)
    ///     .unwrap();
    /// assert_eq!(&*event.event_type, "Login");
    /// ```
    pub fn read_json_at(
        &mut self,
        default_event_type: Option<&str>,
        json: &[u8],
        arrival: DateTime<Utc>,
    ) -> Result<Event, Error> {
        in_range(arrival, "clocks")?;
        let windows = &mut self.windows;
        let read = match default_event_type {
            Some(default) => self
                .decoder
                .decode_at(default, json, TimeHint::None, arrival)
                .map(Some),
            None => self
                .decoder
                .decode_typed_at(json, TimeHint::None, arrival, |event| {
                    other_event_type(event, windows)
                }),
        };
        let read = read.map_err(|e| Error::Event(e.to_string()))?;
        let (event, _) = read.ok_or_else(|| Error::Event(NO_EVENT_TYPE_ERROR.to_string()))?;
        Ok(event)
    }

    /// `event`, read without its arrival: where its time was `taken` from
    /// nothing, it is that of the clock that silence goes by.
    fn stamped(&mut self, mut event: Event, taken: TimeTaken) -> Event {
        if taken == TimeTaken::Fields(EventTime::Absent) {
            self.engine.stamp_now(&mut event);
        }
        event
    }

    /// [`Program::feed_json`], with a time the host knows for the event:
    /// when the log it reads wrote the payload, or a time it read from a
    /// field its operator named. The hint costs no second reading.
    ///
    /// The event's time is, in this order:
    ///
    /// 1. the time of a [`TimeHint::Override`], whatever the payload's time
    ///    fields hold. They are not read for a time, so they cannot make it
    ///    unreadable, and an `@time_unreadable: true` the payload carries
    ///    is dropped;
    /// 2. the time the payload's time fields give, read as
    ///    [`Program::feed_json`] reads it;
    /// 3. the time of a [`TimeHint::Fallback`];
    /// 4. as under [`Program::feed_json`]: its arrival time when it has no
    ///    time field, no usable time when its time fields hold none in an
    ///    accepted form.
    ///
    /// Under a fallback, an event whose time fields hold no time in an
    /// accepted form takes the hint's time. It has a usable time, so it
    /// carries no `@time_unreadable` mark and is not counted in
    /// `times_unreadable`; it is counted in
    /// [`LossCounters::times_unreadable_replaced`], since its fields still
    /// need fixing. A payload that carries `@time_unreadable: true` keeps
    /// the mark and has no usable time, as under [`Program::feed_json`]:
    /// the mark is how one engine tells the next that an event has no
    /// usable time, and the time a log wrote an engine's output says
    /// nothing of when the event happened.
    ///
    /// A hint whose time is outside the range [`Program::fire_due`]
    /// accepts (years 1677 to 2262) is ignored: the event is fed as
    /// [`Program::feed_json`] feeds it, which is also what
    /// [`TimeHint::None`] does.
    ///
    /// ```
    /// use varpulis_engine::{DateTime, Program, TimeHint};
    ///
    /// let mut program = Program::compile(
    ///     "event Login:\n    user: str\n\nstream Logins = Login\n    .emit(user: user)\n",
    /// )
    /// .unwrap();
    /// let written = DateTime::from_timestamp_millis(1_764_583_200_000).unwrap();
    /// let emits = program
    ///     .feed_json_with_time("Login", br#"{"user": "ana"}"#, TimeHint::Fallback(written))
    ///     .unwrap();
    /// assert_eq!(emits[0].event.timestamp, written, "no time field: the log's time");
    /// ```
    pub fn feed_json_with_time(
        &mut self,
        default_event_type: &str,
        json: &[u8],
        hint: TimeHint,
    ) -> Result<Vec<Emit>, Error> {
        let (event, taken) = self
            .decoder
            .decode_with_time(default_event_type, json, hint)
            .map_err(|e| Error::Event(e.to_string()))?;
        self.count_taken(taken);
        let event = self.stamped(event, taken);
        self.feed(event)
    }

    /// [`Program::feed_json_with_time`], for a payload whose host knows when it
    /// came, as [`Program::feed_at`] takes an event: an event with no time
    /// otherwise takes `arrival`, and one that the hint or its fields give a
    /// later time is read at `arrival`. An arrival outside the range the clocks
    /// hold is an [`Error::Time`], and nothing of the payload is read.
    ///
    /// The arrivals are all on one clock, that of the bus or of the host, never on
    /// the sender's: a Kafka record carries its producer's time, unless its topic
    /// is set to `LogAppendTime`.
    ///
    /// An event whose time fields hold no time in an accepted form keeps the
    /// mark `@time_unreadable`, and its fields to mend: it is placed at the
    /// latest time read of its type, else of any type, and at its arrival
    /// where nothing was read.
    ///
    /// ```
    /// use varpulis_engine::{DateTime, Program, TimeHint};
    ///
    /// let mut program = Program::compile("stream Logins = Login\n    .emit(user: user)\n").unwrap();
    /// let stored = DateTime::from_timestamp_millis(1_764_583_200_000).unwrap();
    /// let emits = program
    ///     .feed_json_at("Login", br#"{"user": "ana"}"#, TimeHint::None, stored)
    ///     .unwrap();
    /// assert_eq!(emits[0].event.timestamp, stored, "no time field: when the bus stored it");
    /// ```
    pub fn feed_json_at(
        &mut self,
        default_event_type: &str,
        json: &[u8],
        hint: TimeHint,
        arrival: DateTime<Utc>,
    ) -> Result<Vec<Emit>, Error> {
        in_range(arrival, "clocks")?;
        let (event, taken) = self
            .decoder
            .decode_at(default_event_type, json, hint, arrival)
            .map_err(|e| Error::Event(e.to_string()))?;
        self.count_taken(taken);
        self.feed_at(event, arrival)
    }

    fn count_taken(&mut self, taken: TimeTaken) {
        if matches!(taken, TimeTaken::HintForUnreadable(_)) {
            self.times_unreadable_replaced += 1;
        }
    }

    /// Keep a trace of each event from now on, or stop: each stream that
    /// reads it, whether the stream gave a result, said at each of its
    /// filters, windows and aggregates, how many runs its pattern holds open,
    /// and the fields of what its `.emit()` made. A program is compiled
    /// without one.
    ///
    /// [`Program::take_trace`] gives the entries, which are kept until then,
    /// however many they are. An event that waits for a stream to read it
    /// ([`Program::waiting`]) has the entries of that stream in the call that
    /// reads it.
    pub fn set_trace(&mut self, on: bool) {
        self.engine.set_trace_enabled(on);
    }

    /// The entries of the trace since the last call, in order (see
    /// [`Program::set_trace`]).
    pub fn take_trace(&mut self) -> Vec<TraceEntry> {
        self.engine.drain_trace()
    }

    /// For a live host: once an event type has sent nothing for `grace`, its
    /// event time moves on with the time that goes by, less the grace, so the
    /// windows it feeds close even when it has nothing more to say. A brute
    /// force on a sparse source is then raised about a grace after its window
    /// ends, instead of whenever the source speaks again.
    /// A type not read yet that can cancel an absence, or match an event that
    /// an outer join keeps, is quiet from the first event the program read:
    /// where it never comes, the absence is raised, or that event given alone,
    /// about a grace after it is due.
    ///
    /// A live host needs a grace wherever a type can stay quiet. A stream
    /// reads what it is given in time order, so an event waits while a
    /// window, an absence or an outer join above the stream can still give it
    /// something dated before ([`Program::waiting`]): with a grace, what
    /// waits for a quiet type is read about a grace late, and without one,
    /// once the clock of that type moves.
    ///
    /// The time that goes by is the host's to say, with the arrival of each
    /// event ([`Program::feed_json_at`], [`Program::feed_at`]) and with
    /// [`Program::tick_at`] when it has nothing to feed. A snapshot keeps the
    /// arrivals, and a program restored from it goes on with each silence as it
    /// stood.
    ///
    /// For a host that gives no arrival, an event comes when it is fed. The
    /// time that goes by is that of the machine, and [`Program::tick`] tells it.
    /// Under a grace, an event stamped later than the clock of the machine is
    /// read at the time that clock shows, as one with no time is, and counts in
    /// [`LossCounters::times_ahead`] when it is ahead by more than a minute. A
    /// backlog has come when it is read: what a silence closes in it comes that
    /// much later. And silence counts from a restore, since the host may have
    /// yet to read what came while it was down.
    ///
    /// `None`, the default, judges the program in event time alone, as a
    /// replay needs: the same events give the same alerts however fast they
    /// are fed.
    pub fn set_idle_grace(&mut self, grace: Option<std::time::Duration>) {
        self.engine.set_idle_grace(grace);
    }

    /// Close what time has closed while nothing arrived, by the clock of the
    /// machine, and return what that emits. See [`Program::set_idle_grace`].
    ///
    /// It is the wall clock as this program first read it, then the time that
    /// has gone by since: a wall clock that is set, back or forward, closes
    /// nothing. A host that gives arrivals calls [`Program::tick_at`] with the
    /// time on their clock, once it has fed all that came before.
    pub fn tick(&mut self) -> Result<Vec<Emit>, Error> {
        self.engine.flush_watermark_sync()?;
        Ok(route(self.engine.take_outputs()))
    }

    /// [`Program::tick`] at the time `now`, on the clock of the arrivals that
    /// the host gives ([`Program::feed_at`]).
    ///
    /// Who tells `now` says that every event that came before it has been fed: a
    /// type with one left to feed is silent for the program, and what the silence
    /// closes does not wait for that event. A `now` before the last one, or
    /// before the last arrival, moves nothing back. One outside the range the
    /// clocks hold (years 1677 to 2262) is an [`Error::Time`], and nothing moves.
    pub fn tick_at(&mut self, now: DateTime<Utc>) -> Result<Vec<Emit>, Error> {
        in_range(now, "clocks")?;
        self.engine.tick_sync_at(now)?;
        Ok(route(self.engine.take_outputs()))
    }

    /// Close every open window as if no further event will ever arrive, give
    /// alone each event of an outer join that is in no pair, and return what
    /// that emits.
    ///
    /// Every absence, and every closure that ends its pattern under
    /// `.longest()` or `.subsets()`, completes where the latest time read of
    /// the types feeding the pattern, or of the events and results the pattern
    /// reads, has passed its deadline, the results this call gives included,
    /// whatever `.watermark()` sits above or below the pattern. A wait whose
    /// deadline is later stays open. The streams take the end one after
    /// another, upstream first, so each reads what the streams above give it
    /// in time order: the streams below a pattern read its matches before any
    /// result dated after them, whatever path that result takes. What this
    /// call returns comes in time order.
    ///
    /// For bounded input — a replay, a fixture, a test. A live unit never
    /// calls it: its windows close on event time as events keep coming. It is
    /// the last call of an input: the windows it closes may forget what they
    /// gave, and take an event fed after it that would have come late.
    /// Timers do not fire here: past the last event, no timer's deadline is
    /// reached.
    pub fn end_of_input(&mut self) -> Result<Vec<Emit>, Error> {
        self.engine.flush_end_of_input_sync()?;
        Ok(route(self.engine.take_outputs()))
    }

    /// The program's state as bytes: open sequences with their event-time
    /// deadlines, what a sequence has read ahead of a source that is behind,
    /// windows, joins, variables and
    /// the watermark, where the timers stand (their clock and each one's
    /// next deadline), and the latest time read of each event type, where an
    /// event with no usable time goes. Under an idle grace, it says since when
    /// each type is silent, for a host that gives arrivals
    /// ([`Program::feed_at`]). The host keeps it next to whatever
    /// names the position in its input — a stream sequence, an offset — and
    /// gives it to [`Program::restore`] on a `Program` compiled from the
    /// same source, by this version of the engine or a later one: an earlier
    /// one can refuse it.
    ///
    /// Each event is written once, however many windows, sequences, joins and
    /// matches hold it, and they share it again after a restore.
    ///
    /// Every value reads back as it was written, an event's fields in their
    /// order. In JSON, a float that is not finite is written as `"NaN"`,
    /// `"inf"` or `"-inf"`, and every NaN reads back as `f64::NAN`, as the
    /// engine treats every NaN as one value. No value the program builds
    /// nests past 64 levels of lists and maps. A state that holds a deeper
    /// one, which only an event the host feeds can bring, is refused
    /// ([`Error::Snapshot`]).
    pub fn snapshot(&self) -> Result<Vec<u8>, Error> {
        let mut checkpoint = self.engine.create_checkpoint();
        checkpoint.timers = self.timers.checkpoint();
        varpulis_runtime::codec::serialize(
            &checkpoint,
            varpulis_runtime::codec::CheckpointFormat::active(),
        )
        .map_err(|e| Error::Snapshot(e.to_string()))
    }

    /// Put back what [`Program::snapshot`] returned, on a program compiled
    /// from the same source: one just compiled, or this one after it went
    /// on past the snapshot, which then holds nothing of what it did since.
    /// The host then resumes its input just after the position the snapshot
    /// stands for; what it feeds again is judged as if for the first time,
    /// so a sequence opened before the snapshot closes on the event that
    /// arrives after the restart. [`Program::losses`] counts on: what the
    /// program counted before the restore stays counted, and the restore
    /// counts each event it gives no usable time, and each that it drops
    /// because a window by key holds it without its key.
    ///
    /// Under an idle grace ([`Program::set_idle_grace`]), set before this call
    /// or before the first event that follows it, each type goes on being
    /// silent since its last event came, where its host gave the arrival: the
    /// time the program was down counts, and what it closes comes with the next
    /// arrival, or the next tick. A host that has events to read that came
    /// meanwhile feeds them first. Where the host gave no arrival, silence
    /// counts from the restore.
    ///
    /// All of the snapshot is put back, or nothing: a restore that is refused
    /// ([`Error::Snapshot`]) leaves the program as it was. It is refused when
    /// the snapshot holds something that the program has no place for: a match
    /// that had begun, where the pattern has other steps, other aliases or
    /// another key, or is built another way by another version of the engine;
    /// an event in a window, where the window is of another length or kind, by
    /// another key, or over another type or another pattern; one in a join,
    /// where the join is of another kind, has other sources or other keys, or
    /// has another window, lag or delay; one that waits to be read, where its
    /// stream does not read its type, or reads each event as it comes, or where
    /// it came too late for a filter that is gone; and any of these where the
    /// stream is not there. The error names the stream, and says of a window or
    /// of a join what it was and what it is. [`Program::reach`] says how a host
    /// whose snapshot is refused has the state back.
    ///
    /// What can change between the two: a condition, a `.not()`, an `.emit()`,
    /// an aggregate, a constant, the selection mode of a pattern (`.strict()`,
    /// `.stnm()`, `.stam()`) or its emission mode (`.each()`, `.longest()`,
    /// `.subsets()`), `.latest()`, a `.within()`, the period of a timer, the `.watermark()`
    /// or the `.allowed_lateness()` of a pattern or of a window, a stream
    /// added, a rule that holds nothing, or nothing but what it has read ahead,
    /// removed or changed; what has been let
    /// in, and what a stream has given, stays as it was. What was begun goes
    /// on, until the deadline it had, under the program as it is now; a match
    /// that holds an event which a `.where()` after the pattern refuses is
    /// dropped. Of a closure, an event that has had its match, or that an
    /// absence or a `.not()` let go, gives none whatever the pattern asks
    /// now. The others give theirs by its mode: a match each, one for the last
    /// of them under `.longest()`, or those of their subsets, where `count()`
    /// has them alone. Of what a sequence has read ahead of a source that is
    /// behind, each step keeps what its condition lets through now. A rule that
    /// had nothing else and has other steps now starts as one that is
    /// added does, and a timer that has another period starts its schedule at
    /// the time of the snapshot.
    ///
    /// What no program writes is refused too: a snapshot cut short, or whose
    /// parts do not agree with one another, one that names an event it does not
    /// have, or has one that nothing in it holds, a match without an event that
    /// a step of it took, or that comes through more streams, each reading the
    /// one before it, than the program has and a hundred more, a value or a
    /// partition key nested past 64 levels, a float written as anything but a
    /// number, `"NaN"`, `"inf"` or `"-inf"`.
    ///
    /// Of a snapshot of an earlier version: a null where a float is due reads as
    /// a NaN, which it writes for the three in JSON; and a match at an absence
    /// right after a closure, with an event that the closure did not take, is
    /// over, and dropped.
    pub fn restore(&mut self, snapshot: &[u8]) -> Result<(), Error> {
        let checkpoint: varpulis_runtime::persistence::EngineCheckpoint =
            varpulis_runtime::codec::deserialize(snapshot)
                .map_err(|e| Error::Snapshot(e.to_string()))?;
        let carried = self.losses();
        let before = self.engine.loss_counters();
        let restored = self
            .engine
            .restore_checkpoint(&checkpoint)
            .map_err(|e| Error::Snapshot(e.to_string()));
        // Whatever the restore did to the engine's counters, losses keep
        // counting from where they were, and count the events the restore
        // gave no usable time and those it dropped for want of the key of
        // their window, as reading them counts them.
        self.losses_carried = carried;
        self.losses_base = self.engine.loss_counters();
        self.losses_base.times_unreadable = before.times_unreadable;
        self.losses_base.filters_without_value = before.filters_without_value;
        self.losses_base.closure_events_unasked = before.closure_events_unasked;
        self.losses_base.late_runs_cut = before.late_runs_cut;
        if restored.is_ok() {
            // A timer resumes its schedule: it fires next where it would
            // have, one of another period by its own from there on, and a
            // snapshot taken before the timers started leaves them to start
            // on the next time given.
            self.timers.restore(checkpoint.timers.as_ref());
        }
        restored
    }

    /// How far back the events go that what the program gives next depends on,
    /// where they come in order within their type, or late by no more than the
    /// `.watermark()` of what reads them.
    ///
    /// A host whose snapshot is lost, or refused ([`Program::restore`]), has
    /// the state back from the events themselves. It takes the latest time of
    /// each type that the program reads, and goes back this much from the
    /// earliest of these, and by how much more its events can be late where
    /// they can come later than that; it feeds a program just compiled all the
    /// events from the first one dated since, in the order they came, each with
    /// its arrival where the host gives them ([`Program::feed_at`]), and drops
    /// what comes out, which it has had already. From the next event on, the
    /// results are those of a program that never stopped. An event that comes
    /// further behind its type keeps its match open that much longer, so a host
    /// whose sources lag goes as much further back.
    ///
    /// A type that never came has no time, and what waits for it has since the
    /// first event: the host then feeds all of them. Under an idle grace
    /// ([`Program::set_idle_grace`]), a type that is quiet, or never came, is
    /// at the time that goes by, less the grace and less what its events take to
    /// come. Its silence counts from its last event, or from the first of all
    /// where it never came: the host feeds again too the last event that each
    /// type gave before those, or the first of all for one that gave none,
    /// however far back it is. The time that goes by is the latest arrival, or
    /// that of the last tick, which the host tells again once it has fed the
    /// events ([`Program::tick_at`]). For a host that gives neither it is the
    /// clock of the machine, and each silence starts again with the events fed
    /// again. The length is one of the events' own times: it counts no arrival.
    ///
    /// It is the longest `.within()` or join window of the program, or twice
    /// the window of an outer join, each with its `.watermark()`, and that of a
    /// join with its `.allowed_lateness()` too. Those of a stream and of the
    /// streams it reads add up.
    ///
    /// ```
    /// use std::time::Duration;
    /// use varpulis_engine::Program;
    ///
    /// let program = Program::compile(
    ///     "pattern NoPayment = Order as o\n    -> NOT Payment where order == o.id\n    within 30m\n\n\
    ///      stream Unpaid = NoPayment\n    .emit(order: o.id)\n",
    /// )
    /// .unwrap();
    /// assert_eq!(program.reach(), Some(Duration::from_secs(30 * 60)));
    /// ```
    ///
    /// `None` when no length is enough, and only the events from the first one
    /// on give the state back: for a window, of any kind, which opens where the
    /// one before it ended; for a pattern without a `.within()`, one that is a
    /// single closure (`all A`), one that follows a trend (`.increasing()`,
    /// `.decreasing()`), and one under `.stnm()`; and for a `timer()`.
    ///
    /// What a cap let go of ([`Program::losses`]) depends on all that came
    /// before it: a program fed again from here may have kept it.
    pub fn reach(&self) -> Option<std::time::Duration> {
        self.engine.reach()?.to_std().ok()
    }
}

/// An error for a `now` that the `clocks` do not hold.
fn in_range(now: DateTime<Utc>, clocks: &str) -> Result<(), Error> {
    if varpulis_core::time_range::holds(now) {
        return Ok(());
    }
    Err(Error::Time(format!(
        "{now} is outside the range the {clocks} hold (years 1677 to 2262)"
    )))
}

/// The program `vpl` writes, or what does not parse in it, with the hint that
/// says what to write where the message may not.
fn parse(vpl: &str) -> Result<varpulis_core::Program, Error> {
    varpulis_parser::parse(vpl).map_err(|e| {
        Error::Parse(match e.hint() {
            Some(hint) => format!("{e}\n  hint: {hint}"),
            None => e.to_string(),
        })
    })
}

/// The name of the stream `stmt` declares, if it is a `stream`.
fn stream_name(stmt: &varpulis_core::span::Spanned<varpulis_core::Stmt>) -> Option<String> {
    match &stmt.node {
        varpulis_core::Stmt::StreamDecl { name, .. } => Some(name.clone()),
        _ => None,
    }
}

/// The connector `stmt` declares, if it is a `connector`.
fn declared(stmt: &varpulis_core::span::Spanned<varpulis_core::Stmt>) -> Option<Connector> {
    let varpulis_core::Stmt::ConnectorDecl {
        name,
        connector_type,
        params,
    } = &stmt.node
    else {
        return None;
    };
    let params = params.iter().map(|p| (p.name.clone(), p.value.to_value()));
    Some(Connector {
        name: name.clone(),
        connector_type: connector_type.clone(),
        params: params.collect(),
    })
}

/// What the engine collected, for the host.
fn route(outputs: Vec<Output>) -> Vec<Emit> {
    let emit = |output: Output| {
        let (stream, sink, event) = output.into_parts();
        Emit {
            stream: stream.to_string(),
            sink,
            event,
        }
    };
    outputs.into_iter().map(emit).collect()
}

/// Decode a JSON payload into an [`Event`], with a fresh decoder.
///
/// The event type is the payload's string `event_type`, else
/// `default_event_type`; the time is `@timestamp` (RFC 3339), else
/// `timestamp` (epoch milliseconds, or RFC 3339), else `ts` (epoch
/// milliseconds), else now. `event_type` is not kept as a field; everything
/// else is, nested objects and arrays included, so
/// `shipping_address.country` in a program reaches into the payload's
/// `{"shipping_address": {"country": ...}}`. An integer past 64 bits is a
/// string of its digits. A payload that is not a JSON object decodes to an
/// event with no fields; malformed JSON is an error. Same rules and same
/// limits as [`Program::feed_json`].
///
/// A fresh [`EventDecoder`] each call: fine for a one-off, wasteful on a
/// stream. A host feeding many payloads uses [`Program::feed_json`], which
/// keeps one decoder and its interning cache, and counts the events that a
/// limit cut.
pub fn event_from_json(default_event_type: &str, json: &[u8]) -> Result<Event, Error> {
    EventDecoder::new()
        .decode(default_event_type, json)
        .map_err(|e| Error::Event(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send<T: Send>() {}

    #[test]
    fn a_program_can_be_moved_into_the_thread_that_owns_its_input() {
        assert_send::<Program>();
        assert_send::<Emit>();
    }

    fn refusal(vpl: &str) -> String {
        match Program::compile(vpl) {
            Err(Error::Invalid(msg)) => msg,
            Err(other) => panic!("expected a refusal, got {other}"),
            Ok(_) => panic!("expected a refusal, the program compiled"),
        }
    }

    const ORDER: &str = "event Order:\n    id: str\n    total: float\n\n";

    #[test]
    fn what_this_engine_does_not_run_is_refused_with_its_code() {
        let cases = [
            ("import \"other.vpl\"\n", "E100"),
            ("context ingest\n", "E101"),
            (
                "stream S = Order\n    .emit(context: other, id: id)\n",
                "E101",
            ),
            ("stream Beat = timer(5s)\n", "E102"),
            (
                "stream S = Order\n    .enrich(Db, key: id, fields: [name])\n",
                "E103",
            ),
            (
                "stream S = Order\n    .alert(webhook: \"https://example.invalid\")\n",
                "E104",
            ),
        ];
        for (body, code) in cases {
            let vpl = format!("{ORDER}{body}");
            let msg = refusal(&vpl);
            assert!(msg.contains(&format!("error[{code}]")), "{code}: {msg}");
            assert!(msg.contains("hint:"), "{code} carries a hint: {msg}");
            // `check` gives the same verdict as `compile`.
            assert!(Program::check(&vpl).is_err(), "{code}");
        }
    }

    /// A program refused for a construct is also reported for anything else
    /// its load refuses, here a value that only the load computes.
    #[test]
    fn a_refusal_says_what_else_is_wrong() {
        let msg = refusal("context ingest\nlet x = get([1], 5)\nstream S = A\n    .emit(v: v)\n");
        assert_eq!(msg.matches("error[").count(), 1, "{msg}");
        assert!(msg.contains("1:1: error[E101]"), "{msg}");
        assert!(
            msg.ends_with(
                "\nerror: compilation error: Failed to evaluate initial value for variable 'x'"
            ),
            "{msg}"
        );
    }

    #[test]
    fn a_timer_compiles_once_the_host_names_its_clock() {
        let vpl = "stream Beat = timer(5s, initial_delay: 1s)\n";
        let msg = refusal(vpl);
        assert!(msg.contains("error[E102]"), "{msg}");
        assert!(msg.contains("CompileOptions"), "the hint says how: {msg}");
        for clock in [TimerClock::Host, TimerClock::EventTime] {
            let options = CompileOptions::new().timer_clock(clock);
            let program = Program::compile_with(vpl, &options).unwrap();
            assert!(program.has_timers());
            assert_eq!(program.timer_clock(), Some(clock));
            assert_eq!(program.next_deadline(), None, "not started");
            Program::check_with(vpl, &options).unwrap();
        }
        assert!(Program::check(vpl).is_err());
    }

    #[test]
    fn a_timer_that_cannot_be_fired_as_written_is_refused_even_with_a_clock() {
        let options = CompileOptions::new().timer_clock(TimerClock::Host);
        for vpl in [
            "stream Beat = timer(0s)\n",
            "stream Beat = timer(5)\n",
            "stream Beat = timer(5s, initial_delay: 2)\n",
        ] {
            match Program::compile_with(vpl, &options) {
                Err(Error::Invalid(msg)) => assert!(msg.contains("error[E102]"), "{vpl}: {msg}"),
                other => panic!("{vpl}: expected E102, got {other:?}"),
            }
        }
    }

    #[test]
    fn an_engine_without_a_clock_still_refuses_a_timer() {
        use varpulis_core::validate::support::{
            check_engine_support, check_sync_engine_support, EngineSupport,
        };
        let program = varpulis_parser::parse("stream Beat = timer(5s)\n").unwrap();
        assert!(check_sync_engine_support(&program).diagnostics.is_empty());
        let refused = check_engine_support(&program, EngineSupport::WITHOUT_TIMER_CLOCK);
        assert_eq!(refused.diagnostics.len(), 1);
        assert_eq!(refused.diagnostics[0].code, Some("E102"));
    }

    #[test]
    fn a_refused_program_is_still_loaded_so_its_other_errors_show() {
        let vpl = format!(
            "{ORDER}context ingest\n\
             stream S = Order.score(model: \"m.onnx\", inputs: [total], outputs: [p])\n"
        );
        let msg = refusal(&vpl);
        assert!(msg.contains("error[E101]"), "{msg}");
        assert!(
            msg.contains("onnx"),
            "the load error is reported too: {msg}"
        );
    }

    #[test]
    fn an_alert_that_only_logs_still_compiles() {
        let vpl = format!("{ORDER}stream S = Order\n    .alert(message: \"big {{id}}\")\n");
        Program::compile(&vpl).unwrap();
    }

    #[test]
    fn a_pattern_at_its_cap_counts_the_runs_it_could_not_open() {
        let mut program = Program::compile(
            "event A:\n    k: int\nevent B:\n    k: int\n\n\
             stream M = A as a -> B where k == a.k as b\n    .within(1h)\n    .emit(k: a.k)\n",
        )
        .unwrap();
        assert_eq!(program.max_runs(), Some(10_000));
        program.set_max_runs(2);
        assert_eq!(program.max_runs(), Some(2));
        let at = |i: i64| format!("2026-11-27T10:00:{i:02}Z");
        for i in 0..5 {
            let json = format!(r#"{{"k": {i}, "@timestamp": "{}"}}"#, at(i));
            program.feed_json("A", json.as_bytes()).unwrap();
        }
        assert_eq!(program.losses().runs_dropped, 3, "{:?}", program.losses());
        // The runs that did open still match.
        let json = format!(r#"{{"k": 1, "@timestamp": "{}"}}"#, at(10));
        assert_eq!(program.feed_json("B", json.as_bytes()).unwrap().len(), 1);
        // A run past the cap is lost: its B finds nothing.
        let json = format!(r#"{{"k": 4, "@timestamp": "{}"}}"#, at(11));
        assert!(program.feed_json("B", json.as_bytes()).unwrap().is_empty());
    }

    #[test]
    fn a_filter_with_no_value_is_counted() {
        let mut program = Program::compile(&format!(
            "{ORDER}stream Large = Order\n    .where(total > 250.0)\n    .emit(id: id)\n"
        ))
        .unwrap();
        program
            .feed_json("Order", br#"{"id": "a", "total": 300.0}"#)
            .unwrap();
        program
            .feed_json("Order", br#"{"id": "b", "total": 10.0}"#)
            .unwrap();
        assert_eq!(program.losses().filters_without_value, 0);
        // No `total`: the predicate has no value and the event is dropped.
        let out = program.feed_json("Order", br#"{"id": "c"}"#).unwrap();
        assert!(out.is_empty());
        assert_eq!(program.losses().filters_without_value, 1);
    }

    #[test]
    fn a_compound_filter_dropped_for_want_of_a_value_is_counted() {
        let mut program = Program::compile(&format!(
            "{ORDER}stream Large = Order\n    .where(total > 250.0 and id != \"x\")\n    .emit(id: id)\n"
        ))
        .unwrap();
        // Decided by a false condition: not counted.
        program
            .feed_json("Order", br#"{"id": "x", "total": 300.0}"#)
            .unwrap();
        program
            .feed_json("Order", br#"{"id": "a", "total": 1.0}"#)
            .unwrap();
        assert_eq!(program.losses().filters_without_value, 0);
        // No `total`: `and` turns it into false, and that drop is counted.
        assert!(program
            .feed_json("Order", br#"{"id": "c"}"#)
            .unwrap()
            .is_empty());
        assert_eq!(program.losses().filters_without_value, 1);

        let mut program = Program::compile(&format!(
            "{ORDER}stream Any = Order\n    .where(total > 250.0 or id == \"vip\")\n    .emit(id: id)\n"
        ))
        .unwrap();
        // `or` holds on its other side: passed, nothing lost.
        assert_eq!(
            program
                .feed_json("Order", br#"{"id": "vip"}"#)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(program.losses().filters_without_value, 0);
        // Neither side holds and one had no value: counted.
        assert!(program
            .feed_json("Order", br#"{"id": "c"}"#)
            .unwrap()
            .is_empty());
        assert_eq!(program.losses().filters_without_value, 1);
    }

    #[test]
    fn a_merge_filter_dropped_for_want_of_a_value_is_counted() {
        let mut program = Program::compile(&format!(
            "{ORDER}stream Big = merge(stream O = Order.where(total > 250.0))\n    .emit(id: id)\n"
        ))
        .unwrap();
        program
            .feed_json("Order", br#"{"id": "a", "total": 1.0}"#)
            .unwrap();
        assert_eq!(program.losses().filters_without_value, 0);
        assert!(program
            .feed_json("Order", br#"{"id": "c"}"#)
            .unwrap()
            .is_empty());
        assert_eq!(program.losses().filters_without_value, 1);
    }

    #[test]
    fn losses_count_since_the_program_was_built_across_a_restore() {
        let vpl = "event A:\n    k: int\nevent B:\n    k: int\n\n\
             stream M = A as a -> B where k == a.k as b\n    .within(1h)\n    .emit(k: a.k)\n\
             stream F = B\n    .where(k > 0)\n    .emit(k: k)\n";
        let at = |i: i64| format!("2026-11-27T10:00:{i:02}Z");
        let mut other = Program::compile(vpl).unwrap();
        other.set_max_runs(1);
        for i in 0..3 {
            let json = format!(r#"{{"k": {i}, "@timestamp": "{}"}}"#, at(i));
            other.feed_json("A", json.as_bytes()).unwrap();
        }
        assert_eq!(other.losses().runs_dropped, 2);
        let snapshot = other.snapshot().unwrap();

        let mut program = Program::compile(vpl).unwrap();
        program.set_max_runs(1);
        for i in 0..4 {
            let json = format!(r#"{{"k": {i}, "@timestamp": "{}"}}"#, at(i));
            program.feed_json("A", json.as_bytes()).unwrap();
        }
        program
            .feed_json("B", br#"{"@timestamp": "2026-11-27T10:00:05Z"}"#)
            .unwrap();
        let before = program.losses();
        assert_eq!(before.runs_dropped, 3);
        // The `B` without `k`: once by `F`'s `.where()`, once by the step
        // `B where k == a.k` the open run waits at.
        assert_eq!(before.filters_without_value, 2);

        program.restore(&snapshot).unwrap();
        assert_eq!(
            program.losses(),
            before,
            "a restore neither resets nor imports"
        );
        let json = format!(r#"{{"k": 9, "@timestamp": "{}"}}"#, at(20));
        program.feed_json("A", json.as_bytes()).unwrap();
        assert_eq!(program.losses().runs_dropped, before.runs_dropped + 1);
    }

    #[test]
    fn a_parse_error_is_a_parse_error() {
        let err = Program::check("stream = = =").unwrap_err();
        assert!(matches!(err, Error::Parse(_)), "{err}");
    }

    /// `varpulis check` prints this error: the hint is what says what to
    /// write (review of #338).
    #[test]
    fn a_parse_error_carries_its_hint() {
        let err =
            Program::check("stream S = A where v > base .log()\n    .emit(v: v)\n").unwrap_err();
        let text = err.to_string();
        assert!(
            text.contains("\n  hint: for the function, write `log(base)`"),
            "{text}"
        );
    }

    /// H44: an `.emit()` that names an `event_type` is published with it,
    /// one `event_type` key in the envelope's place, and so is an `.emit as
    /// T`. Inside the engine the event keeps the stream's name, or `T`, and
    /// the streams that read it read it by that name.
    #[test]
    fn a_named_event_type_is_published_once_and_the_event_keeps_its_own() {
        let mut program = Program::compile(
            "event A:\n    x: int\n\nevent B:\n    x: int\n\nevent Alert:\n    y: int\n\n\
             stream S = A\n    .emit(event_type: \"Z\", y: x)\n\n\
             stream T = B\n    .emit as Alert(event_type: 7, y: x)\n\n\
             stream U = B\n    .emit as Note(y: x)\n\n\
             stream D = S\n    .emit(n: y)\n\n\
             stream E = Alert\n    .emit(m: y)\n\n\
             event Note:\n    y: int\n",
        )
        .unwrap();
        let mut out = program
            .feed_json("A", br#"{"ts":1770201000000,"x":1}"#)
            .unwrap();
        out.extend(
            program
                .feed_json("B", br#"{"ts":1770201000000,"x":2}"#)
                .unwrap(),
        );
        let mut got: Vec<(String, String, String)> = out
            .iter()
            .map(|e| {
                (
                    e.stream.clone(),
                    e.event.event_type.to_string(),
                    String::from_utf8(e.to_payload()).unwrap(),
                )
            })
            .collect();
        got.sort();
        let at = r#""timestamp":"2026-02-04T10:30:00Z""#;
        assert_eq!(
            got,
            vec![
                (
                    "D".into(),
                    "D".into(),
                    format!(r#"{{"event_type":"D",{at},"n":1}}"#)
                ),
                (
                    "E".into(),
                    "E".into(),
                    format!(r#"{{"event_type":"E",{at},"m":2}}"#)
                ),
                (
                    "S".into(),
                    "S".into(),
                    format!(r#"{{"event_type":"Z",{at},"y":1}}"#)
                ),
                (
                    "T".into(),
                    "Alert".into(),
                    format!(r#"{{"event_type":7,{at},"y":2}}"#)
                ),
                (
                    "U".into(),
                    "Note".into(),
                    format!(r#"{{"event_type":"Note",{at},"y":2}}"#)
                ),
            ]
        );
    }

    /// Three streams, in an order that is not the one of their names.
    const THREE: &str = "event A:\n    v: int\n\n\
                         stream Zeta = A\n    .where(v > 0)\n    .emit(v: v)\n\n\
                         connector Out = console()\n\n\
                         stream Alpha = A\n    .to(Out)\n\n\
                         stream Mid = Alpha\n    .emit(v: v)\n";

    #[test]
    fn the_streams_are_the_ones_the_engine_runs_in_the_order_written() {
        let program = Program::compile(THREE).unwrap();
        assert_eq!(program.streams(), ["Zeta", "Alpha", "Mid"]);
        let mut runs = program.engine.stream_names();
        runs.sort_unstable();
        assert_eq!(runs, ["Alpha", "Mid", "Zeta"]);
        assert!(Program::compile(ORDER).unwrap().streams().is_empty());
    }

    #[test]
    fn the_graph_has_a_node_for_each_source_and_each_operator() {
        let graph = Program::compile(THREE).unwrap().graph().unwrap();
        let nodes: Vec<_> = graph.nodes.iter().map(|n| n.node_type.as_str()).collect();
        assert_eq!(
            nodes,
            ["source", "filter", "emit", "source", "sink", "source", "emit"]
        );
        let edge = |e: &GraphEdge| format!("{} {}", e.source, e.target);
        let edges: Vec<_> = graph.edges.iter().map(edge).collect();
        assert_eq!(edges, ["n0 n1", "n1 n2", "n3 n4", "n5 n6"]);
    }

    /// A trace starts when the host asks for it, gives each entry once, and
    /// stops when the host says so.
    #[test]
    fn a_trace_is_kept_from_when_it_is_asked_for_until_it_is_taken() {
        let mut program = Program::compile(THREE).unwrap();
        let feed = |program: &mut Program, v: i64| {
            let event = Event::new("A").with_field("v", v);
            program.feed(event).unwrap();
            program.take_trace()
        };
        assert!(
            feed(&mut program, 1).is_empty(),
            "no trace unless asked for"
        );
        program.set_trace(true);
        for (v, passes) in [(1, true), (-1, false)] {
            let entries = feed(&mut program, v);
            let matched: Vec<_> = (entries.iter())
                .filter_map(|e| match e {
                    TraceEntry::StreamMatched { stream_name, .. } => Some(stream_name.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(matched, ["Zeta", "Alpha", "Mid"], "{entries:?}");
            let filter = entries.iter().find_map(|e| match e {
                TraceEntry::OperatorResult { passed, .. } => Some(*passed),
                _ => None,
            });
            assert_eq!(filter, Some(passes), "{entries:?}");
            assert!(program.take_trace().is_empty());
        }
        program.set_trace(false);
        assert!(feed(&mut program, 1).is_empty());
    }

    #[test]
    fn json_routing_keys_become_type_and_time_and_the_rest_become_fields() {
        let ev = event_from_json(
            "Fallback",
            br#"{"event_type": "Order", "@timestamp": "2026-09-21T10:00:00Z",
                 "id": "SO#1", "n": 2, "price": 1.5, "ok": true,
                 "shipping_address": {"country": "France"}, "items": [1, 2]}"#,
        )
        .unwrap();
        assert_eq!(&*ev.event_type, "Order");
        assert_eq!(ev.timestamp.to_rfc3339(), "2026-09-21T10:00:00+00:00");
        assert!(
            ev.data.get("event_type").is_none(),
            "the type is not a field"
        );
        assert_eq!(ev.data.get("n"), Some(&Value::Int(2)));
        assert_eq!(ev.data.get("price"), Some(&Value::Float(1.5)));
        assert_eq!(ev.data.get("ok"), Some(&Value::Bool(true)));
        assert!(
            matches!(ev.data.get("shipping_address"), Some(Value::Map(_))),
            "nested objects are kept as maps"
        );
        assert!(matches!(ev.data.get("items"), Some(Value::Array(_))));

        let ev = event_from_json("Fallback", br#"{"x": 1}"#).unwrap();
        assert_eq!(&*ev.event_type, "Fallback");

        // Not an object: an event with no fields.
        let ev = event_from_json("Fallback", b"[1, 2]").unwrap();
        assert!(ev.data.is_empty());
        assert_eq!(&*ev.event_type, "Fallback");

        let err = event_from_json("Fallback", b"{not json").unwrap_err();
        assert!(matches!(err, Error::Event(_)));
    }
}
