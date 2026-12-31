//! `simulate`: one run of a program over a `.evt` text, as `varpulis
//! simulate` runs it.
//!
//! The program is checked as `varpulis check` checks it (parse, semantic
//! validator, what this engine runs), compiled with timers on event time,
//! fed every event of the file in order, then closed with `end_of_input`.
//! Every emit of every stream is returned, in the sink's own JSON encoding,
//! with where it goes and the engine's loss counters. This is the run the
//! playground examples' golden test
//! (`crates/varpulis-engine/tests/playground_examples.rs`) pins, so the page
//! shows what that test asserts.

use serde::Serialize;
use varpulis_core::validate::support::{check_engine_support, EngineSupport};
use varpulis_core::validate::{diagnostic_position, Diagnostic, Severity};
use varpulis_engine::{Emit, LossCounters};
use varpulis_runtime::event_file::StreamingEventReader;

/// One message about the program or the events, with where it points.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Note {
    /// `"error"` or `"warning"`.
    pub severity: &'static str,
    /// `"program"` or `"events"`: the text the position is in.
    pub file: &'static str,
    /// 1-based line, when the message has a position.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    /// 1-based column, when the message has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column: Option<usize>,
    /// The validator's code (`E100`, ...), when it has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<&'static str>,
    /// What is wrong.
    pub message: String,
    /// How to fix it, when the parser or validator says.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

/// What the engine let go of without an error. Always all of them, zeros
/// included, so that nothing is lost in silence.
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct Losses {
    /// Pattern runs not opened because the pattern held its maximum, or that made
    /// room there and whose next event then came.
    pub runs_dropped: u64,
    /// Open runs closed early to make room for a new one.
    pub runs_evicted: u64,
    /// Events a join let go of while a match could still take them: the
    /// first it took of a source's key, for each one past the 1,000 it
    /// holds. Once per event at each join.
    pub join_events_evicted: u64,
    /// Events an `and` let go of while an operand could still take them: the
    /// oldest that a run holds waiting for a sibling, for each one past the 20
    /// it holds. Once per event that comes at each pattern.
    pub and_events_evicted: u64,
    /// Events discarded because a condition had no value: a `.where()`, a
    /// `.pattern()` matcher, or a sequence step's condition, once per event
    /// however many runs waited at the step.
    pub filters_without_value: u64,
    /// Timer periods passed without firing because the clock jumped.
    pub timer_periods_skipped: u64,
    /// Events an evaluation failed for because a user-function call nested
    /// past the limit (64 calls in WebAssembly), once per event per
    /// operator. This counter and `filters_without_value` count judgments,
    /// one per event at each operator that judged it, so one event can
    /// count at several operators.
    pub calls_cut: u64,
    /// Values left out because their expression had none: a field of an
    /// `.emit()`, a `.select()` or an `emit` statement, an event an
    /// aggregate skipped (`max(x ** 2)` past the integers). Once per value
    /// at each operator that leaves it out.
    pub values_left_out: u64,
    /// Events a `.to()` did not give because the topic it computes had no
    /// value on them. Once per event at each `.to()`.
    pub outputs_without_topic: u64,
    /// Statements of a function body that decided on a value they lacked:
    /// an `if`, an `elif` or a `while` whose condition does not hold for
    /// want of a value (it is not `true` or `false`, or it is `false`
    /// because a part of an `and` or an `or` has none), a `for` over a range
    /// whose bound has no value as an integer or over a value that is not a
    /// list, a map or an integer, a `:=`, a `var`, a `let` or a `const` whose
    /// value has none. Once each time a stream's operator runs one.
    pub statements_without_value: u64,
    /// Events whose time fields gave no time in an accepted form: placed at
    /// the latest time read of their type, else of any type, else at their
    /// arrival, with no value for `timestamp`.
    pub times_unreadable: u64,
    /// Events dropped for coming too late: behind the watermark past a
    /// stream's `.allowed_lateness()`, or at a time window, stamped before
    /// the end of a window that has given its result, or opening a window
    /// whose end the clock had already passed. Once per event at each place
    /// that drops it.
    pub late_events: u64,
    /// Events a sequence's open run did not take because they are stamped
    /// before the latest event the run had taken, when the run could have
    /// taken them in a step. Once per event at each pattern.
    pub sequence_steps_out_of_order: u64,
    /// Events a stream read without waiting for what was due before them, as
    /// many already waiting as may (10,000). Once per event at each stream.
    pub events_read_early: u64,
    /// JSON events that came in without all they were written with, for
    /// going past a limit of an input: 1,024 fields, a text of 262,144
    /// bytes, a list of 10,000 elements, 32 levels. Once per event.
    pub inputs_cut: u64,
    /// Events that a closure took past the twenty it lists, where what comes after it
    /// asks each: such an event waits for nothing. Once per event at each stream.
    pub closure_events_unasked: u64,
    /// Runs that came behind others of their sequence and went on, or ended, without all
    /// that was to come to them, for want of room. Once per run that ends so, and for
    /// each event that one takes from before what its sequence has let go.
    pub late_runs_cut: u64,
    /// Windows events that streams read by two names, that of their log
    /// (`WindowsSecurity`) and their own (`WinEvent5145`): they came under their
    /// own, and the streams on the other did not see them. Or by two names that
    /// their log has: they came under the first that the engine knows. Once per event.
    pub events_by_one_name: u64,
}

impl From<LossCounters> for Losses {
    fn from(l: LossCounters) -> Self {
        Self {
            runs_dropped: l.runs_dropped,
            runs_evicted: l.runs_evicted,
            join_events_evicted: l.join_events_evicted,
            and_events_evicted: l.and_events_evicted,
            filters_without_value: l.filters_without_value,
            timer_periods_skipped: l.timer_periods_skipped,
            calls_cut: l.calls_cut,
            values_left_out: l.values_left_out,
            outputs_without_topic: l.outputs_without_topic,
            statements_without_value: l.statements_without_value,
            times_unreadable: l.times_unreadable,
            late_events: l.late_events,
            sequence_steps_out_of_order: l.sequence_steps_out_of_order,
            events_read_early: l.events_read_early,
            inputs_cut: l.inputs_cut,
            closure_events_unasked: l.closure_events_unasked,
            late_runs_cut: l.late_runs_cut,
            events_by_one_name: l.events_by_one_name,
        }
    }
}

/// Where an emit goes: the `.to()` it goes by.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct SentTo {
    /// The connector the `.to()` names.
    pub connector: String,
    /// The topic of that event, when the `.to()` or its connector names one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
}

/// The result of one run.
#[derive(Debug, Serialize)]
pub struct Outcome {
    /// The run went to the end of the input.
    pub ok: bool,
    /// Errors stop the run; warnings do not.
    pub notes: Vec<Note>,
    /// Events read from the `.evt` text and fed.
    pub events_in: usize,
    /// Every emit, `{"event_type", "timestamp", fields...}`.
    pub emits: Vec<serde_json::Value>,
    /// Where each of them goes, in the same order: `None` by no `.to()`.
    pub sent_to: Vec<Option<SentTo>>,
    /// What the engine let go of, zeros included.
    pub losses: Losses,
}

impl Outcome {
    fn stopped(notes: Vec<Note>) -> Self {
        Self {
            ok: false,
            notes,
            events_in: 0,
            emits: Vec::new(),
            sent_to: Vec::new(),
            losses: Losses::default(),
        }
    }
}

fn error(file: &'static str, message: String) -> Note {
    Note {
        severity: "error",
        file,
        line: None,
        column: None,
        code: None,
        message,
        hint: None,
    }
}

fn from_diagnostic(vpl: &str, d: &Diagnostic) -> Note {
    let (line, column) = diagnostic_position(vpl, d.span.start);
    let mut hint = d.hint.clone();
    for rel in &d.related {
        let (rl, rc) = diagnostic_position(vpl, rel.span.start);
        let extra = format!("{rl}:{rc}: {}", rel.message);
        hint = Some(match hint {
            Some(h) => format!("{h}\n{extra}"),
            None => extra,
        });
    }
    Note {
        severity: match d.severity {
            Severity::Error => "error",
            Severity::Warning => "warning",
        },
        file: "program",
        line: Some(line),
        column: Some(column),
        code: d.code,
        message: d.message.clone(),
        hint,
    }
}

fn from_parse_error(vpl: &str, e: &varpulis_parser::ParseError) -> Note {
    let (offset, _) = e.source_span(vpl);
    let (line, column) = diagnostic_position(vpl, offset);
    let message = match e {
        varpulis_parser::ParseError::Located { message, .. } => message.clone(),
        other => other.to_string(),
    };
    Note {
        severity: "error",
        file: "program",
        line: Some(line),
        column: Some(column),
        code: None,
        message,
        hint: e.hint().map(str::to_string),
    }
}

/// The reader of event files reports `... line N: ...`; the number is lifted
/// out so the page can point at the line.
fn from_events_error(message: String) -> Note {
    let line = message
        .find("line ")
        .map(|i| &message[i + 5..])
        .and_then(|rest| {
            let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
            digits.parse::<usize>().ok()
        });
    Note {
        line,
        ..error("events", message)
    }
}

/// Run `vpl` over the `.evt` text `events`. See the module documentation.
pub fn run(vpl: &str, events: &str) -> Outcome {
    // The check `varpulis check` makes: parse, validator, engine support.
    let ast = match varpulis_parser::parse(vpl) {
        Ok(ast) => ast,
        Err(e) => return Outcome::stopped(vec![from_parse_error(vpl, &e)]),
    };
    let mut notes: Vec<Note> = varpulis_core::validate::validate(vpl, &ast)
        .diagnostics
        .iter()
        .chain(
            check_engine_support(&ast, EngineSupport::WITH_TIMERS)
                .diagnostics
                .iter(),
        )
        .map(|d| from_diagnostic(vpl, d))
        .collect();
    if notes.iter().any(|n| n.severity == "error") {
        return Outcome::stopped(notes);
    }

    // The run `varpulis simulate` makes.
    let mut program = match crate::compile(vpl) {
        Ok(p) => p,
        Err(e) => {
            notes.push(error("program", e.to_string()));
            return Outcome::stopped(notes);
        }
    };
    // All the events first, so that a line that is none stops the run
    // before it gives anything.
    let mut reader = StreamingEventReader::new(events.as_bytes())
        .for_types(program.types_read(), program.event_types());
    let events = match reader.by_ref().collect::<Result<Vec<_>, _>>() {
        Ok(events) => events,
        Err(e) => {
            notes.push(from_events_error(e));
            return Outcome::stopped(notes);
        }
    };
    let events_in = events.len();
    let (mut emits, mut sent_to) = (Vec::new(), Vec::new());
    let mut give = |out: Vec<Emit>| {
        for emit in out {
            emits.push(emit.to_json());
            sent_to.push(emit.sink.map(|sink| SentTo {
                connector: sink.connector_name,
                topic: sink.topic,
            }));
        }
    };
    let mut failed = None;
    for event in events {
        match program.feed(event) {
            Ok(out) => give(out),
            Err(e) => {
                failed = Some(e);
                break;
            }
        }
    }
    if failed.is_none() {
        match program.end_of_input() {
            Ok(out) => give(out),
            Err(e) => failed = Some(e),
        }
    }
    let mut losses = Losses::from(program.losses());
    // The events were cut, and named, as the file was read, before the program
    // had them.
    losses.inputs_cut += reader.inputs_cut();
    losses.events_by_one_name += reader.events_by_one_name();
    let ok = failed.is_none();
    if let Some(e) = failed {
        notes.push(error("events", e.to_string()));
    }
    Outcome {
        ok,
        notes,
        events_in,
        emits,
        sent_to,
        losses,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VPL: &str = "event T:\n    x: int\n\nstream S = T .where(x > 10) .emit(v: x)\n";

    #[test]
    fn runs_on_event_time() {
        let out = run(VPL, "@0s T { x: 5 }\n@2s T { x: 42 }\n");
        assert!(out.ok, "{:?}", out.notes);
        assert_eq!(out.events_in, 2);
        assert_eq!(out.emits.len(), 1);
        assert_eq!(out.emits[0]["v"], 42);
        assert_eq!(out.emits[0]["timestamp"], "1970-01-01T00:00:02Z");
        assert_eq!(out.losses, Losses::default());
    }

    #[test]
    fn each_emit_says_where_it_goes() {
        let vpl = "connector Bus = kafka(topic: \"all\")\n\
                   stream S = T .to(Bus, topic: k) .to(Bus) .where(n > 1)\n";
        let out = run(vpl, "@0s T { k: \"a\", n: 1 }\n@1s T { k: \"b\", n: 2 }\n");
        assert!(out.ok, "{:?}", out.notes);
        let to = |topic: &str| {
            Some(SentTo {
                connector: "Bus".into(),
                topic: Some(topic.into()),
            })
        };
        assert_eq!(out.sent_to, [to("a"), to("all"), to("b"), to("all"), None]);
        let ns: Vec<_> = out.emits.iter().map(|e| e["n"].as_i64()).collect();
        assert_eq!(ns, [1, 1, 2, 2, 2].map(Some));
    }

    #[test]
    fn an_unreadable_time_counts_and_shows_in_the_output() {
        let vpl = "event T:\n    x: int\n\nstream S = T .where(x > 10) .emit(x: x, t: timestamp)\n";
        let out = run(
            vpl,
            "@1s T { x: 43 }\n{\"type\": \"T\", \"x\": 42, \"timestamp\": \"yesterday\"}\n",
        );
        assert!(out.ok, "{:?}", out.notes);
        assert_eq!(out.emits.len(), 2, "{:?}", out.emits);
        let (readable, unreadable) = (&out.emits[0], &out.emits[1]);
        assert_eq!(readable["t"], 1000, "{readable}");
        assert!(readable.get("@time_unreadable").is_none(), "{readable}");
        assert_eq!(unreadable["x"], 42, "{unreadable}");
        assert!(unreadable.get("t").is_none(), "{unreadable}");
        assert_eq!(unreadable["@time_unreadable"], true, "{unreadable}");
        assert_eq!(out.losses.times_unreadable, 1);
    }

    /// A join runs on the times its events carry, in either form a line gives
    /// them, and its losses are told: here an order too late for its window.
    #[test]
    fn a_join_runs_on_the_times_of_its_events() {
        let vpl = "stream Paid = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
                   .window(1m)\n    \
                   .emit(order: Order.id, ms: Payment.timestamp - Order.timestamp)\n";
        let out = run(
            vpl,
            "@0s Order { id: 1 }\n\
             {\"event_type\": \"Order\", \"timestamp\": 300000, \"id\": 2}\n\
             {\"event_type\": \"Payment\", \"timestamp\": \"1970-01-01T00:00:30Z\", \"id\": 1}\n\
             @330s Payment { id: 2 }\n\
             @10s Order { id: 3 }\n",
        );
        assert!(out.ok, "{:?}", out.notes);
        assert_eq!(out.emits.len(), 1, "{:?}", out.emits);
        let paid = &out.emits[0];
        assert_eq!(paid["order"], 2, "{paid}");
        assert_eq!(paid["ms"], 30_000, "{paid}");
        assert_eq!(paid["timestamp"], "1970-01-01T00:05:30Z");
        assert_eq!(
            out.losses,
            Losses {
                late_events: 2,
                ..Losses::default()
            }
        );
    }

    #[test]
    fn a_parse_error_points_at_its_line() {
        let out = run("event T:\n    x: int\n\nstream S = T .where(x > \n", "");
        assert!(!out.ok);
        let n = &out.notes[0];
        assert_eq!((n.severity, n.file), ("error", "program"));
        assert!(n.line.is_some_and(|l| l >= 4), "{n:?}");
        assert!(n.column.is_some());
    }

    #[test]
    fn a_forecast_is_refused_at_its_line() {
        let vpl = "stream S = A as a\n    -> B as b\n    .within(5m)\n    .forecast()\n    \
                   .emit(p: forecast_probability)\n";
        let out = run(vpl, "@0s A { x: 1 }\n@1s B { x: 2 }\n");
        assert!(!out.ok && out.emits.is_empty(), "{out:?}");
        let [n] = out.notes.as_slice() else {
            panic!("{:?}", out.notes);
        };
        assert_eq!((n.severity, n.code), ("error", Some("E090")), "{n:?}");
        assert_eq!((n.line, n.column), (Some(4), Some(5)), "{n:?}");
        assert!(n.hint.is_some(), "{n:?}");
    }

    #[test]
    fn an_events_error_points_at_its_line() {
        let out = run(VPL, "@0s T { x: 5 }\n@soon T { x: 1 }\n");
        assert!(!out.ok);
        let n = out.notes.last().unwrap();
        assert_eq!(n.file, "events");
        assert_eq!(n.line, Some(2), "{n:?}");
    }

    #[test]
    fn losses_are_counted() {
        // A field the event does not carry: the filter has no value.
        let out = run(VPL, "@0s T { y: 5 }\n");
        assert!(out.ok, "{:?}", out.notes);
        assert_eq!(out.losses.filters_without_value, 1);
        // A list of more elements than an event can hold.
        let list = vec!["1"; 10_001].join(",");
        let out = run(
            VPL,
            &format!("{{\"event_type\": \"T\", \"x\": 42, \"l\": [{list}]}}\n"),
        );
        assert!(out.ok, "{:?}", out.notes);
        assert_eq!(out.emits.len(), 1);
        assert_eq!(out.losses.inputs_cut, 1);
    }
}
