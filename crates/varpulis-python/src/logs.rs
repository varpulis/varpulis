//! What a program logs, for Python's `logging`.
//!
//! The engine writes with `tracing`. The module has its own copy of it, and
//! listens: each line waits on the thread that ran the program, until the
//! program is free and the line goes to the logger `varpulis`.

use std::cell::RefCell;
use std::fmt::{self, Write};

use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use varpulis_runtime::engine::{PROGRAM_LOG_TARGET, VALIDATOR_LOG_TARGET};

/// A line for `logging`: its level there, and its text.
pub(crate) type Line = (u8, String);

thread_local! {
    static LINES: RefCell<Vec<Line>> = const { RefCell::new(Vec::new()) };
}

/// Listen to what the engine writes, from here on.
pub(crate) fn listen() {
    // It fails only when the module listens already.
    let _ = tracing::subscriber::set_global_default(Lines);
}

/// The lines written on this thread since the last call.
pub(crate) fn take() -> Vec<Line> {
    LINES.take()
}

/// Give the lines to the logger `varpulis`. What it raises is reported as an
/// error that cannot be raised: the call keeps its results. What is not an
/// `Exception` (Ctrl-C, an exit) is raised by the call.
pub(crate) fn say(py: Python<'_>, lines: Vec<Line>) -> PyResult<()> {
    if lines.is_empty() {
        return Ok(());
    }
    let logger = py
        .import("logging")
        .and_then(|logging| logging.call_method1("getLogger", ("varpulis",)));
    let logger = match logger {
        Ok(logger) => logger,
        Err(error) => {
            error.write_unraisable(py, None);
            return Ok(());
        }
    };
    for (level, text) in lines {
        if let Err(error) = logger.call_method1("log", (level, "%s", text)) {
            if !error.is_instance_of::<PyException>(py) {
                return Err(error);
            }
            error.write_unraisable(py, Some(&logger));
        }
    }
    Ok(())
}

/// Keeps what the command `varpulis` shows: every line of the program's
/// `.log()` and `.alert()`, the engine's warnings, and not the validator's,
/// which are the program's `warnings`.
struct Lines;

impl Subscriber for Lines {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event()
            && metadata.target() != VALIDATOR_LOG_TARGET
            && (metadata.target() == PROGRAM_LOG_TARGET || *metadata.level() <= Level::WARN)
    }

    fn event(&self, event: &Event<'_>) {
        let level = match *event.metadata().level() {
            Level::ERROR => 40,
            Level::WARN => 30,
            Level::INFO => 20,
            Level::DEBUG => 10,
            Level::TRACE => 5,
        };
        let mut text = Text::default();
        event.record(&mut text);
        let line = text.message + &text.fields;
        LINES.with_borrow_mut(|lines| lines.push((level, line)));
    }

    // No span is enabled.
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// An event's text: its message, then ` name=value` for each other field.
#[derive(Default)]
struct Text {
    message: String,
    fields: String,
}

impl Visit for Text {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        // Writing in a `String` does not fail.
        let _ = if field.name() == "message" {
            write!(self.message, "{value:?}")
        } else {
            write!(self.fields, " {}={value:?}", field.name())
        };
    }
}
