//! The engine, for Python. The package that a program imports is
//! `python/varpulis/__init__.py`: it speaks of events and results as `dict`s,
//! and gives this module bytes of JSON.
//!
//! The feature `python` holds it all: `maturin` builds with it, and a build of
//! the whole workspace needs no Python.

#![cfg(feature = "python")]

mod logs;

#[pyo3::pymodule]
mod _varpulis {
    use std::sync::Mutex;
    use std::time::Duration;

    use pyo3::exceptions::PyValueError;
    use pyo3::prelude::*;
    use pyo3::types::PyBytes;
    use varpulis_engine::{CompileOptions, DateTime, Emit, Program, TimerClock, Utc};

    use super::logs;

    pyo3::create_exception!(
        varpulis,
        Error,
        PyValueError,
        "A program that is refused, or an event or a state that cannot be read."
    );

    #[pymodule_init]
    fn init(module: &Bound<'_, PyModule>) -> PyResult<()> {
        logs::listen();
        module.add("Error", module.py().get_type::<Error>())?;
        module.add("__version__", env!("CARGO_PKG_VERSION"))
    }

    fn refused(error: varpulis_engine::Error) -> PyErr {
        Error::new_err(error.to_string())
    }

    /// The results of a call, each as its JSON.
    type Given = Result<Vec<Emit>, varpulis_engine::Error>;

    /// A program, and where a program that is not live stands in time.
    #[derive(Debug)]
    struct State {
        program: Program,
        /// The time of the last event that gave one.
        clock: Option<DateTime<Utc>>,
    }

    /// A program and its state. One thread at a time runs it, and the others of
    /// the interpreter go on meanwhile.
    #[pyclass(frozen)]
    #[derive(Debug)]
    struct Engine {
        state: Mutex<State>,
        /// Whether events are read as they happen, on the clock of the machine.
        live: bool,
        #[pyo3(get)]
        warnings: Vec<String>,
        #[pyo3(get)]
        streams: Vec<String>,
    }

    impl Engine {
        fn with<T: Send>(
            &self,
            py: Python<'_>,
            work: impl FnOnce(&mut State) -> Result<T, varpulis_engine::Error> + Send,
        ) -> PyResult<T> {
            let (result, lines) = py.detach(|| {
                let result = match self.state.lock() {
                    Ok(mut state) => work(&mut state).map_err(refused),
                    Err(_) => Err(Error::new_err(
                        "the program ended on an error of the engine's: make a new one",
                    )),
                };
                (result, logs::take())
            });
            // The program's lock is free: what listens may call the program.
            logs::say(py, lines)?;
            result
        }

        fn results<'py>(
            &self,
            py: Python<'py>,
            work: impl FnOnce(&mut State) -> Given + Send,
        ) -> PyResult<Vec<Bound<'py, PyBytes>>> {
            let payloads = self.with(py, |state| {
                Ok(work(state)?
                    .iter()
                    .map(Emit::to_payload)
                    .collect::<Vec<_>>())
            })?;
            Ok(payloads
                .iter()
                .map(|payload| PyBytes::new(py, payload))
                .collect())
        }
    }

    #[pymethods]
    impl Engine {
        /// `idle` makes the program live: for how many seconds an event type
        /// sends nothing before its clock goes on without it, 0 for never.
        #[new]
        fn new(py: Python<'_>, vpl: &str, idle: Option<f64>) -> PyResult<Self> {
            let clock = match idle {
                Some(_) => TimerClock::Host,
                None => TimerClock::EventTime,
            };
            let grace = idle.map(Duration::try_from_secs_f64).transpose();
            let grace = grace.map_err(|e| PyValueError::new_err(format!("idle: {e}")))?;
            let options = CompileOptions::new().timer_clock(clock);
            let program = Program::compile_with(vpl, &options);
            logs::say(py, logs::take())?;
            let mut program = program.map_err(refused)?;
            program.set_idle_grace(grace.filter(|grace| !grace.is_zero()));
            Ok(Self {
                live: idle.is_some(),
                warnings: program.warnings().to_vec(),
                streams: program.streams().to_vec(),
                state: Mutex::new(State {
                    program,
                    clock: None,
                }),
            })
        }

        /// Feed one event. `event_type` is the type of one that has no
        /// `event_type` field; without it the payload gives its own, as
        /// `varpulis simulate` reads it.
        ///
        /// An event without a time, in a program that is not live, is at the
        /// time of the last one that gave one, and at the machine's while none
        /// has.
        fn feed<'py>(
            &self,
            py: Python<'py>,
            payload: &[u8],
            event_type: Option<&str>,
        ) -> PyResult<Vec<Bound<'py, PyBytes>>> {
            self.results(py, |state| {
                let now = Utc::now();
                let at = match state.clock {
                    Some(clock) if !self.live => clock,
                    _ => now,
                };
                let event = state.program.read_json_at(event_type, payload, at)?;
                if !self.live {
                    // One that gave no time, or none that can be read, is at `at`.
                    if event.timestamp != at {
                        state.clock = Some(event.timestamp);
                    }
                    return state.program.feed(event);
                }
                // The event is read first: one that cannot be takes no result
                // of a timer with it.
                let mut given = state.program.fire_due(now)?;
                given.extend(state.program.feed_at(event, now)?);
                Ok(given)
            })
        }

        /// Move a live program to the time of the machine's clock.
        fn tick<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyBytes>>> {
            if !self.live {
                return Err(Error::new_err(
                    "the time of this program is that of its events: Program(vpl, live=True) \
                     goes by the clock",
                ));
            }
            self.results(py, |state| {
                let now = Utc::now();
                let mut given = state.program.fire_due(now)?;
                given.extend(state.program.tick_at(now)?);
                Ok(given)
            })
        }

        fn end<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyBytes>>> {
            self.results(py, |state| state.program.end_of_input())
        }

        fn snapshot<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
            let state = self.with(py, |state| state.program.snapshot())?;
            Ok(PyBytes::new(py, &state))
        }

        fn restore(&self, py: Python<'_>, state: &[u8]) -> PyResult<()> {
            self.with(py, |held| {
                held.program.restore(state)?;
                held.clock = None;
                Ok(())
            })
        }

        fn losses(&self, py: Python<'_>) -> PyResult<Vec<(&'static str, u64)>> {
            self.with(py, |state| Ok(state.program.losses().iter().collect()))
        }
    }
}
