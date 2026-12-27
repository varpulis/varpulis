//! The engine, for Python. The package that a program imports is
//! `python/varpulis/__init__.py`: it speaks of events and results as `dict`s,
//! and gives this module bytes of JSON.

#[pyo3::pymodule]
mod _varpulis {
    use std::sync::Mutex;
    use std::time::Duration;

    use pyo3::exceptions::PyValueError;
    use pyo3::prelude::*;
    use pyo3::types::PyBytes;
    use varpulis_engine::{CompileOptions, Emit, Program, TimeHint, TimerClock, Utc};

    pyo3::create_exception!(
        varpulis,
        Error,
        PyValueError,
        "A program that is refused, or an event or a state that cannot be read."
    );

    #[pymodule_init]
    fn init(module: &Bound<'_, PyModule>) -> PyResult<()> {
        module.add("Error", module.py().get_type::<Error>())?;
        module.add("__version__", env!("CARGO_PKG_VERSION"))
    }

    fn refused(error: varpulis_engine::Error) -> PyErr {
        Error::new_err(error.to_string())
    }

    /// The results of a call, each as its JSON.
    type Given = Result<Vec<Emit>, varpulis_engine::Error>;

    /// A program and its state. One thread at a time runs it, and the others of
    /// the interpreter go on meanwhile.
    #[pyclass(frozen)]
    #[derive(Debug)]
    struct Engine {
        program: Mutex<Program>,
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
            work: impl FnOnce(&mut Program) -> Result<T, varpulis_engine::Error> + Send,
        ) -> PyResult<T> {
            py.detach(|| match self.program.lock() {
                Ok(mut program) => work(&mut program).map_err(refused),
                Err(_) => Err(Error::new_err(
                    "the program ended on an error of the engine's: make a new one",
                )),
            })
        }

        fn results<'py>(
            &self,
            py: Python<'py>,
            work: impl FnOnce(&mut Program) -> Given + Send,
        ) -> PyResult<Vec<Bound<'py, PyBytes>>> {
            let payloads = self.with(py, |program| {
                Ok(work(program)?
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
        fn new(vpl: &str, idle: Option<f64>) -> PyResult<Self> {
            let clock = match idle {
                Some(_) => TimerClock::Host,
                None => TimerClock::EventTime,
            };
            let grace = idle.map(Duration::try_from_secs_f64).transpose();
            let grace = grace.map_err(|e| PyValueError::new_err(format!("idle: {e}")))?;
            let options = CompileOptions::new().timer_clock(clock);
            let mut program = Program::compile_with(vpl, &options).map_err(refused)?;
            program.set_idle_grace(grace.filter(|grace| !grace.is_zero()));
            Ok(Self {
                live: idle.is_some(),
                warnings: program.warnings().to_vec(),
                streams: program.streams().to_vec(),
                program: Mutex::new(program),
            })
        }

        /// Feed one event. `event_type` is the type of one that names none;
        /// without it the payload gives its own, as `varpulis simulate` reads it.
        fn feed<'py>(
            &self,
            py: Python<'py>,
            payload: &[u8],
            event_type: Option<&str>,
        ) -> PyResult<Vec<Bound<'py, PyBytes>>> {
            self.results(py, |program| {
                if !self.live {
                    return match event_type {
                        Some(event_type) => program.feed_json(event_type, payload),
                        None => {
                            let event = program.read_json(payload)?;
                            program.feed(event)
                        }
                    };
                }
                let mut given = program.fire_due(Utc::now())?;
                given.extend(match event_type {
                    Some(event_type) => {
                        program.feed_json_at(event_type, payload, TimeHint::None, Utc::now())?
                    }
                    None => {
                        let event = program.read_json(payload)?;
                        program.feed_at(event, Utc::now())?
                    }
                });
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
            self.results(py, |program| {
                let now = Utc::now();
                let mut given = program.fire_due(now)?;
                given.extend(program.tick_at(now)?);
                Ok(given)
            })
        }

        fn end<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyBytes>>> {
            self.results(py, Program::end_of_input)
        }

        fn snapshot<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
            let state = self.with(py, |program| program.snapshot())?;
            Ok(PyBytes::new(py, &state))
        }

        fn restore(&self, py: Python<'_>, state: &[u8]) -> PyResult<()> {
            self.with(py, |program| program.restore(state))
        }

        fn losses(&self, py: Python<'_>) -> PyResult<Vec<(&'static str, u64)>> {
            self.with(py, |program| Ok(program.losses().iter().collect()))
        }
    }
}
