//! The engine most tests drive: `varpulis_runtime::Engine`, whose results go
//! to a channel the test reads.

#![allow(dead_code)] // each test binary uses a different subset

use std::ops::{Deref, DerefMut};
use std::sync::mpsc::Sender;

use varpulis_runtime::engine::error::EngineError;
use varpulis_runtime::event::Event;

/// An engine that sends what each call gives, in the order it gives it. For
/// everything else it is the engine.
#[derive(Debug)]
pub struct Engine {
    engine: varpulis_runtime::Engine,
    results: Sender<Event>,
}

impl Engine {
    pub fn new(results: Sender<Event>) -> Self {
        Self {
            engine: varpulis_runtime::Engine::new_sync(),
            results,
        }
    }

    /// One event, as a batch of its own.
    pub fn process(&mut self, event: Event) -> Result<(), EngineError> {
        self.process_batch(vec![event])
    }

    pub fn process_batch(&mut self, events: Vec<Event>) -> Result<(), EngineError> {
        let done = self.engine.process_batch_sync(events);
        self.send_results();
        done
    }

    pub fn flush_watermark(&mut self) -> Result<(), EngineError> {
        let done = self.engine.flush_watermark_sync();
        self.send_results();
        done
    }

    pub fn flush_final_watermark(&mut self) -> Result<(), EngineError> {
        let done = self.engine.flush_final_watermark_sync();
        self.send_results();
        done
    }

    pub fn flush_end_of_input(&mut self) -> Result<(), EngineError> {
        let done = self.engine.flush_end_of_input_sync();
        self.send_results();
        done
    }

    fn send_results(&mut self) {
        for result in self.engine.take_collected_outputs() {
            // A test that reads no results has dropped its end.
            let _ = self.results.send(result);
        }
    }
}

impl Deref for Engine {
    type Target = varpulis_runtime::Engine;

    fn deref(&self) -> &Self::Target {
        &self.engine
    }
}

impl DerefMut for Engine {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.engine
    }
}

/// A call on the engine itself, `process_batch_sync` say, leaves its results
/// with it, and a test that looks for them on the channel sees none.
impl Drop for Engine {
    fn drop(&mut self) {
        let left = self.engine.take_collected_outputs();
        assert!(
            left.is_empty() || std::thread::panicking(),
            "results that never went to the channel: {left:?}"
        );
    }
}
