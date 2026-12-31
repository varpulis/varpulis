// SPDX-License-Identifier: MIT OR Apache-2.0
#![allow(missing_docs)]
//! # Varpulis Runtime
//!
//! The engine that runs a VPL program: it takes events, a batch at a time, on
//! the thread that calls it, and gives what the program outputs. It opens no
//! connection, reads no file but the models a program names, and has no
//! runtime of its own: its host feeds it, sends what it outputs, and keeps its
//! snapshots. `varpulis-engine` is that engine behind a small stable API, for
//! a host; `varpulis-cli` and `varpulis-engine-wasm` are two hosts.
//!
//! ## Quick start
//!
//! ```rust
//! use varpulis_runtime::{Engine, Event};
//!
//! let program = varpulis_parser::parse(
//!     r#"
//!     stream HighTemp = SensorReading
//!         .where(temperature > 100)
//!         .emit(sensor: sensor_id, temp: temperature)
//!     "#,
//! )
//! .unwrap();
//!
//! let mut engine = Engine::new_sync();
//! engine.load(&program).unwrap();
//!
//! let event = Event::new("SensorReading")
//!     .with_field("temperature", 105.5)
//!     .with_field("sensor_id", "S1");
//! let mut outputs = engine.process_batch_sync_collect(vec![event]).unwrap();
//!
//! // At the end of a bounded input, what the open windows hold.
//! engine.flush_end_of_input_sync().unwrap();
//! outputs.extend(engine.take_collected_outputs());
//!
//! assert_eq!(outputs.len(), 1);
//! assert_eq!(&*outputs[0].event_type, "HighTemp");
//! ```
//!
//! ## Modules
//!
//! - [`engine`] loads a program and runs it
//! - [`event`] has the event and its fields, [`event_file`] the `.evt` format
//! - [`sase`] matches patterns: sequences, Kleene closures, negation
//! - [`window`], [`join`] and [`aggregation`] are the windows, the joins and
//!   the aggregates, [`simd`] the arithmetic under them
//! - [`hamlet`], [`greta`] and [`zdd_unified`] aggregate trends over many
//!   queries
//! - [`scoring`] gives the scores of a model
//! - [`persistence`] says what a snapshot holds, [`codec`] writes its bytes
//!
//! ## Features
//!
//! | Feature | What it adds |
//! |---------|--------------|
//! | `binary-codec` | Snapshots in MessagePack |
//! | `onnx`, `gpu` | `.score()` with an ONNX model |
//! | `wasm-udf` | User functions in WebAssembly |

pub mod aggregation;
pub mod codec;
pub mod engine;
pub mod event;
pub mod event_file;
mod field_names;
pub mod greta;
pub mod limits;
pub use varpulis_hamlet as hamlet;
pub mod join;
pub mod persistence;
pub use varpulis_sase as sase;
pub mod sase_persistence;
pub mod scoring;
pub mod sequence;
pub use varpulis_simd as simd;
pub mod udf;
pub mod vpl_test;
#[cfg(feature = "wasm-udf")]
pub mod wasm_udf;
pub mod watermark;
pub mod window;
pub mod zdd_unified;

pub use engine::error::EngineError;
pub use engine::{
    Engine, EvalBudget, LossCounters, SinkBinding, SourceBinding, Waiting, MAX_VALUE_DEPTH,
};
pub use event::{Event, SharedEvent};
pub use event_file::StreamingEventReader;
pub use persistence::StoreError;
pub use window::{
    CountWindow, DelayBuffer, IncrementalAggregates, IncrementalSlidingWindow,
    PartitionedDelayBuffer, PartitionedPreviousValueTracker, PartitionedSessionWindow,
    PartitionedSlidingWindow, PartitionedTumblingWindow, PreviousValueTracker, SessionWindow,
    SlidingCountWindow, SlidingWindow, TumblingWindow,
};

#[cfg(test)]
mod semver {
    /// The `[package.metadata.cargo-semver-checks.lints]` block in Cargo.toml
    /// allows `constructible_struct_adds_field` and `struct_pub_field_missing`,
    /// for the `in_a_trend` of `RunCheckpoint`. The exceptions cover every
    /// *other* public struct here too, though the base that CI compares with
    /// holds the field once it is merged. This test is the last reminder to
    /// remove them: it fails on the release commit that bumps the version.
    #[test]
    fn semver_exceptions_expire_with_their_baseline() {
        let version = env!("CARGO_PKG_VERSION");
        assert!(
            version.starts_with("0.12."),
            "varpulis-runtime is now {version}, past the 0.12.0 baseline the \
             cargo-semver-checks lint exception was taken against. Delete the \
             [package.metadata.cargo-semver-checks.lints] block in \
             crates/varpulis-runtime/Cargo.toml and this test with it."
        );
    }
}
