//! Silent wrong results: the engine against a reference evaluator written
//! from the documentation, and against itself.
//!
//! The engine promises that it never loses or invents a result without
//! saying so: a load error, a run error, or a loss counter
//! (`Program::losses()`). A silent wrong result is an output that differs
//! from the documented semantics while none of the three fires. This
//! harness looks for them two ways, on seeded random programs and events:
//!
//! - `differential`: the engine against `oracle`, a small evaluator for a
//!   core subset of VPL written from `docs/` alone;
//! - `metamorphic`: the engine against itself, on two runs the
//!   documentation says give the same result.
//!
//! `regressions` pins the minimal program of each defect the harness has
//! found, `#[ignore]`d with the reason until its fix lands.
//!
//! `doc_examples` runs the programs of the documentation on the results
//! their pages state, from fixtures in `doc_examples/`, one file per page.
//!
//! A failing case prints its seed, its program and its events (as `.evt`
//! lines, ready for `varpulis simulate`), reduced to the events that matter.
//! `VARPULIS_SILENT_CASES` sets the number of cases per test (default 250,
//! about two minutes for the whole file in CI), `VARPULIS_SILENT_SEED` the
//! first seed.

mod and_after_a_closure;
mod at_load;
#[path = "../common/mod.rs"]
mod common;
mod differential;
mod doc_examples;
mod each_step;
mod engine;
mod gen;
mod late_step;
mod metamorphic;
mod model;
mod or_winner;
mod oracle;
mod regressions;
mod rng;
mod selection;
mod shipped;
mod strict_step;
mod time_order;
mod timers_and_idle;
mod trend_base;
mod until_step;
mod writings;

/// Cases per test.
pub fn cases() -> u64 {
    std::env::var("VARPULIS_SILENT_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(250)
}

/// The first seed of a test: `VARPULIS_SILENT_SEED`, else one fixed per
/// test, so a run is reproducible and two tests do not share their cases.
pub fn first_seed(test: u64) -> u64 {
    std::env::var("VARPULIS_SILENT_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(test * 1_000_003)
}
