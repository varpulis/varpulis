//! Typed error hierarchy for the Varpulis engine.

use crate::persistence::StoreError;

/// Top-level error type returned by engine public methods.
///
/// Marked `#[non_exhaustive]`: the engine grows new failure modes as the
/// runtime grows, and a downstream `match` should not have to be edited every
/// time one is added. Match a variant you care about and let `_` cover the
/// rest.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EngineError {
    /// Compilation or program-loading error (bad VPL, missing streams, etc.)
    #[error("compilation error: {0}")]
    Compilation(String),

    /// Referenced stream does not exist.
    #[error("stream not found: {0}")]
    StreamNotFound(String),

    /// State-store / persistence error.
    #[error("store error: {0}")]
    Store(#[from] StoreError),

    /// Runtime pipeline error (evaluation, pattern matching, etc.)
    #[error("pipeline error: {0}")]
    Pipeline(String),
}
