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

#[cfg(test)]
mod semver_exception_tests {
    /// `Cargo.toml` allows cargo-semver-checks lints for this crate: for what
    /// left it with the platform (ADR-008), and for the structs and enums that
    /// gained a field or `#[non_exhaustive]`. They were taken deliberately
    /// against the 0.11.0 baseline (see the comment on that block), and stop
    /// being needed the moment the version moves past 0.11.x, because
    /// cargo-semver-checks then compares against a baseline that already
    /// contains the change.
    ///
    /// An exception nobody is reminded to remove is how a gate goes quietly
    /// blind: each is allowed crate-wide, so while it stands it also covers
    /// every *other* public item here. This test is the reminder.
    /// It fails on the release commit that bumps the version, which is exactly
    /// when the block above must be deleted.
    #[test]
    fn semver_exceptions_expire_with_their_baseline() {
        let version = env!("CARGO_PKG_VERSION");
        assert!(
            version.starts_with("0.11."),
            "varpulis-runtime is now {version}, past the 0.11.0 baseline the \
             cargo-semver-checks lint exceptions were taken against. Delete the \
             [package.metadata.cargo-semver-checks.lints] block in \
             crates/varpulis-runtime/Cargo.toml and this test with it."
        );
    }
}
