//! Resource limits for event parsing to prevent denial-of-service attacks.
//!
//! They are those of [`varpulis_core::limits`], which the JSON decoder
//! holds an event to, in every build.

pub use varpulis_core::limits::*;
