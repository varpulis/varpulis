#![allow(missing_docs)]
//! VPL Language Server - library interface
//!
//! Re-exports modules for integration testing.

pub mod completion;
pub mod diagnostics;
pub mod hover;
pub mod navigation;
pub mod semantic;
pub mod server;

/// Where the character at `column` of `line` starts, or where the line ends
/// when it has no such character. A column counts characters, and a character
/// may take more than one byte.
pub(crate) fn byte_of_column(line: &str, column: usize) -> usize {
    line.char_indices()
        .nth(column)
        .map_or(line.len(), |(at, _)| at)
}
