//! Resource limits for event parsing to prevent denial-of-service attacks.
//!
//! The JSON decoder cuts an event to the limits on its fields, its strings,
//! its lists and its levels as it reads it, and counts it
//! ([`crate::decode::EventDecoder::inputs_cut`]). An event file's reader
//! refuses a line past [`MAX_LINE_LENGTH`].

/// Maximum number of top-level fields per event, and of entries of an
/// object in it. The first ones the payload gives are kept.
/// Prevents OOM from events with millions of keys.
pub const MAX_FIELDS_PER_EVENT: usize = 1_024;

/// Maximum length of a single string value (256 KB). A longer one is cut at
/// the end of a character.
/// Prevents OOM from multi-gigabyte string fields.
pub const MAX_STRING_VALUE_BYTES: usize = 262_144;

/// Maximum nesting depth for JSON/Value structures.
/// Prevents stack overflow from deeply nested payloads.
pub const MAX_JSON_DEPTH: usize = 32;

/// How deep the lists and maps an evaluation builds or reads may nest: a
/// list of numbers is one level, a list of such lists two. A message's
/// values nest 32 levels at most when they are decoded.
///
/// The maps a pattern's match builds of its events nest no deeper: a field
/// that would is left out of them. The parser refuses a constant that would
/// nest deeper.
pub const MAX_VALUE_DEPTH: usize = 64;

/// Maximum number of elements in an array value. The first ones are kept.
pub const MAX_ARRAY_ELEMENTS: usize = 10_000;

/// Maximum length of a line of an event file (1 MB).
/// A longer line is an error.
pub const MAX_LINE_LENGTH: usize = 1_048_576;
