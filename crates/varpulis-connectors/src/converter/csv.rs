//! CSV converter (feature-gated behind `csv-converter`)
//!
//! Parses CSV payloads into events. Each row becomes one event.
//! The first row is expected to contain column headers that map to event field names.
//!
//! A value is an integer, a float, `true` or `false` in any case, null for
//! an empty value, or else the text as written. A number is finite: text
//! that reads as a float past the floats or not a number (`inf`, `-inf`,
//! `nan`, `Infinity`, `1e400`) is read as that text, a string.

#[cfg(feature = "csv-converter")]
use varpulis_core::Event;

#[cfg(feature = "csv-converter")]
use super::{Converter, ConverterError};

/// CSV converter that parses CSV data into Events.
///
/// Expects the first line to be a header row. Each subsequent line
/// produces one Event with fields named after the headers.
#[cfg(feature = "csv-converter")]
#[derive(Debug)]
pub struct CsvConverter {
    delimiter: u8,
}

#[cfg(feature = "csv-converter")]
impl CsvConverter {
    /// A converter that splits on commas.
    pub fn new() -> Self {
        Self { delimiter: b',' }
    }

    /// Split on `delimiter` instead of a comma.
    pub fn with_delimiter(mut self, delimiter: u8) -> Self {
        self.delimiter = delimiter;
        self
    }
}

#[cfg(feature = "csv-converter")]
impl Default for CsvConverter {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "csv-converter")]
impl Converter for CsvConverter {
    fn name(&self) -> &str {
        "csv"
    }

    fn deserialize(&self, event_type: &str, payload: &[u8]) -> Result<Vec<Event>, ConverterError> {
        let text = std::str::from_utf8(payload)
            .map_err(|e| ConverterError::DeserializeFailed(e.to_string()))?;

        let mut lines = text.lines();
        let header_line = lines
            .next()
            .ok_or_else(|| ConverterError::DeserializeFailed("empty CSV".into()))?;

        let sep = self.delimiter as char;
        let headers: Vec<&str> = header_line.split(sep).map(|h| h.trim()).collect();

        let mut events = Vec::new();
        for line in lines {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let values: Vec<&str> = line.split(sep).map(|v| v.trim()).collect();
            let mut event = Event::new(event_type);
            for (i, header) in headers.iter().enumerate() {
                if let Some(val) = values.get(i) {
                    let value = parse_csv_value(val);
                    event = event.with_field(*header, value);
                }
            }
            events.push(event);
        }

        Ok(events)
    }

    fn serialize(&self, event: &Event) -> Result<Vec<u8>, ConverterError> {
        let mut output = String::new();
        let sep = self.delimiter as char;

        // Header row
        let keys: Vec<&str> = event.data.keys().map(|k| k.as_ref()).collect();
        output.push_str(&keys.join(&sep.to_string()));
        output.push('\n');

        // Value row
        let values: Vec<String> = event.data.values().map(|v| format!("{}", v)).collect();
        output.push_str(&values.join(&sep.to_string()));
        output.push('\n');

        Ok(output.into_bytes())
    }
}

#[cfg(feature = "csv-converter")]
fn parse_csv_value(s: &str) -> varpulis_core::Value {
    // Try integer
    if let Ok(i) = s.parse::<i64>() {
        return varpulis_core::Value::Int(i);
    }
    // Try float, when finite: one past the floats or not a number is text.
    if let Ok(f) = s.parse::<f64>() {
        if f.is_finite() {
            return varpulis_core::Value::Float(f);
        }
    }
    // Try boolean
    match s.to_lowercase().as_str() {
        "true" => return varpulis_core::Value::Bool(true),
        "false" => return varpulis_core::Value::Bool(false),
        "" => return varpulis_core::Value::Null,
        _ => {}
    }
    // Default to string
    varpulis_core::Value::Str(s.into())
}

// Stub when feature is not enabled — allows the module to exist unconditionally

/// CSV converter stub (requires `csv-converter` feature for full functionality).
#[cfg(not(feature = "csv-converter"))]
#[derive(Debug, Default)]
pub struct CsvConverter;

#[cfg(not(feature = "csv-converter"))]
impl CsvConverter {
    /// Create a new CSV converter stub.
    pub const fn new() -> Self {
        Self
    }
}

#[cfg(all(test, feature = "csv-converter"))]
mod tests {
    use varpulis_core::Value;

    use super::*;

    /// A value that reads as a float past the floats or not a number is
    /// read as its text; a finite float, an integer and a bool as
    /// themselves.
    #[test]
    fn a_number_that_is_not_finite_is_read_as_its_text() {
        for word in ["inf", "-inf", "nan", "NaN", "Infinity", "1e400", "-1e400"] {
            assert_eq!(parse_csv_value(word), Value::Str(word.into()), "{word}");
        }
        assert_eq!(parse_csv_value("1e300"), Value::Float(1e300));
        assert_eq!(parse_csv_value("-2.5"), Value::Float(-2.5));
        assert_eq!(parse_csv_value("42"), Value::Int(42));
        assert_eq!(parse_csv_value("TRUE"), Value::Bool(true));
        assert_eq!(parse_csv_value(""), Value::Null);
    }

    #[test]
    fn a_row_carries_the_text_of_a_number_that_is_not_finite() {
        let events = CsvConverter::new()
            .deserialize("Reading", b"v,w\ninf,1.5\n1e400,-nan\n")
            .unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].get("v"), Some(&Value::Str("inf".into())));
        assert_eq!(events[0].get("w"), Some(&Value::Float(1.5)));
        assert_eq!(events[1].get("v"), Some(&Value::Str("1e400".into())));
        assert_eq!(events[1].get("w"), Some(&Value::Str("-nan".into())));
    }
}
