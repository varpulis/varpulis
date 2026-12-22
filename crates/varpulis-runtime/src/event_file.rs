//! Event files: events written one per line, read to replay a program.
//!
//! ```text
//! # A comment
//! // Another one
//!
//! StockTick { symbol: "AAPL", price: 150.0, volume: 1000 }   # and another
//! {"event_type": "StockTick", "symbol": "AAPL", "price": 150.0}
//!
//! # 100 ms after the start of the file
//! BATCH 100
//! Order { id: 1, symbol: "AAPL", quantity: 100 }
//! Order { id: 2, symbol: "GOOG", quantity: 50 }
//!
//! # An event at a time of its own: 5 s after the start
//! @5s Payment { order_id: 1, amount: 15000.0 }
//! ```
//!
//! # `Type { field: value, ... }`
//!
//! The type is a name of letters, digits, `_` and `.`. The name of a field
//! that holds a space, a quote, a `:`, a comma or a bracket is written in
//! quotes or in backquotes, which are not part of it.
//!
//! A value is `true`, `false`, `null` (or `nil`), an integer, a float, a
//! list `[...]`, a string in quotes, or else the text as written, up to the
//! comma or the closing bracket after it: `f(a, b)` is one text, its comma
//! being between brackets of its own. A string in quotes is read as a
//! program reads one: between double quotes a backslash and the character
//! after it both stay, between single quotes `''` stands for one quote, and
//! nothing else is an escape. An integer that no `i64` holds, and a number
//! past the floats or not a number (`1e400`, `inf`, `nan`), are read as the
//! text they are.
//!
//! # JSON
//!
//! A line that starts with `{` is a JSON object, read by the decoder of a
//! host ([`EventDecoder`]). Its type is the text under `event_type`. Without
//! one it is the text under `type`, or the name of a Windows event, which
//! its `EventID` and `Channel` give: `SysmonProcessCreate`, `WinEvent4624`.
//! These stay fields of the event.
//!
//! # The clock
//!
//! A file has a clock: the time of its last line that has one, and the epoch
//! at its start. `BATCH 100` puts it at 100 ms after the epoch. An event's
//! time is, in this order:
//!
//! 1. the time written in front of it, after the epoch: `@100ms`, `@5s`,
//!    `@2m`, or `@100` in milliseconds;
//! 2. the clock, once the file has a `BATCH`;
//! 3. the time its fields give, as every decoder reads it
//!    ([`varpulis_core::event_time`]);
//! 4. the clock.
//!
//! An event whose time fields hold no usable time is marked, as a decoder
//! marks it, and placed at the clock. So is an event at an `@` or a `BATCH`
//! outside the range of the engine's clocks ([`varpulis_core::time_range`]).

mod scanner;

use std::cell::RefCell;
#[cfg(feature = "async-runtime")]
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
#[cfg(feature = "async-runtime")]
use std::time::Duration;
use std::{fmt, fs};

use chrono::{DateTime, Utc};
use rustc_hash::FxHashMap;
#[cfg(feature = "async-runtime")]
use tokio::sync::mpsc;
#[cfg(feature = "async-runtime")]
use tokio::time;
#[cfg(feature = "async-runtime")]
use tracing::{debug, info};
use varpulis_core::decode::EventDecoder;
use varpulis_core::event_time::{
    event_time, stamp, take_time, EventTime, TimeHint, TimeTaken, TimeValue, TIME_UNREADABLE_FIELD,
};
use varpulis_core::Value;

use crate::event::Event;
use crate::limits::MAX_LINE_LENGTH;

thread_local! {
    static FIELD_INTERNER: RefCell<FxHashMap<Box<str>, Arc<str>>> =
        RefCell::new(FxHashMap::default());
}

/// Intern a field name to reuse the same `Arc<str>` across events.
/// After the first occurrence, subsequent calls for the same name are O(1) Arc clones.
fn intern_field_name(name: &str) -> Arc<str> {
    FIELD_INTERNER.with(|interner| {
        let mut map = interner.borrow_mut();
        if let Some(arc) = map.get(name) {
            arc.clone()
        } else {
            let arc: Arc<str> = name.into();
            map.insert(name.into(), arc.clone());
            arc
        }
    })
}

/// A parsed event with optional timing
#[derive(Debug, Clone)]
pub struct TimedEvent {
    /// The event to send
    pub event: Event,
    /// The offset of the last `@` or `BATCH` up to the event, in
    /// milliseconds from the start: when `EventFilePlayer` sends it
    pub time_offset_ms: u64,
}

/// Parsed event file
#[derive(Debug, Clone)]
pub struct EventFile {
    /// Name/path of the file
    pub name: String,
    /// Parsed events with timing
    pub events: Vec<TimedEvent>,
}

/// Event file parser
#[derive(Debug)]
pub struct EventFileParser;

impl EventFileParser {
    /// The events of an event file's text. An error names its line.
    ///
    /// [`StreamingEventReader`] reads the same events one at a time, and
    /// says how many were cut to the limits of an input.
    pub fn parse(source: &str) -> Result<Vec<TimedEvent>, String> {
        let mut lines = LineReader::new();
        source
            .lines()
            .filter_map(|line| lines.next(line).transpose())
            .collect()
    }

    /// Parse from a file path
    pub fn parse_file<P: AsRef<Path>>(path: P) -> Result<EventFile, String> {
        let path = path.as_ref();
        let content = fs::read_to_string(path)
            .map_err(|e| format!("Failed to read file {}: {e}", path.display()))?;

        let events = Self::parse(&content)?;

        Ok(EventFile {
            name: path.to_string_lossy().to_string(),
            events,
        })
    }

    /// The event of one line, or `None` for a line that holds none: an empty
    /// one, a comment, a `BATCH`.
    ///
    /// The line is read as the only one of a file: an event with no time of
    /// its own is at the epoch.
    pub fn parse_line(line: &str) -> Result<Option<Event>, String> {
        let timed = LineReader::new().read(line)?;
        Ok(timed.map(|timed| timed.event))
    }
}

/// Reads the lines of a file, one after the other.
struct LineReader {
    decoder: EventDecoder,
    /// The lines read.
    lines: usize,
    /// The clock of the file.
    clock: DateTime<Utc>,
    /// Whether the line that has the clock's time is an `@` or a `BATCH`
    /// outside the range of the engine's clocks: `clock` is then the last
    /// time inside it.
    out_of_range: bool,
    /// Whether a `BATCH` was read: the clock then comes before the time an
    /// event's fields give.
    batch: bool,
    /// The offset of the last `@` or `BATCH`.
    offset_ms: u64,
}

impl LineReader {
    const fn new() -> Self {
        Self {
            decoder: EventDecoder::new(),
            lines: 0,
            clock: DateTime::UNIX_EPOCH,
            out_of_range: false,
            batch: false,
            offset_ms: 0,
        }
    }

    /// [`LineReader::read`], with the number of the line in the error.
    fn next(&mut self, line: &str) -> Result<Option<TimedEvent>, String> {
        self.read(line)
            .map_err(|e| format!("Error at line {}: {e}", self.lines))
    }

    /// The event of the file's next line, if it holds one.
    fn read(&mut self, line: &str) -> Result<Option<TimedEvent>, String> {
        self.lines += 1;
        // The mark some editors put at the start of a file is no part of it.
        let line = match line.strip_prefix('\u{feff}') {
            Some(line) if self.lines == 1 => line,
            _ => line,
        };
        let line = line.trim();
        if line.is_empty() || scanner::is_comment(line) {
            return Ok(None);
        }
        if line.len() > MAX_LINE_LENGTH {
            return Err(format!(
                "a line of {} bytes, past the limit of {MAX_LINE_LENGTH}",
                line.len()
            ));
        }
        if let Some(offset_ms) = batch_offset(line)? {
            self.move_clock(offset_ms);
            self.batch = true;
            return Ok(None);
        }
        let (line, at_clock) = match line.strip_prefix('@') {
            Some(timed) => {
                let (offset_ms, event) = split_time(timed)?;
                self.move_clock(offset_ms);
                (event, true)
            }
            None => (line, self.batch),
        };
        let hint = if at_clock {
            TimeHint::Override(self.clock)
        } else {
            TimeHint::None
        };
        let (mut event, taken) = if line.starts_with('{') {
            self.json_event(line, hint)?
        } else {
            own_form_event(line, hint)?
        };
        if let TimeTaken::Fields(EventTime::At(time)) = taken {
            self.clock = time;
            self.out_of_range = false;
        } else {
            event.timestamp = self.clock;
            if self.out_of_range {
                stamp(&mut event, EventTime::Unreadable);
            }
        }
        Ok(Some(TimedEvent {
            event,
            time_offset_ms: self.offset_ms,
        }))
    }

    /// Put the clock at `offset_ms` after the epoch.
    fn move_clock(&mut self, offset_ms: u64) {
        let time = i64::try_from(offset_ms)
            .ok()
            .and_then(DateTime::from_timestamp_millis)
            .filter(|time| varpulis_core::time_range::holds(*time));
        self.out_of_range = time.is_none();
        self.clock = time.unwrap_or(self.clock);
        self.offset_ms = offset_ms;
    }

    /// The event of a JSON line, as a host reads it, and where its time came
    /// from.
    fn json_event(&mut self, line: &str, hint: TimeHint) -> Result<(Event, TimeTaken), String> {
        self.decoder
            .decode_typed_by(line.as_bytes(), hint, other_event_type)
            .map_err(|e| format!("Invalid JSON: {e}"))?
            .ok_or_else(|| {
                "Missing event_type field (or a text under 'type', or an 'EventID')".to_string()
            })
    }
}

/// The event of a line in the file's own form, and where its time came from:
/// `hint` and its fields are weighed as a decoder weighs them.
fn own_form_event(line: &str, hint: TimeHint) -> Result<(Event, TimeTaken), String> {
    let mut event = scanner::event(line)?;
    let taken = take_time(hint, event.time_unreadable(), || {
        event_time(|_, name| event.data.get(name).map(TimeValue::of))
    });
    match taken {
        TimeTaken::Fields(time) => stamp(&mut event, time),
        // The event has the hint's time, and no mark of having none.
        _ if event.time_unreadable() => {
            event.data.shift_remove(TIME_UNREADABLE_FIELD);
        }
        _ => {}
    }
    Ok((event, taken))
}

/// The offset a `BATCH` line gives, in milliseconds, or `None` for a line
/// whose first word is another.
fn batch_offset(line: &str) -> Result<Option<u64>, String> {
    let Some(rest) = line.strip_prefix("BATCH") else {
        return Ok(None);
    };
    if rest.starts_with(scanner::is_name_char) {
        return Ok(None);
    }
    let rest = rest.trim_start();
    let end = rest
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest.len());
    let (offset, after) = rest.split_at(end);
    let after = after.trim_start();
    match offset.parse() {
        Ok(offset) if after.is_empty() || scanner::is_comment(after) => Ok(Some(offset)),
        _ => Err(format!(
            "Invalid BATCH time: expected milliseconds, as in `BATCH 100`, found `{}`",
            scanner::excerpt(rest)
        )),
    }
}

/// The offset and the event of `5s Type { ... }`, what stands after an `@`.
/// The unit is `ms`, `s` or `m`, and milliseconds without one.
fn split_time(timed: &str) -> Result<(u64, &str), String> {
    let (time, event) = timed
        .split_once(char::is_whitespace)
        .ok_or("expected an event after its `@` time")?;
    let digits = time
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(time.len());
    let (count, unit) = time.split_at(digits);
    let unit_ms = match unit {
        "" | "ms" => Some(1),
        "s" => Some(1_000),
        "m" => Some(60_000),
        _ => None,
    };
    let offset_ms = count
        .parse::<u64>()
        .ok()
        .and_then(|count| count.checked_mul(unit_ms?));
    match offset_ms {
        Some(offset_ms) => Ok((offset_ms, event.trim_start())),
        None => Err(format!(
            "Invalid timing value: expected `@100ms`, `@5s` or `@2m`, found `@{}`",
            scanner::excerpt(time)
        )),
    }
}

/// The type that the fields of a JSON line name without an `event_type`: the
/// text under `type`, or that of a Windows event.
fn other_event_type(event: &Event) -> Option<Arc<str>> {
    if let Some(event_type) = event.get_str("type") {
        return Some(event_type.into());
    }
    let id = match event.get("EventID")? {
        Value::Int(id) => *id,
        // Some exporters write it as a string.
        Value::Str(id) => id.parse().ok()?,
        _ => return None,
    };
    let channel = event.get_str("Channel").unwrap_or_default();
    Some(windows_event_type(id, channel).into())
}

/// The type of a Windows event: the event `id` of the log `channel`.
fn windows_event_type(id: i64, channel: &str) -> String {
    if !channel.contains("Sysmon") {
        return format!("WinEvent{id}");
    }
    let name = match id {
        1 => "ProcessCreate",
        2 => "FileCreateTime",
        3 => "NetworkConnect",
        5 => "ProcessTerminate",
        7 => "ImageLoad",
        8 => "CreateRemoteThread",
        10 => "ProcessAccess",
        11 => "FileCreate",
        12 => "RegistryAddDel",
        13 => "RegistryValueSet",
        15 => "FileCreateStreamHash",
        17 => "PipeCreated",
        18 => "PipeConnected",
        22 => "DnsQuery",
        23 => "FileDelete",
        _ => return format!("Sysmon{id}"),
    };
    format!("Sysmon{name}")
}

/// Reads an event file one event at a time, without holding the file.
///
/// The events are those of [`EventFileParser::parse`], and an error names
/// its line.
pub struct StreamingEventReader<R: std::io::BufRead> {
    reader: R,
    line_buffer: String,
    lines: LineReader,
    events_read: usize,
}

impl<R: std::io::BufRead> fmt::Debug for StreamingEventReader<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamingEventReader")
            .field("events_read", &self.events_read)
            .finish_non_exhaustive()
    }
}

impl<R: std::io::BufRead> StreamingEventReader<R> {
    /// A reader of the event file `reader` gives.
    pub const fn new(reader: R) -> Self {
        Self {
            reader,
            line_buffer: String::new(),
            lines: LineReader::new(),
            events_read: 0,
        }
    }

    /// Get count of events read so far
    pub const fn events_read(&self) -> usize {
        self.events_read
    }

    /// The events read so far from JSON lines with something of theirs left
    /// out for going past a limit of an input
    /// ([`EventDecoder::inputs_cut`]).
    ///
    /// The program they are given to does not know of it: whoever reads a
    /// file for it adds this to the loss counters.
    pub fn inputs_cut(&self) -> u64 {
        self.lines.decoder.inputs_cut()
    }
}

impl StreamingEventReader<std::io::BufReader<fs::File>> {
    /// Create a streaming reader from a file path with large buffer for performance
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self, String> {
        let file =
            fs::File::open(path.as_ref()).map_err(|e| format!("Failed to open file: {e}"))?;
        // Use 64KB buffer for better I/O performance
        Ok(Self::new(std::io::BufReader::with_capacity(
            64 * 1024,
            file,
        )))
    }
}

impl<R: std::io::BufRead> Iterator for StreamingEventReader<R> {
    type Item = Result<Event, String>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            self.line_buffer.clear();
            match self.reader.read_line(&mut self.line_buffer) {
                Ok(0) => return None, // EOF
                Ok(_) => match self.lines.next(&self.line_buffer) {
                    Ok(Some(timed)) => {
                        self.events_read += 1;
                        return Some(Ok(timed.event));
                    }
                    Ok(None) => {} // An empty line, a comment, a BATCH
                    Err(e) => return Some(Err(e)),
                },
                Err(e) => {
                    let line = self.lines.lines + 1;
                    return Some(Err(format!("Error at line {line}: {e}")));
                }
            }
        }
    }
}

/// Event file player - sends events to engine with timing (async-runtime only).
#[cfg(feature = "async-runtime")]
#[derive(Debug)]
pub struct EventFilePlayer {
    events: Vec<TimedEvent>,
    sender: mpsc::Sender<Event>,
}

#[cfg(feature = "async-runtime")]
impl EventFilePlayer {
    pub const fn new(events: Vec<TimedEvent>, sender: mpsc::Sender<Event>) -> Self {
        Self { events, sender }
    }

    pub fn from_file<P: AsRef<Path>>(path: P, sender: mpsc::Sender<Event>) -> Result<Self, String> {
        let event_file = EventFileParser::parse_file(path)?;
        Ok(Self::new(event_file.events, sender))
    }

    /// Play events with timing
    pub async fn play(&self) -> Result<usize, String> {
        let start = std::time::Instant::now();
        let mut sent_count = 0;

        // Group events by time offset
        let mut batches: HashMap<u64, Vec<&TimedEvent>> = HashMap::new();
        for event in &self.events {
            batches.entry(event.time_offset_ms).or_default().push(event);
        }

        // Sort batch times
        let mut times: Vec<u64> = batches.keys().copied().collect();
        times.sort_unstable();

        for batch_time in times {
            // Wait until batch time
            let elapsed = start.elapsed().as_millis() as u64;
            if batch_time > elapsed {
                time::sleep(Duration::from_millis(batch_time - elapsed)).await;
            }

            // Send all events in this batch
            if let Some(events) = batches.get(&batch_time) {
                for timed_event in events {
                    debug!(
                        "Sending event: {} at {}ms",
                        timed_event.event.event_type, batch_time
                    );
                    self.sender
                        .send(timed_event.event.clone())
                        .await
                        .map_err(|e| format!("Failed to send event: {e}"))?;
                    sent_count += 1;
                }
            }
        }

        info!("Played {} events from file", sent_count);
        Ok(sent_count)
    }

    /// Play events without timing (immediate)
    pub async fn play_immediate(&self) -> Result<usize, String> {
        let mut sent_count = 0;

        for timed_event in &self.events {
            debug!("Sending event: {}", timed_event.event.event_type);
            self.sender
                .send(timed_event.event.clone())
                .await
                .map_err(|e| format!("Failed to send event: {e}"))?;
            sent_count += 1;
        }

        info!("Played {} events (immediate mode)", sent_count);
        Ok(sent_count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The event of a line, which holds one.
    fn event_of(line: &str) -> Event {
        EventFileParser::parse_line(line)
            .unwrap_or_else(|e| panic!("{line}: {e}"))
            .unwrap_or_else(|| panic!("{line}: no event"))
    }

    #[test]
    fn test_parse_simple_event() {
        let source = r#"
            StockTick { symbol: "AAPL", price: 150.5, volume: 1000 }
        "#;

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(&*events[0].event.event_type, "StockTick");
        assert_eq!(
            events[0].event.get("symbol"),
            Some(&Value::Str("AAPL".into()))
        );
        assert_eq!(events[0].event.get("price"), Some(&Value::Float(150.5)));
        assert_eq!(events[0].event.get("volume"), Some(&Value::Int(1000)));
    }

    #[test]
    fn test_parse_batched_events() {
        let source = r#"
            # First batch at 0ms
            Order { id: 1, symbol: "AAPL" }

            # Second batch at 100ms
            BATCH 100
            Payment { order_id: 1 }
            Shipping { order_id: 1 }

            # Third batch at 200ms
            BATCH 200
            Confirmation { order_id: 1 }
        "#;

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events.len(), 4);

        assert_eq!(events[0].time_offset_ms, 0);
        assert_eq!(&*events[0].event.event_type, "Order");

        assert_eq!(events[1].time_offset_ms, 100);
        assert_eq!(&*events[1].event.event_type, "Payment");

        assert_eq!(events[2].time_offset_ms, 100);
        assert_eq!(&*events[2].event.event_type, "Shipping");

        assert_eq!(events[3].time_offset_ms, 200);
        assert_eq!(&*events[3].event.event_type, "Confirmation");
    }

    #[test]
    fn test_parse_array_values() {
        let source = r#"
            BatchOrder { ids: [1, 2, 3], symbols: ["AAPL", "GOOG"] }
        "#;

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events.len(), 1);

        let ids = events[0].event.get("ids").unwrap();
        if let Value::Array(arr) = ids {
            assert_eq!(arr.len(), 3);
        } else {
            panic!("Expected array");
        }
    }

    #[test]
    fn test_parse_comments() {
        let source = r"
            # This is a comment
            // This is also a comment
            Event1 { x: 1 }
            # Another comment
            Event2 { y: 2 }
        ";

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events.len(), 2);
    }

    #[test]
    fn test_sequence_scenario() {
        let source = r#"
            # Test sequence: Order -> Payment
            
            # Start with an order
            Order { id: 1, symbol: "AAPL", quantity: 100 }
            
            # Payment arrives 50ms later
            BATCH 50
            Payment { order_id: 1, amount: 15000.0 }
            
            # Another order without payment (should timeout)
            BATCH 100
            Order { id: 2, symbol: "GOOG", quantity: 50 }
            
            # Much later, payment for order 2 (may timeout)
            BATCH 5000
            Payment { order_id: 2, amount: 7500.0 }
        "#;

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events.len(), 4);

        // Verify order sequence
        assert_eq!(&*events[0].event.event_type, "Order");
        assert_eq!(events[0].time_offset_ms, 0);

        assert_eq!(&*events[1].event.event_type, "Payment");
        assert_eq!(events[1].time_offset_ms, 50);

        assert_eq!(&*events[2].event.event_type, "Order");
        assert_eq!(events[2].time_offset_ms, 100);

        assert_eq!(&*events[3].event.event_type, "Payment");
        assert_eq!(events[3].time_offset_ms, 5000);
    }

    // ==========================================================================
    // Value Parsing Tests
    // ==========================================================================

    #[test]
    fn test_parse_boolean_values() {
        let source = r"
            Flags { active: true, disabled: false }
        ";

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events[0].event.get("active"), Some(&Value::Bool(true)));
        assert_eq!(events[0].event.get("disabled"), Some(&Value::Bool(false)));
    }

    #[test]
    fn test_parse_null_values() {
        let source = r"
            Data { value: null, other: nil }
        ";

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events[0].event.get("value"), Some(&Value::Null));
        assert_eq!(events[0].event.get("other"), Some(&Value::Null));
    }

    /// A string in quotes is what is between them, as in a program.
    #[test]
    fn a_backslash_stays_a_backslash() {
        let source = r#"
            Message { text: "Hello\nWorld", path: 'C:\Users\test', image: C:\temp\new.exe }
        "#;

        let events = EventFileParser::parse(source).unwrap();
        let event = &events[0].event;
        assert_eq!(event.get_str("text"), Some(r"Hello\nWorld"));
        assert_eq!(event.get_str("path"), Some(r"C:\Users\test"));
        assert_eq!(event.get_str("image"), Some(r"C:\temp\new.exe"));
    }

    #[test]
    fn test_parse_single_quoted_string() {
        let source = r"
            Event { name: 'single quoted' }
        ";

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(
            events[0].event.get("name"),
            Some(&Value::Str("single quoted".into()))
        );
    }

    #[test]
    fn test_parse_unquoted_identifier() {
        let source = r"
            Event { status: active, mode: processing }
        ";

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(
            events[0].event.get("status"),
            Some(&Value::Str("active".into()))
        );
        assert_eq!(
            events[0].event.get("mode"),
            Some(&Value::Str("processing".into()))
        );
    }

    #[test]
    fn test_parse_negative_numbers() {
        let source = r"
            Data { temp: -15, delta: -2.5 }
        ";

        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events[0].event.get("temp"), Some(&Value::Int(-15)));
        assert_eq!(events[0].event.get("delta"), Some(&Value::Float(-2.5)));
    }

    /// A value that reads as a float past the floats or not a number is
    /// read as its text; a finite float as one.
    #[test]
    fn a_number_that_is_not_finite_is_read_as_its_text() {
        for word in ["inf", "-inf", "nan", "NaN", "Infinity", "1e400", "-1e400"] {
            let events =
                EventFileParser::parse(&format!("Data {{ v: {word}, w: 1e300 }}")).unwrap();
            assert_eq!(
                events[0].event.get("v"),
                Some(&Value::Str(word.into())),
                "{word}"
            );
            assert_eq!(
                events[0].event.get("w"),
                Some(&Value::Float(1e300)),
                "{word}"
            );
        }
    }

    #[test]
    fn test_parse_nested_array() {
        let source = r"
            Complex { matrix: [[1, 2], [3, 4]] }
        ";

        let events = EventFileParser::parse(source).unwrap();
        let matrix = events[0].event.get("matrix").unwrap();
        if let Value::Array(arr) = matrix {
            assert_eq!(arr.len(), 2);
        } else {
            panic!("Expected array");
        }
    }

    // ==========================================================================
    // Error Handling Tests
    // ==========================================================================

    #[test]
    fn test_parse_invalid_event_format() {
        let source = "InvalidEvent";
        let result = EventFileParser::parse(source);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_invalid_field_format() {
        let source = "Event { invalid_no_colon }";
        let result = EventFileParser::parse(source);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_invalid_batch_time() {
        let source = r"
            BATCH not_a_number
            Event { x: 1 }
        ";
        let result = EventFileParser::parse(source);
        assert!(result.is_err());
    }

    // ==========================================================================
    // Edge Cases
    // ==========================================================================

    #[test]
    fn test_parse_empty_content() {
        let source = "";
        let events = EventFileParser::parse(source).unwrap();
        assert!(events.is_empty());
    }

    #[test]
    fn test_parse_only_comments() {
        let source = r"
            # Comment 1
            // Comment 2
            # Comment 3
        ";
        let events = EventFileParser::parse(source).unwrap();
        assert!(events.is_empty());
    }

    #[test]
    fn test_parse_empty_braces() {
        let source = "EmptyEvent { }";
        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events.len(), 1);
        assert!(events[0].event.data.is_empty());
    }

    #[test]
    fn test_parse_whitespace_handling() {
        let source = "  Event  {  x  :  1  ,  y  :  2  }  ";
        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.get("x"), Some(&Value::Int(1)));
        assert_eq!(events[0].event.get("y"), Some(&Value::Int(2)));
    }

    // ==========================================================================
    // EventFilePlayer Tests
    // ==========================================================================

    #[tokio::test]
    async fn test_player_immediate() {
        let events = vec![
            TimedEvent {
                event: Event::new("A").with_field("id", 1i64),
                time_offset_ms: 0,
            },
            TimedEvent {
                event: Event::new("B").with_field("id", 2i64),
                time_offset_ms: 100,
            },
        ];

        let (tx, mut rx) = mpsc::channel(10);
        let player = EventFilePlayer::new(events, tx);

        let count = player.play_immediate().await.unwrap();
        assert_eq!(count, 2);

        let e1 = rx.recv().await.unwrap();
        assert_eq!(&*e1.event_type, "A");

        let e2 = rx.recv().await.unwrap();
        assert_eq!(&*e2.event_type, "B");
    }

    #[tokio::test]
    async fn test_player_with_batches() {
        let events = vec![
            TimedEvent {
                event: Event::new("First"),
                time_offset_ms: 0,
            },
            TimedEvent {
                event: Event::new("Second"),
                time_offset_ms: 0,
            },
            TimedEvent {
                event: Event::new("Third"),
                time_offset_ms: 10, // 10ms later
            },
        ];

        let (tx, mut rx) = mpsc::channel(10);
        let player = EventFilePlayer::new(events, tx);

        let count = player.play().await.unwrap();
        assert_eq!(count, 3);

        // All events should have been sent
        assert!(rx.recv().await.is_some());
        assert!(rx.recv().await.is_some());
        assert!(rx.recv().await.is_some());
    }

    #[tokio::test]
    async fn test_player_empty() {
        let events = vec![];
        let (tx, _rx) = mpsc::channel(10);
        let player = EventFilePlayer::new(events, tx);

        let count = player.play_immediate().await.unwrap();
        assert_eq!(count, 0);
    }

    // =========================================================================
    // Sysmon / flat JSONL parsing tests
    // =========================================================================
    use chrono::{Datelike, Timelike};

    #[test]
    fn test_parse_sysmon_process_create() {
        let line = r#"{"EventID": 1, "Channel": "Microsoft-Windows-Sysmon/Operational", "Image": "C:\\Windows\\System32\\cmd.exe", "CommandLine": "cmd.exe /c whoami", "ParentImage": "C:\\Windows\\explorer.exe", "User": "CORP\\admin", "Hostname": "WS01", "ProcessId": 1234}"#;
        let event = event_of(line);
        assert_eq!(event.event_type.as_ref(), "SysmonProcessCreate");
        assert_eq!(
            event.get_str("Image"),
            Some("C:\\Windows\\System32\\cmd.exe")
        );
        assert_eq!(event.get_str("CommandLine"), Some("cmd.exe /c whoami"));
        assert_eq!(
            event.get_str("ParentImage"),
            Some("C:\\Windows\\explorer.exe")
        );
        assert_eq!(event.get_str("User"), Some("CORP\\admin"));
        assert_eq!(event.get_str("Hostname"), Some("WS01"));
        assert_eq!(event.get_int("ProcessId"), Some(1234));
        // EventID and Channel type the event and stay fields of it: detection
        // rules test them (`EventID == 4625`, Sigma's `EventID: 4625`).
        assert_eq!(event.get_int("EventID"), Some(1));
        assert_eq!(
            event.get_str("Channel"),
            Some("Microsoft-Windows-Sysmon/Operational")
        );
    }

    #[test]
    fn an_explicit_type_wins_over_the_event_id_guess() {
        // A Windows Security line tagged with the type the program reads.
        let line = r#"{"type": "WindowsSecurity", "EventID": 4625, "Channel": "Security", "IpAddress": "10.0.0.66"}"#;
        let event = event_of(line);
        assert_eq!(event.event_type.as_ref(), "WindowsSecurity");
        assert_eq!(event.get_int("EventID"), Some(4625));
        assert_eq!(event.get_str("Channel"), Some("Security"));
        assert_eq!(event.get_str("type"), Some("WindowsSecurity"));
    }

    /// A text under `event_type` names the type, as for a host; without one,
    /// a text under `type`, then the number of a Windows event.
    #[test]
    fn what_names_the_type_of_a_json_line() {
        for (line, event_type) in [
            (r#"{"event_type": "A", "type": "B", "EventID": 1}"#, "A"),
            (r#"{"type": "B", "event_type": "A"}"#, "A"),
            (r#"{"event_type": "A", "event_type": 5, "type": "B"}"#, "A"),
            (r#"{"event_type": "", "type": "B"}"#, ""),
            (r#"{"event_type": 5, "type": "B", "EventID": 1}"#, "B"),
            (r#"{"event_type": null, "type": "B"}"#, "B"),
            (r#"{"type": "B", "type": "C"}"#, "C"),
            (r#"{"type": 5, "EventID": 1}"#, "WinEvent1"),
            (
                r#"{"type": {"type": "B"}, "EventID": 4624}"#,
                "WinEvent4624",
            ),
        ] {
            assert_eq!(&*event_of(line).event_type, event_type, "{line}");
        }
    }

    /// A line is read by the decoder alone: whatever it can take under any
    /// name, the line can hold.
    #[test]
    fn a_line_holds_what_the_decoder_takes() {
        let deep = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
        let digits = "9".repeat(400);
        for value in [deep, digits] {
            let line =
                format!(r#"{{"event_type": "A", "type": {value}, "Channel": {value}, "n": 1}}"#);
            let event = event_of(&line);
            assert_eq!(&*event.event_type, "A");
            assert_eq!(event.get_int("n"), Some(1));
        }
    }

    /// An `EventID` written as a string names the type as the number does,
    /// and stays the string it is.
    #[test]
    fn an_event_id_in_a_string_names_the_type() {
        for (line, event_type) in [
            (
                r#"{"EventID": "1", "Channel": "Microsoft-Windows-Sysmon/Operational"}"#,
                "SysmonProcessCreate",
            ),
            (
                r#"{"EventID": "4624", "Channel": "Security"}"#,
                "WinEvent4624",
            ),
            (r#"{"EventID": "4624"}"#, "WinEvent4624"),
        ] {
            let event = event_of(line);
            assert_eq!(&*event.event_type, event_type, "{line}");
            assert!(event.get_str("EventID").is_some(), "{line}");
        }
    }

    #[test]
    fn test_parse_sysmon_network_connect() {
        let line = r#"{"EventID": 3, "Channel": "Microsoft-Windows-Sysmon/Operational", "Image": "C:\\Windows\\System32\\svchost.exe", "SourceIp": "10.0.0.5", "DestinationIp": "192.168.1.100", "DestinationPort": 445, "Protocol": "tcp", "Hostname": "WS01"}"#;
        let event = event_of(line);
        assert_eq!(event.event_type.as_ref(), "SysmonNetworkConnect");
        assert_eq!(event.get_str("SourceIp"), Some("10.0.0.5"));
        assert_eq!(event.get_str("DestinationIp"), Some("192.168.1.100"));
        assert_eq!(event.get_int("DestinationPort"), Some(445));
        assert_eq!(event.get_str("Protocol"), Some("tcp"));
    }

    #[test]
    fn test_parse_sysmon_process_access() {
        let line = r#"{"EventID": 10, "Channel": "Microsoft-Windows-Sysmon/Operational", "SourceImage": "C:\\tools\\mimikatz.exe", "TargetImage": "C:\\Windows\\System32\\lsass.exe", "GrantedAccess": "0x1010"}"#;
        let event = event_of(line);
        assert_eq!(event.event_type.as_ref(), "SysmonProcessAccess");
        assert_eq!(
            event.get_str("TargetImage"),
            Some("C:\\Windows\\System32\\lsass.exe")
        );
        assert_eq!(event.get_str("GrantedAccess"), Some("0x1010"));
    }

    #[test]
    fn test_parse_sysmon_file_create() {
        let line = r#"{"EventID": 11, "Channel": "Microsoft-Windows-Sysmon/Operational", "Image": "C:\\Windows\\System32\\cmd.exe", "TargetFilename": "C:\\temp\\data.zip"}"#;
        let event = event_of(line);
        assert_eq!(event.event_type.as_ref(), "SysmonFileCreate");
        assert_eq!(event.get_str("TargetFilename"), Some("C:\\temp\\data.zip"));
    }

    #[test]
    fn test_parse_sysmon_registry_value_set() {
        let line = r#"{"EventID": 13, "Channel": "Microsoft-Windows-Sysmon/Operational", "Image": "C:\\Windows\\regedit.exe", "TargetObject": "HKLM\\SOFTWARE\\Microsoft\\Windows\\CurrentVersion\\Run\\backdoor", "Details": "C:\\malware\\payload.exe"}"#;
        let event = event_of(line);
        assert_eq!(event.event_type.as_ref(), "SysmonRegistryValueSet");
        assert!(event.get_str("TargetObject").unwrap().contains("\\Run\\"));
    }

    #[test]
    fn test_parse_sysmon_unknown_event_id() {
        let line = r#"{"EventID": 99, "Channel": "Microsoft-Windows-Sysmon/Operational", "SomeField": "value"}"#;
        let event = event_of(line);
        assert_eq!(event.event_type.as_ref(), "Sysmon99");
        assert_eq!(event.get_str("SomeField"), Some("value"));
    }

    #[test]
    fn test_parse_winevent_non_sysmon() {
        let line = r#"{"EventID": 4624, "Channel": "Security", "LogonType": 3, "TargetUserName": "admin"}"#;
        let event = event_of(line);
        assert_eq!(event.event_type.as_ref(), "WinEvent4624");
        assert_eq!(event.get_int("LogonType"), Some(3));
        assert_eq!(event.get_str("TargetUserName"), Some("admin"));
    }

    #[test]
    fn the_fields_give_the_time_as_every_decoder_reads_it() {
        for (json, own, time) in [
            (
                r#""timestamp": "2026-11-29T10:00:01Z""#,
                r#"timestamp: "2026-11-29T10:00:01Z""#,
                Some(1_795_946_401_000),
            ),
            (
                r#""timestamp": 1795946402000"#,
                "timestamp: 1795946402000",
                Some(1_795_946_402_000),
            ),
            (
                r#""ts": 1795946403000"#,
                "ts: 1795946403000",
                Some(1_795_946_403_000),
            ),
            (
                r#""ts": 1795946403000, "timestamp": 1000"#,
                "ts: 1795946403000, timestamp: 1000",
                Some(1000),
            ),
            (
                r#""ts": 1, "@timestamp": "1970-01-01T00:00:02Z""#,
                r#"ts: 1, "@timestamp": "1970-01-01T00:00:02Z""#,
                Some(2000),
            ),
            // No accepted form: the event is marked.
            (r#""timestamp": "yesterday""#, "timestamp: yesterday", None),
            (r#""ts": "1000""#, r#"ts: "1000""#, None),
            (r#""ts": 1000.5"#, "ts: 1000.5", None),
            // The mark an engine writes on an event it read no time for.
            (
                r#""ts": 1000, "@time_unreadable": true"#,
                "ts: 1000, @time_unreadable: true",
                None,
            ),
            // Any other value of it marks nothing.
            (
                r#""ts": 1000, "@time_unreadable": "yes""#,
                "ts: 1000, @time_unreadable: yes",
                Some(1000),
            ),
            // A time under `data` is a field of a field.
            (r#""data": {"ts": 1000}"#, "data: {ts: 1000}", Some(0)),
        ] {
            let json = event_of(&format!(r#"{{"event_type": "A", {json}}}"#));
            assert_eq!(json.time_millis(), time, "{json:?}");
            let own = event_of(&format!("A {{ {own} }}"));
            assert_eq!(own.time_millis(), time, "{own:?}");
        }
    }

    /// The number `n` and the time of each event of a file, `None` for no
    /// usable time.
    fn times(source: &str) -> Vec<(i64, Option<i64>)> {
        let events = EventFileParser::parse(source).unwrap_or_else(|e| panic!("{source}: {e}"));
        let read: Vec<_> = events
            .iter()
            .map(|t| (t.event.get_int("n").unwrap(), t.event.time_millis()))
            .collect();
        // One event at a time gives the same ones.
        let mut one_by_one = StreamingEventReader::new(source.as_bytes());
        let again: Vec<Event> = one_by_one.by_ref().map(Result::unwrap).collect();
        let events: Vec<Event> = events.into_iter().map(|t| t.event).collect();
        assert_eq!(format!("{again:?}"), format!("{events:?}"));
        assert_eq!(one_by_one.events_read(), events.len());
        read
    }

    /// The clock of a file: each event with its number and its time, one line
    /// after the other.
    #[test]
    fn a_line_without_a_time_is_at_the_time_of_the_last_one() {
        let at = |n: i64, ms: i64| (n, Some(ms));

        // The epoch, until a line has a time.
        assert_eq!(
            times("A { n: 1 }\n{\"type\": \"A\", \"n\": 2}\n@100s A { n: 3 }\nA { n: 4 }\n"),
            [at(1, 0), at(2, 0), at(3, 100_000), at(4, 100_000)]
        );
        // In both forms, and whatever gives the time.
        assert_eq!(
            times(
                r#"
                {"event_type": "A", "n": 1, "ts": 5000}
                {"event_type": "A", "n": 2}
                A { n: 3 }
                A { n: 4, timestamp: "1970-01-01T00:00:07Z" }
                {"type": "A", "n": 5}
                @9000 {"type": "A", "n": 6, "ts": 1}
                {"type": "A", "n": 7}
                A { n: 8, ts: 3000 }
                A { n: 9 }
                "#
            ),
            [
                at(1, 5000),
                at(2, 5000),
                at(3, 5000),
                at(4, 7000),
                at(5, 7000),
                at(6, 9000),
                at(7, 9000),
                at(8, 3000),
                at(9, 3000),
            ]
        );
        // Once the file has a `BATCH`, the events' own times give way to it,
        // at 0 too; an `@` still moves the clock.
        assert_eq!(
            times(
                r#"
                A { n: 1, ts: 500 }
                BATCH 0
                {"type": "A", "n": 2, "ts": 1795946403000}
                A { n: 3, ts: 1795946403000 }
                BATCH 100 # a comment
                {"type": "A", "n": 4, "timestamp": "yesterday"}
                @1m A { n: 5, ts: 7 }
                A { n: 6, ts: 7 }
                BATCH 200
                A { n: 7 }
                "#
            ),
            [
                at(1, 500),
                at(2, 0),
                at(3, 0),
                at(4, 100),
                at(5, 60_000),
                at(6, 60_000),
                at(7, 200),
            ]
        );
        // An event with no usable time does not move it, and is placed at it.
        let source = "@2s A { n: 1 }\nA { n: 2, ts: soon }\nA { n: 3 }\n";
        assert_eq!(times(source), [at(1, 2000), (2, None), at(3, 2000)]);
        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events[1].event.timestamp.timestamp_millis(), 2000);
    }

    /// After an `@` time outside the range of the clocks, an event with a
    /// good time of its own puts the file's clock there: it has a time, and
    /// so has the line after it.
    #[test]
    fn a_time_of_its_own_ends_a_time_out_of_range() {
        for (second, third) in [
            ("A { n: 2, ts: 1000 }", "A { n: 3 }"),
            (r#"{"type": "A", "n": 2, "ts": 1000}"#, "A { n: 3 }"),
            ("A { n: 2, ts: 1000 }", r#"{"type": "A", "n": 3}"#),
        ] {
            assert_eq!(
                times(&format!("@9223372036855 A {{ n: 1 }}\n{second}\n{third}\n")),
                [(1, None), (2, Some(1000)), (3, Some(1000))],
                "{second} {third}"
            );
        }
    }

    /// An event that an `@` or a `BATCH` times has that time, and not the
    /// mark of having none, though the file writes it.
    #[test]
    fn a_mark_of_no_time_goes_where_the_file_gives_one() {
        for event in [
            "A { n: 1, @time_unreadable: true }",
            r#"{"type": "A", "n": 1, "@time_unreadable": true}"#,
        ] {
            assert_eq!(times(event), [(1, None)]);
            for timed in [format!("@5s {event}"), format!("BATCH 5000\n{event}")] {
                assert_eq!(times(&timed), [(1, Some(5000))], "{timed}");
            }
        }
    }

    /// The player waits for the `@` and the `BATCH` of a file, not for the
    /// times its events carry.
    #[test]
    fn an_offset_is_the_last_one_written() {
        let events = EventFileParser::parse(
            "A { ts: 1795946403000 }\n@50 A { n: 1 }\nA { n: 2 }\nBATCH 20\nA { n: 3 }\n",
        )
        .unwrap();
        let offsets: Vec<u64> = events.iter().map(|t| t.time_offset_ms).collect();
        assert_eq!(offsets, [0, 50, 50, 20]);
    }

    /// A time in front of an event, and a `BATCH`.
    #[test]
    fn the_forms_of_a_time() {
        for (time, ms) in [
            ("@0", 0),
            ("@7", 7),
            ("@7ms", 7),
            ("@7s", 7000),
            ("@7m", 420_000),
        ] {
            for event in ["A { v: 1 }", r#"{"type": "A"}"#, "BATCH { v: 1 }"] {
                let line = format!("{time} \t {event}");
                assert_eq!(event_of(&line).time_millis(), Some(ms), "{line}");
            }
        }
        for line in [
            "@",
            "@5s",
            "@s A { }",
            "@5h A { }",
            "@5sA { }",
            "@@5s A { }",
            "@ 5s A { }",
            "@-5s A { }",
            "@+5s A { }",
            "@5.5s A { }",
            "@5s 5s A { }",
            "@5s BATCH 100",
            "@18446744073709551615m A { }",
            "@18446744073709551616 A { }",
        ] {
            assert!(EventFileParser::parse_line(line).is_err(), "{line}");
        }
        // `BATCH` is a word: a type can start with it.
        for line in ["BATCH 100", "BATCH\t0", "BATCH 7 // seven", "BATCH 7#"] {
            let event = EventFileParser::parse_line(line).unwrap();
            assert!(event.is_none(), "{line}: {event:?}");
        }
        for (line, event_type) in [
            ("BATCH_START{ id: 1 }", "BATCH_START"),
            ("BATCHDONE { id: 1 }", "BATCHDONE"),
            ("BATCH.END { id: 1 }", "BATCH.END"),
        ] {
            assert_eq!(&*event_of(line).event_type, event_type);
        }
        for line in [
            "BATCH",
            "BATCH # 5",
            "BATCH soon",
            "BATCH -1",
            "BATCH 5s",
            "BATCH 1.5",
            "BATCH 5 6",
            "BATCH { id: 1 }",
            "BATCH100",
            "BATCH 18446744073709551616",
        ] {
            assert!(EventFileParser::parse_line(line).is_err(), "{line}");
        }
    }

    /// An error names the line, the same whichever way the file is read, and
    /// comes from both forms.
    #[test]
    fn an_error_names_its_line() {
        for line in [
            "A { id = 1 }",
            "A { id: 1 } A { id: 2 }",
            "BATCH soon",
            "@5x A { id: 1 }",
            r#"{"event_type": "A", "id": }"#,
            r#"{"event_type": "A"} # a comment"#,
            r#"{"id": 1}"#,
            r#"{"event_type": 5, "type": ["A"], "EventID": "one"}"#,
            r#"[{"event_type": "A"}]"#,
        ] {
            let source = format!("# The third line\nA {{ id: 0 }}\n{line}\nA {{ id: 3 }}\n");
            let error = EventFileParser::parse(&source).unwrap_err();
            assert!(error.starts_with("Error at line 3: "), "{line}: {error}");
            let one_by_one = StreamingEventReader::new(source.as_bytes());
            let errors: Vec<String> = one_by_one.filter_map(Result::err).collect();
            assert_eq!(errors, [error], "{line}");
        }
        // A line that is not text.
        let mut one_by_one = StreamingEventReader::new(&b"A { id: 1 }\nA { id: \xff }\n"[..]);
        assert!(one_by_one.next().unwrap().is_ok());
        let error = one_by_one.next().unwrap().unwrap_err();
        assert!(error.starts_with("Error at line 2: "), "{error}");
    }

    /// The mark of the encoding, at the start of a file, is no part of it.
    #[test]
    fn a_byte_order_mark_is_skipped() {
        for first in [
            "A { id: 1 }",
            r#"{"type": "A", "id": 1}"#,
            "@0 A { id: 1 }",
            "BATCH 0\nA { id: 1 }",
            "# A comment\nA { id: 1 }",
        ] {
            let source = format!("\u{feff}{first}\r\nA {{ id: 2 }}\r\n");
            let events = EventFileParser::parse(&source).unwrap();
            let ids: Vec<_> = events.iter().map(|t| t.event.get_int("id")).collect();
            assert_eq!(ids, [Some(1), Some(2)], "{first}");
            assert!(
                events.iter().all(|t| &*t.event.event_type == "A"),
                "{first}"
            );
        }
        assert!(EventFileParser::parse("A { id: 1 }\n\u{feff}A { id: 2 }\n").is_err());
    }

    /// A line longer than an input can be is an error, in both forms.
    #[test]
    fn a_line_has_a_length_limit() {
        for (start, end) in [("A { v: \"", "\" }"), (r#"{"type": "A", "v": ""#, "\"}")] {
            let line = |len: usize| {
                let text = "x".repeat(len - start.len() - end.len());
                format!("{start}{text}{end}")
            };
            assert!(EventFileParser::parse(&line(MAX_LINE_LENGTH)).is_ok());
            let past = line(MAX_LINE_LENGTH + 1);
            let error = EventFileParser::parse(&past).unwrap_err();
            assert!(error.contains("past the limit"), "{error}");
            let mut one_by_one = StreamingEventReader::new(past.as_bytes());
            assert_eq!(one_by_one.next().unwrap().unwrap_err(), error);
        }
    }

    /// The reader counts the events it cut, for whoever reads a file for a
    /// program.
    #[test]
    fn the_events_cut_are_counted() {
        let long = "x".repeat(crate::limits::MAX_STRING_VALUE_BYTES + 1);
        let source =
            format!("{{\"type\": \"A\", \"v\": \"{long}\"}}\n{{\"type\": \"A\", \"v\": 1}}\n");
        let mut reader = StreamingEventReader::new(source.as_bytes());
        assert_eq!(reader.inputs_cut(), 0);
        let events: Vec<Event> = reader.by_ref().map(Result::unwrap).collect();
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0].get_str("v").map(str::len),
            Some(crate::limits::MAX_STRING_VALUE_BYTES)
        );
        assert_eq!(reader.inputs_cut(), 1);
    }

    #[test]
    fn a_time_outside_the_clocks_range_is_no_time_in_an_event_file() {
        // In a JSON line's time fields, as every decoder reads them.
        for line in [
            r#"{"type": "A", "ts": 9223372036855}"#,
            r#"{"type": "A", "timestamp": "3000-01-01T00:00:00Z"}"#,
            r#"{"type": "A", "@timestamp": "1600-01-01T00:00:00Z"}"#,
        ] {
            let event = event_of(line);
            assert!(event.time_unreadable(), "{line}");
        }
        // In an `@` time or a `BATCH`: the last millisecond the clocks hold
        // is a time, the next one is none, as is one past what a date holds
        // and one past what an i64 holds.
        let events = EventFileParser::parse(
            "@9223372036854 A { n: 1 }\n\
             @9223372036855 A { n: 2 }\n\
             @300000000000s A { n: 3 }\n\
             @18446744073709551615ms A { n: 4 }\n\
             BATCH 9223372036855\n\
             A { n: 5 }\n\
             BATCH 1000\n\
             A { n: 6 }\n",
        )
        .unwrap();
        let read: Vec<(i64, bool, i64)> = events
            .iter()
            .map(|t| {
                let e = &t.event;
                (
                    e.get_int("n").unwrap(),
                    e.time_unreadable(),
                    e.timestamp.timestamp_millis(),
                )
            })
            .collect();
        assert_eq!(read[0], (1, false, 9_223_372_036_854));
        assert_eq!(read[5], (6, false, 1_000));
        for (n, unreadable, _) in &read[1..5] {
            assert!(unreadable, "event {n}: {read:?}");
        }
    }

    #[test]
    fn test_parse_sysmon_timestamp_rfc3339() {
        let line = r#"{"EventID": 1, "Channel": "Microsoft-Windows-Sysmon/Operational", "@timestamp": "2020-10-18T07:50:05.917Z", "Image": "cmd.exe"}"#;
        let event = event_of(line);
        assert_eq!(event.timestamp.year(), 2020);
        assert_eq!(event.timestamp.month(), 10);
        assert_eq!(event.timestamp.day(), 18);
        assert_eq!(event.timestamp.hour(), 7);
        assert_eq!(event.timestamp.minute(), 50);
    }

    #[test]
    fn test_parse_sysmon_timestamp_utctime() {
        let line = r#"{"EventID": 1, "Channel": "Microsoft-Windows-Sysmon/Operational", "UtcTime": "2020-10-18 07:50:05.917", "Image": "cmd.exe"}"#;
        let event = event_of(line);
        assert_eq!(event.timestamp.year(), 2020);
        assert_eq!(event.timestamp.month(), 10);
        assert_eq!(event.timestamp.day(), 18);
    }

    #[test]
    fn test_parse_flat_jsonl_with_type_field() {
        let line = r#"{"type": "Login", "user": "admin", "ip": "10.0.0.1"}"#;
        let event = event_of(line);
        assert_eq!(event.event_type.as_ref(), "Login");
        assert_eq!(event.get_str("user"), Some("admin"));
        assert_eq!(event.get_str("ip"), Some("10.0.0.1"));
        assert_eq!(event.get_str("type"), Some("Login"));
    }

    /// `event_type` names the type, and any other field is one of the event:
    /// `type` and `data` too.
    #[test]
    fn a_json_event_is_flat() {
        let event = event_of(
            r#"{"event_type": "Order", "type": "limit", "data": {"price": 9}, "price": 7}"#,
        );
        assert_eq!(&*event.event_type, "Order");
        assert!(event.data.get("event_type").is_none());
        assert_eq!(event.get_str("type"), Some("limit"));
        assert_eq!(event.get_int("price"), Some(7));
        let Some(Value::Map(data)) = event.data.get("data") else {
            panic!("{event:?}");
        };
        assert_eq!(data.get("price"), Some(&Value::Int(9)));
    }

    #[test]
    fn test_parse_jsonl_missing_all_type_fields() {
        let line = r#"{"foo": "bar"}"#;
        let error = EventFileParser::parse(line).unwrap_err();
        assert!(error.contains("Missing event_type field"), "{error}");
    }

    #[test]
    fn test_sysmon_timestamp_preserved_in_parse() {
        // When JSONL has embedded timestamps and no BATCH/@ prefix,
        // the parsed timestamp should be preserved (not overridden with UNIX_EPOCH)
        let source = r#"{"EventID": 1, "Channel": "Microsoft-Windows-Sysmon/Operational", "@timestamp": "2020-10-18T07:50:05.000Z", "Image": "cmd.exe"}
{"EventID": 1, "Channel": "Microsoft-Windows-Sysmon/Operational", "@timestamp": "2020-10-18T07:55:10.000Z", "Image": "powershell.exe"}"#;
        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events.len(), 2);
        // Timestamps should be from the JSON, not UNIX_EPOCH
        assert_eq!(events[0].event.timestamp.year(), 2020);
        assert_eq!(events[1].event.timestamp.year(), 2020);
        // Second event is 5 minutes later
        let diff = events[1].event.timestamp - events[0].event.timestamp;
        assert_eq!(diff.num_seconds(), 305); // 5min 5sec
    }

    #[test]
    fn test_sysmon_timestamp_overridden_by_batch() {
        // When BATCH directive is used, it should override the parsed timestamp
        let source = "BATCH 1000\n{\"EventID\": 1, \"Channel\": \"Microsoft-Windows-Sysmon/Operational\", \"@timestamp\": \"2020-10-18T07:50:05.000Z\", \"Image\": \"cmd.exe\"}";
        let events = EventFileParser::parse(source).unwrap();
        assert_eq!(events.len(), 1);
        // Should be UNIX_EPOCH + 1000ms, not the parsed timestamp
        assert_eq!(events[0].event.timestamp.year(), 1970);
    }

    /// A string of digits is a string, as in a host.
    #[test]
    fn a_string_of_digits_stays_a_string() {
        let line = r#"{"EventID": 3, "Channel": "Microsoft-Windows-Sysmon/Operational", "DestinationPort": "445", "ProcessId": 8524, "Phone": "+33612345678", "Badge": "007"}"#;
        let event = event_of(line);
        assert_eq!(event.get_str("DestinationPort"), Some("445"));
        assert_eq!(event.get_int("ProcessId"), Some(8524));
        assert_eq!(event.get_str("Phone"), Some("+33612345678"));
        assert_eq!(event.get_str("Badge"), Some("007"));
    }
}
