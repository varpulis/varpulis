//! One event of an event file in the file's own form,
//! `Type { field: value, ... }`.
//!
//! The line is read from its first character to its last, and what the form
//! has no place for is an error: a line gives the event it shows, or none.

use std::borrow::Cow;

use chrono::DateTime;
use varpulis_core::Value;

use super::intern_field_name;
use crate::event::Event;
use crate::limits::MAX_JSON_DEPTH;

/// The event `line` holds, its time left at the epoch.
pub(super) fn event(line: &str) -> Result<Event, String> {
    let mut scan = Scanner { rest: line };
    let event_type = scan.take_while(is_name_char);
    scan.skip_spaces();
    if event_type.is_empty() || !scan.take('{') {
        return Err(format!(
            "expected an event, `Type {{ field: value, ... }}` or a JSON object, found `{}`",
            excerpt(line)
        ));
    }
    let mut event = Event::new_at(event_type, DateTime::UNIX_EPOCH);
    scan.items('}', |scan| {
        let name = scan.name()?;
        scan.skip_spaces();
        if !scan.take(':') {
            return Err(format!(
                "expected `:` after the field name `{}`, found {}",
                excerpt(&name),
                scan.found()
            ));
        }
        let value = scan.value(MAX_JSON_DEPTH)?;
        event.data.insert(intern_field_name(&name), value);
        Ok(())
    })?;
    scan.skip_spaces();
    if scan.rest.is_empty() || is_comment(scan.rest) {
        Ok(event)
    } else {
        Err(format!(
            "expected a comment or the end of the line after the event, found {}",
            scan.found()
        ))
    }
}

/// Whether `text` starts a comment.
pub(super) fn is_comment(text: &str) -> bool {
    text.starts_with('#') || text.starts_with("//")
}

/// Whether `c` can be in the name of an event's type.
pub(super) fn is_name_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '.')
}

/// The start of `text`, short enough for a message.
pub(super) fn excerpt(text: &str) -> String {
    match text.char_indices().nth(40) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text.to_string(),
    }
}

/// What is left of a line.
struct Scanner<'a> {
    rest: &'a str,
}

impl<'a> Scanner<'a> {
    /// Take the characters in front that `wanted` accepts.
    fn take_while(&mut self, wanted: impl Fn(char) -> bool) -> &'a str {
        let end = self.rest.find(|c| !wanted(c)).unwrap_or(self.rest.len());
        let (taken, rest) = self.rest.split_at(end);
        self.rest = rest;
        taken
    }

    fn skip_spaces(&mut self) {
        self.rest = self.rest.trim_start();
    }

    /// Take `c` if it is in front.
    fn take(&mut self, c: char) -> bool {
        let rest = self.rest.strip_prefix(c);
        self.rest = rest.unwrap_or(self.rest);
        rest.is_some()
    }

    /// What is in front, for a message.
    fn found(&self) -> String {
        if self.rest.is_empty() {
            "the end of the line".to_string()
        } else {
            format!("`{}`", excerpt(self.rest))
        }
    }

    /// Read items with a comma between them, up to `close`. A comma may
    /// follow the last one.
    fn items(
        &mut self,
        close: char,
        mut item: impl FnMut(&mut Self) -> Result<(), String>,
    ) -> Result<(), String> {
        loop {
            self.skip_spaces();
            if self.take(close) {
                return Ok(());
            }
            item(self)?;
            self.skip_spaces();
            if !self.take(',') && !self.rest.starts_with(close) {
                return Err(format!("expected `,` or `{close}`, found {}", self.found()));
            }
        }
    }

    /// The name of a field, without the quotes or the backquotes it may be
    /// written in.
    fn name(&mut self) -> Result<Cow<'a, str>, String> {
        if self.rest.starts_with(['"', '\'']) {
            return self.quoted();
        }
        if let Some(rest) = self.rest.strip_prefix('`') {
            return match rest.split_once('`') {
                Some((name, rest)) if !name.is_empty() => {
                    self.rest = rest;
                    Ok(name.into())
                }
                _ => Err(format!(
                    "expected a field name between backquotes, found {}",
                    self.found()
                )),
            };
        }
        let name = self.take_while(|c| {
            !c.is_whitespace()
                && !matches!(
                    c,
                    ':' | ',' | '"' | '\'' | '`' | '{' | '}' | '[' | ']' | '(' | ')'
                )
        });
        if name.is_empty() {
            return Err(format!("expected a field name, found {}", self.found()));
        }
        Ok(name.into())
    }

    /// The value in front. `depth` is how many levels of lists it can open.
    fn value(&mut self, depth: usize) -> Result<Value, String> {
        self.skip_spaces();
        if self.rest.starts_with(['"', '\'']) {
            let text = self.quoted()?;
            return Ok(Value::Str((&*text).into()));
        }
        if !self.rest.starts_with('[') {
            return self.text().map(plain);
        }
        let Some(depth) = depth.checked_sub(1) else {
            return Err(format!("a list nested deeper than {MAX_JSON_DEPTH} levels"));
        };
        self.take('[');
        let mut items = Vec::new();
        self.items(']', |scan| {
            items.push(scan.value(depth)?);
            Ok(())
        })?;
        Ok(Value::array(items))
    }

    /// A string in quotes, as a program reads one (the parser's `string`):
    /// what is between the quotes. In double quotes a backslash and the
    /// character after it go together, so that `\"` does not end the string,
    /// and both stay; in single quotes `''` stands for one quote.
    fn quoted(&mut self) -> Result<Cow<'a, str>, String> {
        let (quote, body) = self.rest.split_at(1);
        let quote = quote.as_bytes()[0];
        let Some(end) = closing_quote(body, quote) else {
            return Err(format!("a string is not closed: {}", self.found()));
        };
        self.rest = &body[end + 1..];
        let text = &body[..end];
        Ok(if quote == b'\'' && text.contains('\'') {
            text.replace("''", "'").into()
        } else {
            text.into()
        })
    }

    /// Text without quotes: up to the comma or the closing bracket after it,
    /// or to the end of the line. A bracket in it has its pair in it too.
    fn text(&mut self) -> Result<&'a str, String> {
        let line = self.rest;
        let bytes = line.as_bytes();
        let quotes = |why: &str| {
            Err(format!(
                "a text that holds {why} is written in quotes: `{}`",
                excerpt(line)
            ))
        };
        // The closing brackets that the open ones wait for.
        let mut open = Vec::new();
        // Whether a `"` came with no other to pair with: none after it has
        // one either.
        let mut unpaired = false;
        let mut end = 0;
        while let Some(&byte) = bytes.get(end) {
            match byte {
                b',' | b'}' | b']' | b')' if open.is_empty() => break,
                b'{' => open.push(b'}'),
                b'[' => open.push(b']'),
                b'(' => open.push(b')'),
                b'}' | b']' | b')' if open.last() == Some(&byte) => {
                    open.pop();
                }
                b'}' | b']' | b')' => return quotes("a bracket without its pair"),
                // A quote in the middle of a text is a character, but a pair
                // of them around a comma or a bracket can be read two ways.
                b'"' if !unpaired => match closing_quote(&line[end + 1..], b'"') {
                    Some(close) => {
                        let inside = &line[end + 1..][..close];
                        if open.is_empty() && inside.contains([',', '{', '}', '[', ']', '(', ')']) {
                            return quotes("a comma or a bracket between quotes");
                        }
                        end += close + 1;
                    }
                    None => unpaired = true,
                },
                // `a: 1 b: 2`: a comma is missing, or `b: 2` is text.
                b':' if open.is_empty()
                    && bytes.get(end + 1).is_some_and(u8::is_ascii_whitespace) =>
                {
                    return quotes("a `:` and a space (a comma may be missing before a field)");
                }
                _ => {}
            }
            end += 1;
        }
        if !open.is_empty() {
            return quotes("a bracket without its pair");
        }
        let text = line[..end].trim_end();
        if text.is_empty() {
            return Err(format!("expected a value, found {}", self.found()));
        }
        self.rest = &line[end..];
        Ok(text)
    }
}

/// Where the string whose opening quote comes before `body` ends: the place
/// of its closing quote.
fn closing_quote(body: &str, quote: u8) -> Option<usize> {
    let bytes = body.as_bytes();
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        at += match byte {
            b'\\' if quote == b'"' => 2,
            b'\'' if quote == b'\'' && bytes.get(at + 1) == Some(&b'\'') => 2,
            _ if byte == quote => return Some(at),
            _ => 1,
        };
    }
    None
}

/// The value of a text without quotes.
fn plain(text: &str) -> Value {
    match text {
        "true" => return Value::Bool(true),
        "false" => return Value::Bool(false),
        "null" | "nil" => return Value::Null,
        _ => {}
    }
    if let Ok(integer) = text.parse::<i64>() {
        return Value::Int(integer);
    }
    // An integer that no `i64` holds, and a float past the floats or not a
    // number (`1e400`, `inf`, `nan`), are the text they are.
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let integer = digits.bytes().all(|b| b.is_ascii_digit());
    match text.parse::<f64>() {
        Ok(float) if float.is_finite() && !integer => Value::Float(float),
        _ => Value::Str(text.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(t: &str) -> Value {
        Value::Str(t.into())
    }

    /// The fields of `Event { <fields> }`, in order.
    fn fields(fields: &str) -> Vec<(String, Value)> {
        let line = format!("Event {{ {fields} }}");
        let event = event(&line).unwrap_or_else(|e| panic!("{line}: {e}"));
        assert_eq!(&*event.event_type, "Event", "{line}");
        event
            .data
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    /// The value of `v` in `Event { v: <value>, w: 1 }`.
    fn value(value: &str) -> Value {
        let read = fields(&format!("v: {value}, w: 1"));
        assert_eq!(read.len(), 2, "{value}: {read:?}");
        assert_eq!(read[1], ("w".to_string(), Value::Int(1)), "{value}");
        read[0].1.clone()
    }

    #[test]
    fn a_value_without_quotes() {
        for (written, read) in [
            ("true", Value::Bool(true)),
            ("false", Value::Bool(false)),
            ("null", Value::Null),
            ("nil", Value::Null),
            ("007", Value::Int(7)),
            ("+5", Value::Int(5)),
            ("-9223372036854775808", Value::Int(i64::MIN)),
            ("9223372036854775807", Value::Int(i64::MAX)),
            ("9223372036854775808", text("9223372036854775808")),
            ("-9223372036854775809", text("-9223372036854775809")),
            ("18446744073709551616", text("18446744073709551616")),
            ("99999999999999999999.0", Value::Float(1e20)),
            ("1e19", Value::Float(1e19)),
            ("1e400", text("1e400")),
            ("-inf", text("-inf")),
            ("NaN", text("NaN")),
            ("in progress", text("in progress")),
            ("O'Brien", text("O'Brien")),
            ("5\"", text("5\"")),
            ("say \"hi\" now", text("say \"hi\" now")),
            (r#"5\" x 7\""#, text(r#"5\" x 7\""#)),
            (r"C:\temp\new\", text(r"C:\temp\new\")),
            ("https://a.b/c?d=1#e", text("https://a.b/c?d=1#e")),
            ("10:04:05", text("10:04:05")),
            ("f(a, b)", text("f(a, b)")),
            ("{a: 1, b: [2, 3]}", text("{a: 1, b: [2, 3]}")),
            ("{a: \"x}y\", b: 2}", text("{a: \"x}y\", b: 2}")),
        ] {
            assert_eq!(value(written), read, "{written}");
        }
    }

    /// A text is read in one pass, however many quotes it holds.
    #[test]
    fn a_long_text_of_quotes() {
        let quotes = format!("a{}", r#"\""#.repeat(100_000));
        assert_eq!(value(&quotes), text(&quotes));
    }

    #[test]
    fn a_value_in_quotes_is_what_is_between_them() {
        for (written, read) in [
            (r#""a, b""#, "a, b"),
            (r#""a } b""#, "a } b"),
            (r#""it's""#, "it's"),
            (r#""C:\temp\new.exe""#, r"C:\temp\new.exe"),
            (r#""say \"hi\", then""#, r#"say \"hi\", then"#),
            (r#""C:\dir\\""#, r"C:\dir\\"),
            (r#""""#, ""),
            ("'a, b'", "a, b"),
            (r#"'5" pipe'"#, r#"5" pipe"#),
            ("'it''s'", "it's"),
            ("''''", "'"),
            ("''", ""),
            (r"'C:\dir\'", r"C:\dir\"),
            ("\"\u{e9}t\u{e9} \\\u{e9}\"", "\u{e9}t\u{e9} \\\u{e9}"),
            // A string stays one, whatever it says.
            (r#""007""#, "007"),
            ("'true'", "true"),
            ("'null'", "null"),
        ] {
            assert_eq!(value(written), text(read), "{written}");
        }
    }

    #[test]
    fn a_list() {
        let list = Value::array;
        assert_eq!(value("[]"), list(vec![]));
        assert_eq!(
            value("[ 1 , 2, ]"),
            list(vec![Value::Int(1), Value::Int(2)])
        );
        assert_eq!(
            value(r#"[[1, 'a, ]'], ["b]", c d], []]"#),
            list(vec![
                list(vec![Value::Int(1), text("a, ]")]),
                list(vec![text("b]"), text("c d")]),
                list(vec![]),
            ])
        );
        let nested = |n: usize| format!("{}{}", "[".repeat(n), "]".repeat(n));
        value(&nested(MAX_JSON_DEPTH));
        let error = event(&format!("Event {{ v: {} }}", nested(MAX_JSON_DEPTH + 1))).unwrap_err();
        assert!(error.contains("deeper than 32"), "{error}");
        // The depth of the list, not of the line, is bounded: a line of open
        // brackets ends there.
        assert!(event(&format!("Event {{ v: {}", "[".repeat(500_000))).is_err());
    }

    /// A field's name has no quotes and no backquotes of its own.
    #[test]
    fn the_name_of_a_field() {
        let one = |name: &str| vec![(name.to_string(), Value::Int(1))];
        for (written, name) in [
            ("a", "a"),
            ("a.b", "a.b"),
            ("@timestamp", "@timestamp"),
            ("c-ip", "c-ip"),
            ("\"c-ip\"", "c-ip"),
            ("'cs method'", "cs method"),
            ("`cs-method`", "cs-method"),
            ("\"a: b, c\"", "a: b, c"),
        ] {
            assert_eq!(fields(&format!("{written}: 1")), one(name), "{written}");
            assert_eq!(fields(&format!("{written}:1,")), one(name), "{written}");
        }
        // A field given twice holds the last value, in the first's place.
        assert_eq!(
            fields("a: 1, b: 2, a: 3"),
            [
                ("a".to_string(), Value::Int(3)),
                ("b".to_string(), Value::Int(2))
            ]
        );
    }

    #[test]
    fn what_stands_around_the_fields() {
        for line in [
            "Event{}",
            "Event { } # a comment",
            "Event { }// a comment",
            "a.b_2 { v: 1, }",
            "\u{c9}v\u{e9}nement { v: 1 }",
        ] {
            assert!(event(line).is_ok(), "{line}: {:?}", event(line));
        }
        assert_eq!(fields("amount: 900 } # the one, } or { we want").len(), 1);
    }

    /// What is not `Type { field: value, ... }` gives no event.
    #[test]
    fn anything_else_is_an_error() {
        for line in [
            // No event.
            "Event",
            "{",
            "Event {",
            "Event }",
            "Event(1, 2)",
            "Reading(id: 1, v: 2)",
            "[{\"type\":\"Event\"}]",
            "my-type { v: 1 }",
            "Two words { v: 1 }",
            "\u{feff}Event { v: 1 }",
            // More than an event.
            "Event { v: 1 };",
            "Event { v: 1 }}",
            "Event { v: 1 } Event { v: 2 }",
            // A field that is not one.
            "Event { v }",
            "Event { v = 1 }",
            "Event { v: }",
            "Event { v: , w: 1 }",
            "Event { : 1 }",
            "Event { , v: 1 }",
            "Event { v: 1,, w: 2 }",
            "Event { two words: 1 }",
            "Event { ``: 1 }",
            "Event { `v: 1 }",
            // A value that does not end where it should.
            "Event { v: \"a }",
            "Event { v: 'a }",
            "Event { v: \"C:\\dir\\\", w: 2 }",
            "Event { v: 'it's' }",
            "Event { v: \"a\" \"b\" }",
            "Event { v: 1 w: 2 }",
            "Event { v: say \"hi, you\" }",
            "Event { v: 1) }",
            "Event { v: a) b, w: 2 }",
            "Event { v: (1 }",
            "Event { v: (1], w: 2) }",
            "Event { v: [1 }",
            "Event { v: [1, 2 }",
            "Event { v: [1,, 2] }",
            "Event { v: [WARN] disk }",
            "Event { v: 1",
        ] {
            assert!(event(line).is_err(), "{line}: {:?}", event(line));
        }
    }
}
