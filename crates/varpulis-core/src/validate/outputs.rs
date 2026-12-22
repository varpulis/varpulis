//! The names a program gives the fields of what it outputs.
//!
//! An output carries the event's time under `timestamp`, and a field of
//! that name was left out of it: `.emit(timestamp: a.ts, y: x)` published
//! the event's time, with no sign (H43). Two fields of one list with one
//! name kept the last: `.emit(y: x, y: 7)` gave `y` 7 (M39). Both are
//! refused here, wherever a name becomes an output field: `.emit()`,
//! `.emit as T()`, an `emit` statement, `.select()` and `.aggregate()`, a
//! name between backticks as a bare one. `.select(timestamp)` is told to
//! leave the field out: it reads the event's time, which the output carries.

use std::collections::hash_map::Entry;
use std::collections::HashMap;

use super::{Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{Expr, Program, SelectItem, Stmt, StreamOp};
use crate::span::{Span, Spanned};

/// An output field named `timestamp`.
const TIMESTAMP_FIELD: &str = "E048";
/// Two output fields of one list with one name.
const FIELD_TWICE: &str = "E049";

/// The output fields of every list of `program`.
pub(super) fn check_program(v: &mut Validator, program: &Program) {
    block(v, &program.statements);
}

fn block(v: &mut Validator, body: &[Spanned<Stmt>]) {
    for s in body {
        statement(v, &s.node, s.span);
    }
}

fn statement(v: &mut Validator, stmt: &Stmt, span: Span) {
    match stmt {
        Stmt::Emit { event_type, fields } => {
            let names: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
            fields_of(v, &format!("emit {event_type}()"), &names, &[], span);
        }
        Stmt::StreamDecl { ops, op_spans, .. } => {
            for (i, op) in ops.iter().enumerate() {
                let op_span = op_spans.get(i).copied().unwrap_or(span);
                match op {
                    StreamOp::Emit {
                        output_type,
                        fields,
                        ..
                    } => {
                        let what = output_type
                            .as_ref()
                            .map_or_else(|| ".emit()".to_string(), |t| format!(".emit as {t}()"));
                        let names: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
                        fields_of(v, &what, &names, &[], op_span);
                    }
                    StreamOp::Select(items) => {
                        let names: Vec<&str> = items
                            .iter()
                            .map(|item| match item {
                                SelectItem::Field(name) | SelectItem::Alias(name, _) => {
                                    name.as_str()
                                }
                            })
                            .collect();
                        // `.select(timestamp)` reads a field under its own
                        // name: the event's time, which the output carries.
                        let read_as_named: Vec<bool> = items
                            .iter()
                            .map(|item| match item {
                                SelectItem::Field(_) => true,
                                SelectItem::Alias(name, Expr::Ident(read)) => read == name,
                                SelectItem::Alias(..) => false,
                            })
                            .collect();
                        fields_of(v, ".select()", &names, &read_as_named, op_span);
                    }
                    StreamOp::Aggregate(items) => {
                        let names: Vec<&str> = items.iter().map(|i| i.alias.as_str()).collect();
                        fields_of(v, ".aggregate()", &names, &[], op_span);
                    }
                    _ => {}
                }
            }
        }
        Stmt::FnDecl { body, .. } | Stmt::For { body, .. } | Stmt::While { body, .. } => {
            block(v, body);
        }
        Stmt::If {
            then_branch,
            elif_branches,
            else_branch,
            ..
        } => {
            block(v, then_branch);
            for (_, branch) in elif_branches {
                block(v, branch);
            }
            if let Some(branch) = else_branch {
                block(v, branch);
            }
        }
        _ => {}
    }
}

/// The fields `names` of one list, `what` as a message gives it, written
/// at `span`. `read_as_named` says, by position, which read a field under
/// their own name (`.select(timestamp)`); none when it is empty.
fn fields_of(v: &mut Validator, what: &str, names: &[&str], read_as_named: &[bool], span: Span) {
    let at = written_at(v, names, span);
    let mut first: HashMap<&str, usize> = HashMap::new();
    for (i, &name) in names.iter().enumerate() {
        if name == "timestamp" {
            v.diagnostics.push(Diagnostic {
                severity: Severity::Error,
                span: at[i],
                message: format!(
                    "`{what}` names a field `timestamp`, which the output would leave out"
                ),
                code: Some(TIMESTAMP_FIELD),
                hint: Some(
                    if read_as_named.get(i).copied().unwrap_or(false) {
                        "the output always carries the event's time: leave `timestamp` out of \
                         the list"
                    } else {
                        "an output's `timestamp` is the event's time: name the field otherwise, \
                         `event_time` for example"
                    }
                    .to_string(),
                ),
                related: Vec::new(),
            });
        }
        match first.entry(name) {
            Entry::Vacant(entry) => {
                entry.insert(i);
            }
            Entry::Occupied(entry) => {
                let j = *entry.get();
                v.diagnostics.push(Diagnostic {
                    severity: Severity::Error,
                    span: at[i],
                    message: format!(
                        "`{what}` names two fields `{name}`: the output would keep the last"
                    ),
                    code: Some(FIELD_TWICE),
                    hint: Some(format!(
                        "`{name}` is its {} field and its {}: keep one, or give each its own name",
                        ordinal(j + 1),
                        ordinal(i + 1)
                    )),
                    related: vec![RelatedSpan {
                        span: at[j],
                        message: format!("the first `{name}` is here"),
                    }],
                });
            }
        }
    }
}

/// `1st`, `2nd`, `3rd`, `4th`, ..., `11th`, ..., `21st`.
fn ordinal(n: usize) -> String {
    let suffix = match (n % 10, n % 100) {
        (_, 11..=13) => "th",
        (1, _) => "st",
        (2, _) => "nd",
        (3, _) => "rd",
        _ => "th",
    };
    format!("{n}{suffix}")
}

/// Where each of `names` is written in the list at `span`, in order: the
/// list's span for a name its text does not show (a field the parser made).
pub(super) fn written_at(v: &Validator, names: &[&str], span: Span) -> Vec<Span> {
    let found = v
        .snippet(span)
        .map(|text| argument_names(text, span.start))
        .unwrap_or_default();
    let mut rest = found.iter();
    names
        .iter()
        .map(|&name| {
            rest.by_ref()
                .find(|(written, _)| written == name)
                .map_or(span, |(_, at)| *at)
        })
        .collect()
}

/// The name each argument of the first parenthesized list of `text` starts
/// with, a bare one or one between backticks, and where it is: `base` is
/// where `text` starts. Strings, comments and nested brackets are skipped.
fn argument_names(text: &str, base: usize) -> Vec<(String, Span)> {
    let bytes = text.as_bytes();
    let Some(open) = text.find('(') else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let (mut depth, mut name_next) = (0usize, false);
    let mut i = open;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                i = past_quoted(bytes, i);
                name_next = false;
                continue;
            }
            b'\'' => {
                i = past_raw(bytes, i);
                name_next = false;
                continue;
            }
            b'#' => {
                i = bytes[i..]
                    .iter()
                    .position(|&c| c == b'\n')
                    .map_or(bytes.len(), |n| i + n);
                continue;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = text[i + 2..]
                    .find("*/")
                    .map_or(bytes.len(), |n| i + 2 + n + 2);
                continue;
            }
            b'(' | b'[' | b'{' => {
                depth += 1;
                name_next = depth == 1;
                i += 1;
                continue;
            }
            b')' | b']' | b'}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    break;
                }
                i += 1;
                continue;
            }
            b',' if depth == 1 => {
                name_next = true;
                i += 1;
                continue;
            }
            c if c.is_ascii_whitespace() => {
                i += 1;
                continue;
            }
            _ => {}
        }
        if name_next {
            name_next = false;
            if bytes[i] == b'`' {
                if let Some(n) = text[i + 1..].find('`') {
                    let end = i + 1 + n;
                    out.push((
                        text[i + 1..end].to_string(),
                        Span::new(base + i, base + end + 1),
                    ));
                    i = end + 1;
                    continue;
                }
            } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
                let end = i + bytes[i..]
                    .iter()
                    .take_while(|c| c.is_ascii_alphanumeric() || **c == b'_')
                    .count();
                out.push((text[i..end].to_string(), Span::new(base + i, base + end)));
                i = end;
                continue;
            }
        }
        if bytes[i] == b'`' {
            // A field read between backticks.
            i = text[i + 1..]
                .find('`')
                .map_or(bytes.len(), |n| i + 1 + n + 1);
            continue;
        }
        i += 1;
    }
    out
}

/// Past a double-quoted string that starts at `i`: a backslash pairs with
/// the next character.
fn past_quoted(bytes: &[u8], mut i: usize) -> usize {
    i += 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'"' => return i + 1,
            _ => i += 1,
        }
    }
    bytes.len()
}

/// Past a single-quoted string that starts at `i`: `''` is one quote.
fn past_raw(bytes: &[u8], mut i: usize) -> usize {
    i += 1;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn each_argument_is_found_where_its_name_is_written() {
        let text =
            ".emit(a: f(x, y), `b c`: \"s, t:\" , # d: 1\n  e: [1, 2], f: '(', /* g: */ h: 1)";
        let names: Vec<(String, usize)> = argument_names(text, 100)
            .into_iter()
            .map(|(name, at)| (name, at.start - 100))
            .collect();
        let at = |s: &str| text.find(s).unwrap();
        assert_eq!(
            names,
            vec![
                ("a".to_string(), at("a:")),
                ("b c".to_string(), at("`b c`")),
                ("e".to_string(), at("e:")),
                ("f".to_string(), at("f: '")),
                ("h".to_string(), at("h:")),
            ]
        );
    }

    #[test]
    fn ordinals_read_as_written() {
        let got: Vec<String> = [1, 2, 3, 4, 11, 12, 13, 21, 22, 23, 111]
            .into_iter()
            .map(ordinal)
            .collect();
        assert_eq!(
            got,
            ["1st", "2nd", "3rd", "4th", "11th", "12th", "13th", "21st", "22nd", "23rd", "111th"]
        );
    }
}
