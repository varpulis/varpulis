//! A text whose backslashes are each written twice, as JSON, C or Python has
//! them.
//!
//! A string has no escapes: `"C:\\Windows\\cmd.exe"` holds two backslashes in a
//! row, twice, and no path does. A comparison with it is true of no path and
//! says nothing, so it gives a warning (W064) where the text is written or read
//! through a constant: beside `==` and `!=`, in the list of an `in`, and in
//! `contains`, `starts_with` and `ends_with`.
//!
//! A text may hold two on purpose. A share begins with them (`\\srv-9\c$`), and
//! some logs write a path as JSON does. So only a text where *every* backslash
//! is double is one, with a pair inside a path or after its drive. The pattern
//! of a `regex_match` writes each twice, and is not looked at.

use super::args::render;
use super::{Severity, Validator};
use crate::ast::{Arg, BinOp, Expr};
use crate::span::Span;

/// A text whose backslashes are each written twice.
const WRITTEN_TWICE: &str = "W064";

/// The functions that look for a text in another.
const LOOKS_FOR: [&str; 3] = ["contains", "starts_with", "ends_with"];

/// W064 on each text that `e` compares with, or looks for.
pub(super) fn check(v: &mut Validator, e: &Expr, span: Span) {
    match e {
        Expr::Binary {
            op: BinOp::Eq | BinOp::NotEq,
            left,
            right,
        } => {
            compared(v, left, false, span);
            compared(v, right, false, span);
        }
        Expr::Binary {
            op: BinOp::In | BinOp::NotIn,
            right,
            ..
        } => {
            if let Expr::Array(items) = right.literal() {
                // The first says it for all.
                if let Some(item) = items.iter().find(|item| is_written_twice(item, false)) {
                    compared(v, item, false, span);
                }
            }
        }
        Expr::Call { func, args } => {
            let (name, text) = match func.as_ref() {
                Expr::Ident(name) => (name, args.get(1)),
                Expr::Member { member, .. } => (member, args.first()),
                _ => return,
            };
            if !LOOKS_FOR.contains(&name.as_str()) || v.symbols.functions.contains_key(name) {
                return;
            }
            if let Some(Arg::Positional(text)) = text {
                compared(v, text, name == "ends_with", span);
            }
        }
        _ => {}
    }
}

fn compared(v: &mut Validator, text: &Expr, at_the_end: bool, span: Span) {
    let Expr::Str(written) = text.literal() else {
        return;
    };
    if !is_written_twice(text, at_the_end) {
        return;
    }
    let message = format!(
        "{} holds two backslashes in a row: a string has no escapes, and a path has one there",
        render(text)
    );
    let once = Expr::Str(written.replace("\\\\", "\\").into());
    let hint = format!(
        "write each backslash once, unless the events hold it twice: {}",
        render(&once)
    );
    // The same text twice in one expression is one mistake.
    let said = v
        .diagnostics
        .last()
        .is_some_and(|last| last.span == span && last.message == message);
    if !said {
        v.emit_with_hint(Severity::Warning, span, WRITTEN_TWICE, message, hint);
    }
}

/// Whether each backslash of `text` is written twice: they stand by two and in
/// no other way, and one pair at least is where a path has one, after a name or
/// a drive. `at_the_end` is for the end of a text, where the two that begin a
/// share cannot be the last ones.
fn is_written_twice(text: &Expr, at_the_end: bool) -> bool {
    let Expr::Str(text) = text.literal() else {
        return false;
    };
    let mut inside = false;
    let mut pairs = 0;
    let mut before = None;
    let mut rest: &str = text;
    while let Some(at) = rest.find('\\') {
        let from = &rest[at..];
        let after = from.trim_start_matches('\\');
        if from.len() - after.len() != 2 {
            return false;
        }
        pairs += 1;
        let before = rest[..at].chars().next_back().or(before.take());
        inside |= before.is_some_and(|c: char| c.is_alphanumeric() || "_-.%:)*$".contains(c));
        rest = after;
    }
    inside || (at_the_end && pairs == 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_is_written_twice_where_each_backslash_is() {
        let twice = |text: &str, at_the_end| is_written_twice(&Expr::Str(text.into()), at_the_end);
        for text in [
            r"C:\\Windows\\cmd.exe",
            r"C:\\Windows",
            r"\\Windows\\Temp\\",
            r"%TEMP%\\a",
            r"cmd.exe /c D:\\x.bat",
        ] {
            assert!(twice(text, false), "{text}");
        }
        for text in [
            r"C:\Windows\cmd.exe",
            r"\\srv-9\c$",
            r"\\srv-9",
            r"net use \\srv-9\c$ /user:x",
            r"net use \\srv-9",
            r"\cmd.exe",
            r"\\\\",
            r"a\\\b",
            "none",
            "",
        ] {
            assert!(!twice(text, false), "{text}");
        }
        // No path ends with two backslashes and its last name.
        assert!(twice(r"\\cmd.exe", true) && !twice(r"\\srv-9\c$", true));
    }
}
