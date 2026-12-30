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
//! is double is one, with a pair inside a path or after its drive, or with the
//! four that JSON writes for a share. The pattern of a `regex_match` writes each
//! twice, and is not looked at.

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
        } => among(v, right, span),
        Expr::Call { func, args } => {
            let mut args = args.iter().map(|arg| match arg {
                Arg::Positional(value) | Arg::Named(_, value) => value,
            });
            let (name, looked_in) = match func.as_ref() {
                Expr::Ident(name) => (name, args.next()),
                Expr::Member { expr, member } => (member, Some(expr.as_ref())),
                _ => return,
            };
            if !LOOKS_FOR.contains(&name.as_str()) || v.symbols.functions.contains_key(name) {
                return;
            }
            // `contains(list, x)` says what `x in list` does.
            if let Some(list) = looked_in {
                among(v, list, span);
            }
            if let Some(text) = args.next() {
                compared(v, text, name == "ends_with", span);
            }
        }
        _ => {}
    }
}

/// The texts of a list: the first that is written twice says it for all.
fn among(v: &mut Validator, list: &Expr, span: Span) {
    if let Expr::Array(items) = list.literal() {
        if let Some(item) = items.iter().find(|item| is_written_twice(item, false)) {
            compared(v, item, false, span);
        }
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

/// Whether each backslash of `text` is written twice: they stand by two, or by
/// four before the name of a share, and one at least is where a path has a
/// single one, after a name or a drive, or is such a four. `at_the_end` is for
/// the end of a text: one that is a pair and a name is the end of a path, which
/// has a single one there.
fn is_written_twice(text: &Expr, at_the_end: bool) -> bool {
    let Expr::Str(text) = text.literal() else {
        return false;
    };
    let mut twice = at_the_end && text.rfind('\\') == Some(1);
    let mut rest: &str = text;
    while let Some(at) = rest.find('\\') {
        let (before, from) = rest.split_at(at);
        rest = from.trim_start_matches('\\');
        twice |= match from.len() - rest.len() {
            2 => goes_on_a_path(before),
            4 if rest.starts_with(char::is_alphanumeric) && !goes_on_a_path(before) => true,
            _ => return false,
        };
    }
    twice
}

/// Whether a path has a single backslash after `before`: it ends with a name or
/// with a drive. After anything else, as in `/node:\\srv-9`, two are a share.
fn goes_on_a_path(before: &str) -> bool {
    let mut back = before.chars().rev();
    match back.next() {
        Some(':') => {
            back.next().is_some_and(|c| c.is_ascii_alphabetic())
                && !back.next().is_some_and(char::is_alphanumeric)
        }
        last => last.is_some_and(|c| c.is_alphanumeric() || "_-.%)}*$".contains(c)),
    }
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
            r"C:\\Program Files (x86)\\a",
            r"(x86)\\a",
            r"a_\\b",
            r"a-\\b",
            r"..\\b",
            r"*\\b",
            r"\\\\srv-9\\c$",
            r"admin$\\b",
            r"{D5978630}\\InprocServer32",
            r"\\\\srv-9",
            r"net use \\\\srv-9\\c$",
        ] {
            assert!(twice(text, false), "{text}");
        }
        for text in [
            r"C:\Windows\cmd.exe",
            r"\\srv-9\c$",
            r"\\srv-9",
            r"net use \\srv-9\c$ /user:x",
            r"net use \\srv-9",
            r"/node:\\srv-9",
            r"location:\\10.0.0.1",
            r"é:\\srv-9",
            r"\\\\srv-9\c$",
            r"a\\\\ b",
            r"C:\\\\a",
            r"\cmd.exe",
            r"\\\\",
            r"a\\\b",
            "none",
            "",
        ] {
            assert!(!twice(text, false), "{text}");
        }
        // No path ends with two backslashes and its last name. A command line
        // can end with a share.
        for text in [r"\\cmd.exe", r"C:\\a", r"\\"] {
            assert!(twice(text, true), "{text}");
        }
        for text in [r"\\srv-9\c$", r"net view \\dc01", r"\cmd.exe", r"a\b", ""] {
            assert!(!twice(text, true), "{text}");
        }
    }
}
