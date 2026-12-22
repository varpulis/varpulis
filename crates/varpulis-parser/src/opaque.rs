//! Which of a program's text is code, read before the grammar runs.
//!
//! A comment, a string and a name between backticks are read whole: a
//! bracket, a keyword or a blank inside one is not code. [`opaque_at`] says
//! where each ends, as the grammar's `COMMENT`, `string` and
//! `quoted_identifier` rules read it, and [`lines`] reads a text line by
//! line on top of it. Every pass that reads the text itself goes through
//! this module, so that all of them read the same code: the expansion of
//! declaration loops, the indentation pass, the pre-scan and the walk over
//! continued lines.

use crate::source_map::lines_with_offsets;

/// What a stretch of text read whole is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// From `#` to the end of its line, or from `/*` to `*/`.
    Comment,
    /// `"…"` or `'…'`, which may run over lines.
    String,
    /// `` `…` ``, on one line.
    Name,
}

/// A stretch of text read whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Opaque {
    pub(crate) kind: Kind,
    /// Where it starts, at its opening mark.
    pub(crate) start: usize,
    /// Where it ends, after its closing mark. Without one, a string and a
    /// `/* */` comment end with the text, and a name with its line.
    pub(crate) end: usize,
    /// It is a string or a `/* */` comment that has no closing mark.
    pub(crate) unclosed: bool,
}

/// The comment, the string or the name between backticks that starts at byte
/// `start` of `text`, or `None` when the byte is code of another kind.
pub(crate) fn opaque_at(text: &str, start: usize) -> Option<Opaque> {
    let bytes = text.as_bytes();
    let (kind, end) = match bytes.get(start)? {
        b'#' => (Kind::Comment, Some(line_end(text, start))),
        b'/' if bytes.get(start + 1) == Some(&b'*') => {
            let inside = start + 2;
            let end = text[inside..].find("*/").map(|n| inside + n + 2);
            (Kind::Comment, end)
        }
        b'"' => (Kind::String, quote_end(bytes, start + 1)),
        b'\'' => (Kind::String, raw_quote_end(bytes, start + 1)),
        b'`' => {
            // To the closing mark or the end of the line, whichever is first:
            // a line may hold many names.
            let inside = start + 1;
            let end = match text[inside..].find(['`', '\n']).map(|n| inside + n) {
                Some(end) if bytes[end] == b'`' => end + 1,
                Some(line_end) => line_end,
                None => text.len(),
            };
            (Kind::Name, Some(end))
        }
        _ => return None,
    };
    Some(Opaque {
        kind,
        start,
        end: end.unwrap_or(text.len()),
        unclosed: end.is_none(),
    })
}

/// Where the line that holds `at` ends: at its `\n`, or with the text.
fn line_end(text: &str, at: usize) -> usize {
    text[at..].find('\n').map_or(text.len(), |n| at + n)
}

/// After the `"` that closes a string whose inside starts at `at`. A
/// backslash takes the character after it with it.
fn quote_end(bytes: &[u8], mut at: usize) -> Option<usize> {
    loop {
        match bytes.get(at)? {
            b'"' => return Some(at + 1),
            b'\\' => at += 2,
            _ => at += 1,
        }
    }
}

/// After the `'` that closes a raw string whose inside starts at `at`:
/// nothing escapes in it, and `''` stands for one quote.
fn raw_quote_end(bytes: &[u8], mut at: usize) -> Option<usize> {
    loop {
        match (bytes.get(at)?, bytes.get(at + 1)) {
            (b'\'', Some(b'\'')) => at += 2,
            (b'\'', _) => return Some(at + 1),
            _ => at += 1,
        }
    }
}

/// A line of a program's text.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Line<'a> {
    /// Where it starts in the text.
    pub(crate) start: usize,
    /// Its text, without its terminator.
    pub(crate) text: &'a str,
    /// The bytes its terminator takes (see [`lines_with_offsets`]).
    pub(crate) terminator: usize,
    /// It begins inside a string or a `/* */` comment that an earlier line
    /// opened: its first bytes are content, not indentation.
    pub(crate) content: bool,
    /// Where its code ends in `text`: after the last character that is
    /// neither a blank nor in a comment, or `None` when it holds no code. A
    /// string is code, its blanks included.
    pub(crate) code_end: Option<usize>,
    /// The string or the `/* */` comment that is open where the line ends.
    pub(crate) open: Option<Opaque>,
}

impl<'a> Line<'a> {
    /// The blanks the line begins with.
    pub(crate) fn indentation(&self) -> &'a str {
        &self.text[..self.text.len() - self.text.trim_start().len()]
    }

    /// Whether a string is open where the line ends.
    pub(crate) fn ends_in_string(&self) -> bool {
        self.open.is_some_and(|o| o.kind == Kind::String)
    }
}

/// The lines of `text`. Each stretch read whole is read once, so reading all
/// the lines takes a time linear in the text.
pub(crate) fn lines(text: &str) -> impl Iterator<Item = Line<'_>> {
    let bytes = text.as_bytes();
    let mut open: Option<Opaque> = None;
    lines_with_offsets(text).map(move |(start, line, terminator)| {
        let content = open.is_some();
        let end = start + line.len();
        let mut code_end = None;
        let mut at = start;
        while at < end {
            if let Some(opaque) = open.take().or_else(|| opaque_at(text, at)) {
                if opaque.kind != Kind::Comment {
                    code_end = Some(opaque.end.min(end) - start);
                }
                if opaque.unclosed || opaque.end > end + terminator {
                    open = Some(opaque);
                    break;
                }
                at = opaque.end;
            } else {
                // Code and blanks, up to the next byte a comment, a string or
                // a name between backticks may start at.
                let from = at;
                at += 1;
                while at < end && !matches!(bytes[at], b'#' | b'/' | b'"' | b'\'' | b'`') {
                    at += 1;
                }
                let code = text[from..at].trim_end();
                if !code.is_empty() {
                    code_end = Some(from + code.len() - start);
                }
            }
        }
        Line {
            start,
            text: line,
            terminator,
            content,
            code_end,
            open,
        }
    })
}

#[cfg(test)]
mod tests {
    use pest::Parser;
    use proptest::prelude::*;

    use super::*;
    use crate::pest_parser::{Rule, VarpulisParser};

    /// Where stretches of a text start and end, in order.
    type Bounds = Vec<(usize, usize)>;

    /// The strings and the names of `text`, and its comments.
    fn scan(text: &str) -> (Bounds, Bounds) {
        let (mut literals, mut comments) = (Vec::new(), Vec::new());
        let mut at = 0;
        while at < text.len() {
            let Some(opaque) = opaque_at(text, at) else {
                at += 1;
                continue;
            };
            let found = if opaque.kind == Kind::Comment {
                &mut comments
            } else {
                &mut literals
            };
            found.push((opaque.start, opaque.end));
            at = opaque.end;
        }
        (literals, comments)
    }

    #[test]
    fn a_stretch_ends_after_its_closing_mark() {
        for (text, kind, end) in [
            ("# a /* \" \nb", Kind::Comment, 9),
            ("# to the end", Kind::Comment, 12),
            ("/* a\n # ' */ b", Kind::Comment, 12),
            ("/**/ b", Kind::Comment, 4),
            ("/*/ a */ b", Kind::Comment, 8),
            ("\"a # /* ' b\" c", Kind::String, 12),
            ("\"a \\\" b\" c", Kind::String, 8),
            ("\"a \\\\\" c", Kind::String, 6),
            ("\"a\n\n b\" c", Kind::String, 7),
            ("'a \\' c", Kind::String, 5),
            ("'a '' b' c", Kind::String, 8),
            ("'' 'b'", Kind::String, 2),
            ("'€' c", Kind::String, 5),
            ("`a # \" b` c", Kind::Name, 9),
        ] {
            let opaque = opaque_at(text, 0).unwrap();
            assert_eq!((opaque.kind, opaque.end), (kind, end), "{text:?}");
            assert!(!opaque.unclosed, "{text:?}");
        }
    }

    #[test]
    fn a_stretch_without_a_closing_mark_ends_with_the_text_and_a_name_with_its_line() {
        for text in ["\"a\n", "\"a\\\"", "\"a\\", "'a''", "'", "/* a *", "/*"] {
            let opaque = opaque_at(text, 0).unwrap();
            assert_eq!(
                (opaque.end, opaque.unclosed),
                (text.len(), true),
                "{text:?}"
            );
        }
        for text in ["`a\nb`", "`a"] {
            let name = opaque_at(text, 0).unwrap();
            assert_eq!((name.end, name.unclosed), (2, false), "{text:?}");
        }
    }

    #[test]
    fn code_starts_no_stretch() {
        for text in ["", "a", "/ 2", "*/", "- 1", "é\"", "\n#"] {
            assert_eq!(opaque_at(text, 0), None, "{text:?}");
        }
        assert_eq!(opaque_at("a", 7), None);
    }

    #[test]
    fn a_lines_code_ends_before_its_comment() {
        for (line, code) in [
            ("a: int", Some("a: int")),
            ("a: int  # note", Some("a: int")),
            ("x = \"#\" # c", Some("x = \"#\"")),
            ("x = '#'' ' # c", Some("x = '#'' '")),
            ("x = `a#b` /* c */", Some("x = `a#b`")),
            ("x /* c */ + 1", Some("x /* c */ + 1")),
            ("/* c */ x", Some("/* c */ x")),
            ("x = \"\\\"#\"", Some("x = \"\\\"#\"")),
            ("é = \"€\"  ", Some("é = \"€\"")),
            ("x = é", Some("x = é")),
            ("    # all comment", None),
            ("  /* a */ /* b */ # c", None),
            (" \t ", None),
            ("", None),
        ] {
            // The text of a line with no terminator is the line.
            if line.is_empty() {
                assert!(lines(line).next().is_none());
                continue;
            }
            let read = lines(line).next().unwrap();
            assert_eq!(read.code_end.map(|end| &line[..end]), code, "{line:?}");
            assert_eq!((read.content, read.open), (false, None), "{line:?}");
        }
    }

    /// What [`lines`] says of each line of `text`: its code, `None` when it
    /// has none, whether it is content, and what is open where it ends.
    fn told(text: &str) -> Vec<(Option<&str>, bool, Option<Kind>)> {
        lines(text)
            .map(|l| {
                (
                    l.code_end.map(|end| &l.text[..end]),
                    l.content,
                    l.open.map(|o| o.kind),
                )
            })
            .collect()
    }

    #[test]
    fn a_line_that_begins_inside_a_string_or_a_comment_is_content() {
        let (comment, string) = (Some(Kind::Comment), Some(Kind::String));
        assert_eq!(
            told("x /* a\n  b # \" \n\nc */ y\nz"),
            [
                (Some("x"), false, comment),
                (None, true, comment),
                (None, true, comment),
                (Some("c */ y"), true, None),
                (Some("z"), false, None),
            ]
        );
        for quote in ["\"", "'"] {
            assert_eq!(
                told(&format!("s = {quote}a  \n  # b  \n\n{quote} # c\nz")),
                [
                    (Some(format!("s = {quote}a  ").as_str()), false, string),
                    // A string is code, its blanks included.
                    (Some("  # b  "), true, string),
                    (None, true, string),
                    (Some(quote), true, None),
                    (Some("z"), false, None),
                ]
            );
        }
        // One ends and another starts on a line.
        assert_eq!(
            told("a = \"x\n\" + 'y /*\n' /* z\n*/"),
            [
                (Some("a = \"x"), false, string),
                (Some("\" + 'y /*"), true, string),
                (Some("'"), true, comment),
                (None, true, None),
            ]
        );
    }

    #[test]
    fn a_comment_to_the_end_of_its_line_ends_there_before_a_carriage_return_too() {
        for text in [
            "# a\r\nb",
            "x # a\r\nb",
            "`a\r\nb",
            "/* a */\r\nb",
            "\"a\"\r\nb",
        ] {
            let read: Vec<Line> = lines(text).collect();
            assert_eq!(read[0].open, None, "{text:?}");
            assert_eq!((read[1].text, read[1].content), ("b", false), "{text:?}");
        }
        let read: Vec<Line> = lines("\"a\r\nb\"").collect();
        assert!(read[0].ends_in_string() && read[1].content);
    }

    /// What is open where the last line ends has no closing mark.
    #[test]
    fn what_never_closes_is_open_where_the_text_ends() {
        for text in ["x\n\"a", "\"a\n", "\"", "'a\n''", "/* a\n\n"] {
            let last = lines(text).last().unwrap();
            assert!(last.open.is_some_and(|o| o.unclosed), "{text:?}");
        }
    }

    /// A string, a name between backticks or a number, as an expression
    /// holds them, with marks of the others inside.
    fn operand() -> impl Strategy<Value = String> {
        let quoted = prop::sample::select(vec![
            "a", " ", "\n", "'", "`", "#", "/*", "*/", "*", "/", "\\\"", "\\\\", "\\a", "€",
        ]);
        let raw = prop::sample::select(vec![
            "a", " ", "\n", "\"", "`", "#", "/*", "*/", "*", "/", "''", "\\", "€",
        ]);
        let name = prop::sample::select(vec![
            "a", " ", "\"", "'", "#", "/*", "*/", "*", "/", "\\", "€",
        ]);
        let text = |of, sizes: std::ops::Range<usize>| {
            prop::collection::vec(of, sizes).prop_map(|parts: Vec<&str>| parts.concat())
        };
        prop_oneof![
            text(quoted, 0..6).prop_map(|t| format!("\"{t}\"")),
            text(raw, 0..6).prop_map(|t| format!("'{t}'")),
            text(name, 1..6).prop_map(|t| format!("`{t}`")),
            Just("1".to_string()),
        ]
    }

    /// Blanks and comments, as the grammar reads any between two tokens.
    fn gap() -> impl Strategy<Value = String> {
        let inside = prop::sample::select(vec!["a", " ", "\"", "'", "`", "#", "*", "\\", "€"]);
        let inside = prop::collection::vec(inside, 0..5).prop_map(|parts| parts.concat());
        prop_oneof![
            Just(" ".to_string()),
            Just("\n    ".to_string()),
            inside.clone().prop_map(|t| format!(" # {t}\n  ")),
            (inside.clone(), inside).prop_map(|(a, b)| format!(" /* {a} /\n{b} */ ")),
        ]
    }

    proptest! {
        /// The strings and names found in a program are the tokens the
        /// grammar reads, so every comment ends where it does too; and a
        /// line is content when one of them, or a comment, holds the byte
        /// before it.
        #[test]
        fn a_program_is_read_as_the_grammar_reads_it(
            parts in prop::collection::vec((gap(), operand(), gap()), 1..8)
        ) {
            let sum = parts
                .iter()
                .map(|(before, operand, after)| format!("{before}{operand}{after}"))
                .collect::<Vec<_>>()
                .join("+");
            let text = format!("let v ={sum}\nlet w = 1");
            let (literals, comments) = scan(&text);

            let tokens: Vec<(usize, usize)> = VarpulisParser::parse(Rule::program, &text)
                .unwrap_or_else(|e| panic!("{e}\n{text}"))
                .flatten()
                .filter(|p| matches!(p.as_rule(), Rule::string | Rule::quoted_identifier))
                .map(|p| (p.as_span().start(), p.as_span().end()))
                .collect();
            prop_assert_eq!(&literals, &tokens, "{}", text);

            for line in lines(&text) {
                let inside = literals
                    .iter()
                    .chain(&comments)
                    .any(|&(start, end)| start < line.start && line.start < end);
                prop_assert_eq!(line.content, inside, "line at {} of {:?}", line.start, text);
            }
        }
    }
}
