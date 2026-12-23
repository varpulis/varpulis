use std::borrow::Cow;
use std::iter::Peekable;
use std::ops::Range;

use pest::iterators::Pairs;
use pest::Parser;

use crate::error::{ParseError, ParseResult};
use crate::indent::{mark_blocks, Blocks, Step, DEDENT, INDENT};
use crate::opaque::{lines, Kind, Line};
use crate::pest_parser::{does_not_fit, Rule, VarpulisParser};
use crate::source_map::{first_line_start, LoopEdge, OffsetMap, SourceMap};

/// The most values one loop takes.
const MAX_LOOP_VALUES: i128 = 10_000;

/// The most levels declaration loops nest, one in the body of another. Each
/// level is a pass over the text.
const MAX_LOOP_LEVELS: usize = 9;

/// The most bytes the loops of one program write, over all the levels they
/// nest: the copies of their bodies, and the record of where each piece of a
/// copy comes from ([`OffsetMap::size`]).
///
/// A loop in a loop's body multiplies the copies, so the number of values
/// bounds one loop and not a program: this does. The text outside the loops
/// does not count, since a level writes it once.
///
/// It is about a hundred times what the loops of the repository's programs
/// write.
const MAX_EXPANSION: usize = 1_500_000;

/// Compile-time expansion of declaration loops.
///
/// A `for VAR in START..END:` at the start of a line (or `START..=END`) is
/// replaced by its body, copied once for each integer of the range, with the
/// value written for each `{VAR}`. The body is a block, as `Blocks` reads
/// one: the lines after it that begin with the indentation of the first line
/// of code, up to the first line of code that is not indented. A copy leaves
/// that indentation out. A line that begins inside a string or a `/* */`
/// comment is content: it is copied whole, and its code is indented as the
/// line where the comment begins. A line that holds only a comment and is not
/// indented as the code is, is copied whole too.
///
/// A loop in a loop's body is expanded in its turn. A program whose loops
/// write past the bounds, or that has a loop that cannot be expanded, is
/// refused with an error that gives the line.
pub fn expand_declaration_loops(source: &str) -> Result<String, String> {
    let misplaced = mark_blocks(source)
        .err()
        .map(|line| line.error(source, &SourceMap::default()));
    let above = &source[..misplaced.as_ref().map_or(source.len(), ParseError::place)];
    match (expand(above, misplaced.is_some()), misplaced) {
        (Ok((expanded, _)), None) => Ok(expanded.into_owned()),
        (Err(error), _) | (Ok(_), Some(error)) => Err(error.to_string()),
    }
}

/// [`expand_declaration_loops`], with the maps from its output back to
/// `source`, one for each level of loops it expanded.
///
/// A copied line maps byte for byte; a substituted `{VAR}` stands for the
/// `{VAR}` it replaced, so a position in an expanded copy of a loop body
/// lands in the body the user wrote. Each map records where each copy of a
/// body sits in its output ([`SourceMap::pass_holds`]).
///
/// `cut` is for a `source` that ends above a line in no block. The body of a
/// loop that goes on there may have no line of code yet, and it is copied for
/// one value, so that a statement it leaves unfinished is the last.
pub(crate) fn expand(source: &str, cut: bool) -> ParseResult<(Cow<'_, str>, SourceMap)> {
    expand_within(source, cut, MAX_EXPANSION)
}

/// Expand the loops of `source`, which write at most `cap` bytes in all.
fn expand_within(source: &str, cut: bool, cap: usize) -> ParseResult<(Cow<'_, str>, SourceMap)> {
    let mut expansion = Expansion {
        source,
        cut,
        map: SourceMap::default(),
        levels: 0,
        cap,
        left: cap,
    };
    let mut text = Cow::Borrowed(source);
    while let Some((expanded, map)) = expansion.expand_level(&text)? {
        text = Cow::Owned(expanded);
        expansion.map.then(map);
        expansion.levels += 1;
    }
    Ok((text, expansion.map))
}

/// An expansion under way.
struct Expansion<'s> {
    source: &'s str,
    /// See [`expand`].
    cut: bool,
    /// From the text the levels expanded so far wrote back to `source`.
    map: SourceMap,
    /// How many levels of loops are expanded.
    levels: usize,
    /// The bytes the loops may write in all, and those left.
    cap: usize,
    left: usize,
}

impl Expansion<'_> {
    /// Expand the loops that no other loop holds in `text`, or give `None`
    /// when it has none.
    fn expand_level(&mut self, text: &str) -> ParseResult<Option<(String, OffsetMap)>> {
        // Most programs have no line that could start one.
        let starts_a_line = |(at, _): (usize, &str)| {
            let before = &text[first_line_start(text)..at];
            before.is_empty() || before.ends_with('\n') || before.trim_end().ends_with("*/")
        };
        if !text.match_indices("for ").any(starts_a_line) {
            return Ok(None);
        }
        let mut out = Output {
            text: String::new(),
            map: OffsetMap::new(text.len()),
        };
        let mut found = false;
        let mut lines = lines(text).peekable();
        while let Some(line) = lines.next() {
            // A comment left open on the line would end in the body.
            let header = if line.indentation == Some("") && line.open.is_none() {
                read_header(line.code_text())
            } else {
                None
            };
            let (Some(header), Some((from, _))) = (header, line.code) else {
                out.line(&line, line.text);
                continue;
            };
            found = true;
            let at = line.start + from;
            if from > 0 {
                // The comment before the `for` stays.
                out.copy(line.start, &line.text[..from]);
                out.end_line(&line);
            }
            if self.levels == MAX_LOOP_LEVELS {
                return Err(self.refuse(
                    at,
                    format!("declaration loops nest at most {MAX_LOOP_LEVELS} levels deep"),
                    None,
                ));
            }
            let values = header
                .values()
                .map_err(|(message, hint)| self.refuse(at, message, hint))?;
            let (body, after) = self.read_body(&line, at, &mut lines)?;
            let values = if self.cut && lines.peek().is_none() {
                values.start..values.end.min(values.start.saturating_add(1))
            } else {
                values
            };
            let wrote = out.size();
            body.copy(
                header.var,
                values,
                &mut out,
                wrote.saturating_add(self.left),
            )
            .map_err(|Full| {
                self.refuse(
                    at,
                    format!(
                        "this `for` loop takes the program past the {} bytes its \
                             declaration loops may write",
                        self.cap
                    ),
                    Some(
                        "give the loops fewer values, or a shorter body; what they write is \
                             every copy of their bodies and a record of where it comes from"
                            .to_string(),
                    ),
                )
            })?;
            self.left -= out.size() - wrote;
            for line in after {
                out.line(&line, line.text);
            }
        }
        Ok(found.then_some((out.text, out.map)))
    }

    /// The body of the loop at `header`, read from the lines after it, and
    /// the lines read past it, which hold no code. The loop's `for` is at
    /// `at`.
    ///
    /// The body is the block that the loop's line opens: the first line of
    /// code that is not indented ends it. A comment that is not indented is in
    /// the body when code of the body comes after it.
    fn read_body<'t>(
        &self,
        header: &Line<'t>,
        at: usize,
        lines: &mut Peekable<impl Iterator<Item = Line<'t>>>,
    ) -> ParseResult<(Body<'t>, Vec<Line<'t>>)> {
        let mut read: Vec<Line<'t>> = Vec::new();
        // How many of the lines read are in the body.
        let mut held = 0;
        let mut blocks = Blocks::default();
        blocks.may_open(header);
        let mut indentation = None;
        // The last line read that is not content, which the content goes
        // with, is not indented.
        let mut at_margin = true;
        while let Some(&line) = lines.peek() {
            if !line.content {
                at_margin = line.blanks.is_empty();
            }
            // The text has no line in no block: it ends above the first.
            if blocks.step(&line).is_ok_and(|step| step == Step::Opens) {
                indentation = line.indentation;
            }
            if line.code.is_some() && blocks.depth() == 0 {
                break;
            }
            let follows = held == read.len();
            if line.code.is_some() || (follows && (!at_margin || line.text.is_empty())) {
                held = read.len() + 1;
            }
            read.push(line);
            lines.next();
        }
        let after = read.split_off(held);
        // Two copies of a string without an end would close each other's.
        if let Some(open) = read.last().and_then(|line| line.open) {
            let (what, mark) = match open.kind {
                Kind::String => ("string", &self.source[self.map.position(open.start)..][..1]),
                _ => ("comment", "*/"),
            };
            return Err(self.refuse(
                open.start,
                format!(
                    "a {what} that starts in the body of the `for` loop on line {} has no end",
                    self.line(header.start)
                ),
                Some(format!("close it with `{mark}`")),
            ));
        }
        let goes_on = self.cut && lines.peek().is_none();
        let Some(indentation) = indentation.or(goes_on.then_some("")) else {
            return Err(self.refuse(
                at,
                "this `for` loop has no line of code in its body".to_string(),
                Some(
                    "the body is the lines of code after the `for` line that are indented further \
                     than it"
                        .to_string(),
                ),
            ));
        };
        Ok((
            Body {
                lines: read,
                indentation,
            },
            after,
        ))
    }

    /// The line of the source that holds `at`, a position in the text being
    /// read.
    fn line(&self, at: usize) -> usize {
        varpulis_core::validate::diagnostic_position(self.source, self.map.position(at)).0
    }

    /// An error at `at`, a position in the text being read.
    fn refuse(&self, at: usize, message: String, hint: Option<String>) -> ParseError {
        ParseError::at_location(self.source, self.map.position(at), message, hint)
    }
}

/// The text one level's expansion writes, and where each byte comes from.
struct Output {
    text: String,
    map: OffsetMap,
}

/// The loops have written all the bytes they may.
struct Full;

impl Output {
    /// Copy `text`, which is at `at` in the input.
    fn copy(&mut self, at: usize, text: &str) {
        self.text.push_str(text);
        self.map.copy(at, text.len());
    }

    /// Write the `\n` that ends a copy of `line`, standing for the line's
    /// own terminator (`\n`, `\r\n`, or none on the last line).
    fn end_line(&mut self, line: &Line) {
        let at = line.start + line.text.len();
        if line.terminator == 1 {
            self.copy(at, "\n");
        } else {
            self.text.push('\n');
            self.map.stand_in(1, at, line.terminator);
        }
    }

    /// Copy `text`, the end of `line`, and end the line.
    fn line(&mut self, line: &Line, text: &str) {
        self.copy(line.start + line.text.len() - text.len(), text);
        self.end_line(line);
    }

    /// What is written, in bytes: the text and its map.
    fn size(&self) -> usize {
        self.text.len() + self.map.size()
    }
}

/// The body of a loop.
struct Body<'t> {
    lines: Vec<Line<'t>>,
    /// The indentation of its first line of code, which a copy leaves out.
    indentation: &'t str,
}

impl<'t> Body<'t> {
    /// `line`, one of the body's, without the indentation of the first.
    fn kept(&self, line: &Line<'t>) -> &'t str {
        if line.content {
            line.text
        } else if line.text.trim().is_empty() {
            ""
        } else {
            // Only a comment may be indented otherwise.
            line.text
                .strip_prefix(self.indentation)
                .unwrap_or(line.text)
        }
    }

    /// Copy the body once for each of `values`, written for each `{var}`,
    /// until `out` is past `limit` bytes.
    fn copy(
        &self,
        var: &str,
        values: Range<i64>,
        out: &mut Output,
        limit: usize,
    ) -> Result<(), Full> {
        let pattern = format!("{{{var}}}");
        // What each copy takes of a line, so that it reads what it writes.
        let kept: Vec<&str> = self.lines.iter().map(|line| self.kept(line)).collect();
        let mut copied = false;
        for value in values {
            let value = value.to_string();
            let start = out.text.len();
            for (line, text) in self.lines.iter().zip(&kept) {
                let mut at = line.start + line.text.len() - text.len();
                for (i, piece) in text.split(pattern.as_str()).enumerate() {
                    if i > 0 {
                        out.text.push_str(&value);
                        out.map.stand_in(value.len(), at, pattern.len());
                        at += pattern.len();
                    }
                    out.copy(at, piece);
                    at += piece.len();
                    if out.size() > limit {
                        return Err(Full);
                    }
                }
                out.end_line(line);
            }
            out.map.pass_from(start);
            copied = true;
        }
        if !copied {
            // Of a loop without a value, where it would write.
            out.map.pass_from(out.text.len());
        }
        if out.size() > limit {
            return Err(Full);
        }
        Ok(())
    }
}

/// The error for the first line that goes on with a statement across the edge
/// of what a declaration loop writes: the statement starts above the loop and
/// the line is in its body, or the statement starts in a copy of the body and
/// the line is after the loop. A statement is whole in one copy, or outside
/// them all.
///
/// `program` is what the grammar read, and `map` leads from it back to
/// `source`.
pub(crate) fn first_line_across_a_loop(
    program: Pairs<'_, Rule>,
    source: &str,
    map: &SourceMap,
) -> Option<ParseError> {
    if !map.has_loops() {
        return None;
    }
    let statements = program
        .flat_map(|program| program.into_inner())
        .filter(|pair| pair.as_rule() == Rule::top_level_statement);
    for statement in statements {
        let span = statement.as_span();
        // A statement goes on to the next one, past the blanks and the
        // comments between them, so it takes more to be across.
        if map.loop_between(span.start(), span.end()).is_none() {
            continue;
        }
        let across = lines(statement.as_str()).find_map(|line| {
            let mut code = line.code_text();
            // A block marker is no code of the line it is on.
            while let Some(rest) = [DEDENT, INDENT].iter().find_map(|m| code.strip_prefix(m)) {
                code = rest.trim_start();
            }
            let (_, end) = line.code.filter(|_| !code.is_empty())?;
            let at = span.start() + line.start + end - code.len();
            Some((at, map.loop_between(span.start(), at)?))
        });
        let Some((at, edge)) = across else {
            continue;
        };
        let first = map.position(span.start());
        let (first, _) = varpulis_core::validate::diagnostic_position(source, first);
        let (edge, hint) = match edge {
            LoopEdge::Starts => (
                "starts",
                "write it above the loop to continue that statement: a line in the body of a \
                 `for` loop continues only a statement that starts in the body, for the same \
                 value of the loop's variable"
                    .to_string(),
            ),
            LoopEdge::Ends => (
                "ends",
                format!(
                    "indent it further than line {first} to continue the statement in each copy \
                     of the body"
                ),
            ),
        };
        return Some(ParseError::at_location(
            source,
            map.position(at),
            format!(
                "this line would continue the statement on line {first}, and a `for` loop {edge} \
                 between them"
            ),
            Some(hint),
        ));
    }
    None
}

/// The first line of a declaration loop, `for VAR in START..END:` or
/// `START..=END`, as written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Header<'t> {
    var: &'t str,
    range: &'t str,
    start: &'t str,
    end: &'t str,
    /// The range holds its end.
    inclusive: bool,
}

/// The declaration loop that `code`, a line's, starts, or `None` when it
/// starts none. The grammar reads the line then, and refuses a `for` at the
/// top level.
fn read_header(code: &str) -> Option<Header<'_>> {
    let rest = code.strip_prefix("for ")?.strip_suffix(':')?;
    let (var, range) = rest.split_once(" in ")?;
    let (start, end, inclusive) = match range.split_once("..=") {
        Some((start, end)) => (start, end, true),
        None => {
            let (start, end) = range.split_once("..")?;
            (start, end, false)
        }
    };
    let is_integer = |text: &str| {
        let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
    };
    let (start, end) = (start.trim(), end.trim());
    (is_integer(start) && is_integer(end)).then_some(Header {
        var: var.trim(),
        range: range.trim(),
        start,
        end,
        inclusive,
    })
}

impl Header<'_> {
    /// The values the loop's variable takes, or why the loop cannot be
    /// expanded, and what to write.
    fn values(&self) -> Result<Range<i64>, (String, Option<String>)> {
        let Self { var, range, .. } = self;
        if !is_identifier(var) {
            return Err((
                format!("the variable of a `for` loop is a name, and `{var}` is not one"),
                Some(
                    "a name holds letters, digits and `_`, does not start with a digit, and is \
                     not `if`, `then` or `else`"
                        .to_string(),
                ),
            ));
        }
        let bound = |text: &str| {
            text.parse::<i64>().map_err(|_| {
                let what = "the bound of a `for` loop";
                (does_not_fit(text, what, i64::MIN, i64::MAX), None)
            })
        };
        let start = bound(self.start)?;
        let last = bound(self.end)?;
        if last < start {
            return Err((
                format!("the range `{range}` ends before it starts"),
                Some("a loop counts up, from the lower bound to the higher".to_string()),
            ));
        }
        let end = if self.inclusive {
            last.checked_add(1).ok_or_else(|| {
                (
                    format!(
                        "`{range}` holds the largest integer, and a loop ends after its last value"
                    ),
                    Some(format!(
                        "the last value of a loop is at most {}",
                        i64::MAX - 1
                    )),
                )
            })?
        } else {
            last
        };
        let count = value_count(start, end);
        if count > MAX_LOOP_VALUES {
            return Err((
                format!(
                    "the range `{range}` holds {count} values, and a `for` loop takes at most \
                     {MAX_LOOP_VALUES}"
                ),
                None,
            ));
        }
        Ok(start..end)
    }
}

/// How many integers `start..end` holds, for any bounds that count up.
fn value_count(start: i64, end: i64) -> i128 {
    i128::from(end) - i128::from(start)
}

/// Whether `text` is an identifier, as the grammar reads one.
fn is_identifier(text: &str) -> bool {
    VarpulisParser::parse(Rule::identifier, text)
        .is_ok_and(|mut pairs| pairs.next().is_some_and(|pair| pair.as_str() == text))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_expansion() {
        let input = "for i in 0..3:\n    context c{i}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert_eq!(output.trim(), "context c0\ncontext c1\ncontext c2");
    }

    #[test]
    fn test_nested_expansion() {
        let input = "for r in 0..2:\n    for c in 0..2:\n        context t{r}{c}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert!(output.contains("context t00"));
        assert!(output.contains("context t01"));
        assert!(output.contains("context t10"));
        assert!(output.contains("context t11"));
        assert_eq!(output.matches("context").count(), 4);
    }

    #[test]
    fn test_inclusive_range() {
        let input = "for i in 0..=2:\n    context c{i}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert_eq!(output.matches("context").count(), 3);
    }

    #[test]
    fn test_no_expansion_inside_function() {
        let input = "fn foo():\n    for i in 0..3:\n        let x = {i}\n";
        let output = expand_declaration_loops(input).unwrap();
        // Should be unchanged — for loop is inside a function (indent > 0)
        assert!(output.contains("for i in 0..3:"));
    }

    #[test]
    fn test_expression_substitution() {
        let input = "for i in 0..2:\n    stream S{i} = E{i}\n        .process(f({i} * 10))\n";
        let output = expand_declaration_loops(input).unwrap();
        assert!(output.contains(".process(f(0 * 10))"));
        assert!(output.contains(".process(f(1 * 10))"));
    }

    #[test]
    fn test_empty_range() {
        let input = "for i in 0..0:\n    context c{i}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert!(!output.contains("context"));
    }

    #[test]
    fn test_preserves_non_loop_lines() {
        let input = "connector X = mqtt (host: \"localhost\")\n\nfor i in 0..2:\n    context c{i}\n\nfn foo():\n    return 1\n";
        let output = expand_declaration_loops(input).unwrap();
        assert!(output.contains("connector X"));
        assert!(output.contains("fn foo():"));
        assert!(output.contains("context c0"));
        assert!(output.contains("context c1"));
    }

    #[test]
    fn test_comments_in_loop_body() {
        let input = "for i in 0..2:\n    # tile {i}\n    context c{i}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert!(output.contains("# tile 0"));
        assert!(output.contains("# tile 1"));
        assert!(output.contains("context c0"));
        assert!(output.contains("context c1"));
    }

    #[test]
    fn test_multiple_sequential_loops() {
        let input = "for i in 0..2:\n    context c{i}\n\nfor j in 0..3:\n    stream S{j} = E{j}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert_eq!(output.matches("context").count(), 2);
        assert_eq!(output.matches("stream").count(), 3);
        assert!(output.contains("context c0"));
        assert!(output.contains("context c1"));
        assert!(output.contains("stream S0"));
        assert!(output.contains("stream S2"));
    }

    #[test]
    fn test_negative_range() {
        let input = "for i in -1..2:\n    context c{i}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert!(output.contains("context c-1"));
        assert!(output.contains("context c0"));
        assert!(output.contains("context c1"));
        assert_eq!(output.matches("context").count(), 3);
    }

    #[test]
    fn test_single_iteration() {
        let input = "for i in 5..6:\n    context only{i}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert_eq!(output.trim(), "context only5");
    }

    #[test]
    fn test_blank_lines_in_body() {
        let input = "for i in 0..2:\n    context c{i}\n\n    stream S{i} = E{i}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert!(output.contains("context c0"));
        assert!(output.contains("stream S0"));
        assert!(output.contains("context c1"));
        assert!(output.contains("stream S1"));
    }

    #[test]
    fn test_multi_line_stream_body() {
        let input = "for i in 0..2:\n    stream S{i} = E{i}\n        .context(c{i})\n        .where(x > {i})\n        .emit(val: x)\n";
        let output = expand_declaration_loops(input).unwrap();
        assert!(output.contains("stream S0 = E0"));
        assert!(output.contains("    .context(c0)"));
        assert!(output.contains("    .where(x > 0)"));
        assert!(output.contains("stream S1 = E1"));
        assert!(output.contains("    .context(c1)"));
        assert!(output.contains("    .where(x > 1)"));
    }

    #[test]
    fn test_triple_nested_expansion() {
        let input = "for a in 0..2:\n    for b in 0..2:\n        for c in 0..2:\n            context t{a}{b}{c}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert_eq!(output.matches("context").count(), 8);
        assert!(output.contains("context t000"));
        assert!(output.contains("context t111"));
        assert!(output.contains("context t010"));
        assert!(output.contains("context t101"));
    }

    #[test]
    fn test_no_substitution_when_no_braces() {
        let input = "for i in 0..2:\n    context plain\n";
        let output = expand_declaration_loops(input).unwrap();
        // Body has no {i} — should repeat body twice unchanged
        assert_eq!(output.matches("context plain").count(), 2);
    }

    #[test]
    fn test_non_range_for_not_expanded() {
        // A for loop without literal range (uses variable) should not be expanded
        let input = "for i in items:\n    process(i)\n";
        let output = expand_declaration_loops(input).unwrap();
        assert!(output.contains("for i in items:"));
    }

    #[test]
    fn test_inclusive_range_boundary() {
        let input = "for i in 0..=0:\n    context c{i}\n";
        let output = expand_declaration_loops(input).unwrap();
        assert_eq!(output.trim(), "context c0");
    }

    /// The values of the loop `code` starts, or why it has none.
    fn values(code: &str) -> Result<Range<i64>, String> {
        let header = read_header(code).unwrap_or_else(|| panic!("no loop: {code}"));
        header.values().map_err(|(message, _)| message)
    }

    #[test]
    fn a_header_gives_its_variable_and_its_values() {
        for (code, var, range) in [
            ("for x in 0..5:", "x", 0..5),
            ("for x in 0..=5:", "x", 0..6),
            ("for x in -3..3:", "x", -3..3),
            ("for x in -3 ..= -1 :", "x", -3..0),
            ("for _row2  in  +1 .. 007:", "_row2", 1..7),
            ("for in in 0..2:", "in", 0..2),
        ] {
            assert_eq!(read_header(code).unwrap().var, var, "{code}");
            assert_eq!(values(code), Ok(range), "{code}");
        }
    }

    #[test]
    fn a_line_without_a_range_of_integers_is_not_a_header() {
        for code in [
            "for i in items:",
            "for x 0..5:",
            "for x in a..b:",
            "for x in 0..n:",
            "for x in 0..5",
            "for x in 0...5:",
            "for x in 0..1.5:",
            "for x in ..5:",
            "for x in 5..:",
            "forward(x)",
            "# for i in 0..3:",
            "",
        ] {
            assert_eq!(read_header(code), None, "{code}");
        }
    }

    #[test]
    fn a_range_is_counted_without_wrapping() {
        let all = 1_i128 << 64;
        for (start, end, count) in [
            (0, 5, 5),
            (3, 3, 0),
            (-2, 1, 3),
            (i64::MIN, i64::MAX, all - 1),
            (i64::MIN, i64::MIN, 0),
            (i64::MIN, 0, 1_i128 << 63),
        ] {
            assert_eq!(value_count(start, end), count, "{start}..{end}");
        }
    }

    #[test]
    fn a_loop_takes_a_range_it_can_count_through() {
        assert_eq!(values("for x in 0..10000:"), Ok(0..10_000));
        assert_eq!(values("for x in 1..=10000:"), Ok(1..10_001));
        // `START..END` holds no value when it ends where it starts, and
        // `START..=END` one.
        assert_eq!(values("for x in 3..3:"), Ok(3..3));
        assert_eq!(values("for x in 3..=3:"), Ok(3..4));
        let largest = i64::MAX - 1;
        assert_eq!(
            values(&format!("for x in {largest}..={largest}:")),
            Ok(largest..i64::MAX)
        );
        for (range, message) in [
            (
                "0..10001",
                "holds 10001 values, and a `for` loop takes at most 10000",
            ),
            (
                "0..=10000",
                "holds 10001 values, and a `for` loop takes at most 10000",
            ),
            ("3..2", "ends before it starts"),
            ("3..=2", "ends before it starts"),
            ("-1..=-5", "ends before it starts"),
            (
                "9223372036854775807..-9223372036854775808",
                "ends before it starts",
            ),
        ] {
            assert_eq!(
                values(&format!("for x in {range}:")),
                Err(format!("the range `{range}` {message}"))
            );
        }
        for range in [
            "0..=9223372036854775807",
            "9223372036854775807..=9223372036854775807",
        ] {
            assert_eq!(
                values(&format!("for x in {range}:")),
                Err(format!(
                    "`{range}` holds the largest integer, and a loop ends after its last value"
                ))
            );
        }
        for (range, bound) in [
            ("0..9223372036854775808", "9223372036854775808"),
            ("-9223372036854775809..0", "-9223372036854775809"),
        ] {
            assert_eq!(
                values(&format!("for x in {range}:")),
                Err(format!(
                    "`{bound}` does not fit: the bound of a `for` loop goes from \
                     -9223372036854775808 to 9223372036854775807"
                ))
            );
        }
    }

    #[test]
    fn a_loops_variable_is_a_name() {
        for var in [
            "",
            "(a, b)",
            "1x",
            "a-b",
            "a b",
            "if",
            "`a`",
            "é",
            "i /* x */",
        ] {
            assert_eq!(
                values(&format!("for {var} in 0..2:")),
                Err(format!(
                    "the variable of a `for` loop is a name, and `{var}` is not one"
                ))
            );
        }
    }

    /// What the loops of `source` write, in bytes: the least cap that
    /// accepts it.
    fn written(source: &str) -> usize {
        let (mut refused, mut accepted) = (0, 1 << 20);
        assert!(expand_within(source, false, accepted).is_ok(), "{source}");
        while accepted - refused > 1 {
            let cap = usize::midpoint(accepted, refused);
            if expand_within(source, false, cap).is_ok() {
                accepted = cap;
            } else {
                refused = cap;
            }
        }
        accepted
    }

    /// The line an error gives, and its message.
    fn refusal(source: &str, cap: usize) -> (usize, String) {
        match expand_within(source, false, cap) {
            Err(ParseError::Located { line, message, .. }) => (line, message),
            other => panic!("{other:?} for {source}"),
        }
    }

    /// Bytes of the record of a copy, and of one piece of it.
    const COPY: usize = 16;
    const PIECE: usize = 48;

    #[test]
    fn what_the_loops_write_is_the_text_of_the_copies_and_their_record() {
        // `context c`, the value, and the line's end.
        let one = "context c0\n".len() + 3 * PIECE + COPY;
        assert_eq!(written("for i in 0..1:\n    context c{i}\n"), one);
        assert_eq!(written("for i in 0..3:\n    context c{i}\n"), 3 * one);
        // The text outside the loops does not count, before, between or after.
        let around = "let a = 1\n".repeat(50);
        assert_eq!(
            written(&format!(
                "{around}for i in 0..3:\n    context c{{i}}\n{around}for i in 0..2:\n    context d{{i}}\n{around}"
            )),
            5 * one
        );
        // A piece without the variable is one with the line's end after it.
        assert_eq!(
            written("for i in 0..3:\n    context plain\n"),
            3 * ("context plain\n".len() + PIECE + COPY)
        );
        // Two copies of the inner loop's lines, its first, then `    context
        // c`, the value and `{j}`; and what that loop writes in each: every
        // level counts.
        let outer = "for j in 0..3:\n    context c0{j}\n".len() + 4 * PIECE + COPY;
        let inner = "context c00\n".len() + 3 * PIECE + COPY;
        assert_eq!(
            written("for i in 0..2:\n    for j in 0..3:\n        context c{i}{j}\n"),
            2 * outer + 2 * 3 * inner
        );
    }

    #[test]
    fn a_program_whose_loops_write_past_the_cap_is_refused_at_the_loop() {
        let past = |cap| {
            format!(
                "this `for` loop takes the program past the {cap} bytes its declaration loops \
                 may write"
            )
        };
        let one = "context c0\n".len() + 3 * PIECE + COPY;
        let source = "for i in 0..3:\n    context c{i}\n";
        assert!(expand_within(source, false, 3 * one).is_ok());
        let cap = 3 * one - 1;
        assert_eq!(refusal(source, cap), (1, past(cap)));
        // The loops share it: the second goes past it.
        let two = format!("{source}let a = 1\nfor i in 0..1:\n    context d{{i}}\n");
        assert!(expand_within(&two, false, 4 * one).is_ok());
        let cap = 4 * one - 1;
        assert_eq!(refusal(&two, cap), (4, past(cap)));
        // Loops in loops share it too: the outer one leaves the others less.
        let nest = "let a = 1\nfor i in 0..4:\n    for j in 0..4:\n        for k in 0..4:\n            context c{i}{j}{k}\n";
        for (cap, line) in [(1 << 10, 2), (1 << 11, 3), (1 << 13, 4)] {
            assert_eq!(refusal(nest, cap), (line, past(cap)));
        }
        assert!(expand_within(nest, false, 1 << 14).is_ok());
        // A body of many lines.
        let wide = format!("for i in 0..20:\n{}", "    let a = 1\n".repeat(20));
        assert_eq!(refusal(&wide, 1 << 12), (1, past(1 << 12)));
        // A line of many pieces.
        let long = format!("for i in 0..2:\n    f({})\n", "{i},".repeat(100));
        assert_eq!(refusal(&long, 1 << 10), (1, past(1 << 10)));
        // Copies of a body that writes the least.
        assert_eq!(
            refusal("for i in 0..100:\n a\n", 1 << 10),
            (1, past(1 << 10))
        );
    }

    /// The copying stops where it goes past the cap: past it by a piece at
    /// most, however long the line or the body.
    #[test]
    fn copying_stops_at_the_cap() {
        let source = format!("{}\n{}\n", "{i},".repeat(50), "x".repeat(500));
        let body = Body {
            lines: lines(&source).collect(),
            indentation: "",
        };
        let mut out = Output {
            text: String::new(),
            map: OffsetMap::new(source.len()),
        };
        assert!(body.copy("i", 0..10, &mut out, 1000).is_err());
        let size = out.size();
        assert!(
            1000 < size && size <= 1000 + 2 * PIECE + "0,".len(),
            "{size}"
        );
    }

    #[test]
    fn a_program_without_a_loop_writes_nothing() {
        for source in [
            "",
            "let a = 1",
            "fn f():\r\n    for i in 0..3:\r\n        g(i)\r\n",
            "for i in items:\n    f(i)\n",
        ] {
            let (expanded, map) = expand_within(source, false, 0).unwrap();
            assert_eq!(expanded, source);
            assert_eq!(map.position(source.len()), source.len());
        }
    }

    /// `n` loops, each in the body of the one before.
    fn nest(n: usize) -> String {
        let mut source = String::new();
        for level in 0..n {
            source += &format!("{}for i{level} in 0..1:\n", " ".repeat(level));
        }
        source + &format!("{}context c\n", " ".repeat(n))
    }

    #[test]
    fn loops_nest_at_most_nine_levels() {
        assert_eq!(expand_declaration_loops(&nest(9)).unwrap(), "context c\n");
        assert_eq!(
            refusal(&nest(10), MAX_EXPANSION),
            (
                10,
                "declaration loops nest at most 9 levels deep".to_string()
            )
        );
    }
}
