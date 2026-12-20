//! A line that would continue the statement above it.
//!
//! A newline is whitespace to the grammar, and the indentation preprocessor
//! trims every line: a line that starts with `(`, `[` or `-` continues the
//! expression above it as a call, an index or a subtraction, however far it
//! is indented. Indented further than the line where its statement starts,
//! it reads as the continuation it is. Indented no further, a reader takes
//! it for a statement of its own, and the parser refuses it.

use pest::iterators::Pairs;
use pest::Token;

use crate::error::ParseError;
use crate::pest_parser::Rule;
use crate::source_map::SourceMap;

/// A line, indented no further than the line where its statement starts,
/// whose first token would continue the statement's expression.
#[derive(Debug, Clone, Copy)]
pub(crate) struct JoinedLine {
    /// Where the token is, in the caller's source.
    pub(crate) position: usize,
    /// The token's sign, and what it makes of the expression.
    sign: &'static str,
    reading: &'static str,
}

impl JoinedLine {
    /// The error for this line, at its token. [`crate::pest_parser`] gives
    /// it its line and column.
    pub(crate) fn error(&self) -> ParseError {
        let Self { sign, reading, .. } = self;
        ParseError::Located {
            line: 0,
            column: 0,
            position: self.position,
            message: format!(
                "a line that starts with `{sign}` would continue the line above as {reading}"
            ),
            hint: Some(format!(
                "indent it further than the line where the statement starts to continue \
                 the statement; to start a statement, begin it otherwise: for a value, \
                 `return` in a `fn`, a `let`, or the expression written so that it does \
                 not start with `{sign}`"
            )),
        }
    }
}

/// The first line of `pairs`, in source order, that starts with a token
/// continuing its statement's expression as a call, an index or a
/// subtraction, outside the brackets the statement opened, and is indented
/// no further than the line where the statement starts.
///
/// `text` is the text the grammar ran on, and `map` leads from it to the
/// caller's `source`, where lines are indented as written. A statement is a
/// `top_level_statement` or a `statement`: a block's lines, a lambda's
/// block's included, are statements of their own. The walk goes through
/// the pairs' tokens in source order, once.
pub(crate) fn first_joined_line(
    pairs: Pairs<'_, Rule>,
    text: &str,
    source: &str,
    map: &SourceMap,
) -> Option<JoinedLine> {
    // Only a line whose code starts with a sign can be one; with `{`, a
    // declaration loop's variable, which can stand for a negative number.
    let starts_with_sign = |line: &str| {
        matches!(
            line.trim_start().as_bytes().first(),
            Some(b'(' | b'[' | b'-' | b'{')
        )
    };
    if !source.split('\n').any(starts_with_sign) {
        return None;
    }
    let lines = Lines::of(source);
    // The pairs open at this point of the walk, the innermost last, each
    // with how far the line where its innermost statement starts is
    // indented, or `None` inside a bracket that statement opened, and how
    // many brackets its own tokens have opened so far.
    let mut open_pairs: Vec<(Option<usize>, usize)> = Vec::new();
    let mut at = 0;
    for token in pairs.tokens() {
        let (pos, starts) = match token {
            Token::Start { rule, pos } => (pos.pos(), Some(rule)),
            Token::End { pos, .. } => (pos.pos(), None),
        };
        // The text since the last token is the innermost pair's own.
        if let Some((_, open)) = open_pairs.last_mut() {
            *open = brackets_open(text.get(at..pos).unwrap_or(""), *open);
        }
        at = pos;
        let Some(rule) = starts else {
            open_pairs.pop();
            continue;
        };
        // A statement starts its own; any other pair is in its parent's.
        let statement_indent = if matches!(rule, Rule::top_level_statement | Rule::statement) {
            Some(lines.indent(map.position(pos)))
        } else {
            open_pairs
                .last()
                .and_then(|&(indent, open)| indent.filter(|_| open == 0))
        };
        let joins = match rule {
            Rule::call_args => Some(("(", "a call")),
            Rule::index_access | Rule::slice_access => Some(("[", "an index")),
            Rule::additive_op if text.as_bytes().get(pos) == Some(&b'-') => {
                Some(("-", "a subtraction"))
            }
            _ => None,
        };
        if let (Some(statement_indent), Some((sign, reading))) = (statement_indent, joins) {
            let position = map.position(pos);
            if lines
                .indent_where_code_starts(position)
                .is_some_and(|indent| indent <= statement_indent)
            {
                return Some(JoinedLine {
                    position,
                    sign,
                    reading,
                });
            }
        }
        open_pairs.push((statement_indent, 0));
    }
    None
}

/// `open`, plus the brackets `gap` opens, less the ones it closes. A gap,
/// the text between two tokens of the walk, holds the innermost pair's own
/// tokens, blanks and comments: strings, names and numbers are pairs of
/// their own.
fn brackets_open(gap: &str, mut open: usize) -> usize {
    let mut rest = gap;
    while let Some(at) = rest.find(['(', '[', '{', ')', ']', '}', '#', '/']) {
        let tail = &rest[at..];
        rest = match tail.as_bytes()[0] {
            b'#' => tail.find('\n').map_or("", |end| &tail[end..]),
            b'/' if tail.starts_with("/*") => {
                tail[2..].find("*/").map_or("", |end| &tail[end + 4..])
            }
            b'(' | b'[' | b'{' => {
                open += 1;
                &tail[1..]
            }
            b')' | b']' | b'}' => {
                open = open.saturating_sub(1);
                &tail[1..]
            }
            _ => &tail[1..],
        };
    }
    open
}

/// The lines of the caller's source, each with where it starts and where
/// its code starts, past its blanks.
struct Lines(Vec<(usize, usize)>);

impl Lines {
    fn of(source: &str) -> Self {
        let mut start = 0;
        Self(
            source
                .split('\n')
                .map(|line| {
                    let line_start = start;
                    start += line.len() + 1;
                    (
                        line_start,
                        line_start + line.len() - line.trim_start().len(),
                    )
                })
                .collect(),
        )
    }

    /// The line holding `position`: where it starts and where its code
    /// starts.
    fn holding(&self, position: usize) -> (usize, usize) {
        // The first line starts at 0: at least one line starts at or before
        // `position`.
        self.0[self.0.partition_point(|&(start, _)| start <= position) - 1]
    }

    /// How far the line holding `position` is indented, in bytes of blanks.
    fn indent(&self, position: usize) -> usize {
        let (start, code) = self.holding(position);
        code - start
    }

    /// How far the line holding `position` is indented, when its code
    /// starts at `position`.
    fn indent_where_code_starts(&self, position: usize) -> Option<usize> {
        let (start, code) = self.holding(position);
        (code == position).then_some(code - start)
    }
}
