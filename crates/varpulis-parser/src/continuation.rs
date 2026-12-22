//! A line that would continue the statement above it.
//!
//! A newline is whitespace to the grammar, and the indentation preprocessor
//! trims every line: a line that starts with `(`, `[` or `-` goes on with
//! the statement above it whenever the grammar can read it into that
//! statement, however far it is indented. Indented further than the line
//! where the statement starts, it reads as the continuation it is. Indented
//! no further, a reader takes it for a statement of its own, and the parser
//! refuses it when the statement could end without it. A line in the body of
//! a declaration loop never continues a statement from outside the body.

use std::collections::HashSet;

use pest::iterators::Pairs;
use pest::{Parser, Token};

use crate::error::ParseError;
use crate::opaque::{lines, opaque_at, Kind as OpaqueKind};
use crate::pest_parser::{Rule, VarpulisParser};
use crate::source_map::SourceMap;

/// A line that starts with a sign and would continue a statement that
/// starts on an earlier line.
#[derive(Debug, Clone)]
pub(crate) struct JoinedLine {
    /// Where the sign is, in the caller's source.
    pub(crate) position: usize,
    /// The sign as written: `(`, `[`, `-`, or a loop's variable, `{i}`.
    sign: String,
    /// The loop variable's value that makes it a sign.
    value: Option<String>,
    /// What the line makes of the statement, when it is a call's
    /// arguments, an index or a subtraction.
    reading: Option<&'static str>,
    /// The line where the statement starts, counted from 1.
    statement_line: usize,
    why: Why,
    /// Where the statement stands, for the forms that start one there.
    place: Place,
}

/// Why the line is not read as going on with its statement.
#[derive(Debug, Clone, Copy)]
enum Why {
    /// Indented as far as the statement's line, or less.
    AsFar,
    /// Neither line's indentation starts with the other's.
    Mixed,
    /// In the body of a declaration loop, and the statement outside the
    /// copy of the body the line is in.
    Loop,
}

/// Where a statement stands: what may start a statement there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    TopLevel,
    /// In a `fn`'s body, outside any lambda in it.
    Function,
    /// In a lambda's block.
    Block,
}

impl JoinedLine {
    /// The error for this line, at its sign. [`crate::pest_parser`] gives
    /// it its line and column.
    pub(crate) fn error(&self) -> ParseError {
        let Self {
            sign,
            statement_line: n,
            ..
        } = self;
        let mut message =
            format!("a line that starts with `{sign}` would continue the statement on line {n}");
        if let Some(reading) = self.reading {
            message += &format!(" as {reading}");
        }
        if let Some(value) = &self.value {
            message += &format!(" when `{sign}` is {value}");
        }
        if matches!(self.why, Why::Mixed) {
            message +=
                &format!(", and this line and line {n} mix tabs and spaces in their indentation");
        }
        let start = match self.place {
            Place::TopLevel => "for a value, a `let`".to_string(),
            Place::Function => format!(
                "for a value, `return`, a `let`, or the expression written so that it does \
                 not start with `{sign}`"
            ),
            Place::Block => format!(
                "for a value, a `let`, or the expression written so that it does not start \
                 with `{sign}`"
            ),
        };
        let hint = match self.why {
            Why::AsFar => format!(
                "indent it further than line {n} to continue the statement; to start a \
                 statement, begin it otherwise: {start}"
            ),
            Why::Mixed => format!(
                "indent it with the blanks of line {n} and more to continue the statement; to \
                 start a statement, begin it otherwise: {start}"
            ),
            Why::Loop => format!(
                "a line in the body of a `for` loop continues only a statement that starts in \
                 the body, for the same value of the loop's variable; to start a statement, \
                 begin it otherwise: {start}"
            ),
        };
        ParseError::Located {
            line: 0,
            column: 0,
            position: self.position,
            message,
            hint: Some(hint),
        }
    }
}

/// The line, first in the caller's source, that starts with `(`, `[` or
/// `-` (not `->`) and would continue a statement that starts on an earlier
/// line, outside the brackets that statement opened, where either:
///
/// - it is indented no further than the line where the statement starts,
///   and the statement could end without it: the line is a call's
///   arguments, an index or a subtraction, or any other part that the
///   statement parses without ([`could_end_before`], asked once per
///   statement);
/// - or it is in the body of a declaration loop and the statement starts
///   outside the copy of the body the line is in.
///
/// A line's first code decides, past its blanks and comments, and code after
/// a comment over lines is on the line where the comment begins. A line is
/// indented further when its indentation starts with the statement line's
/// and is longer. A statement is a `top_level_statement` or a `statement`:
/// a block's lines, a lambda's block's included, are statements of their
/// own.
///
/// `text` is the text the grammar ran on, and `map` leads from it to the
/// caller's `source`, where lines are indented as written. The walk goes
/// through the pairs' tokens in the text's order, once, and stops at the
/// first such line. The text runs in the source's order but for the copies
/// of a loop's body, and a line refused in a later copy is refused in the
/// first: its statement is the same, or one from outside that copy.
pub(crate) fn first_joined_line(
    pairs: Pairs<'_, Rule>,
    text: &str,
    source: &str,
    map: &SourceMap,
) -> Option<JoinedLine> {
    if !might_hold_one(source) {
        return None;
    }
    let mut walk = Walk {
        text,
        source,
        map,
        lines: Lines::of(source),
        open: Vec::new(),
        at: 0,
        line_start: true,
        last_code: None,
        parsed_again: HashSet::new(),
        found: None,
    };
    for token in pairs.tokens() {
        match token {
            Token::Start { rule, pos } => walk.start(rule, pos.pos()),
            Token::End { pos, .. } => walk.end(pos.pos()),
        }
        if walk.found.is_some() {
            break;
        }
    }
    walk.found
}

/// Whether some line of `source` can start with a sign: its first code is
/// `(`, `[`, `-`, a loop's variable (`{i}` can stand for a negative
/// number), or comes after a block comment.
fn might_hold_one(source: &str) -> bool {
    source.contains("/*")
        || source.split('\n').any(|line| {
            matches!(
                line.trim_start().as_bytes().first(),
                Some(b'(' | b'[' | b'-' | b'{')
            )
        })
}

/// What the grammar reads a line's sign as.
#[derive(Debug, Clone, Copy)]
enum Kind {
    Call,
    Index,
    Subtraction,
    /// Anything else: an operand, a construct's own bracket.
    Other,
}

/// A statement the walk is in.
#[derive(Debug, Clone, Copy)]
struct Statement {
    /// Where it starts in the text.
    start: usize,
    rule: Rule,
    place: Place,
}

/// A pair the walk is in.
#[derive(Debug, Clone, Copy)]
struct Open {
    rule: Rule,
    /// The statement whose lines the pair's own text is on, unless a
    /// bracket that statement opened holds the pair.
    statement: Option<Statement>,
    /// Brackets the pair's own text opened and has not closed.
    brackets: usize,
    /// Where a statement that starts in the pair stands.
    place: Place,
}

struct Walk<'a> {
    text: &'a str,
    source: &'a str,
    map: &'a SourceMap,
    lines: Lines<'a>,
    /// The pairs open where the walk is, innermost last.
    open: Vec<Open>,
    /// Where the text not read yet starts.
    at: usize,
    /// Only blanks, comments and block markers since the last line end that
    /// is in no comment.
    line_start: bool,
    /// The last byte of code read.
    last_code: Option<usize>,
    /// The statements, by where they start, already parsed again for one of
    /// their lines ([`could_end_before`]): each is, once.
    parsed_again: HashSet<usize>,
    found: Option<JoinedLine>,
}

impl Walk<'_> {
    fn start(&mut self, rule: Rule, pos: usize) {
        self.read_to(pos);
        // A block marker is no code; a pair that starts where a line's
        // first code does is, and the first such pair decides.
        let first = self.text.as_bytes().get(pos).copied();
        if self.line_start && first != Some(MARKER_START) {
            self.line_start = false;
            if !matches!(rule, Rule::statement | Rule::top_level_statement) {
                // A call's arguments, an index and a slice are suffixes.
                let suffix = matches!(rule, Rule::postfix_suffix | Rule::filter_postfix_suffix);
                let kind = match first {
                    Some(b'(') if suffix => Kind::Call,
                    Some(b'[') if suffix => Kind::Index,
                    Some(b'-') if rule == Rule::additive_op => Kind::Subtraction,
                    _ => Kind::Other,
                };
                self.check(pos, kind);
            }
        }
        let parent = self.open.last().copied();
        let place = match rule {
            Rule::fn_decl => Place::Function,
            Rule::lambda_expr => Place::Block,
            _ => parent.map_or(Place::TopLevel, |p| p.place),
        };
        let statement = match rule {
            Rule::top_level_statement | Rule::statement => Some(Statement {
                start: pos,
                rule,
                place: parent.map_or(Place::TopLevel, |p| p.place),
            }),
            _ => parent.and_then(|p| p.statement.filter(|_| p.brackets == 0)),
        };
        self.open.push(Open {
            rule,
            statement,
            brackets: 0,
            place,
        });
    }

    fn end(&mut self, pos: usize) {
        self.read_to(pos);
        self.open.pop();
    }

    /// Read the text up to `pos`, the innermost pair's own: blanks,
    /// comments, the pair's literals, or the whole of a token.
    fn read_to(&mut self, pos: usize) {
        let at = self.at;
        self.at = pos;
        let gap = self.text.get(at..pos).unwrap_or("");
        if gap.is_empty() {
            return;
        }
        if matches!(
            self.open.last().map(|o| o.rule),
            Some(Rule::INDENT | Rule::DEDENT)
        ) {
            return;
        }
        let bytes = gap.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            // A string or a name between backticks may hold anything, and a
            // comment is no code.
            if let Some(opaque) = opaque_at(gap, i) {
                if opaque.kind != OpaqueKind::Comment {
                    self.last_code = Some(at + opaque.end - 1);
                }
                i = opaque.end;
                continue;
            }
            match bytes[i] {
                b' ' | b'\t' | b'\r' => {}
                b'\n' => self.line_start = true,
                byte => {
                    if self.line_start {
                        self.line_start = false;
                        self.check(at + i, Kind::Other);
                    }
                    if let Some(open) = self.open.last_mut() {
                        match byte {
                            b'(' | b'[' | b'{' => open.brackets += 1,
                            b')' | b']' | b'}' => open.brackets = open.brackets.saturating_sub(1),
                            _ => {}
                        }
                    }
                    self.last_code = Some(at + i);
                }
            }
            i += 1;
        }
    }

    /// Check the line whose first code is at `pos`, in the innermost pair.
    fn check(&mut self, pos: usize, kind: Kind) {
        let bytes = self.text.as_bytes();
        let sign = match bytes.get(pos) {
            Some(b'(') => "(",
            Some(b'[') => "[",
            Some(b'-') if bytes.get(pos + 1) != Some(&b'>') => "-",
            _ => return,
        };
        let Some(statement) = self
            .open
            .last()
            .and_then(|o| o.statement.filter(|_| o.brackets == 0))
        else {
            return;
        };
        let why = if !self.map.pass_holds(pos, statement.start) {
            Why::Loop
        } else {
            let line = self.lines.indentation(self.map.position(pos));
            let first = self.lines.indentation(self.map.position(statement.start));
            if line.len() > first.len() && line.starts_with(first) {
                return;
            }
            let goes_on = match kind {
                Kind::Call | Kind::Index | Kind::Subtraction => true,
                Kind::Other => {
                    let last = self.last_code.unwrap_or(statement.start);
                    !self.needs_more()
                        && self.parsed_again.insert(statement.start)
                        && could_end_before(self.text, statement, pos, last)
                }
            };
            if !goes_on {
                return;
            }
            if first.starts_with(line) {
                Why::AsFar
            } else {
                Why::Mixed
            }
        };
        let position = self.map.position(pos);
        // A loop's variable stands for the sign: name it as written.
        let (sign, value) = match self.source.get(position..) {
            Some(rest) if rest.starts_with('{') => {
                let var = rest.find('}').map_or("{", |end| &rest[..=end]);
                let digits = self.text[pos + 1..]
                    .bytes()
                    .take_while(u8::is_ascii_digit)
                    .count();
                let value = &self.text[pos..pos + 1 + digits];
                (var.to_string(), Some(value.to_string()))
            }
            _ => (sign.to_string(), None),
        };
        let statement_at = self.map.position(statement.start);
        self.found = Some(JoinedLine {
            position,
            sign,
            value,
            reading: match kind {
                Kind::Call => Some("a call"),
                Kind::Index => Some("an index"),
                Kind::Subtraction => Some("a subtraction"),
                Kind::Other => None,
            },
            statement_line: varpulis_core::validate::diagnostic_position(self.source, statement_at)
                .0,
            why,
            place: statement.place,
        });
    }

    /// Whether the code before the line asks for more: it ends with an
    /// operator, an opening bracket, a `,`, `:` or `.`, a keyword that
    /// takes an operand, or the name of a stream operation (`.where`). The
    /// statement cannot end there, so the line goes on with it.
    fn needs_more(&self) -> bool {
        let Some(last) = self.last_code else {
            return false;
        };
        let bytes = self.text.as_bytes();
        match bytes[last] {
            b'=' | b'+' | b'-' | b'*' | b'/' | b'%' | b'<' | b'>' | b'!' | b'&' | b'|' | b'^'
            | b'~' | b',' | b'(' | b'[' | b'{' | b':' | b'.' => true,
            byte if byte.is_ascii_alphanumeric() || byte == b'_' => {
                let start = bytes[..last]
                    .iter()
                    .rposition(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
                    .map_or(0, |i| i + 1);
                (start > 0 && bytes[start - 1] == b'.')
                    || matches!(
                        &self.text[start..=last],
                        "and"
                            | "or"
                            | "not"
                            | "xor"
                            | "in"
                            | "is"
                            | "if"
                            | "elif"
                            | "then"
                            | "else"
                            | "while"
                            | "where"
                            | "within"
                    )
            }
            _ => false,
        }
    }
}

/// The first byte of a block marker, `«`.
const MARKER_START: u8 = 0xC2;

/// Whether `statement` parses on its own from its start up to `last`, its
/// last code before the line at `pos`: the statement could end before the
/// line.
///
/// The walk asks it once per statement, for the first line of kind
/// [`Kind::Other`] that does not follow code that asks for more; a later
/// such line in the same statement goes on. A statement holds a second one
/// only in a stream's operations, as `.emit as A` then `(x: 1)`: an
/// operation's bracket, which the stream cannot end without. A stream
/// holds up to 128 of them, as many as the depth bound lets one statement
/// hold, and asking at each would parse the statement again for each:
/// `stream S = T` then 128 times `.emit as A` and `(x: 1)` at the stream's
/// indentation is the input that asks the most. Asked once, such a program
/// parses in about the time it takes with those lines indented further,
/// where nothing is parsed again.
fn could_end_before(text: &str, statement: Statement, pos: usize, last: usize) -> bool {
    let Some(prefix) = text.get(statement.start..pos) else {
        return false;
    };
    #[cfg(test)]
    tests::PARSED_AGAIN.set(tests::PARSED_AGAIN.get() + 1);
    VarpulisParser::parse(statement.rule, prefix)
        .ok()
        .and_then(|mut pairs| pairs.next())
        .is_some_and(|pair| statement.start + pair.as_span().end() > last)
}

/// The lines of the caller's source, each with where it starts and the
/// blanks that indent it: those of the line where the string or the comment
/// begins, for one that begins inside.
struct Lines<'s>(Vec<(usize, &'s str)>);

impl<'s> Lines<'s> {
    fn of(source: &'s str) -> Self {
        let mut blanks = "";
        Self(
            lines(source)
                .map(|line| {
                    if !line.content {
                        blanks = line.blanks();
                    }
                    (line.start, blanks)
                })
                .collect(),
        )
    }

    /// The blanks that indent the line holding `position`.
    fn indentation(&self, position: usize) -> &'s str {
        // The first line starts at 0: at least one line starts at or before `position`.
        self.0[self.0.partition_point(|&(start, _)| start <= position) - 1].1
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use crate::pest_parser::parse_inner;

    thread_local! {
        /// How many statements this thread parsed again.
        pub(super) static PARSED_AGAIN: Cell<usize> = const { Cell::new(0) };
    }

    /// Each operation of a stream can start a line with its bracket, as
    /// `.emit as A` then `(x: 1)`, 128 times in one stream: as many as the
    /// depth bound lets one statement hold. The statement is parsed again for
    /// the first of them only, and not at all with those lines indented
    /// further.
    #[test]
    fn a_statement_is_parsed_again_once() {
        for (streams, indent, again) in [(4, "", 4), (16, "", 16), (16, "    ", 0)] {
            let operations = format!(".emit as A\n{indent}(x: 1)\n").repeat(128);
            let source = format!("stream S = T\n{operations}").repeat(streams);
            let before = PARSED_AGAIN.get();
            let parsed = parse_inner(&source);
            assert!(parsed.is_ok(), "{parsed:?}");
            assert_eq!(PARSED_AGAIN.get() - before, again, "{streams}, {indent:?}");
        }
    }
}
