//! Indentation preprocessor for VPL
//!
//! Converts the indentation of blocks to explicit INDENT/DEDENT tokens so
//! that PEG parsers can handle block structures. `Blocks` says which block a
//! line of code is in, by the rule docs/language/syntax.md gives under
//! "Blocks"; the bodies of declaration loops ([`crate::expand`]) follow it
//! too.

use varpulis_core::validate::diagnostic_position;

use crate::error::ParseError;
use crate::opaque::{lines, Line};
use crate::source_map::{OffsetMap, SourceMap};

/// The word that `code`, all of a line's, opens a block with, or `None` when
/// it opens none: the line starts with the word and ends with a colon.
///
/// What the block needs is between the two: nothing for `else` and `config`, a
/// name for `fn`, `for` and `event`, a condition for the others. So a line
/// where the word is a name, such as the argument `event:`, opens no block.
pub(crate) fn opens_block(code: &str) -> Option<&str> {
    let code = code.strip_suffix(':')?;
    let end = code
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(code.len());
    let (word, rest) = code.split_at(end);
    // The code between the word and the colon, past blanks and comments.
    let mut between = rest.trim_start();
    if between.starts_with("/*") {
        between = lines(between).next().map_or("", |line| line.code_text());
    }
    let opens = match word {
        "else" | "config" => between.is_empty(),
        "fn" | "for" | "event" => {
            between.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        }
        "if" | "elif" | "while" => !between.is_empty(),
        _ => false,
    };
    opens.then_some(word)
}

/// The blanks a line of code is indented with.
#[derive(Debug, Clone, Copy)]
struct Indentation<'t> {
    blanks: &'t str,
    /// Where they end in the text.
    end: usize,
}

impl<'t> Indentation<'t> {
    /// That of `line`, when it has one of its own.
    fn of(line: &Line<'t>) -> Option<Self> {
        line.indentation.map(|blanks| Self {
            blanks,
            end: line.begins + blanks.len(),
        })
    }
}

/// A line that opens a block.
#[derive(Debug, Clone, Copy)]
struct Opener<'t> {
    word: &'t str,
    /// Where the word is in the text.
    at: usize,
    indentation: Indentation<'t>,
}

/// A block, from its first line of code on.
#[derive(Debug, Clone, Copy)]
struct Block<'t> {
    opener: Opener<'t>,
    /// The indentation of its first line of code.
    first: Indentation<'t>,
}

/// The blocks that hold a line of code, each in the one before it.
///
/// The lines of a block begin with the indentation of its first line of code,
/// which is that of the line that opens the block, then more. A line indented
/// as the line that opened a block, or as the lines of a block further out, is
/// after the blocks between. A line of code indented in any other way is
/// [`Misplaced`]. Blanks are compared one by one: a tab stands for no number
/// of spaces.
#[derive(Debug, Default)]
pub(crate) struct Blocks<'t> {
    open: Vec<Block<'t>>,
    /// The last line of code, when it opens a block.
    opener: Option<Opener<'t>>,
}

/// What a line of code does to the blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// It is in the same block as the line of code above it.
    Stays,
    /// It is the first of the block that the line of code above it opens.
    Opens,
    /// It is after this many blocks.
    Closes(usize),
}

impl<'t> Blocks<'t> {
    /// How many blocks hold the last line of code.
    pub(crate) fn depth(&self) -> usize {
        self.open.len()
    }

    /// `line` opens a block, if its code does.
    pub(crate) fn may_open(&mut self, line: &Line<'t>) {
        let (Some((from, _)), Some(indentation)) = (line.code, Indentation::of(line)) else {
            return;
        };
        self.opener = opens_block(line.code_text()).map(|word| Opener {
            word,
            at: line.start + from,
            indentation,
        });
    }

    /// Go to `line`, the one after the last. A line without code changes
    /// nothing, and one whose code goes on with that of an earlier line, after
    /// a comment or a string that began there, stays where that line is.
    pub(crate) fn step(&mut self, line: &Line<'t>) -> Result<Step, Misplaced<'t>> {
        if line.code.is_none() {
            return Ok(Step::Stays);
        }
        let opener = self.opener.take();
        let Some(indentation) = Indentation::of(line) else {
            return Ok(Step::Stays);
        };
        let blanks = indentation.blanks;
        if let Some(opener) = opener {
            let more = blanks.strip_prefix(opener.indentation.blanks);
            if more.is_some_and(|more| !more.is_empty()) {
                self.open.push(Block {
                    opener,
                    first: indentation,
                });
                return Ok(Step::Opens);
            }
        }
        let depth = self.depth();
        let Some(innermost) = self.open.last().copied() else {
            return Ok(Step::Stays);
        };
        if blanks.starts_with(innermost.first.blanks) {
            return Ok(Step::Stays);
        }
        // How many blocks it is in, when it is after the others.
        let left = (0..depth).rev().find(|&left| {
            let further_out = match left {
                0 => "",
                _ => self.open[left - 1].first.blanks,
            };
            blanks == self.open[left].opener.indentation.blanks || blanks == further_out
        });
        let Some(left) = left else {
            let (opener, first) = opener.map_or_else(
                || {
                    let block = self.nearest(blanks, innermost);
                    (block.opener, Some(block.first))
                },
                |opener| (opener, None),
            );
            return Err(Misplaced {
                indentation,
                opener,
                first,
            });
        };
        self.open.truncate(left);
        Ok(Step::Closes(depth - left))
    }

    /// The block nearest to a line that begins with `blanks` and is in none:
    /// the first, from the outside, that is indented otherwise. When all of
    /// them are, from the first blank on, the line says nothing of its block,
    /// and the innermost is the one the line above it is in.
    fn nearest(&self, blanks: &str, innermost: Block<'t>) -> Block<'t> {
        let is_in = |block: &&Block| blanks.starts_with(block.first.blanks);
        let begins_alike =
            self.open.iter().any(|b| is_in(&b)) || innermost.first.blanks.starts_with(blanks);
        let next = self.open.iter().find(|block| !is_in(block));
        next.filter(|_| begins_alike).copied().unwrap_or(innermost)
    }
}

/// A line of code that is in no block above it.
#[derive(Debug)]
pub(crate) struct Misplaced<'t> {
    indentation: Indentation<'t>,
    /// The line that opens the block it is nearest to.
    opener: Opener<'t>,
    /// The indentation of that block's first line, or `None` when the block
    /// has no line yet: this one is right under its opener.
    first: Option<Indentation<'t>>,
}

impl Misplaced<'_> {
    /// The error that refuses the line. `map` goes from the text that was read
    /// back to `source`.
    pub(crate) fn error(&self, source: &str, map: &SourceMap) -> ParseError {
        // As the source has them: the copy of a loop's body leaves its own out.
        let blanks = |indentation: Indentation| {
            let end = map.position(indentation.end);
            let start = source[..end].rfind('\n').map_or(0, |n| n + 1);
            &source[start..end]
        };
        let Self {
            indentation,
            opener,
            first,
        } = *self;
        let (line, _) = diagnostic_position(source, map.position(opener.at));
        let block = format!("in the block of the `{}` on line {line}", opener.word);
        let after = blanks(opener.indentation);
        let hint = match first {
            None => format!(
                "indent it with {}, then more, to be {block}",
                in_words(after)
            ),
            Some(first) => {
                let within = in_words(blanks(first));
                if after.is_empty() {
                    format!("indent it with {within} to be {block}, or not at all to be after it")
                } else {
                    format!(
                        "indent it with {within} to be {block}, or with {} to be after it",
                        in_words(after)
                    )
                }
            }
        };
        ParseError::at_location(
            source,
            map.position(indentation.end),
            format!(
                "the indentation of this line, {}, is that of no block above it",
                in_words(blanks(indentation))
            ),
            Some(hint),
        )
    }
}

/// Blanks in words: `4 spaces`, `1 tab and 2 spaces`. Of blanks that change
/// kind many times, the first few.
fn in_words(blanks: &str) -> String {
    let mut words: Vec<String> = Vec::new();
    let mut rest = blanks;
    while let Some(blank) = rest.chars().next() {
        if words.len() == 4 {
            words.push("more".to_string());
            break;
        }
        let after = rest.trim_start_matches(blank);
        let n = rest[..rest.len() - after.len()].chars().count();
        let name = match blank {
            ' ' => "space",
            '\t' => "tab",
            '\u{a0}' => "no-break space",
            _ => "other blank",
        };
        words.push(format!("{n} {name}{}", if n == 1 { "" } else { "s" }));
        rest = after;
    }
    words.join(" and ")
}

/// The block markers the grammar reads.
pub(crate) const INDENT: &str = "\u{00AB}INDENT\u{00BB}";
pub(crate) const DEDENT: &str = "\u{00AB}DEDENT\u{00BB}";

/// Preprocess source code to add explicit INDENT/DEDENT markers
///
/// # Errors
///
/// Refuses a line of code whose indentation is that of no block above it.
pub fn preprocess_indentation(source: &str) -> Result<String, String> {
    preprocess_indentation_mapped(source)
        .map(|(marked, _)| marked)
        .map_err(|line| line.error(source, &SourceMap::default()).to_string())
}

/// [`preprocess_indentation`], with the map from each byte of its output
/// back to `source`.
///
/// The rewrite drops the blanks at both ends of each line, writes a block
/// marker before the first token of a line that opens or closes a block, past
/// the comments before it, and ends every line with `\n`. A line that begins
/// inside a string or a `/* */` comment keeps what it begins with, and a line
/// that a string goes on past what it ends with: these blanks are the
/// string's or the comment's. The map lets a position the grammar reports in
/// the output be shown where the user wrote it.
pub(crate) fn preprocess_indentation_mapped(
    source: &str,
) -> Result<(String, OffsetMap), Misplaced<'_>> {
    let mut result = String::with_capacity(source.len() + source.len() / 8);
    let mut map = OffsetMap::new(source.len());
    let mut blocks = Blocks::default();
    // Where the code of the last code line ends: a block closed by a marker
    // ends there, not at the blank or comment lines before the marker.
    let mut code_end = 0;

    // Write the `\n` that ends a line. It stands for the `len` bytes at `at`
    // the line ended with: `\n`, `\r\n`, dropped trailing whitespace, or
    // nothing on a last line without a terminator.
    let end_line = |result: &mut String, map: &mut OffsetMap, at: usize, len: usize| {
        result.push('\n');
        if source.get(at..at + len) == Some("\n") {
            map.copy(at, 1);
        } else {
            map.stand_in(1, at, len);
        }
    };

    for line in lines(source) {
        let step = blocks.step(&line)?;
        blocks.may_open(&line);

        let Line { start, .. } = line;
        let line_end = start + line.text.len() + line.terminator;
        // Dropped trailing whitespace belongs to the terminator.
        let text = if line.ends_in_string() {
            line.text
        } else {
            line.text.trim_end()
        };
        // Where what is left to write of it starts.
        let mut rest = if line.content {
            0
        } else {
            line.blanks.len().min(text.len())
        };

        if let (Some((from, _)), Some(_)) = (line.code, line.indentation) {
            // The comments before the code
            let comments = text[rest..from].trim_end();
            result.push_str(comments);
            map.copy(start + rest, comments.len());
            rest = from;
            // The markers stand for the place of the line's first token.
            let code = start + from;
            match step {
                Step::Stays => {}
                Step::Opens => {
                    result.push_str(INDENT);
                    map.stand_in(INDENT.len(), code, 0);
                }
                Step::Closes(n) => {
                    for _ in 0..n {
                        result.push_str(DEDENT);
                        map.stand_in_ending(DEDENT.len(), code, 0, code_end);
                    }
                }
            }
        }
        result.push_str(&text[rest..]);
        map.copy(start + rest, text.len() - rest);
        if let Some((_, to)) = line.code {
            code_end = start + to;
        }
        let text_end = start + text.len();
        end_line(&mut result, &mut map, text_end, line_end - text_end);
    }

    // Close any remaining blocks
    for _ in 0..blocks.depth() {
        result.push_str(DEDENT);
        map.stand_in_ending(DEDENT.len(), source.len(), 0, code_end);
    }

    Ok((result, map))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_function() {
        let input = r"fn add(a: int, b: int) -> int:
    return a + b
";
        let output = preprocess_indentation(input).unwrap();
        assert!(output.contains("«INDENT»"));
        assert!(output.contains("«DEDENT»"));
    }

    #[test]
    fn test_stream_with_pattern() {
        let input = r#"stream HighVolumeAlert = Trade
    .window(1m)
    .pattern(high_activity: events => events.len() > 3)
    .emit(alert_type: "test")"#;
        let output = preprocess_indentation(input).unwrap();
        // Should NOT add INDENT/DEDENT for continuation lines
        assert!(
            !output.contains("«INDENT»"),
            "Should not have INDENT: {output}"
        );
        // The output should be all on separate lines without indentation markers
        assert!(output.contains(".window(1m)"));
        assert!(output.contains(".pattern("));
    }

    #[test]
    fn test_nested_blocks() {
        let input = r"fn test():
    if x > 0:
        return x
    else:
        return 0
";
        let output = preprocess_indentation(input).unwrap();
        // Should have multiple INDENT/DEDENT pairs
        assert_eq!(output.matches("«INDENT»").count(), 3);
    }

    /// Every byte of the output is accounted for, and code maps back to the
    /// same text in the source.
    #[test]
    fn test_map_covers_output_and_points_at_source_text() {
        for input in [
            "fn f():\n    if x:\n        return 1\n    return 0\n",
            "event E:\r\n\tname: str  \r\n\r\nstream S = E\r\n    .where(x > 1)",
            "/* a\n  b */\nevent E:\n    # é €\n    a: int\n",
        ] {
            let (output, map) = preprocess_indentation_mapped(input).unwrap();
            assert_eq!(map.out_len(), output.len(), "{input:?}");
            for word in ["return", "where", "name", "stream", "a: int"] {
                if let Some(at) = output.find(word) {
                    let src = map.start(at);
                    assert_eq!(&input[src..src + word.len()], word, "{input:?}");
                }
            }
        }
    }

    #[test]
    fn test_stream_no_indent() {
        let input = "stream A = B.where(x > 0)\n";
        let output = preprocess_indentation(input).unwrap();
        assert!(!output.contains("«INDENT»"));
    }

    #[test]
    fn an_indentation_is_told_in_words() {
        for (blanks, words) in [
            (" ", "1 space"),
            ("    ", "4 spaces"),
            ("\t", "1 tab"),
            ("\t\t  ", "2 tabs and 2 spaces"),
            (" \t ", "1 space and 1 tab and 1 space"),
            ("\u{a0}\u{a0}", "2 no-break spaces"),
            (" \u{2003}", "1 space and 1 other blank"),
            (
                " \t \t  ",
                "1 space and 1 tab and 1 space and 1 tab and more",
            ),
        ] {
            assert_eq!(in_words(blanks), words);
        }
    }
}
