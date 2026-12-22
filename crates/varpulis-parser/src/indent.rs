//! Indentation preprocessor for VPL
//!
//! Converts Python-style indentation to explicit INDENT/DEDENT tokens
//! so that PEG parsers can handle block structures.
//!
//! Only adds markers for block-introducing keywords: fn, if, elif, else, for, while, config

use crate::opaque::{lines, Line};
use crate::source_map::OffsetMap;

/// Keywords that introduce indented blocks
const BLOCK_KEYWORDS: &[&str] = &[
    "fn ", "if ", "elif ", "else:", "for ", "while ", "config:", "event ",
];

/// Whether a line of code, given from its first character on, starts a
/// block: it starts with a block keyword, and its code ends with a colon. A
/// comment after the colon does not count, and a colon in a string that goes
/// on past the line is not code.
pub(crate) fn is_block_start(line: &str) -> bool {
    BLOCK_KEYWORDS.iter().any(|kw| line.starts_with(kw))
        && lines(line).next().is_some_and(|line| {
            let code = &line.text[..line.code_end.unwrap_or(0)];
            code.ends_with(':') && !line.ends_in_string()
        })
}

/// The block markers the grammar reads.
pub(crate) const INDENT: &str = "\u{00AB}INDENT\u{00BB}";
pub(crate) const DEDENT: &str = "\u{00AB}DEDENT\u{00BB}";

/// Preprocess source code to add explicit INDENT/DEDENT markers
pub fn preprocess_indentation(source: &str) -> String {
    preprocess_indentation_mapped(source).0
}

/// [`preprocess_indentation`], with the map from each byte of its output
/// back to `source`.
///
/// The rewrite drops leading and trailing whitespace from code lines, writes
/// a block marker before the first token of a line that opens or closes a
/// block, and ends every line with `\n`. A line that begins inside a string
/// or a `/* */` comment keeps what it begins with, and opens and closes no
/// block; a line that a string goes on past keeps what it ends with: these
/// blanks are the string's. The map lets a position the grammar reports in
/// the output be shown where the user wrote it.
pub(crate) fn preprocess_indentation_mapped(source: &str) -> (String, OffsetMap) {
    let mut result = String::with_capacity(source.len() + source.len() / 8);
    let mut map = OffsetMap::new(source.len());
    let mut indent_stack: Vec<usize> = vec![0];
    let mut expecting_block = false;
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
        let Line { start, .. } = line;
        let line_end = start + line.text.len() + line.terminator;
        let line_code_end = line.code_end.map(|e| start + e);
        // Dropped trailing whitespace belongs to the terminator.
        let text = if line.code_end.is_none() || line.ends_in_string() {
            line.text
        } else {
            line.text.trim_end()
        };
        let text_end = start + text.len();

        // Content, empty lines and comments keep what they begin with
        let trimmed = text.trim_start();
        if line.content
            || trimmed.is_empty()
            || trimmed.starts_with('#')
            || trimmed.starts_with("/*")
        {
            result.push_str(text);
            map.copy(start, text.len());
            end_line(&mut result, &mut map, text_end, line_end - text_end);
            code_end = line_code_end.unwrap_or(code_end);
            if line.content && line.code_end.is_some() {
                // It is the code after a header, if one came before: no
                // block starts past it.
                expecting_block = false;
            }
            continue;
        }

        // Calculate indentation level
        let indent = line.indentation().len();
        let current_indent = *indent_stack.last().unwrap();
        // Where the line's first token sits in the source: markers written
        // before it stand for that place.
        let code = start + indent;

        if expecting_block && indent > current_indent {
            // New block after block keyword - add INDENT marker
            indent_stack.push(indent);
            result.push_str(INDENT);
            map.stand_in(INDENT.len(), code, 0);
            expecting_block = false;
        } else if indent < current_indent && indent_stack.len() > 1 {
            // End of block(s) - add DEDENT marker(s)
            while indent_stack.len() > 1 && *indent_stack.last().unwrap() > indent {
                indent_stack.pop();
                result.push_str(DEDENT);
                map.stand_in_ending(DEDENT.len(), code, 0, code_end);
            }
        } else {
            // Same level or continuation
            expecting_block = false;
        }
        result.push_str(trimmed);
        map.copy(code, trimmed.len());
        code_end = line_code_end.unwrap_or(code_end);
        end_line(&mut result, &mut map, text_end, line_end - text_end);

        // Check if this line starts a block
        if is_block_start(trimmed) {
            expecting_block = true;
        }
    }

    // Close any remaining blocks
    while indent_stack.len() > 1 {
        indent_stack.pop();
        result.push_str(DEDENT);
        map.stand_in_ending(DEDENT.len(), source.len(), 0, code_end);
    }

    (result, map)
}

/// Remove INDENT/DEDENT markers (for clean output)
pub fn remove_indent_markers(source: &str) -> String {
    source.replace(INDENT, "").replace(DEDENT, "")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_function() {
        let input = r"fn add(a: int, b: int) -> int:
    return a + b
";
        let output = preprocess_indentation(input);
        assert!(output.contains("«INDENT»"));
        assert!(output.contains("«DEDENT»"));
    }

    #[test]
    fn test_stream_with_pattern() {
        let input = r#"stream HighVolumeAlert = Trade
    .window(1m)
    .pattern(high_activity: events => events.len() > 3)
    .emit(alert_type: "test")"#;
        let output = preprocess_indentation(input);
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
        let output = preprocess_indentation(input);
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
            let (output, map) = preprocess_indentation_mapped(input);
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
        let output = preprocess_indentation(input);
        assert!(!output.contains("«INDENT»"));
    }
}
