//! Indentation preprocessor for VPL
//!
//! Converts Python-style indentation to explicit INDENT/DEDENT tokens
//! so that PEG parsers can handle block structures.
//!
//! Only adds markers for block-introducing keywords: fn, if, elif, else, for, while, config

use crate::source_map::{lines_with_offsets, OffsetMap};

/// Keywords that introduce indented blocks
const BLOCK_KEYWORDS: &[&str] = &[
    "fn ", "if ", "elif ", "else:", "for ", "while ", "config:", "event ",
];

/// Check if a line ends with a block-introducing pattern
fn is_block_start(line: &str) -> bool {
    let trimmed = line.trim();
    // Must end with colon
    if !trimmed.ends_with(':') {
        return false;
    }
    // Must start with a block keyword
    BLOCK_KEYWORDS.iter().any(|kw| trimmed.starts_with(kw))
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
/// block, and ends every line with `\n`. The map lets a position the
/// grammar reports in the output be shown where the user wrote it.
pub(crate) fn preprocess_indentation_mapped(source: &str) -> (String, OffsetMap) {
    let mut result = String::with_capacity(source.len() + source.len() / 8);
    let mut map = OffsetMap::new(source.len());
    let mut indent_stack: Vec<usize> = vec![0];
    let mut expecting_block = false;
    let mut in_block_comment = false;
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

    for (start, line, terminator) in lines_with_offsets(source) {
        let line_end = start + line.len();

        // Handle block comments
        if in_block_comment {
            result.push_str(line);
            map.copy(start, line.len());
            end_line(&mut result, &mut map, line_end, terminator);
            if line.contains("*/") {
                in_block_comment = false;
            }
            continue;
        }

        if line.trim_start().starts_with("/*") {
            in_block_comment = true;
            result.push_str(line);
            map.copy(start, line.len());
            end_line(&mut result, &mut map, line_end, terminator);
            if line.contains("*/") {
                in_block_comment = false;
            }
            continue;
        }

        // Skip empty lines and comments
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            result.push_str(line);
            map.copy(start, line.len());
            end_line(&mut result, &mut map, line_end, terminator);
            continue;
        }

        // Calculate indentation level
        let indent = line.len() - line.trim_start().len();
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
        code_end = code + code_len(trimmed);
        // Trailing whitespace dropped with `trim` belongs to the terminator.
        end_line(
            &mut result,
            &mut map,
            code + trimmed.len(),
            line_end + terminator - (code + trimmed.len()),
        );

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

/// Length of the code on a trimmed line: up to its last character that is
/// neither whitespace nor part of a trailing `#` or `/* */` comment.
fn code_len(line: &str) -> usize {
    let bytes = line.as_bytes();
    let mut end = 0;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'#' => break,
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                match line[i + 2..].find("*/") {
                    Some(n) => i += n + 4,
                    None => break,
                }
                continue;
            }
            quote @ (b'"' | b'\'' | b'`') => {
                // To the closing quote, or the end of the line if it has none.
                i += 1;
                while i < bytes.len() && bytes[i] != quote {
                    i += if quote == b'"' && bytes[i] == b'\\' {
                        2
                    } else {
                        1
                    };
                }
                i = (i + 1).min(bytes.len());
                end = i;
                continue;
            }
            b if b.is_ascii_whitespace() => {}
            _ => end = i + 1,
        }
        i += 1;
    }
    // `end` falls after an ASCII byte or at the end of the line, so it is
    // a character boundary; widen it over a multi-byte character's tail.
    while !line.is_char_boundary(end) {
        end += 1;
    }
    end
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

    #[test]
    fn code_len_stops_before_trailing_comments() {
        for (line, code) in [
            ("a: int", "a: int"),
            ("a: int  # note", "a: int"),
            ("x = \"#\" # c", "x = \"#\""),
            ("x = '#'' ' # c", "x = '#'' '"),
            ("x = `a#b` /* c */", "x = `a#b`"),
            ("x /* c */ + 1", "x /* c */ + 1"),
            ("x = \"\\\"#\"", "x = \"\\\"#\""),
            ("é = \"€\"", "é = \"€\""),
            ("# all comment", ""),
        ] {
            assert_eq!(&line[..code_len(line)], code, "{line:?}");
        }
    }
}
