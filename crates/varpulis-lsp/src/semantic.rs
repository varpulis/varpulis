//! Semantic tokens and document symbols

use tower_lsp::lsp_types::{
    Location, Position, Range, SemanticToken, SemanticTokenModifier, SemanticTokenType,
    SemanticTokensLegend, SymbolInformation, SymbolKind, Url,
};
use varpulis_parser::opaque::{lines, opaque_at, Kind, Opaque};

/// Semantic token types used by the LSP
pub static SEMANTIC_TOKEN_TYPES: std::sync::LazyLock<Vec<SemanticTokenType>> =
    std::sync::LazyLock::new(|| {
        vec![
            SemanticTokenType::KEYWORD,
            SemanticTokenType::TYPE,
            SemanticTokenType::FUNCTION,
            SemanticTokenType::VARIABLE,
            SemanticTokenType::STRING,
            SemanticTokenType::NUMBER,
            SemanticTokenType::OPERATOR,
            SemanticTokenType::COMMENT,
            SemanticTokenType::CLASS,     // For event types
            SemanticTokenType::PARAMETER, // For function parameters
            SemanticTokenType::PROPERTY,  // For fields
            SemanticTokenType::NAMESPACE, // For stream names
        ]
    });

/// Semantic token modifiers (none used currently)
pub static SEMANTIC_TOKEN_MODIFIERS: std::sync::LazyLock<Vec<SemanticTokenModifier>> =
    std::sync::LazyLock::new(Vec::new);

/// The semantic tokens legend
pub static SEMANTIC_TOKEN_LEGEND: std::sync::LazyLock<SemanticTokensLegend> =
    std::sync::LazyLock::new(|| SemanticTokensLegend {
        token_types: SEMANTIC_TOKEN_TYPES.clone(),
        token_modifiers: SEMANTIC_TOKEN_MODIFIERS.clone(),
    });

/// Token type indices
const TOKEN_KEYWORD: u32 = 0;
const TOKEN_TYPE: u32 = 1;
const TOKEN_FUNCTION: u32 = 2;
const TOKEN_VARIABLE: u32 = 3;
const TOKEN_STRING: u32 = 4;
const TOKEN_NUMBER: u32 = 5;
const TOKEN_OPERATOR: u32 = 6;
const TOKEN_COMMENT: u32 = 7;
const TOKEN_CLASS: u32 = 8;

/// Get semantic tokens for a document
///
/// A comment, a string and a name between backticks are read whole, and give a
/// token on each line they are on.
pub fn get_semantic_tokens(text: &str) -> Vec<SemanticToken> {
    let mut tokens = Vec::new();
    let mut prev_line = 0u32;
    let mut prev_char = 0u32;
    // The string or the comment the line begins inside.
    let mut open: Option<Opaque> = None;

    for (line_num, line) in lines(text).enumerate() {
        let line_num = line_num as u32;
        let line_end = line.start + line.text.len();
        let mut at = line.start;
        let mut char_pos = 0u32;
        let mut prev_was_dot = false;

        while at < line_end {
            let rest = &text[at..line_end];
            let matched = match open.take().or_else(|| opaque_at(text, at)) {
                Some(whole) => {
                    let token_type = match whole.kind {
                        Kind::Comment => TOKEN_COMMENT,
                        Kind::String => TOKEN_STRING,
                        Kind::Name => TOKEN_VARIABLE,
                    };
                    Some((whole.end.min(line_end) - at, token_type))
                }
                None if rest.starts_with(char::is_whitespace) => None,
                None => match_token_ctx(rest, prev_was_dot),
            };
            let Some((byte_len, token_type)) = matched else {
                // A dot tells a stream's operation from a name, but in `..`;
                // blanks between the two do not count.
                let current_char = rest.chars().next().unwrap_or(' ');
                if !current_char.is_whitespace() {
                    prev_was_dot = current_char == '.';
                }
                at += current_char.len_utf8();
                char_pos += 1;
                continue;
            };
            prev_was_dot = false;

            let char_len = rest[..byte_len].chars().count() as u32;
            let delta_line = line_num - prev_line;
            tokens.push(SemanticToken {
                delta_line,
                delta_start: if delta_line == 0 {
                    char_pos - prev_char
                } else {
                    char_pos
                },
                length: char_len,
                token_type,
                token_modifiers_bitset: 0,
            });
            prev_line = line_num;
            prev_char = char_pos;
            at += byte_len;
            char_pos += char_len;
        }
        open = line.open;
    }

    tokens
}

/// Match a token at the start of the string, returning (length, token_type).
/// `after_dot` indicates whether the previous non-whitespace character was `.`
fn match_token_ctx(s: &str, after_dot: bool) -> Option<(usize, u32)> {
    // Stream operations (after .)
    if after_dot {
        let operations = [
            "where",
            "select",
            "aggregate",
            "window",
            "partition_by",
            "order_by",
            "limit",
            "distinct",
            "emit",
            "to",
            "tap",
            "pattern",
            "concurrent",
            "process",
            "on_error",
            "collect",
            "merge",
            "join",
            "on",
            "alert",
            "forecast",
            "trend_aggregate",
            "enrich",
            "from",
        ];

        for op in operations {
            if s.starts_with(op)
                && !s[op.len()..].starts_with(|c: char| c.is_alphanumeric() || c == '_')
            {
                return Some((op.len(), TOKEN_KEYWORD));
            }
        }
    }
    // Keywords
    let keywords = [
        "stream",
        "event",
        "connector",
        "context",
        "pattern",
        "from",
        "as",
        "let",
        "var",
        "const",
        "fn",
        "import",
        "extends",
        "type",
        "if",
        "elif",
        "else",
        "then",
        "match",
        "for",
        "while",
        "in",
        "is",
        "on",
        "break",
        "continue",
        "return",
        "and",
        "or",
        "not",
        "true",
        "false",
        "null",
        "within",
        "NOT",
    ];

    for kw in keywords {
        if s.starts_with(kw)
            && !s[kw.len()..].starts_with(|c: char| c.is_alphanumeric() || c == '_')
        {
            return Some((kw.len(), TOKEN_KEYWORD));
        }
    }

    // Types
    let types = [
        "int",
        "float",
        "bool",
        "str",
        "string",
        "timestamp",
        "duration",
        "list",
        "map",
        "any",
        "Stream",
    ];

    for ty in types {
        if s.starts_with(ty)
            && !s[ty.len()..].starts_with(|c: char| c.is_alphanumeric() || c == '_')
        {
            return Some((ty.len(), TOKEN_TYPE));
        }
    }

    // Built-in functions
    let functions = [
        "sum",
        "avg",
        "count",
        "min",
        "max",
        "stddev",
        "variance",
        "first",
        "last",
        "collect",
        "distinct",
        "tumbling",
        "sliding",
        "session_window",
        "now",
        "uuid",
        "abs",
        "sqrt",
        "pow",
        "log",
        "exp",
        "floor",
        "ceil",
        "round",
        "len",
        "map",
        "filter",
        "reduce",
        "flatten",
        "zip",
        "enumerate",
        "range",
        "sort",
        "reverse",
        "join",
        "split",
        "trim",
        "upper",
        "lower",
        "contains",
        "starts_with",
        "ends_with",
        "replace",
        "substring",
        "parse_json",
        "to_json",
        "parse_timestamp",
        "format_timestamp",
        "embedding",
        "linear_regression_slope",
        "baseline_pressure",
        "baseline_energy",
        "baseline_volume",
        "ema",
        "forecast",
        "forecast_probability",
        "forecast_confidence",
        "forecast_time",
        "forecast_state",
        "forecast_context_depth",
        "forecast_lower",
        "forecast_upper",
        "enrich",
        "enrich_status",
        "enrich_latency_ms",
    ];

    // Check if followed by ( to confirm it's a function call
    for func in functions {
        if let Some(after) = s.strip_prefix(func) {
            if !after.starts_with(|c: char| c.is_alphanumeric() || c == '_') {
                // Check if it's followed by ( (possibly with whitespace)
                let trimmed = after.trim_start();
                if trimmed.starts_with('(') {
                    return Some((func.len(), TOKEN_FUNCTION));
                }
            }
        }
    }

    // Forecast/enrich built-in variables (not function calls, just identifiers)
    let builtin_vars = [
        "forecast_probability",
        "forecast_confidence",
        "forecast_time",
        "forecast_state",
        "forecast_context_depth",
        "forecast_lower",
        "forecast_upper",
        "enrich_status",
        "enrich_latency_ms",
    ];

    for var in builtin_vars {
        if s.starts_with(var)
            && !s[var.len()..].starts_with(|c: char| c.is_alphanumeric() || c == '_')
        {
            return Some((var.len(), TOKEN_VARIABLE));
        }
    }

    // Numbers (including durations)
    if s.starts_with(|c: char| c.is_ascii_digit()) {
        let mut len = 0;
        let chars: Vec<char> = s.chars().collect();

        // Integer part
        while len < chars.len() && chars[len].is_ascii_digit() {
            len += 1;
        }

        // Decimal part
        if len < chars.len()
            && chars[len] == '.'
            && len + 1 < chars.len()
            && chars[len + 1].is_ascii_digit()
        {
            len += 1;
            while len < chars.len() && chars[len].is_ascii_digit() {
                len += 1;
            }
        }

        // Duration suffix
        let remaining = &s[len..];
        for suffix in ["ms", "s", "m", "h", "d"] {
            if remaining.starts_with(suffix) {
                len += suffix.len();
                break;
            }
        }

        return Some((len, TOKEN_NUMBER));
    }

    // Timestamp literal @2024-01-01T...
    if s.starts_with('@') {
        let mut len = 1;
        let chars: Vec<char> = s.chars().collect();
        while len < chars.len()
            && (chars[len].is_ascii_alphanumeric()
                || chars[len] == '-'
                || chars[len] == ':'
                || chars[len] == 'T'
                || chars[len] == 'Z'
                || chars[len] == '+'
                || chars[len] == '.')
        {
            len += 1;
        }
        return Some((len, TOKEN_NUMBER));
    }

    // Operators
    let operators = [
        "=>", "->", "..", "..=", "==", "!=", "<=", ">=", "+=", "-=", "*=", "/=", "?.", "??",
    ];
    for op in operators {
        if s.starts_with(op) {
            return Some((op.len(), TOKEN_OPERATOR));
        }
    }

    // Type names (PascalCase)
    if s.starts_with(|c: char| c.is_uppercase()) {
        let len = s
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .count();
        if len > 0 {
            return Some((len, TOKEN_CLASS));
        }
    }

    // Identifiers
    if s.starts_with(|c: char| c.is_alphabetic() || c == '_') {
        let len = s
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .count();
        if len > 0 {
            return Some((len, TOKEN_VARIABLE));
        }
    }

    None
}

/// Get document symbols (outline)
#[allow(deprecated)]
pub fn get_document_symbols(text: &str) -> Vec<SymbolInformation> {
    let mut symbols = Vec::new();

    // Create a dummy URI - the actual URI will be provided by the caller
    let uri = Url::parse("file:///dummy").unwrap();

    for (line_num, line) in lines(text).enumerate() {
        // A line that goes on with a string or with the code above begins no
        // declaration.
        if line.indentation.is_none() {
            continue;
        }
        let trimmed = line.code_text();
        let line = line.text;

        // Stream declarations
        if trimmed.starts_with("stream ") {
            if let Some(name) = extract_identifier(trimmed, "stream ") {
                symbols.push(SymbolInformation {
                    name: name.to_string(),
                    kind: SymbolKind::VARIABLE,
                    tags: None,
                    deprecated: None,
                    location: Location {
                        uri: uri.clone(),
                        range: Range {
                            start: Position {
                                line: line_num as u32,
                                character: 0,
                            },
                            end: Position {
                                line: line_num as u32,
                                character: line.len() as u32,
                            },
                        },
                    },
                    container_name: None,
                });
            }
        }

        // Event declarations
        if trimmed.starts_with("event ") {
            if let Some(name) = extract_identifier(trimmed, "event ") {
                symbols.push(SymbolInformation {
                    name: name.to_string(),
                    kind: SymbolKind::CLASS,
                    tags: None,
                    deprecated: None,
                    location: Location {
                        uri: uri.clone(),
                        range: Range {
                            start: Position {
                                line: line_num as u32,
                                character: 0,
                            },
                            end: Position {
                                line: line_num as u32,
                                character: line.len() as u32,
                            },
                        },
                    },
                    container_name: None,
                });
            }
        }

        // Connector declarations
        if trimmed.starts_with("connector ") {
            if let Some(name) = extract_identifier(trimmed, "connector ") {
                symbols.push(SymbolInformation {
                    name: name.to_string(),
                    kind: SymbolKind::INTERFACE,
                    tags: None,
                    deprecated: None,
                    location: Location {
                        uri: uri.clone(),
                        range: Range {
                            start: Position {
                                line: line_num as u32,
                                character: 0,
                            },
                            end: Position {
                                line: line_num as u32,
                                character: line.len() as u32,
                            },
                        },
                    },
                    container_name: None,
                });
            }
        }

        // Context declarations
        if trimmed.starts_with("context ") {
            if let Some(name) = extract_identifier(trimmed, "context ") {
                symbols.push(SymbolInformation {
                    name: name.to_string(),
                    kind: SymbolKind::NAMESPACE,
                    tags: None,
                    deprecated: None,
                    location: Location {
                        uri: uri.clone(),
                        range: Range {
                            start: Position {
                                line: line_num as u32,
                                character: 0,
                            },
                            end: Position {
                                line: line_num as u32,
                                character: line.len() as u32,
                            },
                        },
                    },
                    container_name: None,
                });
            }
        }

        // Pattern declarations
        if trimmed.starts_with("pattern ") {
            if let Some(name) = extract_identifier(trimmed, "pattern ") {
                symbols.push(SymbolInformation {
                    name: name.to_string(),
                    kind: SymbolKind::FUNCTION,
                    tags: None,
                    deprecated: None,
                    location: Location {
                        uri: uri.clone(),
                        range: Range {
                            start: Position {
                                line: line_num as u32,
                                character: 0,
                            },
                            end: Position {
                                line: line_num as u32,
                                character: line.len() as u32,
                            },
                        },
                    },
                    container_name: None,
                });
            }
        }

        // Function declarations
        if trimmed.starts_with("fn ") {
            if let Some(name) = extract_identifier(trimmed, "fn ") {
                symbols.push(SymbolInformation {
                    name: name.to_string(),
                    kind: SymbolKind::FUNCTION,
                    tags: None,
                    deprecated: None,
                    location: Location {
                        uri: uri.clone(),
                        range: Range {
                            start: Position {
                                line: line_num as u32,
                                character: 0,
                            },
                            end: Position {
                                line: line_num as u32,
                                character: line.len() as u32,
                            },
                        },
                    },
                    container_name: None,
                });
            }
        }

        // Variable declarations
        if trimmed.starts_with("let ")
            || trimmed.starts_with("var ")
            || trimmed.starts_with("const ")
        {
            let prefix = if trimmed.starts_with("let ") {
                "let "
            } else if trimmed.starts_with("var ") {
                "var "
            } else {
                "const "
            };

            if let Some(name) = extract_identifier(trimmed, prefix) {
                symbols.push(SymbolInformation {
                    name: name.to_string(),
                    kind: SymbolKind::VARIABLE,
                    tags: None,
                    deprecated: None,
                    location: Location {
                        uri: uri.clone(),
                        range: Range {
                            start: Position {
                                line: line_num as u32,
                                character: 0,
                            },
                            end: Position {
                                line: line_num as u32,
                                character: line.len() as u32,
                            },
                        },
                    },
                    container_name: None,
                });
            }
        }
    }

    symbols
}

/// Extract an identifier after a keyword
fn extract_identifier<'a>(line: &'a str, prefix: &str) -> Option<&'a str> {
    let after_prefix = line.strip_prefix(prefix)?;
    let end = after_prefix
        .find(|c: char| !c.is_alphanumeric() && c != '_')
        .unwrap_or(after_prefix.len());

    if end > 0 {
        Some(&after_prefix[..end])
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_identifier() {
        assert_eq!(
            extract_identifier("stream SensorData from", "stream "),
            Some("SensorData")
        );
        assert_eq!(
            extract_identifier("event TempReading {", "event "),
            Some("TempReading")
        );
        assert_eq!(extract_identifier("let x = 5", "let "), Some("x"));
    }

    #[test]
    fn test_get_document_symbols() {
        let text = r#"
stream SensorData from "mqtt://..."
event TempReading { value: float }
let threshold = 25
fn process(x: int) -> int { x * 2 }
"#;
        let symbols = get_document_symbols(text);
        assert_eq!(symbols.len(), 4);
    }

    /// The text of each token and its type, line ends apart.
    fn coloured(text: &str) -> Vec<(String, u32)> {
        let lines: Vec<Vec<char>> = text.lines().map(|l| l.chars().collect()).collect();
        let (mut line, mut start) = (0, 0);
        get_semantic_tokens(text)
            .iter()
            .map(|token| {
                if token.delta_line > 0 {
                    start = 0;
                }
                line += token.delta_line as usize;
                start += token.delta_start as usize;
                let text = lines[line][start..start + token.length as usize].iter();
                (text.collect(), token.token_type)
            })
            .collect()
    }

    fn token(text: &str, token_type: u32) -> (String, u32) {
        (text.to_string(), token_type)
    }

    /// The code before a comment has its colours, and a `#` in a string or in a
    /// name between backticks begins none.
    #[test]
    fn a_comment_is_coloured_from_where_it_begins() {
        assert_eq!(
            coloured("let a = \"#1 \\\" é\" # b\nlet c = `d#e`\n"),
            [
                token("let", TOKEN_KEYWORD),
                token("a", TOKEN_VARIABLE),
                token("\"#1 \\\" é\"", TOKEN_STRING),
                token("# b", TOKEN_COMMENT),
                token("let", TOKEN_KEYWORD),
                token("c", TOKEN_VARIABLE),
                token("`d#e`", TOKEN_VARIABLE),
            ]
        );
    }

    /// A comment and a string over lines have a token on each, with either line
    /// end.
    #[test]
    fn what_goes_on_over_lines_is_coloured_on_each() {
        for end in ["\n", "\r\n"] {
            let text = ["/* let a", "", "stream */ let b = 'x", "let c", "' # d"].join(end);
            assert_eq!(
                coloured(&text),
                [
                    token("/* let a", TOKEN_COMMENT),
                    token("stream */", TOKEN_COMMENT),
                    token("let", TOKEN_KEYWORD),
                    token("b", TOKEN_VARIABLE),
                    token("'x", TOKEN_STRING),
                    token("let c", TOKEN_STRING),
                    token("'", TOKEN_STRING),
                    token("# d", TOKEN_COMMENT),
                ],
                "{text:?}"
            );
        }
    }

    /// A line in a comment or in a string is no declaration; one after a comment
    /// is.
    #[test]
    fn the_outline_lists_the_declarations_of_the_code() {
        let text = "/*\nstream A = B\n*/ event C:\n    # event D:\n    x: str\n\
                    let e = \"\nstream F = G\n\"\n/* note */ stream H = C\n";
        let names: Vec<String> = get_document_symbols(text)
            .into_iter()
            .map(|symbol| symbol.name)
            .collect();
        assert_eq!(names, ["C", "e", "H"]);
    }
}
