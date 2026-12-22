//! A column of a line counts characters, and a character may take more than a
//! byte: a no-break space, an accent, an emoji. What the server says of a line
//! that holds some is at the column where the editor shows it.

use tower_lsp::lsp_types::{DiagnosticSeverity, Position};
use varpulis_lsp::completion::get_completions;
use varpulis_lsp::diagnostics::get_diagnostics;

const NO_BREAK_SPACE: &str = "\u{a0}";

/// Programs the parser refuses, each for another reason, `~` standing for a
/// no-break space. The two `|` are around what is underlined.
const REFUSED: [&str; 17] = [
    // The indentation of a line.
    "fn f() -> str:\n    let a = 1\n~ |return| \"é💶\"\n",
    "fn f() -> str:\n    let a = 1\n~ ~ |return| a # é💶\n",
    "fn f() -> str:\n    let a = 1\n ~|/|* é💶 */ return a\n",
    "for i in 0..2:\n    fn f{i}() -> str:\n        let a = 1\n    ~ |return| \"é💶\"\n",
    "fn f() -> str:\n    let a = 1\n    ~|return| \"é💶\"\n",
    "event E:\n    a: int\n    ~~|b|: int # é💶\n",
    "event E:\n/* é💶 */~|a|: int # é💶\n",
    "fn f() -> int:\n/* é💶 */~|return| 1 # é💶\n",
    "config:\n~/* é💶 */ |log|-level: \"é💶\"\n",
    // The statement it would go on with.
    "for i in 0..2:\n    let a{i} = 1\n/* é💶 */~|+| \"é💶\"\n",
    "stream S = A\nfor i in 0..2:\n   ~/* é💶 */ |.|where(s == \"é💶\")\n",
    "let a = b\n/* é💶 */~|(|\"é💶\")\n",
    // The condition of a step, and the other repairs.
    "stream S = A where s == \"é💶\" |.|log() # é💶\n",
    "stream S = A where s == \"é💶\" and s.|frobnicate|(\"é💶\")\n",
    "stream S = A where s == \"é💶\" and v in |[|\"é💶\"]\n",
    "fn f(x: str) -> int:\n    /* é💶 */~|while| x == \"é💶\"\n    return 1\n",
    "event E:\n   ~a: /* é💶 */ int?|?| # é💶\n",
];

#[test]
fn what_is_refused_is_underlined_where_it_is() {
    for program in REFUSED {
        let program = program.replace('~', NO_BREAK_SPACE);
        let [before, underlined, after]: [&str; 3] =
            program.split('|').collect::<Vec<_>>().try_into().unwrap();
        let source = format!("{before}{underlined}{after}");
        let line = before.matches('\n').count() as u32;
        let column = before.chars().rev().take_while(|&c| c != '\n').count() as u32;
        let found = get_diagnostics(&source);
        assert_eq!(found.len(), 1, "{source}");
        assert_eq!(found[0].severity, Some(DiagnosticSeverity::ERROR));
        let range = found[0].range;
        assert_eq!(
            (range.start, range.end),
            (
                Position::new(line, column),
                Position::new(line, column + underlined.chars().count() as u32)
            ),
            "{source}{}",
            found[0].message
        );
    }
}

#[test]
fn a_completion_is_asked_at_any_column() {
    let others = [
        "connector é = kafka (topic: \"é💶\")~\n",
        "stream S = A\n    .where(s == \"é💶\")~\n    .to(~K, topic: \"é💶\")~\n",
        "stream S = A.from(~K, topic: \"é💶\")\n    .select(é: \"💶\")\n    .partition_by(~é)\n",
        "stream S = A\n   ~.window(5m) /* é💶 */\n    .aggregate(é: count(), n: \"💶\")~\n",
        "pattern P = A as é -> B where s == \"é💶\"~\n",
    ];
    for program in REFUSED.iter().chain(&others) {
        let source = program.replace('~', NO_BREAK_SPACE).replace('|', "");
        for (line, text) in source.lines().enumerate() {
            for column in 0..text.len() + 2 {
                get_completions(&source, Position::new(line as u32, column as u32));
            }
        }
    }

    // What is offered is for what the column is after.
    for (line, offered) in [
        ("stream S = E /* é💶 */~.", "where"),
        ("stream S = E.where(\"é💶\" == s and ", "value"),
        ("connector é = ", "kafka"),
    ] {
        let line = line.replace('~', NO_BREAK_SPACE);
        let source = format!("event E:\n    value: int\n{line}\n");
        let items = get_completions(&source, Position::new(2, line.chars().count() as u32));
        let labels: Vec<&str> = items.iter().map(|item| item.label.as_str()).collect();
        assert!(labels.contains(&offered), "{source}{labels:?}");
    }
}
