//! `each` before a step, `A -> each B`: read where a step of a sequence stands, and
//! before the name of a type alone. An event type may be called `each`.

use varpulis_core::ast::{
    FollowedByClause, Program, SasePatternItem, Stmt, StreamOp, StreamSource,
};
use varpulis_core::validate::validate;
use varpulis_parser::{parse, ParseError};

fn read(source: &str) -> Program {
    parse(source).unwrap_or_else(|e| panic!("{e:?}\n{source}"))
}

/// A step as it was read: `each` when the word stands before it, `all` when it is a
/// closure, its type (with `!` for an absence) and its alias.
type Read<'a> = (bool, bool, &'a str, Option<&'a str>);

fn step(step: &FollowedByClause) -> Read<'_> {
    (
        step.each,
        step.match_all,
        &step.event_type,
        step.alias.as_deref(),
    )
}

fn item(item: &SasePatternItem) -> Read<'_> {
    let closure = item.kleene.is_some();
    (item.each, closure, &item.event_type, item.alias.as_deref())
}

/// The `->` steps and the `.not()`s of the first stream of `program`.
fn steps(program: &Program) -> Vec<Read<'_>> {
    let first = program.statements.iter().find_map(|s| match &s.node {
        Stmt::StreamDecl { ops, .. } => Some(ops),
        _ => None,
    });
    let steps = first.expect("a stream").iter().filter_map(|op| match op {
        StreamOp::FollowedBy(clause) | StreamOp::Not(clause) => Some(step(clause)),
        _ => None,
    });
    steps.collect()
}

/// The items of the first pattern of `program`, in the order written.
fn items(program: &Program) -> Vec<Read<'_>> {
    let first = program.statements.iter().find_map(|s| match &s.node {
        Stmt::PatternDecl { expr, .. } => Some(expr),
        _ => None,
    });
    first
        .expect("a pattern")
        .items()
        .into_iter()
        .map(item)
        .collect()
}

#[test]
fn a_step_of_a_stream_has_the_word() {
    for (sequence, expected) in [
        ("each B", vec![(true, false, "B", None)]),
        ("each B as b", vec![(true, false, "B", Some("b"))]),
        (
            "each B where x > 1 as b -> C as c -> each D",
            vec![
                (true, false, "B", Some("b")),
                (false, false, "C", Some("c")),
                (true, false, "D", None),
            ],
        ),
        (
            "all B as b\n    -> each C as c",
            vec![(false, true, "B", Some("b")), (true, false, "C", Some("c"))],
        ),
        // The words that the checker refuses together are read together.
        ("each all B", vec![(true, true, "B", None)]),
        ("all each B as b", vec![(true, true, "B", Some("b"))]),
        ("each B.increasing(x)", vec![(true, true, "B", None)]),
        (
            "B\n    .not(each C where x > 1)",
            vec![(false, false, "B", None), (true, false, "C", None)],
        ),
        // It may be written with a comment, or a line, before the type.
        (
            "each # every one\n    B as b",
            vec![(true, false, "B", Some("b"))],
        ),
        ("each /* B */ C", vec![(true, false, "C", None)]),
    ] {
        let program = read(&format!(
            "stream S = A as a -> {sequence}\n    .within(5m)\n"
        ));
        assert_eq!(steps(&program), expected, "{sequence}");
    }
}

#[test]
fn a_step_of_a_named_pattern_has_the_word() {
    for (pattern, expected) in [
        (
            "A -> each B",
            vec![(false, false, "A", None), (true, false, "B", None)],
        ),
        (
            "A as a -> each B where x > a.x as b -> NOT C -> each D as d within 5m",
            vec![
                (false, false, "A", Some("a")),
                (true, false, "B", Some("b")),
                (false, false, "!C", None),
                (true, false, "D", Some("d")),
            ],
        ),
        (
            "A -> (B -> each C) or (D as d) -> each E",
            vec![
                (false, false, "A", None),
                (false, false, "B", None),
                (true, false, "C", None),
                (false, false, "D", Some("d")),
                (true, false, "E", None),
            ],
        ),
        (
            "each A -> each all B -> each NOT C -> NOT each D -> (each E and all each F)",
            vec![
                (true, false, "A", None),
                (true, true, "B", None),
                (true, false, "!C", None),
                (true, false, "!D", None),
                (true, false, "E", None),
                (true, true, "F", None),
            ],
        ),
    ] {
        let program = read(&format!("pattern P = {pattern}\n"));
        assert_eq!(items(&program), expected, "{pattern}");
    }
}

/// Every place of a program where a type can stand, with one called `each`.
#[test]
fn a_type_may_be_called_each() {
    let each = |alias| (false, false, "each", alias);
    let not = (false, false, "!each", None);
    for (sequence, expected) in [
        ("each", vec![each(None)]),
        ("each as each", vec![each(Some("each"))]),
        ("each where x > 1", vec![each(None)]),
        (
            "each where each.x > 1 as e -> each",
            vec![each(Some("e")), each(None)],
        ),
        ("each\n    -> each as e", vec![each(None), each(Some("e"))]),
        ("all each as e", vec![(false, true, "each", Some("e"))]),
        ("all each", vec![(false, true, "each", None)]),
        (
            "each.increasing(x) as e",
            vec![(false, true, "each", Some("e"))],
        ),
        (
            "B\n    .not(each)",
            vec![(false, false, "B", None), each(None)],
        ),
        (
            "B\n    .not(each where x > 1)",
            vec![(false, false, "B", None), each(None)],
        ),
        // The word, then the type.
        ("each each", vec![(true, false, "each", None)]),
        ("each each as e", vec![(true, false, "each", Some("e"))]),
        ("each each where x > 1", vec![(true, false, "each", None)]),
        ("all each each", vec![(true, true, "each", None)]),
    ] {
        for source in [
            "each",
            "each as a",
            "each where x > 1 as a",
            "all each as a",
        ] {
            let program = read(&format!(
                "event each:\n    x: int\n\nstream S = {source} -> {sequence}\n    .within(5m)\n"
            ));
            assert_eq!(steps(&program), expected, "{source} -> {sequence}");
            let Some(Stmt::StreamDecl { source: from, .. }) =
                program.statements.last().map(|s| &s.node)
            else {
                panic!("{source}");
            };
            let name = match from {
                StreamSource::Ident(name)
                | StreamSource::IdentWithAlias { name, .. }
                | StreamSource::IdentWithFilterAndAlias { name, .. }
                | StreamSource::AllWithAlias { name, .. } => name,
                other => panic!("{other:?}"),
            };
            assert_eq!(name, "each");
        }
    }
    for (pattern, expected) in [
        ("each", vec![each(None)]),
        ("each -> each", vec![each(None), each(None)]),
        ("each within 5m", vec![each(None)]),
        ("each partition by k", vec![each(None)]),
        (
            "A -> each within 5m partition by k",
            vec![(false, false, "A", None), each(None)],
        ),
        (
            "A -> each partition by k",
            vec![(false, false, "A", None), each(None)],
        ),
        (
            "A -> NOT each -> each",
            vec![(false, false, "A", None), not, each(None)],
        ),
        ("each and each", vec![each(None), each(None)]),
        (
            "A -> (each or B)",
            vec![
                (false, false, "A", None),
                each(None),
                (false, false, "B", None),
            ],
        ),
        (
            "A -> (B or each)",
            vec![
                (false, false, "A", None),
                (false, false, "B", None),
                each(None),
            ],
        ),
        (
            "A -> all each as e",
            vec![(false, false, "A", None), (false, true, "each", Some("e"))],
        ),
        (
            "A -> each where x > 1 and y > 2",
            vec![(false, false, "A", None), each(None)],
        ),
    ] {
        let program = read(&format!("pattern P = {pattern}\n"));
        assert_eq!(items(&program), expected, "{pattern}");
    }
    for stream in [
        "each",
        "each .where(x > 1)",
        "each\n    .where(each.x > 1)\n    .emit(each: each.x)",
        "each.from(C, topic: \"t\")",
        "merge(each, B)",
        "join(each, B)\n    .on(each.k == B.k)\n    .window(5m)",
        "sequence(a: each, b: each where x > a.x)",
    ] {
        read(&format!("stream S = {stream}\n"));
    }
}

/// A step that ends its stream, or its pattern, is followed by the next statement.
#[test]
fn the_next_statement_is_not_the_type() {
    for next in [
        "stream T = B",
        "stream T: B = B",
        "pattern Q = B",
        "connector C = file(path: \"x\")",
        "event B:\n    x: int",
        "event B extends A:\n    x: int",
        "type B = int",
        "type B:\n    x: int",
        "let n = 1",
        "var n: int = 1",
        "const N = 1",
        "fn f(x: int):\n    return x",
        "config:\n    x: 1",
        "config mqtt {\n    x: 1\n}",
        "context c",
        "context c (cores: [1])",
        "import \"m.vpl\"",
        "import fn f(x: int) -> int from \"m.wasm\"",
        "n := 1",
        "each := 1",
        "",
        "# each B",
    ] {
        let program = read(&format!("stream S = A as a -> each\n\n{next}\n"));
        assert_eq!(steps(&program), [(false, false, "each", None)], "{next}");
        let program = read(&format!("pattern P = A -> each\n{next}\n"));
        assert_eq!(items(&program)[1], (false, false, "each", None), "{next}");
        // And the one after a type that the word stands before.
        let program = read(&format!("stream S = A as a -> each B\n\n{next}\n"));
        assert_eq!(steps(&program), [(true, false, "B", None)], "{next}");
    }
}

/// A type may be called as what starts a statement: the word is one before it too.
#[test]
fn the_word_stands_before_a_type_called_as_another_word() {
    for name in [
        "stream",
        "pattern",
        "connector",
        "event",
        "type",
        "let",
        "var",
        "const",
        "fn",
        "context",
        "config",
        "import",
        "partition",
        "alert",
        "each_time",
    ] {
        for rest in ["", " as e", " where x > 1 as e", " -> C"] {
            let source = format!("stream S = A as a -> each {name}{rest}\n    .within(5m)\n");
            let program = read(&source);
            let alias = rest.ends_with("as e").then_some("e");
            assert_eq!(steps(&program)[0], (true, false, name, alias), "{source}");
        }
    }
}

/// The first event of a stream follows none: the parser refuses the word there, with
/// the words of the checker for a named pattern.
#[test]
fn the_word_is_refused_before_the_first_event() {
    for source in [
        "each A",
        "each A as a",
        "each A where x > 1 as a",
        "each all A",
        "all each A as a",
    ] {
        for rest in [" -> B as b\n    .within(5m)", "\n    .where(x > 1)", ""] {
            let vpl = format!("event A:\n    x: int\n\nstream S = {source}{rest}\n");
            let Err(ParseError::Located {
                line,
                column,
                message,
                hint,
                ..
            }) = parse(&vpl)
            else {
                panic!("{vpl}");
            };
            assert_eq!((line, column), (4, 12), "{vpl}");
            assert_eq!(
                message,
                "`each` before the first event: every one starts a match already"
            );
            let hint = hint.expect("a hint");
            assert!(
                hint.starts_with("remove it, or write it before a step"),
                "{hint}"
            );
        }
    }
    let vpl = "pattern P = each A -> B within 5m\n";
    let result = validate(vpl, &read(vpl));
    let refused = result.diagnostics.iter().find(|d| d.code == Some("E095"));
    let refused = refused.expect("refused");
    assert_eq!(
        refused.message,
        "`each` before the first event: every one starts a match already"
    );
}

/// The word goes before one event, once: the parser refuses it before a group, before an
/// absence among the steps of a stream, and a second time. It says so where the word
/// stands, and what to write.
#[test]
fn the_word_is_refused_before_what_is_not_one_event() {
    let group = (
        "`each` stands before one event, not before a group",
        "write it before an event: `A -> each B -> C` for a sequence, and one pattern for each \
         event of an `or`, `A -> each B` and `A -> each C`",
    );
    let twice = (
        "`each` is written once before a step",
        "remove one: in `A -> each B`, every B that follows continues the match",
    );
    let first = (
        "`each` before the first event: every one starts a match already",
        "remove it, or write it before a step that follows another: in `A -> each B`, every B \
         that follows continues the match",
    );
    let absence = (
        "`each` on `NOT B`",
        "remove `each`: `.not(B)` after the steps watches the whole match, and a named pattern \
         watches one gap (`pattern P = A -> NOT B -> C`)",
    );
    let sequence = (
        "`each` is not read in `sequence(…)`",
        "write the steps with `->`: `A as a -> each B as b`",
    );
    // `^` marks the place, and goes.
    let (stream, pattern) = ("stream S = A as a -> ", "pattern P = A -> ");
    let both = [
        ("^each (B or C)", group),
        ("^each (B -> C)", group),
        ("^each (B -> C) -> D", group),
        ("^each (B and C)", group),
        ("^each(B)", group),
        ("^each # every one\n    (B or C)", group),
        ("^each /* ( */ (B or C)", group),
        ("^each each (B or C)", group),
        ("^each all (B or C)", group),
        ("all ^each (B or C)", group),
        ("D -> all E as e -> ^each (B or C)", group),
        ("D where x > 1 as d -> ^each (B or C)", group),
        ("each ^each B", twice),
        ("each ^each B as b -> C", twice),
        ("each ^each each B", twice),
        ("each ^each each each each B", twice),
        ("each all ^each B", twice),
        ("all each ^each B", twice),
        ("each\n    ^each B", twice),
        ("each ^each each", twice),
        ("each B -> each ^each C", twice),
    ];
    let both = both.iter().flat_map(|&(steps, says)| {
        [stream, pattern].map(|start| (format!("{start}{steps}"), says))
    });
    let one = [
        (stream, "^each NOT B -> C", absence),
        (stream, "NOT ^each B -> C", absence),
        (stream, "C -> ^each all NOT B", absence),
        (stream, "C\n    .not(^each (B or C))", group),
        (stream, "C\n    .not(each ^each B)", twice),
        (pattern, "each NOT ^each B -> C", twice),
        (pattern, "NOT ^each (B or C) -> D", group),
        (pattern, "(^each (B or C)) -> D", group),
        (pattern, "(D -> ^each (B or C)) or E", group),
        (pattern, "D or ^each (B or C)", group),
        (pattern, "D and ^each (B or C)", group),
        (pattern, "(D or each ^each B)", twice),
        ("stream S = ", "^each (A or B)", first),
        ("stream S = ", "^each each A as a -> B", first),
        ("stream S = ", "all ^each (A or B) as a -> B", first),
        ("pattern P = ", "^each (A or B) -> C", first),
        ("pattern P = ", "(^each (A or B)) -> C", first),
        ("pattern P = ", "each ^each A -> B", twice),
        ("stream S = sequence(a: A, b: ", "^each B)", sequence),
        (
            "stream S = sequence(a: A, b: ",
            "^each B where x > a.x, c: C)",
            sequence,
        ),
        (
            "stream S = sequence(a: A where f(x) > 1, b: ",
            "^each B)",
            sequence,
        ),
        ("stream S = sequence(a: A, b: ", "^each all B)", sequence),
        ("stream S = sequence(a: A, b: all ", "^each B)", sequence),
        ("stream S = sequence(a: A, b: ", "^each NOT B)", sequence),
        ("stream S = sequence(a: A, b: ", "^each (B or C))", sequence),
        ("stream S = sequence(a: A, b: ", "^each each)", sequence),
        ("stream S = sequence(a: ", "^each A, b: B)", first),
        ("stream S = sequence(a: ", "^each (A or B), b: C)", first),
    ];
    let one = one.map(|(start, steps, says)| (format!("{start}{steps}"), says));
    for (marked, (message, hint)) in both.chain(one) {
        let at = marked.find('^').expect("a place");
        let vpl = format!("event A:\n    x: int\n\n{}\n", marked.replace('^', ""));
        let Err(ParseError::Located {
            line,
            column,
            message: said,
            hint: write,
            ..
        }) = parse(&vpl)
        else {
            panic!("{vpl}");
        };
        let (above, start) = marked[..at]
            .rsplit_once('\n')
            .unwrap_or(("", &marked[..at]));
        let lines = above.matches('\n').count() + usize::from(at > start.len());
        assert_eq!((line, column), (4 + lines, start.len() + 1), "{vpl}{said}");
        assert_eq!(
            (said.as_str(), write.as_deref()),
            (message, Some(hint)),
            "{vpl}"
        );
    }
}

/// Where the grammar stops for something else than the word, or for a type that has its
/// name, it says what it expected.
#[test]
fn another_mistake_is_not_the_word_s() {
    for vpl in [
        "stream S = A as a -> (B or C)\n",
        "stream S = A as a -> NOT B -> C\n",
        "stream S = A as a -> all (B or C)\n",
        "stream S = A as a -> each B (C)\n",
        "stream S = A as a -> each B -> (C or D)\n",
        "stream S = A as a -> each B -> NOT C -> D\n",
        "pattern P = A -> each B -> all (C or D)\n",
        "pattern P = A -> each B)\n",
        "event each (x: int)\n",
        "stream S = each )\n",
        "stream S = A as a -> each )\n",
        "stream S = A as a -> NOT each )\n",
        "pattern P = A -> (B or each -> )\n",
        "stream S = merge(A, B) each (C)\n",
        "stream S = sequence(a: each b: B)\n",
        "stream S = sequence(a: A, b: each as e)\n",
        "stream S = sequence(a: A, b: B each C)\n",
        "stream S = merge(a: each B)\n",
    ] {
        let Err(ParseError::Located { message, .. }) = parse(vpl) else {
            panic!("{vpl}");
        };
        assert!(!message.contains("`each`"), "{vpl}{message}");
    }
}

/// A program is printed, and read back, with the word where it stands, and without a
/// mention of it where it does not.
#[test]
fn a_tree_keeps_the_word() {
    let program = read("stream S = A as a -> each B as b -> C as c\n    .within(5m)\n");
    let written = serde_json::to_value(&program).expect("a tree");
    assert_eq!(written.to_string().matches("\"each\":true").count(), 1);
    assert_eq!(written.to_string().matches("\"each\"").count(), 1);
    let back: Program = serde_json::from_value(written).expect("a tree");
    assert_eq!(back, program);
}
