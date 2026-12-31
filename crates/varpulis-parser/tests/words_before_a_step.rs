//! The words before a step, `A -> each B` and `A -> strict B`: read where a step of a
//! sequence stands, and before the name of a type alone. An event type may be called `each`
//! or `strict`.

use varpulis_core::ast::{
    FollowedByClause, Program, SasePatternItem, Stmt, StreamOp, StreamSource,
};
use varpulis_core::validate::validate;
use varpulis_parser::{parse, ParseError};

/// The words: what a test writes with `each` is read with the other as well.
const WORDS: [&str; 2] = ["each", "strict"];

fn read(source: &str) -> Program {
    parse(source).unwrap_or_else(|e| panic!("{e:?}\n{source}"))
}

/// A step as it was read: whether a word stands before it, `all` when it is a
/// closure, its type (with `!` for an absence) and its alias.
type Read<'a> = (bool, bool, &'a str, Option<&'a str>);

/// Whether a step has `word`, `strict` on either side of its `all`, and the other one with it
/// never.
fn has(word: &str, each: bool, (strict, all_strict): (bool, bool)) -> bool {
    let strict = strict || all_strict;
    let (it, other) = match word {
        "each" => (each, strict),
        _ => (strict, each),
    };
    assert!(!other, "a step has the other word than `{word}`");
    it
}

fn step<'a>(word: &str, step: &'a FollowedByClause) -> Read<'a> {
    (
        has(word, step.each, (step.strict, step.all_strict)),
        step.match_all,
        &step.event_type,
        step.alias.as_deref(),
    )
}

fn item<'a>(word: &str, item: &'a SasePatternItem) -> Read<'a> {
    (
        has(word, item.each, (item.strict, item.all_strict)),
        item.kleene.is_some(),
        &item.event_type,
        item.alias.as_deref(),
    )
}

/// The `->` steps and the `.not()`s of the first stream of `program`, written with `word`.
fn steps<'a>(word: &str, program: &'a Program) -> Vec<Read<'a>> {
    let first = program.statements.iter().find_map(|s| match &s.node {
        Stmt::StreamDecl { ops, .. } => Some(ops),
        _ => None,
    });
    let steps = first.expect("a stream").iter().filter_map(|op| match op {
        StreamOp::FollowedBy(clause) | StreamOp::Not(clause) => Some(step(word, clause)),
        _ => None,
    });
    steps.collect()
}

/// The items of the first pattern of `program`, written with `word`, in the order written.
fn items<'a>(word: &str, program: &'a Program) -> Vec<Read<'a>> {
    let first = program.statements.iter().find_map(|s| match &s.node {
        Stmt::PatternDecl { expr, .. } => Some(expr),
        _ => None,
    });
    first
        .expect("a pattern")
        .items()
        .into_iter()
        .map(|read| item(word, read))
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
        for word in WORDS {
            let sequence = sequence.replace("each", word);
            let program = read(&format!(
                "stream S = A as a -> {sequence}\n    .within(5m)\n"
            ));
            assert_eq!(steps(word, &program), expected, "{sequence}");
        }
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
        for word in WORDS {
            let pattern = pattern.replace("each", word);
            let program = read(&format!("pattern P = {pattern}\n"));
            assert_eq!(items(word, &program), expected, "{pattern}");
        }
    }
}

/// Every place of a program where a type can stand, with one called as a word.
#[test]
fn a_type_may_be_called_as_a_word() {
    for word in WORDS {
        a_type_may_be_called(word);
    }
}

/// [`a_type_may_be_called_as_a_word`], `word`: the programs have it in the place of `each`.
fn a_type_may_be_called(word: &str) {
    let each = |alias| (false, false, word, alias);
    let absence = format!("!{word}");
    let not = (false, false, absence.as_str(), None);
    let written = |text: &str| text.replace("each", word);
    for (sequence, expected) in [
        ("each", vec![each(None)]),
        ("each as each", vec![each(Some(word))]),
        ("each where x > 1", vec![each(None)]),
        (
            "each where each.x > 1 as e -> each",
            vec![each(Some("e")), each(None)],
        ),
        ("each\n    -> each as e", vec![each(None), each(Some("e"))]),
        ("all each as e", vec![(false, true, word, Some("e"))]),
        ("all each", vec![(false, true, word, None)]),
        (
            "each.increasing(x) as e",
            vec![(false, true, word, Some("e"))],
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
        ("each each", vec![(true, false, word, None)]),
        ("each each as e", vec![(true, false, word, Some("e"))]),
        ("each each where x > 1", vec![(true, false, word, None)]),
        ("all each each", vec![(true, true, word, None)]),
    ] {
        for source in [
            "each",
            "each as a",
            "each where x > 1 as a",
            "all each as a",
        ] {
            let program = read(&written(&format!(
                "event each:\n    x: int\n\nstream S = {source} -> {sequence}\n    .within(5m)\n"
            )));
            assert_eq!(steps(word, &program), expected, "{source} -> {sequence}");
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
            assert_eq!(name, word);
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
            vec![(false, false, "A", None), (false, true, word, Some("e"))],
        ),
        (
            "A -> each where x > 1 and y > 2",
            vec![(false, false, "A", None), each(None)],
        ),
    ] {
        let program = read(&written(&format!("pattern P = {pattern}\n")));
        assert_eq!(items(word, &program), expected, "{pattern}");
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
        read(&written(&format!("stream S = {stream}\n")));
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
        for word in WORDS {
            let next = next.replace("each", word);
            let program = read(&format!("stream S = A as a -> {word}\n\n{next}\n"));
            assert_eq!(
                steps(word, &program),
                [(false, false, word, None)],
                "{next}"
            );
            let program = read(&format!("pattern P = A -> {word}\n{next}\n"));
            assert_eq!(
                items(word, &program)[1],
                (false, false, word, None),
                "{next}"
            );
            // And the one after a type that the word stands before.
            let program = read(&format!("stream S = A as a -> {word} B\n\n{next}\n"));
            assert_eq!(steps(word, &program), [(true, false, "B", None)], "{next}");
        }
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
        "strictly",
        "each",
        "strict",
    ] {
        for word in WORDS {
            for rest in ["", " as e", " where x > 1 as e", " -> C"] {
                let source = format!("stream S = A as a -> {word} {name}{rest}\n    .within(5m)\n");
                let program = read(&source);
                let alias = rest.ends_with("as e").then_some("e");
                let expected = (true, false, name, alias);
                assert_eq!(steps(word, &program)[0], expected, "{source}");
            }
        }
    }
}

/// The words of a step: `each`, `strict` before it, `all`, and `strict` after that one.
type Words = (bool, bool, bool, bool);

/// The words of a step written `written`, among those of a stream and in a named pattern.
fn words(written: &str) -> [Words; 2] {
    let stream = read(&format!(
        "stream S = A as a -> {written}\n    .within(5m)\n"
    ));
    let pattern = read(&format!("pattern P = A -> {written} within 5m\n"));
    let Stmt::StreamDecl { ops, .. } = &stream.statements[0].node else {
        panic!("{written}");
    };
    let StreamOp::FollowedBy(step) = &ops[0] else {
        panic!("{written}");
    };
    let Stmt::PatternDecl { expr, .. } = &pattern.statements[0].node else {
        panic!("{written}");
    };
    let item = expr.items()[1];
    [
        (step.each, step.strict, step.match_all, step.all_strict),
        (
            item.each,
            item.strict,
            item.kleene.is_some(),
            item.all_strict,
        ),
    ]
}

/// The two words are read before one step, in both orders: the checker refuses them together.
#[test]
fn both_words_are_read_before_a_step() {
    for (written, expected) in [
        ("each strict B", (true, true, false, false)),
        ("strict each B", (true, true, false, false)),
        ("each strict all B", (true, true, true, false)),
        ("each all strict B", (true, false, true, true)),
        ("strict all each B", (true, true, true, false)),
        ("strict all each strict B", (true, true, true, true)),
    ] {
        assert_eq!(words(written), [expected; 2], "{written}");
    }
}

/// Before `all`, `strict` is said of the first event of the closure, and after it of those
/// past that one: it is read where it stands. The type can have its name.
#[test]
fn strict_is_read_on_either_side_of_all() {
    for (written, strict, all, all_strict) in [
        ("strict B as b", true, false, false),
        ("all B as b", false, true, false),
        ("strict all B as b", true, true, false),
        ("all strict B as b", false, true, true),
        ("strict all strict B as b", true, true, true),
        (
            "strict\n    all # one after the other\n    strict B where x > 1 as b",
            true,
            true,
            true,
        ),
        ("strict B.increasing(x)", true, true, false),
        ("all strict B.increasing(x)", false, true, true),
        ("strict strict", true, false, false),
        ("all strict", false, true, false),
        ("all strict as e", false, true, false),
        ("all strict strict", false, true, true),
        ("strict all strict", true, true, false),
        ("strict all strict where x > 1", true, true, false),
        ("strict all strict strict as e", true, true, true),
    ] {
        let expected = (false, strict, all, all_strict);
        assert_eq!(words(written), [expected; 2], "{written}");
    }
}

/// A closure that is the source of a stream has `strict` after its `all`.
#[test]
fn a_source_has_strict_after_all() {
    for (written, name, alias, all_strict) in [
        ("all B", "B", None, false),
        ("all strict B", "B", None, true),
        ("all strict B as b", "B", Some("b"), true),
        ("all strict", "strict", None, false),
        ("all strict as s", "strict", Some("s"), false),
        ("all strict strict as s", "strict", Some("s"), true),
    ] {
        for rest in [" -> C as c\n    .within(5m)", ""] {
            let vpl = format!("stream S = {written}{rest}\n");
            let program = read(&vpl);
            let Stmt::StreamDecl { source, .. } = &program.statements[0].node else {
                panic!("{vpl}");
            };
            let expected = StreamSource::AllWithAlias {
                name: name.to_string(),
                alias: alias.map(str::to_string),
                all_strict,
                until: None,
            };
            assert_eq!(source, &expected, "{vpl}");
        }
    }
}

/// Why a word is refused, and what to write.
type Said = (&'static str, &'static str);

/// What is said of a word, by where it stands.
struct Says {
    /// Before the first event.
    first: Said,
    /// Before a group of steps.
    group: Said,
    /// A second time before a step.
    twice: Said,
    /// Before `NOT B`, among the steps of a stream.
    absence: Said,
    /// Among the steps of `sequence(…)`.
    sequence: Said,
}

const EACH: Says = Says {
    first: (
        "`each` before the first event: every one starts a match already",
        "remove it, or write it before a step that follows another: in `A -> each B`, every B \
         that follows continues the match",
    ),
    group: (
        "`each` stands before one event, not before a group",
        "write it before an event: `A -> each B -> C` for a sequence, and one pattern for each \
         event of an `or`, `A -> each B` and `A -> each C`",
    ),
    twice: (
        "`each` is written once before a step",
        "remove one: in `A -> each B`, every B that follows continues the match",
    ),
    absence: (
        "`each` on `NOT B`",
        "remove `each`: `.not(B)` after the steps watches the whole match, and a named pattern \
         watches one gap (`pattern P = A -> NOT B -> C`)",
    ),
    sequence: (
        "`each` is not read in `sequence(…)`",
        "write the steps with `->`: `A as a -> each B as b`",
    ),
};

const STRICT: Says = Says {
    first: (
        "`strict` before the first event, which comes after none",
        "remove it, or write it before a step that follows another: in `A -> strict B`, the event \
         right after A is a B, or the match is over",
    ),
    group: (
        "`strict` stands before one event, not before a group",
        "write it before an event: `A -> strict B -> C` for a sequence, and one pattern for each \
         event of an `or`, `A -> NOT C -> strict B` and `A -> NOT B -> strict C`",
    ),
    twice: (
        "`strict` is written once before a step",
        "remove one: in `A -> strict B`, the event right after A is a B, or the match is over",
    ),
    absence: (
        "`strict` on `NOT B`",
        "remove `strict`: `.not(B)` after the steps watches the whole match, and a named pattern \
         watches one gap (`pattern P = A -> NOT B -> C`)",
    ),
    sequence: (
        "`strict` is not read in `sequence(…)`",
        "write the steps with `->`: `A as a -> strict B as b`",
    ),
};

/// Each word, with what is said of it.
const SAID: [(&str, Says); 2] = [("each", EACH), ("strict", STRICT)];

/// The first event of a stream follows none: the parser refuses the word there, with
/// the words of the checker for a named pattern. `strict` can be meant for the events of a
/// closure, which it is said of after `all`.
#[test]
fn the_word_is_refused_before_the_first_event() {
    let closure = (
        STRICT.first.0,
        "remove it, or write it after `all`: in `all strict B`, each B past the first comes \
         right after the one before it",
    );
    for (source, (why, write)) in [
        ("each A", EACH.first),
        ("each A as a", EACH.first),
        ("each A where x > 1 as a", EACH.first),
        ("each all A", EACH.first),
        ("all each A as a", EACH.first),
        ("all strict each A as a", EACH.first),
        ("strict A", STRICT.first),
        ("strict A as a", STRICT.first),
        ("strict A where x > 1 as a", STRICT.first),
        ("strict all A", closure),
        ("strict all strict A as a", closure),
    ] {
        for rest in [" -> B as b\n    .within(5m)", "\n    .where(x > 1)", ""] {
            let vpl = format!("event A:\n    x: int\n\nstream S = {source}{rest}\n");
            assert_eq!(refused(&vpl), ((4, 12), why.into(), write.into()), "{vpl}");
        }
    }
    for (first, (why, write)) in [
        ("each A", EACH.first),
        ("strict A", STRICT.first),
        ("strict all A", closure),
        ("strict all strict A", closure),
    ] {
        let vpl = format!("pattern P = {first} -> B within 5m\n");
        let result = validate(&vpl, &read(&vpl));
        let said = result.diagnostics.iter();
        let said: Vec<_> = said.filter(|d| d.code == Some("E095")).collect();
        let [refused] = said[..] else {
            panic!("{vpl}{said:?}");
        };
        assert_eq!(refused.message, why);
        assert_eq!(refused.hint.as_deref(), Some(write));
    }
}

/// Where the parser refuses `vpl`, why and what it says to write.
fn refused(vpl: &str) -> ((usize, usize), String, String) {
    match parse(vpl) {
        Err(ParseError::Located {
            line,
            column,
            message,
            hint,
            ..
        }) => ((line, column), message, hint.unwrap_or_default()),
        other => panic!("{other:?}\n{vpl}"),
    }
}

/// The word goes before one event, once: the parser refuses it before a group, before an
/// absence among the steps of a stream, and a second time. It says so where the word
/// stands, and what to write.
#[test]
fn the_word_is_refused_before_what_is_not_one_event() {
    for (word, says) in SAID {
        let Says {
            first,
            group,
            twice,
            absence,
            sequence,
        } = says;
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
            ("stream S = sequence(a: ", "^each all A, b: B)", first),
            ("stream S = sequence(a: ", "^each (A or B), b: C)", first),
        ];
        let one = one.map(|(start, steps, says)| (format!("{start}{steps}"), says));
        for (marked, (message, hint)) in both.chain(one) {
            let marked = marked.replace("each", word);
            let at = marked.find('^').expect("a place");
            let vpl = format!("event A:\n    x: int\n\n{}\n", marked.replace('^', ""));
            let (above, start) = marked[..at]
                .rsplit_once('\n')
                .unwrap_or(("", &marked[..at]));
            let lines = above.matches('\n').count() + usize::from(at > start.len());
            let place = (4 + lines, start.len() + 1);
            let expected = (place, message.into(), hint.into());
            assert_eq!(refused(&vpl), expected, "{vpl}");
        }
    }
}

/// On both sides of `all`, `each` is written twice, and `strict` is not. After it, `strict`
/// says nothing of what comes before, and the first step may have it.
#[test]
fn a_word_after_all_is_refused_for_what_it_says_there() {
    let sequence = "stream S = sequence(a: ";
    for (marked, (message, hint)) in [
        ("stream S = A as a -> each all ^each B", EACH.twice),
        ("pattern P = A -> each all ^each B", EACH.twice),
        (
            "stream S = A as a -> strict all strict ^strict B",
            STRICT.twice,
        ),
        ("pattern P = A -> strict ^strict all strict B", STRICT.twice),
        ("stream S = all strict ^strict A as a -> B", STRICT.twice),
        ("stream S = all ^each (A or B) as a -> B", EACH.first),
        ("stream S = all ^strict (A or B) as a -> B", STRICT.group),
        ("pattern P = all ^strict (A or B) -> C", STRICT.group),
        ("stream S = ^strict all (A or B) as a -> B", STRICT.first),
        (&format!("{sequence}all ^each A, b: B)"), EACH.first),
        (&format!("{sequence}all ^strict A, b: B)"), STRICT.sequence),
    ] {
        let place = (1, marked.find('^').expect("a place") + 1);
        let vpl = format!("{}\n", marked.replace('^', ""));
        let expected = (place, message.into(), hint.into());
        assert_eq!(refused(&vpl), expected, "{vpl}");
    }
}

/// Of the two words, the parser speaks of the first one that is there.
#[test]
fn the_first_of_two_words_is_refused() {
    let sequence = "stream S = sequence(a: A, b: ";
    for (marked, (message, hint)) in [
        ("stream S = ^each strict A -> B", EACH.first),
        ("stream S = ^strict each A as a -> B", STRICT.first),
        ("stream S = A as a -> ^each strict (B or C)", EACH.group),
        ("pattern P = A -> ^strict each (B or C)", STRICT.group),
        ("pattern P = A -> each strict ^each B", EACH.twice),
        ("stream S = A as a -> strict each ^strict B", STRICT.twice),
        ("stream S = A as a -> ^strict each NOT B", STRICT.absence),
        (&format!("{sequence}^each strict B)"), EACH.sequence),
        // The second is the type.
        (&format!("{sequence}^strict each)"), STRICT.sequence),
    ] {
        let place = (1, marked.find('^').expect("a place") + 1);
        let vpl = format!("{}\n", marked.replace('^', ""));
        let expected = (place, message.into(), hint.into());
        assert_eq!(refused(&vpl), expected, "{vpl}");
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
        for word in WORDS {
            let vpl = vpl.replace("each", word);
            let Err(ParseError::Located { message, .. }) = parse(&vpl) else {
                panic!("{vpl}");
            };
            assert!(!message.contains(&format!("`{word}`")), "{vpl}{message}");
        }
    }
}

/// A program is printed, and read back, with the word where it stands, and without a
/// mention of it where it does not.
#[test]
fn a_tree_keeps_the_word() {
    for word in WORDS {
        let program = read(&format!(
            "stream S = A as a -> {word} B as b -> C as c\n    .within(5m)\n"
        ));
        let written = serde_json::to_value(&program).expect("a tree");
        let said = |text: &str| written.to_string().matches(text).count();
        assert_eq!(said(&format!("\"{word}\":true")), 1);
        assert_eq!(said("\"each\"") + said("\"strict\""), 1);
        let back: Program = serde_json::from_value(written.clone()).expect("a tree");
        assert_eq!(back, program);
    }
    // Three closures, each after its own words.
    let program = read(
        "stream S = all strict A as a -> strict all B as b -> all strict C as c\n    \
         .within(5m)\n",
    );
    let written = serde_json::to_value(&program).expect("a tree");
    let said = |text: &str| written.to_string().matches(text).count();
    assert_eq!((said("\"strict\":true"), said("\"strict\"")), (1, 1));
    assert_eq!(
        (said("\"all_strict\":true"), said("\"all_strict\"")),
        (2, 2)
    );
    let back: Program = serde_json::from_value(written.clone()).expect("a tree");
    assert_eq!(back, program);
}
