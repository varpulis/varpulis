//! The event that ends a closure, `all B until C`: read after a whole step, and before the name
//! of a type alone. A type, an alias or a field may be called `until`.

use varpulis_core::ast::{Expr, Program, Stmt, StreamOp, StreamSource, UntilClause};
use varpulis_parser::{parse, ParseError};

fn read(source: &str) -> Program {
    parse(source).unwrap_or_else(|e| panic!("{e:?}\n{source}"))
}

/// A condition, as it is read between parentheses.
fn condition(text: &str) -> Expr {
    let program = read(&format!("stream S = Z\n    .where({text})\n"));
    match &program.statements[0].node {
        Stmt::StreamDecl { ops, .. } => match &ops[0] {
            StreamOp::Where(condition) => condition.clone(),
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

/// The event that ends a step: its type, and its condition.
type End<'a> = (&'a str, Option<&'a str>);

fn until((event_type, filter): End<'_>) -> UntilClause {
    UntilClause {
        event_type: event_type.to_string(),
        filter: filter.map(condition),
    }
}

/// A step as it was read: whether it is a closure, its type, its condition, its alias, and
/// what ends it.
type Step = (
    bool,
    String,
    Option<Expr>,
    Option<String>,
    Option<Box<UntilClause>>,
);

/// The steps after the first of the sequence written in the first stream of `program`, or
/// of its first pattern.
fn steps(program: &Program) -> Vec<Step> {
    match &program.statements[0].node {
        Stmt::StreamDecl { ops, .. } => {
            let steps = ops.iter().filter_map(|op| match op {
                StreamOp::FollowedBy(step) => Some((
                    step.match_all,
                    step.event_type.clone(),
                    step.filter.clone(),
                    step.alias.clone(),
                    step.until.clone(),
                )),
                _ => None,
            });
            steps.collect()
        }
        Stmt::PatternDecl { expr, .. } => {
            let items = expr.items().into_iter().skip(1).map(|item| {
                (
                    item.kleene.is_some(),
                    item.event_type.clone(),
                    item.filter.clone(),
                    item.alias.clone(),
                    item.until.clone(),
                )
            });
            items.collect()
        }
        other => panic!("{other:?}"),
    }
}

/// A step as a test writes it: whether it is a closure, its type, its condition, its alias, and
/// what ends it.
type Written<'a> = (
    bool,
    &'a str,
    Option<&'a str>,
    Option<&'a str>,
    Option<End<'a>>,
);

fn step((all, name, filter, alias, end): Written<'_>) -> Step {
    (
        all,
        name.to_string(),
        filter.map(condition),
        alias.map(str::to_string),
        end.map(until).map(Box::new),
    )
}

/// `sequence`, the steps after an `A as a`, is read as `expected` in a stream and in a named
/// pattern.
fn reads(sequence: &str, expected: &[Written<'_>]) {
    let expected: Vec<Step> = expected.iter().map(|written| step(*written)).collect();
    for program in [
        format!("stream S = A as a -> {sequence}\n    .within(5m)\n    .emit(n: a.x)\n"),
        format!("stream S = A as a\n    -> {sequence}\n\nuntil := 1\n"),
        format!("pattern P = A as a -> {sequence} within 5m partition by k\n"),
        format!("pattern P = A as a -> {sequence} partition by k\n"),
        format!("pattern P = A as a -> {sequence}\n\nuntil := 1\n"),
    ] {
        assert_eq!(steps(&read(&program)), expected, "{program}");
    }
}

#[test]
fn a_closure_ends_at_an_event() {
    let end = Some(("C", None));
    reads("all B until C", &[(true, "B", None, None, end)]);
    reads("all B as b until C", &[(true, "B", None, Some("b"), end)]);
    reads("all strict B until C", &[(true, "B", None, None, end)]);
    reads(
        "all B where x > 1 and y < 2 as b until C where z > b.x and z < a.x -> D as d",
        &[
            (
                true,
                "B",
                Some("x > 1 and y < 2"),
                Some("b"),
                Some(("C", Some("z > b.x and z < a.x"))),
            ),
            (false, "D", None, Some("d"), None),
        ],
    );
    // On lines of their own, with comments, and the type of the closure again.
    reads(
        "all B # each one\n    where x > 1\n    until # the end\n    B where x < 1\n    -> all D until E",
        &[
            (true, "B", Some("x > 1"), None, Some(("B", Some("x < 1")))),
            (true, "D", None, None, Some(("E", None))),
        ],
    );
}

/// The checker says after what `until` can stand: the tree holds it after any step.
#[test]
fn it_is_read_after_any_step() {
    let end = Some(("C", None));
    reads("B until C", &[(false, "B", None, None, end)]);
    reads("B as b until C", &[(false, "B", None, Some("b"), end)]);
    reads("each B until C", &[(false, "B", None, None, end)]);
    reads(
        "all B.increasing(x) as b until C",
        &[(true, "B", None, Some("b"), end)],
    );
    let absence = read("pattern P = A -> NOT B until C -> D\n");
    let expected = [
        step((false, "!B", None, None, end)),
        step((false, "D", None, None, None)),
    ];
    assert_eq!(steps(&absence), expected);
    let not = read("stream S = A -> D\n    .not(B where x > 1 until C where y > 2)\n");
    let Stmt::StreamDecl { ops, .. } = &not.statements[0].node else {
        panic!();
    };
    let StreamOp::Not(clause) = &ops[1] else {
        panic!("{ops:?}");
    };
    assert_eq!(clause.filter, Some(condition("x > 1")));
    assert_eq!(clause.until, Some(Box::new(until(("C", Some("y > 2"))))));
}

/// A closure that is the source of a stream.
#[test]
fn a_source_ends_at_an_event() {
    for (written, alias, all_strict, end) in [
        ("all B until C", None, false, ("C", None)),
        ("all B as b until C", Some("b"), false, ("C", None)),
        (
            "all strict B as b until C where x > b.x",
            Some("b"),
            true,
            ("C", Some("x > b.x")),
        ),
        (
            "all B as b\n    until C where x > b.x",
            Some("b"),
            false,
            ("C", Some("x > b.x")),
        ),
    ] {
        for rest in [" -> D as d\n    .within(5m)", "\n    .where(x > 1)", ""] {
            let vpl = format!("stream S = {written}{rest}\n");
            let program = read(&vpl);
            let Stmt::StreamDecl { source, .. } = &program.statements[0].node else {
                panic!("{vpl}");
            };
            let expected = StreamSource::AllWithAlias {
                name: "B".to_string(),
                alias: alias.map(str::to_string),
                all_strict,
                until: Some(Box::new(until(end))),
            };
            assert_eq!(source, &expected, "{vpl}");
        }
    }
}

/// Every place of a program where a type, an alias or a field can stand, with one called
/// `until`.
#[test]
fn a_name_may_be_until() {
    let end = Some(("C", None));
    let of_it = Some(("until", None));
    reads("until", &[(false, "until", None, None, None)]);
    reads("all until", &[(true, "until", None, None, None)]);
    reads("until as u", &[(false, "until", None, Some("u"), None)]);
    reads("B as until", &[(false, "B", None, Some("until"), None)]);
    reads(
        "all until as until -> until",
        &[
            (true, "until", None, Some("until"), None),
            (false, "until", None, None, None),
        ],
    );
    reads(
        "until where until > 1 as u",
        &[(false, "until", Some("until > 1"), Some("u"), None)],
    );
    // The word, beside such a name.
    reads("all until until C", &[(true, "until", None, None, end)]);
    reads("all B until until", &[(true, "B", None, None, of_it)]);
    reads(
        "all until until until",
        &[(true, "until", None, None, of_it)],
    );
    reads(
        "all B as until until C",
        &[(true, "B", None, Some("until"), end)],
    );
    reads(
        "all B where until > 1 until C",
        &[(true, "B", Some("until > 1"), None, end)],
    );
    reads(
        "all B where x > until until C where x < until -> D",
        &[
            (
                true,
                "B",
                Some("x > until"),
                None,
                Some(("C", Some("x < until"))),
            ),
            (false, "D", None, None, None),
        ],
    );
    reads(
        "all until where until.until > a.until as until until until where until.until > 1",
        &[(
            true,
            "until",
            Some("until.until > a.until"),
            Some("until"),
            Some(("until", Some("until.until > 1"))),
        )],
    );
    // A closure of events that a word before a step names, and then the word.
    for word in ["each", "strict"] {
        reads(
            &format!("all {word} until C"),
            &[(true, word, None, None, end)],
        );
        reads(
            &format!("{word} until until C"),
            &[(false, "until", None, None, end)],
        );
        reads(
            &format!("{word} until as u"),
            &[(false, "until", None, Some("u"), None)],
        );
        reads(
            &format!("{word} until"),
            &[(false, "until", None, None, None)],
        );
    }
    for statement in [
        "event until:\n    until: int",
        "event B extends until:\n    x: int",
        "type until = int",
        "const until = 1",
        "stream until = B",
        "stream S = until",
        "stream S = until as until -> until as u",
        "stream S = until where until > 1 as until",
        "stream S = until\n    .where(until > 1)\n    .emit(until: until)",
        "stream S = B\n    .partition_by(until)\n    .window(5m)\n    .aggregate(until: sum(until))",
        "stream S = merge(until, B)",
        "stream S = join(until, B)\n    .on(until.k == B.k)\n    .window(5m)",
        "stream S = sequence(until: until, b: until where x > until.x)",
        "stream S = A -> B\n    .not(until)",
        "stream S = A -> B\n    .not(until where until > 1)",
        "pattern until = A -> B",
        "pattern P = until",
        "pattern P = until -> until",
        "pattern P = A -> (until or B)",
        "pattern P = A -> (B or until)",
        "pattern P = until and until",
        "pattern P = A -> NOT until -> until within 5m partition by until",
        "fn until(until: int):\n    return until",
    ] {
        read(&format!("{statement}\n\nstream T = B\n"));
    }
}

/// A closure that ends its stream, or its pattern, is followed by the next statement, with
/// `until` or with a type of that name.
#[test]
fn the_next_statement_is_not_the_end() {
    for next in [
        "stream T = B",
        "pattern Q = B",
        "connector C = file(path: \"x\")",
        "event B:\n    x: int",
        "type B = int",
        "let n = 1",
        "var n: int = 1",
        "const N = 1",
        "fn f(x: int):\n    return x",
        "config:\n    x: 1",
        "context c",
        "import \"m.vpl\"",
        "n := 1",
        "until := 1",
        "",
        "# until C",
    ] {
        for (sequence, expected) in [
            ("all until", (true, "until", None, None, None)),
            ("strict until", (false, "until", None, None, None)),
            ("B as until", (false, "B", None, Some("until"), None)),
            (
                "all B until until",
                (true, "B", None, None, Some(("until", None))),
            ),
            ("all B until C", (true, "B", None, None, Some(("C", None)))),
        ] {
            for start in ["stream S = A as a -> ", "pattern P = A -> "] {
                let program = format!("{start}{sequence}\n\n{next}\n");
                assert_eq!(steps(&read(&program)), [step(expected)], "{program}");
            }
        }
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

/// The parser refuses what no tree holds, where it stands.
#[test]
fn it_is_refused_where_it_ends_no_closure() {
    let after_one = |name| {
        (
            format!("`until C` after `{name}`, which is no closure"),
            format!(
                "`until` ends a closure: write `all {name} until C` for each `{name}` before the \
                 first `C`, or `{name} -> C` for one `{name}`, then `C`"
            ),
        )
    };
    let after_a_source = (
        "`until C` after a source that is no closure".to_string(),
        "`until` ends a closure, as in `A as a -> all B as b until C`".to_string(),
    );
    let twice = (
        "`until` is written once after a closure".to_string(),
        "remove one. To end at whichever of `C` and `D` comes first, name a stream of both, \
         `stream End = merge(C, D)`, and write `until End`"
            .to_string(),
    );
    let with_an_alias = (
        "`as c` after `until C`: that event is not in the match".to_string(),
        "remove it, and write the step to have the event: `until C -> C as c`. An alias of the \
         closure comes before `until`"
            .to_string(),
    );
    let after_a_group = (
        "`until C` after a group".to_string(),
        "write it right after the closure that it ends: `all B until C`".to_string(),
    );
    let before_a_group = (
        "`until` stands before one event, not before a group".to_string(),
        "to end at whichever of several comes first, name a stream of them, `stream End = \
         merge(C, D)`, and write `until End`"
            .to_string(),
    );
    let without = |word: &str| {
        (
            format!("`until` stands before the event that ends the closure, without `{word}`"),
            "write `until C`, with its condition after it: `until C where …`".to_string(),
        )
    };
    let in_a_call = (
        "`until` is not read in `sequence(…)`".to_string(),
        "write the steps with `->`: `A as a -> all B as b until C`".to_string(),
    );
    // `^` marks the place, and goes.
    for (marked, (message, hint)) in [
        ("stream S = A ^until C -> B", after_one("A")),
        ("stream S = A ^until C", after_one("A")),
        ("stream S = A as a ^until C -> B", after_one("A")),
        (
            "stream S = A where x > 1 as a ^until C -> B",
            after_one("A"),
        ),
        ("stream S = until ^until C -> B", after_one("until")),
        (
            "stream S = merge(A, B) ^until C -> B",
            after_a_source.clone(),
        ),
        (
            "stream S = A.from(K, topic: \"t\") ^until C",
            after_a_source,
        ),
        ("stream S = all A until C ^until D -> B", twice.clone()),
        ("stream S = A -> all B until C ^until D", twice.clone()),
        (
            "stream S = A -> B\n    .not(E until C ^until D)",
            twice.clone(),
        ),
        ("pattern P = A -> all B until C ^until D where x > 1", twice),
        ("stream S = all A until C as ^c -> B", with_an_alias.clone()),
        (
            "stream S = A -> all B until C where x > 1 as ^c",
            with_an_alias.clone(),
        ),
        (
            "pattern P = A -> all B until C as ^c",
            with_an_alias.clone(),
        ),
        (
            "pattern P = A -> all B until C where x > 1 as ^c -> D",
            with_an_alias.clone(),
        ),
        (
            "pattern P = (A -> all B) ^until C -> D",
            after_a_group.clone(),
        ),
        ("pattern P = A -> (B or D) ^until C", after_a_group),
        (
            "stream S = A -> all B until ^(C or D)",
            before_a_group.clone(),
        ),
        (
            "stream S = all A until # one of them\n    ^(C)",
            before_a_group.clone(),
        ),
        (
            "pattern P = A -> all B until^(C or D) -> E",
            before_a_group.clone(),
        ),
        // What stands between two events of a group, and not before one.
        (
            "stream S = A -> all B until C ^or D",
            before_a_group.clone(),
        ),
        (
            "stream S = A -> all B until C ^and D -> E",
            before_a_group.clone(),
        ),
        ("stream S = all A until C ^, D -> B", before_a_group),
        ("stream S = A -> all B until NOT ^C", without("NOT")),
        ("stream S = A -> all B until not ^C -> D", without("not")),
        ("stream S = all A until all ^C -> B", without("all")),
        (
            "stream S = A -> all B until # the first\n    each ^C",
            without("each"),
        ),
        ("pattern P = A -> all B until NOT ^C -> D", without("NOT")),
        ("pattern P = A -> all B until strict ^C", without("strict")),
        // A condition after the alias that it does not have.
        (
            "stream S = A -> all B until C as c ^where x > 1 -> D",
            with_an_alias.clone(),
        ),
        (
            "pattern P = A -> all B until C as c ^where x > 1 -> D",
            with_an_alias,
        ),
        (
            "stream S = sequence(a: A, b: B ^until C)",
            in_a_call.clone(),
        ),
        (
            "stream S = sequence(a: A ^until C, b: B where x > a.x.within(5m))",
            in_a_call.clone(),
        ),
        (
            "stream S = sequence(a: A, b: B where x > a.x ^until C where x > 1)",
            in_a_call,
        ),
    ] {
        let at = marked.find('^').expect("a place");
        let start = marked[..at].rsplit('\n').next().unwrap_or_default();
        let place = (1 + marked[..at].matches('\n').count(), start.len() + 1);
        let vpl = format!("{}\n", marked.replace('^', ""));
        assert_eq!(refused(&vpl), (place, message, hint), "{vpl}");
    }
}

/// A `.log()` on the line of the condition of what ends a closure, which stops where the name of
/// an operator starts one.
#[test]
fn a_log_on_the_line_of_its_condition_is_refused() {
    for start in ["stream S = all B until", "stream S = A -> all B until"] {
        let vpl = format!("{start} C where x > a.x.log()\n");
        let (_, message, _) = refused(&vpl);
        assert!(
            message.contains("the condition stops at `a.x`"),
            "{message}\n{vpl}"
        );
        read(&format!("{start} C where x > a.x\n    .log()\n"));
    }
}
