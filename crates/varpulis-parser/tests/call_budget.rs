//! A parse that runs out of pest's call budget stops with an error, and what
//! a construct costs is counted in the same rule calls.
//!
//! The call budget is what stops the parser thread. Alone in its binary:
//! pest's limit is process-wide.

mod deep;

use std::num::NonZeroUsize;
use std::sync::{Mutex, Once, PoisonError};

use deep::constructs;
use varpulis_parser::parse;

/// One test at a time sets the limit.
static LIMIT: Mutex<()> = Mutex::new(());

/// What `with` gives while the process takes at most `calls` rule calls a
/// parse.
fn limited<T>(calls: usize, with: impl FnOnce() -> T) -> T {
    // The first parse of the process sets its budget: this is one, or comes
    // after it.
    static FIRST: Once = Once::new();
    FIRST.call_once(|| assert!(parse("").is_ok()));
    pest::set_call_limit(NonZeroUsize::new(calls));
    let result = with();
    pest::set_call_limit(None);
    result
}

#[test]
fn a_parse_out_of_budget_stops_with_an_error() {
    let _one = LIMIT.lock().unwrap_or_else(PoisonError::into_inner);
    let source = "let v = [1, 2, 3]\n".repeat(100);
    assert!(parse(&source).is_ok());
    // The first parse set the budget; a smaller one stands for a parse that
    // would run away.
    let error = limited(1_000, || parse(&source)).expect_err("the budget is too small for it");
    let said = error.to_string();
    assert!(said.contains("the parser gave up after "), "{said}");
    // What to do about it.
    let hint = error.hint().unwrap_or_default();
    assert!(hint.contains("split this one into several"), "{hint}");
    assert!(parse(&source).is_ok());
    // It is at no place of the text: a line refused before the parse is said.
    let misplaced = format!("{source}fn f() -> int:\n    let a = 1\n  return a\n");
    let error = limited(1_000, || parse(&misplaced)).expect_err("a line is in no block");
    assert_eq!(
        error.to_string(),
        parse(&misplaced).unwrap_err().to_string()
    );
    assert!(
        error.to_string().starts_with("Line 103, column 3: "),
        "{error}"
    );
}

/// Many open brackets, many `if`s and a deep tree are refused by a scan of the
/// text that comes before pest: they cost no rule call, whatever their size.
#[test]
fn what_the_scan_before_pest_refuses_costs_no_rule_call() {
    let _one = LIMIT.lock().unwrap_or_else(PoisonError::into_inner);
    let mut refused: Vec<(&str, String, &str)> = vec![
        // Found by the fuzzer.
        (
            "16 brackets",
            "ile&ifr0wt&0&it0wt&0%wt&tresa-we[mresa-we[m[rgKeream/w[K[d[Zjjjj[tream   .et   .et(eim[rgKeream/w[K[d[Zjjjj[tream   .et   .et(eim[i&i0wt&0%wt&ifr0wt&tjwhile&ifr0wt&1&it0fr0w&0%wt&i0wt&0%wt&ifr0wt&tjwhile&ifr0wt&1&it0wt&0%wt&ifr0w&v(stuyl andA\0ju"
                .to_string(),
            "Nesting depth",
        ),
        (
            "19 brackets around `if`",
            "( ifg\n[ifg\n[if( ifq\n[ifg\n[if( ifg\n[ifg\n[ifg\n[\n[ifg\n[if( ifq\n[ifg\n[if( ifg\n[ifg\n[ifg\n[igfigfg u"
                .to_string(),
            "Nesting depth",
        ),
        (
            "22 brackets around `if`",
            "conr(ififg\n(2 [ifgr(ififg\n(2 [ifga(ififg\n(2[ ifg\n [ifgr(ififg\n(2 [ifga(ififg\n(2[ ifg\nsa(ififg\n(2[ sa(ififg\n(2[ ifg\ns"
                .to_string(),
            "Nesting depth",
        ),
        (
            "28 brackets",
            "c2222222s[s[22s[U2s[U6[U6[22222222s[s[22s[U2s[U6[U6[222*2222s[U6[U6[222*2222s[22s[U6[U6[22*2222s[U6[U6[222*2222s[22s[U6[U6[222*26[U6[222*2"
                .to_string(),
            "Nesting depth",
        ),
        ("30 brackets", format!("stream x{}", "[".repeat(30)), "Nesting depth"),
        (
            "1000 `if`",
            format!("stream S = E\n    .where({}1)\n", "if ".repeat(1000)),
            "Conditional nesting",
        ),
    ];
    for n in [1_000, 100_000] {
        let deep = constructs(n).into_iter();
        refused.extend(deep.map(|(name, source, _)| (name, source, "nesting exceeds")));
    }
    for (name, source, words) in refused {
        let error = limited(1, || parse(&source)).expect_err(name).to_string();
        assert!(error.contains(words), "{name}: {error}");
    }
}

/// The fewest rule calls that give the answer for `source`.
fn calls(source: &str) -> usize {
    let answered = |calls: usize| match limited(calls, || parse(source)) {
        Ok(_) => true,
        Err(error) => !error.to_string().contains("gave up after"),
    };
    let (mut short, mut enough) = (0, 1 << 10);
    while !answered(enough) {
        assert!(enough < 1 << 20, "{source}");
        (short, enough) = (enough, 2 * enough);
    }
    while enough - short > 1 {
        let middle = usize::midpoint(short, enough);
        if answered(middle) {
            enough = middle;
        } else {
            short = middle;
        }
    }
    enough
}

/// A name that starts with a keyword is read once: one alternative more in a
/// filter costs the same number of calls, the third as the thirtieth. (The
/// second costs one more: it is the first of the grammar's repetition.)
#[test]
fn long_filters_on_keyword_like_names_parse_fast() {
    let _one = LIMIT.lock().unwrap_or_else(PoisonError::into_inner);
    for field in [
        "ifName",
        "ifIndex",
        "ifInOctets",
        "order_id",
        "inbound",
        "isUp",
    ] {
        let filter = |n: usize| {
            let alternatives = vec![format!("{field} == \"v\""); n].join(" or ");
            format!(
                "event Port:\n    {field}: str\n\nstream S = Port\n    .where({alternatives})\n    .emit(v: {field})\n"
            )
        };
        let [two, three, most, all] = [2, 3, 29, 30].map(|n| calls(&filter(n)));
        assert_eq!(
            all - most,
            three - two,
            "{field}: {two}, {three}, {most}, {all}"
        );
        let long = parse(&filter(30));
        assert!(long.is_ok(), "{field}: {:?}", long.err());
    }
}

/// Check that one level more of `open` ... `close` around `inner` costs no
/// more calls at a depth than at the one before: each level is read once.
fn a_level_costs_the_same(before: &str, open: &str, inner: &str, close: &str, after: &str) {
    // Ten brackets may be open at once, those of `inner` and of `close` too.
    let deepest = 8 / open.matches(['<', '[', '{', '(']).count();
    let costs: Vec<usize> = (1..=deepest)
        .map(|n| {
            let (open, close) = (open.repeat(n), close.repeat(n));
            calls(&format!("{before}{open}{inner}{close}{after}"))
        })
        .collect();
    let levels: Vec<usize> = costs.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(
        levels.windows(2).all(|w| w[1] <= w[0]),
        "{before}{open}{inner}{close}: {costs:?}"
    );
}

/// Whether the type is one or fails at its innermost level.
#[test]
fn a_level_of_a_type_costs_the_same_at_any_depth() {
    let _one = LIMIT.lock().unwrap_or_else(PoisonError::into_inner);
    for (open, inner, close) in [
        ("Stream<", "int", ">"),
        ("Stream<", "int?", ">"),
        ("[", "Trade?", "]"),
        ("{str: ", "int", "}"),
        ("(int, ", "str?", ")"),
        ("[", "int", "]?"),
        ("{str: ", "[int]?", "}?"),
        // Refused: no type, or a second `?`.
        ("Stream<", "1", ">"),
        ("[", "1", "]?"),
        ("{str: ", "1", "}"),
        ("Stream<[", "int??", "]>"),
    ] {
        a_level_costs_the_same("event E:\n    f: ", open, inner, close, "?\n");
        a_level_costs_the_same("let x: ", open, inner, close, " = null\n");
    }
}

/// Whether the condition is one or fails at its innermost level, and whether a
/// name after a dot is a method's or an operator's.
#[test]
fn a_level_of_a_steps_condition_costs_the_same_at_any_depth() {
    let _one = LIMIT.lock().unwrap_or_else(PoisonError::into_inner);
    for (open, inner, close) in [
        ("(", "x", ")"),
        ("(", "x", " > 1)"),
        ("(", "s", ".lower())"),
        ("(", "a", ".where)"),
        ("(", "a", ".where(1))"),
        ("f(", "x", ")"),
        // No condition.
        ("(", "?", ")"),
        ("(", "x", " y)"),
    ] {
        a_level_costs_the_same("stream S = A where ", open, inner, close, " as a\n");
        a_level_costs_the_same("stream S = A as a -> B where ", open, inner, close, "\n");
    }
}

/// Whether the brackets hold an index or a slice, or neither.
#[test]
fn a_level_of_an_index_or_a_slice_costs_the_same_at_any_depth() {
    let _one = LIMIT.lock().unwrap_or_else(PoisonError::into_inner);
    for (open, inner, close) in [
        ("x[", "1", "]"),
        ("x[", "1", " + 1]"),
        ("x[", "1", ":]"),
        ("x[", "1", ":2]"),
        ("x[:", "1", "]"),
        ("x[1:", "1", "]"),
        ("x[1:", "1", " + 1]"),
        // Neither.
        ("x[", "?", "]"),
        ("x[", "1 1", "]"),
        ("x[", "?", ":2]"),
        ("x[:", "?", "]"),
        ("x[1:", "?", "]"),
        ("x[1:", "1:1", "]"),
    ] {
        a_level_costs_the_same("let v = ", open, inner, close, "\n");
    }
}
