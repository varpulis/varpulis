//! A parse that runs out of pest's call budget stops with an error, and what
//! a construct costs is counted in the same rule calls.
//!
//! The call budget is what stops the parser thread. Alone in its binary:
//! pest's limit is process-wide.

use std::num::NonZeroUsize;
use std::sync::{Mutex, Once, PoisonError};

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
    assert!(error.to_string().contains("gave up after"), "{error}");
    assert!(parse(&source).is_ok());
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

/// Check that one level more of `open` ... `close` around `inner` costs the
/// same number of calls at any depth: each level is read once.
fn a_level_costs_the_same(before: &str, open: &str, inner: &str, close: &str, after: &str) {
    let deepest = 10 / open.matches(['<', '[', '{', '(']).count();
    let costs: Vec<usize> = (1..=deepest)
        .map(|n| {
            let (open, close) = (open.repeat(n), close.repeat(n));
            calls(&format!("{before}{open}{inner}{close}{after}"))
        })
        .collect();
    let levels: Vec<usize> = costs.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(
        levels.iter().all(|cost| *cost == levels[0]),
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
        // No type.
        ("Stream<", "1", ">"),
        ("[", "1", "]"),
        ("{str: ", "1", "}"),
        ("Stream<[", "int??", "]>"),
    ] {
        a_level_costs_the_same("event E:\n    f: ", open, inner, close, "?\n");
        a_level_costs_the_same("let x: ", open, inner, close, " = null\n");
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
