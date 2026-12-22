//! A parse that runs out of pest's call budget stops with an error.
//!
//! The call budget is what stops the parser thread. Alone in its binary:
//! pest's limit is process-wide.

use std::num::NonZeroUsize;
use std::sync::{Mutex, PoisonError};

use varpulis_parser::parse;

/// One test at a time sets the limit.
static LIMIT: Mutex<()> = Mutex::new(());

/// What `with` gives while the process takes at most `calls` rule calls a
/// parse.
fn limited<T>(calls: usize, with: impl FnOnce() -> T) -> T {
    // The first parse of the process sets its budget: this is one, or comes
    // after it.
    let _ = parse("");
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

/// Each level of a type is read once, whether the type is one or fails at
/// its innermost level: one level more costs the same number of calls at any
/// depth.
#[test]
fn a_level_of_a_type_costs_the_same_at_any_depth() {
    let _one = LIMIT.lock().unwrap_or_else(PoisonError::into_inner);
    // The fewest calls that give the answer for `source`.
    let calls = |source: &str| {
        let answered = |calls: usize| match limited(calls, || parse(source)) {
            Ok(_) => true,
            Err(error) => !error.to_string().contains("gave up after"),
        };
        let (mut short, mut enough) = (0, 1 << 17);
        assert!(answered(enough), "{source}");
        while enough - short > 1 {
            let middle = usize::midpoint(short, enough);
            if answered(middle) {
                enough = middle;
            } else {
                short = middle;
            }
        }
        enough
    };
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
        for (before, after) in [("event E:\n    f: ", "?\n"), ("let x: ", " = null\n")] {
            let deepest = 10 / open.matches(['<', '[', '{', '(']).count();
            let costs: Vec<usize> = (1..=deepest)
                .map(|n| {
                    calls(&format!(
                        "{before}{}{inner}{}{after}",
                        open.repeat(n),
                        close.repeat(n)
                    ))
                })
                .collect();
            let levels: Vec<usize> = costs.windows(2).map(|w| w[1] - w[0]).collect();
            assert!(
                levels.iter().all(|cost| *cost == levels[0]),
                "{before}{open}{inner}{close}: {costs:?}"
            );
        }
    }
}
