//! A parse that runs out of pest's call budget stops with an error.
//!
//! The parse timeout returns to the caller but cannot stop the parser
//! thread; the call budget is what does. Alone in its binary: pest's limit
//! is process-wide.

use std::num::NonZeroUsize;

use varpulis_parser::parse;

#[test]
fn a_parse_out_of_budget_stops_with_an_error() {
    let source = "let v = [1, 2, 3]\n".repeat(100);
    assert!(parse(&source).is_ok());
    // The first parse set the budget; a smaller one stands for a parse that
    // would run away.
    pest::set_call_limit(NonZeroUsize::new(1_000));
    let error = parse(&source).expect_err("the budget is too small for it");
    pest::set_call_limit(None);
    assert!(error.to_string().contains("gave up after"), "{error}");
    assert!(parse(&source).is_ok());
}
