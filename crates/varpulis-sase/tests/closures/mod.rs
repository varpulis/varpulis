//! What a closure gives with `strict` around it, or with an end of its own (`until`): a table
//! of cases, which the engine plays whole here, and the runtime, from the text of a program, cut
//! after each event (`varpulis-runtime/tests/strict_and_closures.rs`).

use std::time::Duration;

use varpulis_core::Value;
use varpulis_sase::{
    CompareOp, EmissionMode, MatchResult, PatternBuilder as P, Predicate, SaseEngine, SasePattern,
    SelectionStrategy,
};

use crate::common::name;

/// A case: a pattern, how it runs, the events, and what each that completes something gives.
///
/// The pattern is VPL, cut short: `B` is `B as b`, `C=b` is `C where k == b.k as c`, `C>b`
/// and `C>0` compare otherwise, and `B:c` is `B as c`. The event after `until` has no alias.
/// The words after the pattern are those of [`set`]. An event is `B2:3@5`, of type `B` and called `b2`, with 3 as its `k` (0 where none
/// is written) at 5 s, the place of the event in the list where none is written. A match is
/// the names of the events that it lists, in their order.
pub struct Case {
    pub pattern: &'static str,
    pub how: &'static str,
    pub events: &'static str,
    pub gives: &'static [&'static str],
}

const fn case(
    pattern: &'static str,
    how: &'static str,
    events: &'static str,
    gives: &'static [&'static str],
) -> Case {
    Case {
        pattern,
        how,
        events,
        gives,
    }
}

/// By point of the rule, a line for each case.
#[rustfmt::skip]
pub const CASES: &[(&str, &[Case])] = &[
    (
        "each word is said of its own events",
        &[
            case("A -> all B -> C", "", "A1 X1 B1 B2 X2 B3 C1", &["c1: a1b1c1 a1b1b2c1 a1b1b2b3c1"]),
            case("A -> strict all B -> C", "", "A1 X1 B1 B2 X2 B3 C1", &[]),
            case("A -> all strict B -> C", "", "A1 X1 B1 B2 X2 B3 C1", &["c1: a1b1c1 a1b1b2c1"]),
            case("A -> strict all strict B -> C", "", "A1 X1 B1 B2 X2 B3 C1", &[]),
            case("A -> strict all B -> C", "", "A1 B1 B2 X2 B3 C1", &["c1: a1b1c1 a1b1b2c1 a1b1b2b3c1"]),
            case("A -> strict all strict B -> C", "", "A1 B1 B2 X2 B3 C1", &["c1: a1b1c1 a1b1b2c1"]),
            // A B that its condition refuses is not the closure's.
            case("A -> all strict B>0 -> C", "", "A1 B1:0 B2:1 B3:2 B4:0 B5:1 C1", &["c1: a1b2c1 a1b2b3c1"]),
            case("A -> strict all B>0 -> C", "", "A1 B1:0 B2:1 C1", &[]),
            case("A -> strict all B>0 -> C", "", "A1 B1:1 B2:0 B3:1 C1", &["c1: a1b1c1 a1b1b3c1"]),
            case("A -> strict all strict B>0 -> C", "", "A1 B1:1 B2:0 B3:1 C1", &["c1: a1b1c1"]),
            // Nor is another A, which opens a run of its own.
            case("A -> all strict B -> C", "", "A1 B1 A2 B2 C1", &["c1: a1b1c1 a2b2c1"]),
            case("A -> strict all B -> C", "", "A1 A2 B1 A3 B2 C1", &["c1: a2b1c1 a2b1b2c1 a3b2c1"]),
        ],
    ),
    (
        "what comes next is counted in the run's own key, among the events that it can take",
        &[
            case("A -> all strict B -> C", "by=k", "A1:1 B1:1 B2:2 X1:2 B3:1 C1:1", &["c1: a1b1c1 a1b1b3c1"]),
            case("A -> strict all B -> C", "by=k", "A1:1 X1:2 B1:1 C1:1", &["c1: a1b1c1"]),
            // A condition keeps nothing apart.
            case("A -> all strict B=a -> C=a", "", "A1:1 B1:1 B2:2 B3:1 C1:1", &["c1: a1b1c1"]),
            case("A -> strict all B=a -> C=a", "", "A1:1 B1:2 B2:1 C1:1", &[]),
            // Stamped before the last event that the run took.
            case("A -> all strict B -> C", "", "A1@1 B1@5 X1@3 B2@6 C1@7", &["c1: a1b1c1 a1b1b2c1"]),
            case("A -> all strict B -> C", "", "A1@1 B1@5 X1@5 B2@6 C1@7", &["c1: a1b1c1"]),
            case("A -> strict all B -> C", "", "A1@5 X1@3 B1@6 C1@7", &["c1: a1b1c1"]),
            // Past the end of the run, which waits for what comes late.
            case("A -> all strict B -> C", "within=10 late=30", "A1@1 B1@2 X1@20 B2@3 C1@4", &["c1: a1b1c1 a1b1b2c1"]),
            case("A -> all strict B -> C", "within=10 late=30", "A1@1 B1@2 X1@9 B2@10 C1@11", &["c1: a1b1c1"]),
            case("A -> strict all B -> C", "within=10 late=30", "A1@1 X1@20 B1@3 C1@4", &["c1: a1b1c1"]),
            // The time of the run goes on in and out of its closure.
            case("A -> all strict B -> C", "within=10", "A1@1 B1@2 X1@3 C1@11", &["c1: a1b1c1"]),
            case("A -> all strict B -> C", "within=10", "A1@1 B1@2 X1@3 C1@12", &[]),
        ],
    ),
    (
        "a closure that ends the pattern ends the match",
        &[
            case("A -> all strict B", "", "A1 X1 B1 B2 X2 B3", &["b1: a1b1", "b2: a1b1b2"]),
            case("A -> all strict B", "", "A1 B1 A2 B2", &["b1: a1b1", "b2: a2b2"]),
            case("A -> all strict B>0", "", "A1 B1:0 B2:1 B3:0 B4:1", &["b2: a1b2"]),
            case("A -> strict all B", "", "A1 B1 X1 B2", &["b1: a1b1", "b2: a1b1b2"]),
            case("A -> strict all B", "", "A1 X1 B1", &[]),
            case("A -> strict all strict B", "", "A1 B1 B2 X1 B3 A2 X2 B4", &["b1: a1b1", "b2: a1b1b2"]),
            case("A -> all strict B", "longest within=60", "A1 X1 B1 B2 X2 B3 X3", &["x2: a1b1b2"]),
            case("A -> all strict B", "longest within=60", "A1 B1 A2 B2 A3", &["a2: a1b1", "a3: a2b2"]),
            case("A -> all strict B", "subsets within=60", "A1 B1 B2 X1 B3", &["x1: a1b2 a1b1 a1b1b2"]),
            // Time ends it too.
            case("A -> all strict B", "longest within=10", "A1@1 B1@2 B2@3 A2@20", &["a2: a1b1b2"]),
            case("A -> strict all B", "longest within=10", "A1@1 B1@2 X1@3 B2@4 A2@20", &["a2: a1b1b2"]),
            case("A -> strict all B", "longest within=10", "A1@1 X1@2 B1@3 A2@20", &[]),
        ],
    ),
    (
        "before an absence that ends the pattern, the run waits for its time",
        &[
            case("A -> all strict B -> NOT C", "within=10", "A1@1 B1@2 B2@3 X1@4 B3@5 A2@20", &["a2: a1b1 a1b1b2"]),
            case("A -> all strict B -> NOT C", "longest within=10", "A1@1 B1@2 B2@3 X1@4 B3@5 A2@20", &["a2: a1b1b2"]),
            case("A -> strict all B -> NOT C", "longest within=10", "A1@1 B1@2 X1@4 B3@5 A2@20", &["a2: a1b1b3"]),
            case("A -> strict all B -> NOT C", "longest within=10", "A1@1 X1@2 B1@3 A2@20", &[]),
            case("A -> all strict B -> NOT C", "within=10", "A1@1 B1@2 X1@3 C1@4 A2@20", &[]),
            case("A -> all strict B -> NOT C", "within=10", "A1@1 B1@2 C1@3 A2@20", &[]),
            case("A -> all strict B -> NOT C -> NOT D", "within=10", "A1@1 B1@2 X1@3 D1@4 A2@20", &[]),
            case("A -> all strict B -> NOT C -> NOT D", "within=10", "A1@1 B1@2 X1@3 B2@4 A2@20", &["a2: a1b1"]),
            // Asked of each event of the closure.
            case("A -> all strict B -> NOT C=b", "within=10", "A1@1 B1:1@2 B2:2@3 C1:2@4 B3:3@5 A2@20", &["a2: a1b1"]),
            case("A -> all strict B -> NOT C=b", "within=10", "A1@1 B1:1@2 B2:2@3 X1@4 C1:1@5 B3:3@6 A2@20", &["a2: a1b1b2"]),
            case("A -> all strict B -> NOT C=b", "within=10", "A1@1 B1:1@2 C1:1@3 B2:2@4 A2@20", &[]),
            // Watched from the first event of the closure on, one that comes late included.
            case("A -> all strict B -> NOT C", "within=10 late=30", "A1@1 B1@3 B2@6 X1@7 C1@4 A2@50", &[]),
            case("A -> all strict B -> NOT C", "longest within=10 late=30", "A1@1 B1@3 B2@6 X1@7 C1@2 A2@50", &["a2: a1b1b2"]),
        ],
    ),
    (
        "before a step, the run waits for that step, which is offered each event first",
        &[
            case("A -> all strict B -> B>1:c", "", "A1 B1:1 B2:2 B3:2", &["b2: a1b1b2"]),
            case("A -> all strict B -> C -> D", "", "A1 B1 X1 B2 X2 C1 B3 X3 D1", &["d1: a1b1c1d1"]),
            case("A -> all strict B -> strict C", "", "A1 B1 B2 C1", &["c1: a1b1c1 a1b1b2c1"]),
            case("A -> all strict B -> strict C", "", "A1 B1 X1 C1", &[]),
            case("A -> all strict B -> strict C", "", "A1 C1 B1 C2", &["c2: a1b1c2"]),
            case("A -> strict all strict B -> strict C", "", "A1 B1 B2 C1 A2 B3 A3 C2", &["c1: a1b1c1 a1b1b2c1"]),
            case("A -> all strict B -> each C", "", "A1 B1 C1 B2 C2", &["c1: a1b1c1", "c2: a1b1c2"]),
            case("A -> all strict B -> each C", "", "A1 B1 B2 X1 C1 X2 C2", &["c1: a1b1c1 a1b1b2c1", "c2: a1b1c2 a1b1b2c2"]),
            case("A -> all strict B -> each C -> D", "", "A1 B1 C1 B2 C2 D1", &["d1: a1b1c1d1 a1b1c2d1"]),
            case("A -> all strict B -> (C and D)", "", "A1 B1 X1 B2 D1 C1", &["c1: a1b1d1c1"]),
            case("A -> all strict B -> (C and D=c)", "", "A1 B1 X1 B2 D1:1 C1:1", &["c1: a1b1c1d1"]),
        ],
    ),
    (
        "each event of the closure waits for its own as it did",
        &[
            case("A -> all strict B -> C=b", "", "A1 B1:1 B2:2 X1 B3:1 C1:1 C2:2 C3:1", &["c1: a1b1c1", "c2: a1b1b2c2"]),
            case("A -> all strict B -> C=b", "", "A1 B1:1 B2:2 C1:3 B3:3 C2:2 C3:3 C4:1", &["c2: a1b1b2c2", "c4: a1b1c4"]),
            case("A -> all strict B -> C=b -> D", "", "A1 B1:1 B2:2 C1:1 X1 B3:3 C2:2 D1", &["d1: a1b1c1d1 a1b1b2c2d1"]),
            case("A -> all strict B -> each C=b", "", "A1 B1:1 B2:2 C1:1 B3:1 C2:2 C3:1", &["c1: a1b1c1", "c2: a1b1b2c2", "c3: a1b1c3"]),
            case("A -> all strict B -> strict C=b", "", "A1 B1:1 B2:2 C1:1 C2:2", &["c1: a1b1c1"]),
            // Some are let go before the closure ends, by the event that ends it, or after.
            case("A -> all strict B -> NOT D=b -> C", "", "A1 B1:1 B2:2 D1:2 B3:3 C1", &["c1: a1b1c1"]),
            case("A -> all strict B -> NOT D=b -> C", "", "A1 B1:1 B2:2 D1:9 B3:3 D2:1 C1", &["c1: a1b1b2c1"]),
            case("A -> all strict B -> NOT D=b -> C", "", "A1 B1:1 B2:2 D1:1 D2:2 B3:3 C1", &[]),
            case("A -> all strict B -> NOT D=b -> C", "", "A1 B1:1 D1:1 B2:2 C1", &[]),
            case("A -> all B -> NOT D=b -> C", "", "A1 B1:1 D1:1 B2:2 C1", &["c1: a1b1b2c1"]),
            case("A -> all strict B -> C>b", "not=D=b", "A1 B1:1 B2:2 D1:2 B3:3 C1:9", &["c1: a1b1c1"]),
            // A later step has the alias too, so what is forbidden is asked once for the run:
            // of the last event that waits.
            case("A -> all strict B -> NOT D=b -> C -> E:b", "not=F=b", "A1 B1:1 B2:2 D1:2 F1:2 C1 E1", &["e1: a1b1c1e1"]),
            case("A -> all strict B -> NOT D=b -> C -> E:b", "not=F=b", "A1 B1:1 B2:2 D1:2 F1:1 C1 E1", &[]),
        ],
    ),
    (
        "an absence in the middle is watched out of the closure as in it",
        &[
            case("A -> all strict B -> NOT D -> C", "", "A1 B1 X1 B2 C1", &["c1: a1b1c1"]),
            case("A -> all strict B -> NOT D -> C", "", "A1 B1 X1 D1 C1", &[]),
            case("A -> all strict B -> NOT D -> C", "", "A1 B1 D1 C1", &[]),
            case("A -> all strict B -> NOT D -> NOT E -> C", "", "A1 B1 X1 E1 C1", &[]),
            case("A -> all strict B -> NOT D -> NOT E -> C", "", "A1 B1 X1 B2 C1", &["c1: a1b1c1"]),
            case("A -> all strict B -> NOT D -> D>1:c", "", "A1 B1 X1 D1:2", &["d1: a1b1d1"]),
            case("A -> all strict B -> NOT D -> strict C", "", "A1 B1 X1 C1", &[]),
            case("A -> all strict B -> NOT D -> strict C", "", "A1 B1 B2 C1", &["c1: a1b1c1 a1b1b2c1"]),
            case("A -> all strict B -> NOT D -> each C", "", "A1 B1 X1 C1 B2 C2 D1 C3", &["c1: a1b1c1", "c2: a1b1c2"]),
            // From the first event of the closure on, one that comes late included.
            case("A -> all strict B -> NOT D -> C", "", "A1@1 B1@3 B2@6 X1@7 D1@4 C1@8", &[]),
            case("A -> all strict B -> NOT D -> C", "", "A1@1 B1@3 B2@6 X1@7 D1@2 C1@8", &["c1: a1b1c1 a1b1b2c1"]),
        ],
    ),
    (
        "before an `or`, the copies that it made and the run go on",
        &[
            case("A -> all strict B -> (C or (D -> E))", "", "A1 B1 D1 B2 C1", &["c1: a1b1c1"]),
            case("A -> all strict B -> (C or (D -> E))", "", "A1 B1 D1 B2 E1", &["e1: a1b1d1e1"]),
            case("A -> all strict B -> (C or (D -> E))", "", "A1 B1 X1 B2 D1 E1", &["e1: a1b1d1e1"]),
            // One of them gives, and one alone goes each way.
            case("A -> all strict B -> (C or (D -> E))", "", "A1 B1 D1 X1 C1 E1", &["c1: a1b1c1"]),
            case("A -> all strict B -> (C or (D -> E))", "", "A1 B1 D1 X1 D2 E1 E2 C1", &["e1: a1b1d1e1"]),
            case("A -> all strict B -> ((C -> E) or (D -> E))", "", "A1 B1 C1 D1 B2 D2 E1", &["e1: a1b1c1e1"]),
            // After an absence, which the copies are past.
            case("A -> all strict B -> NOT D -> (C or (E -> F))", "", "A1 B1 E1 X1 B2 C1", &["c1: a1b1c1"]),
            case("A -> all strict B -> NOT D -> (C or (E -> F))", "", "A1 B1 E1 X1 B2 F1", &["f1: a1b1e1f1"]),
            case("A -> all strict B -> NOT D -> (C or (E -> F))", "", "A1 B1 E1 X1 D1 C1 F1", &["f1: a1b1e1f1"]),
            case("A -> all strict B -> NOT D -> (C or (E -> F))", "", "A1 B1 X1 E1 E2 F1 F2", &["f1: a1b1e1f1"]),
        ],
    ),
    (
        "beside another closure, each word is said of its own",
        &[
            case("A -> all strict B -> all C -> D", "", "A1 B1 X1 B2 C1 X2 C2 D1", &["d1: a1b1c1d1 a1b1c1c2d1"]),
            case("A -> all B -> all strict C -> D", "", "A1 B1 X1 B2 C1 X2 C2 B3 D1", &["d1: a1b1b2c1d1"]),
            case("A -> all strict B -> strict all C -> D", "", "A1 B1 C1 X1 C2 D1", &["d1: a1b1c1d1 a1b1c1c2d1"]),
            case("A -> all strict B -> strict all C -> D", "", "A1 B1 X1 C1 D1", &[]),
            case("A -> all strict B -> all strict C", "", "A1 B1 X1 B2 C1 C2 X2 C3", &["c1: a1b1c1", "c2: a1b1c1c2"]),
            case("A -> all strict B -> C -> D:b", "", "A1 B1 X1 B2 C1 D1", &["d1: a1b1c1d1"]),
            // A trend, before the closure and after it.
            case("A -> all strict B -> all C>c -> D", "", "A1 B1 X1 B2 C1:1 C2:3 C3:2 C4:4 D1", &["d1: a1b1c1c2c4d1"]),
            case("A -> all C>c -> all strict B -> D", "", "A1 C1:1 C2:2 B1 C3:3 B2 D1", &["d1: a1c1c2b1d1"]),
        ],
    ),
    (
        "the word before `all` follows any step",
        &[
            case("(A and B) -> strict all C -> D", "", "A1 B1 C1 X1 C2 D1", &["d1: a1b1c1d1 a1b1c1c2d1"]),
            case("(A and B) -> strict all C -> D", "", "A1 B1 X1 C1 D1", &[]),
            case("A -> all B -> strict all C -> D", "", "A1 B1 B2 C1 X1 C2 D1", &["d1: a1b1b2c1d1 a1b1b2c1c2d1"]),
            case("A -> all B -> strict all C -> D", "", "A1 B1 X1 C1 D1", &[]),
            case("A -> each B -> strict all C -> D", "", "A1 B1 C1 B2 C2 D1", &["d1: a1b1c1d1 a1b1c1c2d1 a1b2c2d1"]),
            case("A -> each B -> strict all C -> D", "", "A1 B1 X1 C1 B2 C2 D1", &["d1: a1b2c2d1"]),
            case("A -> each B -> all strict C -> D", "", "A1 B1 C1 B2 C2 X1 C3 D1", &["d1: a1b1c1d1 a1b2c2d1"]),
            case("A -> NOT D -> strict all B -> C", "", "A1 B1 X1 B2 C1", &["c1: a1b1c1 a1b1b2c1"]),
            case("A -> NOT D -> strict all B -> C", "", "A1 X1 B1 C1", &[]),
            case("A -> NOT D -> all strict B -> C", "", "A1 X1 B1 X2 B2 C1", &["c1: a1b1c1"]),
            case("A -> NOT D -> all strict B -> C", "", "A1 D1 B1 C1", &[]),
            // Of the type of the step before: that event is not the closure's.
            case("B:a -> strict all B -> C", "", "B1 B2 X1 B3 C1", &["c1: b1b2c1 b1b2b3c1"]),
        ],
    ),
    (
        "first in a pattern, `all strict` is said of what follows its first event",
        &[
            case("all strict B -> C", "", "B1 B2 X1 B3 C1", &["c1: b1c1 b1b2c1 b2c1 b3c1"]),
            // An event that the closed closure does not take opens a run.
            case("all strict B -> C", "stnm", "B1 B2 X1 B3 C1", &["c1: b1c1 b1b2c1 b3c1"]),
            case("all B -> C", "stnm", "B1 B2 X1 B3 C1", &["c1: b1c1 b1b2c1 b1b2b3c1"]),
            case("all strict B -> C", "stnm longest", "B1 B2 X1 B3 C1", &["c1: b1b2c1 b3c1"]),
            case("all strict B -> C", "stnm latest", "B1 B2 X1 B3 C1", &["c1: b3c1"]),
            case("all strict B", "", "B1 B2 X1 B3", &["b1: b1", "b2: b1b2", "b3: b3"]),
            case("all strict B", "longest within=60", "B1 B2 X1 B3 X2", &["x1: b1b2", "x2: b3"]),
        ],
    ),
    (
        "beside the words for the pattern as a whole",
        &[
            case("A -> all strict B -> C", "longest", "A1 B1 B2 X1 B3 C1", &["c1: a1b1b2c1"]),
            case("A -> all strict B -> C", "subsets", "A1 B1 B2 X1 B3 C1", &["c1: a1b2c1 a1b1c1 a1b1b2c1"]),
            case("A -> all strict B -> C", "stnm", "A1 B1 A2 B2 C1", &["c1: a1b1c1 a2b2c1"]),
            case("A -> all strict B -> C", "latest", "A1 B1 A2 B2 X1 B3 C1", &["c1: a2b2c1"]),
            case("A -> all strict B -> C", "latest longest", "A1 B1 X1 A2 X2 C1 B2 B3 C2", &["c1: a1b1c1", "c2: a2b2b3c2"]),
            case("A -> all strict B -> C", "not=D", "A1 B1 X1 D1 C1", &[]),
            case("A -> all strict B -> C", "not=D", "A1 B1 X1 B2 C1", &["c1: a1b1c1"]),
            case("A -> all strict B -> C", "not=D=b", "A1 B1:1 B2:2 D1:2 B3:3 C1", &["c1: a1b1c1"]),
            case("A -> all strict B -> C", "not=D=b", "A1 B1:1 D1:9 B2:1 C1", &["c1: a1b1c1"]),
            case("A -> all strict B -> C", "not=D=b", "A1 B1:1 D1:1 B2:2 C1", &[]),
            case("A -> all strict B", "longest within=60 not=D>5", "A1 B1 B2 D1:1 B3 A2 B4 D2:9 X1", &["d1: a1b1b2"]),
        ],
    ),
    (
        "at the bounds of the engine",
        &[
            // A closure lists 20 events, and takes those that come after.
            case(
                "A -> all strict B -> C",
                "longest",
                "A1 B1 B2 B3 B4 B5 B6 B7 B8 B9 B10 B11 B12 B13 B14 B15 B16 B17 B18 B19 B20 B21 B22 X1 B23 C1",
                &["c1: a1b1b2b3b4b5b6b7b8b9b10b11b12b13b14b15b16b17b18b19b20c1+2"],
            ),
            // Two runs at most.
            case("A -> all strict B -> C", "most=2", "A1 B1 A2 B2 A3 B3 C1", &["c1: a1b1c1 a2b2c1"]),
            case("A -> all strict B -> C", "most=2 latest", "A1 B1 A2 B2 A3 B3 C1", &["c1: a3b3c1"]),
        ],
    ),
    (
        "`until`: past the step before it, a closure takes none from the first C on",
        &[
            case("A -> all B until C -> D", "", "A1 B1 X1 B2 C1 X2 B3 C2 B4 D1", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all B until C -> D", "longest", "A1 B1 B2 C1 B3 D1", &["d1: a1b1b2d1"]),
            case("A -> all B until C -> D", "subsets", "A1 B1 B2 C1 B3 D1", &["d1: a1b2d1 a1b1d1 a1b1b2d1"]),
            // Each run has its own.
            case("A -> all B until C -> D", "", "A1 B1 A2 B2 C1 A3 B3 D1", &["d1: a1b1d1 a1b1b2d1 a2b2d1 a3b3d1"]),
            case("A -> all B until C -> D", "by=k", "A1:1 B1:1 C1:2 B2:1 C2:1 B3:1 D1:1", &["d1: a1b1d1 a1b1b2d1"]),
            // Its condition reads the event, a step before, or the last event of the closure.
            case("A -> all B until C>1 -> D", "", "A1 B1 C1:1 B2 C2:2 B3 D1", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all B until C=a -> D", "", "A1:1 B1 C1:2 B2 C2:1 B3 D1", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all B until C=b -> D", "", "A1 B1:1 B2:2 C1:1 B3:3 C2:3 B4:4 D1", &["d1: a1b1d1 a1b1b2d1 a1b1b2b3d1"]),
            // Of the closure's own type, it is not the closure's, whatever that takes.
            case("A -> all B until B>5 -> D", "", "A1 B1:1 B2:2 B3:9 B4:1 D1", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all B>0 until B>5 -> D", "", "A1 B1:0 B2:2 B3:0 B4:9 B5:1 D1", &["d1: a1b2d1"]),
            case("A -> all B until B>b -> D", "", "A1 B1:3 B2:2 B3:5 B4:1 D1", &["d1: a1b1d1 a1b1b2d1"]),
            // The next step ends the closure too, and is offered the event first.
            case("A -> all B until C -> D", "", "A1 B1 D1 C1 B2 D2", &["d1: a1b1d1"]),
            case("A -> all B until C -> C", "", "A1 B1 B2 C1 B3 C2", &["c1: a1b1c1 a1b1b2c1"]),
            case("A -> all B until C -> C>1", "", "A1 B1 C1:1 B2 C2:2", &["c2: a1b1c2"]),
            case("A -> all B until B>5 -> B>5:c", "", "A1 B1:1 B2:2 B3:9 B4:1 B5:9", &["b3: a1b1b3 a1b1b2b3"]),
            case("A -> all B until C -> each C", "", "A1 B1 C1 B2 C2", &["c1: a1b1c1", "c2: a1b1c2"]),
            case("A -> all B until C -> each D", "", "A1 B1 D1 B2 C1 B3 D2", &["d1: a1b1d1", "d2: a1b1d2 a1b1b2d2"]),
        ],
    ),
    (
        "`until`: a C before the first event of the closure ends the run",
        &[
            case("A -> all B until C -> D", "", "A1 C1 B1 D1", &[]),
            case("A -> all B until C -> D", "", "A1 C1 B1 A2 B2 D1", &["d1: a2b2d1"]),
            case("A -> all B until C -> D", "", "C1 A1 B1 D1", &["d1: a1b1d1"]),
            case("A -> all B until C -> C", "", "A1 C1 B1 C2", &[]),
            case("A -> all B until C>1 -> D", "", "A1 C1:1 B1 D1", &["d1: a1b1d1"]),
            case("A -> all B until C=a -> D", "", "A1:1 C1:2 A2:2 C2:1 B1 D1", &["d1: a2b1d1"]),
            case("A -> all B until B>5 -> D", "", "A1 B1:9 B2:1 D1", &[]),
            // One that is compared with an event of the closure waits for the first.
            case("A -> all B until C=b -> D", "", "A1 C1 B1 D1", &["d1: a1b1d1"]),
            case("A -> all B until B=b -> D", "", "A1 B1 B2 B3:1 D1", &["d1: a1b1d1"]),
            case("(A and B) -> all C until D -> E", "", "A1 D1 B1 C1 D2 C2 E1", &["e1: a1b1c1e1"]),
            case("(A and B) -> all C until D -> E", "", "A1 B1 D1 C1 E1", &[]),
            case("(A or B) -> all C until D -> E", "", "A1 D1 B1 C1 E1", &["e1: b1c1e1"]),
            case("A -> each B -> all C until D -> E", "", "A1 B1 D1 B2 C1 D2 C2 E1", &["e1: a1b2c1e1"]),
            case("A -> NOT D -> all B until C -> E", "", "A1 B1 D1 C1 B2 E1", &["e1: a1b1e1"]),
            case("A -> NOT D -> all B until C -> E", "", "A1 D1 B1 E1", &[]),
            case("A -> NOT D -> all B until C -> E", "", "A1 C1 B1 E1", &[]),
            case("A -> NOT C>1 -> all B until C -> E", "", "A1 C1:1 B1 E1", &[]),
            // After a closure without one, from the first event of that one on, as an absence.
            case("A -> all B -> all D until E -> F", "", "A1 E1 B1 B2 D1 E2 D2 F1", &["f1: a1b1b2d1f1"]),
            case("A -> all B -> all D until E -> F", "", "A1 B1 E1 B2 D1 F1", &[]),
            // Where the closure comes first, it is open from its first event.
            case("all B until C -> D", "", "C1 B1 B2 C2 B3 D1", &["d1: b1d1 b1b2d1 b2d1 b3d1"]),
            case("all B until B>5 -> D", "", "B1:1 B2:9 B3:2 D1", &["d1: b1d1 b3d1"]),
            case("all B until B>5 -> D", "", "B1:9 B2:1 D1", &["d1: b2d1"]),
            case("all B until B>b -> D", "", "B1:3 B2:2 B3:5 B4:1 D1", &["d1: b1d1 b1b2d1 b2d1 b3d1 b3b4d1 b4d1"]),
        ],
    ),
    (
        "`until`: after a closure with an end of its own, from the event that ends that one on",
        &[
            case("A -> all B until C -> all D until C", "", "A1 B1 B2 C1 B3 D1 D2 C2 D3", &["d1: a1b1b2d1", "d2: a1b1b2d1d2"]),
            case("A -> all B until C -> all D until C", "longest", "A1 B1 B2 C1 B3 D1 D2 C2 D3", &["c2: a1b1b2d1d2"]),
            case("A -> all B until C -> all D until C -> E", "", "A1 B1 B2 C1 D1 C2 D2 E1", &["e1: a1b1b2d1e1"]),
            case("A -> all B until C -> all D until C", "longest by=k", "A1:1 B1:1 C1:2 B2:1 C2:1 D1:1 C3:2 D2:1 C4:1", &["c4: a1b1b2d1d2"]),
            case("all B until C -> all D until C", "longest", "B1 B2 C1 D1 C2", &["c2: b1b2d1 b2d1"]),
            case("A -> all B until C -> all D until C -> all E until C", "longest", "A1 B1 C1 D1 C2 E1 E2 C3", &["c3: a1b1d1e1e2"]),
            // One more before the first event of the second ends the run.
            case("A -> all B until C -> all D until C", "longest", "A1 B1 C1 C2 D1 C3", &[]),
            case("A -> all strict B until C -> all D until C", "longest", "A1 B1 X1 C1 D1 C2", &[]),
            // The second takes its first, and so ends the first.
            case("A -> all B until C -> all D until C", "longest", "A1 B1 D1 D2 C1", &["c1: a1b1d1d2"]),
            // What ends the second says nothing while the first is open, which may take it.
            case("A -> all B until C -> all D until E", "longest", "A1 B1 E1 B2 C1 D1 E2", &["e2: a1b1b2d1"]),
            case("A -> all B until C -> all D until D>5", "longest", "A1 B1 D1:9 B2 D2 D3:9", &["d3: a1b1b2d2"]),
            case("A -> all B until C -> all D until B>5", "longest", "A1 B1 B2:9 C1 D1 B3:9", &["b3: a1b1b2d1"]),
            // The second can take the event that ends the first, but not one that ends it too.
            case("A -> all B until C -> all C until E", "longest", "A1 B1 C1 C2 E1", &["e1: a1b1c1c2"]),
            case("A -> all B until C -> all C until C>5", "longest", "A1 B1 C1:9 C2 C3 C4:9", &["c4: a1b1c2c3"]),
            // Another absence between the two is watched from the first event of the first.
            case("A -> all B until C -> NOT E -> all D until C", "longest", "A1 B1 C1 D1 C2", &["c2: a1b1d1"]),
            case("A -> all B until C -> NOT E -> all D until C", "longest", "A1 B1 E1 C1 D1 C2", &[]),
            case("A -> all B until C -> NOT E -> all D until E", "longest", "A1 B1 E1 C1 D1 E2", &[]),
            // One that comes late and was before the end of the first says nothing either.
            case("A -> all B until C -> all D until E -> F", "", "A1@1 B1@3 B2@6 E1@4 C1@7 D1@8 F1@9", &["f1: a1b1b2d1f1"]),
            case("A -> all B until C -> all D until E -> F", "", "A1@1 B1@3 B2@6 C1@7 E1@4 D1@8 F1@9", &["f1: a1b1b2d1f1"]),
            case("A -> all B until C -> NOT X -> all D until E -> F", "", "A1@1 B1@3 B2@6 C1@7 E1@4 D1@8 F1@9", &["f1: a1b1b2d1f1"]),
            case("A -> all B -> all D until E -> F", "", "A1@1 B1@3 B2@6 E1@4 D1@8 F1@9", &[]),
            case("A -> all strict B -> all D until E -> F", "", "A1@1 B1@3 B2@6 X1@7 E1@4 D1@8 F1@9", &[]),
            // Nor does one after the last that the first took, up to its end.
            case("A -> all B until C -> all D until E -> F", "", "A1@1 B1@3 C1@7 E1@6 D1@8 F1@9", &["f1: a1b1d1f1"]),
            case("A -> all B until C -> all D until E -> F", "", "A1@1 B1@3 B2@6 C1@5 E1@4 D1@8 F1@9", &["f1: a1b1d1f1"]),
            case("A -> all B until C -> all D until E -> F", "", "A1@1 B1@3 C1@7 E1@7 D1@8 F1@9", &[]),
            case("A -> all strict B until C -> all D until E -> F", "", "A1@1 B1@3 X1@7 E1@6 D1@8 F1@9", &["f1: a1b1d1f1"]),
            case("A -> all strict B until C -> all D until E -> F", "", "A1@1 B1@3 E2@7 E1@6 D1@8 F1@9", &[]),
            case("A -> all B until C -> all D until E -> F", "", "A1@1 B1@3 C1@7 E1@6 E2@8 D1@9 F1@10", &[]),
            case("A -> all B until C -> all D until D>5 -> F", "", "A1@1 B1@3 C1@7 D1:9@6 D2@8 F1@9", &["f1: a1b1d2f1"]),
            case("A -> all B until C -> all D until B>5 -> F", "", "A1@1 B1@3 C1@7 B2:9@6 D1@8 F1@9", &["f1: a1b1d1f1"]),
            // One that ends the first too came before the second: the other is for the second.
            case("A -> all B until C -> all D until C -> F", "", "A1@1 B1@3 C1@7 C2@6 D1@8 F1@9", &[]),
        ],
    ),
    (
        "`until`: at the end of a pattern, the C gives the match, or the time that is up",
        &[
            case("A -> all B until C", "", "A1 B1 B2 C1 B3", &["b1: a1b1", "b2: a1b1b2"]),
            case("A -> all B until C", "", "A1 C1 B1 A2 B2", &["b2: a2b2"]),
            case("A -> all B until C", "longest", "A1 B1 B2 C1 B3 C2", &["c1: a1b1b2"]),
            case("A -> all B until C", "longest", "A1 B1 A2 B2 C1 B3 C2", &["c1: a1b1b2 a2b2"]),
            case("A -> all B until C", "subsets", "A1 B1 B2 C1 B3 C2", &["c1: a1b2 a1b1 a1b1b2"]),
            case("A -> all B until C", "longest within=10", "A1@1 B1@2 B2@3 A2@20", &["a2: a1b1b2"]),
            case("A -> all B until C", "longest within=10", "A1@1 B1@2 C1@3 B2@4 A2@20", &["c1: a1b1"]),
            case("A -> all B until C", "longest within=10", "A1@1 C1@2 B1@3 A2@20", &[]),
            case("A -> all B until C", "longest within=10", "A1@1 B1@2 C1@20 C2@21", &["c1: a1b1"]),
            case("A -> all B until B=b", "longest", "A1 B1:1 B2:2 B3:2 B4:3", &["b3: a1b1b2"]),
            case("A -> all B until C -> all D until E", "", "A1 B1 C1 B2 D1 D2 E1 D3", &["d1: a1b1d1", "d2: a1b1d1d2"]),
            case("A -> all B until C -> all D until E", "longest", "A1 B1 C1 B2 D1 D2 E1 D3", &["e1: a1b1d1d2"]),
            // An event that ends it opens the next run where one serves a match alone.
            case("A -> all B until A", "longest stnm", "A1 B1 A2 B2 B3 A3", &["a2: a1b1", "a3: a2b2b3"]),
            case("all B until C", "", "B1 B2 C1 B3", &["b1: b1", "b2: b1b2", "b3: b3"]),
            case("all B until C", "longest", "C1 B1 B2 C2 B3 C3 C4", &["c2: b1b2", "c3: b3"]),
            case("all B until B>5", "longest", "B1:1 B2:2 B3:9 B4:3 B5:9", &["b3: b1b2", "b5: b4"]),
        ],
    ),
    (
        "`until`: before an absence that ends the pattern, the run waits for its time",
        &[
            case("A -> all B until C -> NOT D", "longest within=10", "A1@1 B1@2 B2@3 C1@4 B3@5 A2@20", &["a2: a1b1b2"]),
            case("A -> all B until C -> NOT D", "within=10", "A1@1 B1@2 B2@3 C1@4 B3@5 A2@20", &["a2: a1b1 a1b1b2"]),
            case("A -> all B until C -> NOT D", "within=10", "A1@1 B1@2 C1@4 D1@6 A2@20", &[]),
            case("A -> all B until C -> NOT D", "within=10", "A1@1 B1@2 D1@3 C1@4 A2@20", &[]),
            case("A -> all B until C -> NOT C", "within=10", "A1@1 B1@2 C1@3 A2@20", &[]),
            case("A -> all B until C -> NOT D=b", "within=10", "A1@1 B1:1@2 B2:2@3 C1@4 D1:2@5 A2@20", &["a2: a1b1"]),
        ],
    ),
    (
        "`until`: the run waits for what comes next out of the closure as in it",
        &[
            case("A -> all B until C -> NOT D -> E", "", "A1 B1 C1 B2 E1", &["e1: a1b1e1"]),
            case("A -> all B until C -> NOT D -> E", "", "A1 B1 C1 D1 E1", &[]),
            case("A -> all B until C -> NOT D=b -> E", "", "A1 B1:1 B2:2 C1 D1:2 B3:3 E1", &["e1: a1b1e1"]),
            // The last event of the closure is the last that it took, whether or not that waits.
            case("A -> all B until C=b -> NOT D=b -> E", "", "A1 B1:1 B2:2 D1:2 C1:1 C2:2 B3:3 E1", &["e1: a1b1e1"]),
            // Watched from the first event of the closure on, one that comes late included.
            case("A -> all B until C -> NOT D -> E", "", "A1@1 B1@3 B2@6 C1@7 D1@4 E1@8", &[]),
            case("A -> all B until C -> NOT D -> E", "", "A1@1 B1@3 B2@6 C1@7 D1@2 E1@8", &["e1: a1b1e1 a1b1b2e1"]),
            case("A -> all B until C -> D=b", "", "A1 B1:1 B2:2 C1 B3:3 D1:1 D2:3 D3:2", &["d1: a1b1d1", "d3: a1b1b2d3"]),
            case("A -> all B until C -> (D and E)", "", "A1 B1 C1 B2 E1 D1", &["d1: a1b1e1d1"]),
            case("A -> all B until C -> (D or (E -> F))", "", "A1 B1 E1 B2 C1 B3 D1", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all B until C -> (D or (E -> F))", "", "A1 B1 E1 C1 B2 F1", &["f1: a1b1e1f1"]),
            case("A -> all B until C -> (D or (E -> F))", "", "A1 B1 C1 B2 E1 F1", &["f1: a1b1e1f1"]),
            case("A -> all B until C -> (D or (E -> F))", "", "A1 B1 E1 C1 E2 F1 F2 D1", &["f1: a1b1e1f1"]),
            case("A -> all B until C -> all D -> E", "", "A1 B1 C1 B2 D1 B3 D2 E1", &["e1: a1b1d1e1 a1b1d1d2e1"]),
            case("A -> all B until C -> all D>d -> E", "", "A1 B1 C1 B2 D1:1 D2:3 D3:2 D4:4 E1", &["e1: a1b1d1d2d4e1"]),
            case("A -> all D>d -> all B until C -> E", "", "A1 D1:1 D2:2 B1 D3:3 C1 B2 E1", &["e1: a1d1d2b1e1"]),
        ],
    ),
    (
        "`until`: the closure that goes on beside an `and` ends there too, and what waits in the `and` waits on",
        &[
            case("A -> all B until C -> (E and D=e)", "", "A1 B1 D1:5 C1 B2 D2:1 E1:1", &["e1: a1b1e1d2"]),
            case("A -> all B until C -> (E and D=e)", "", "A1 B1 D1:5 B2 C1 B3 D2:1 E1:1", &["e1: a1b1e1d2 a1b1b2e1d2"]),
            case("A -> all B until C -> (E and D=e)", "", "A1 B1 D1:1 B2 C1 B3 E1:1", &["e1: a1b1e1d1"]),
            case("A -> all B until C -> (E and D=e)", "longest", "A1 B1 D1:5 B2 C1 B3 D2:1 E1:1", &["e1: a1b1b2e1d2"]),
            case("A -> all B until C -> (E and D=e)", "subsets", "A1 B1 D1:5 B2 C1 B3 D2:1 E1:1", &["e1: a1b2e1d2 a1b1e1d2 a1b1b2e1d2"]),
            case("A -> all B until C -> (E and D=e)", "stnm", "A1 B1 D1:5 C1 B2 A2 B3 D2:1 E1:1", &["e1: a1b1e1d2 a2b3e1d2"]),
            case("A -> all B until C -> (E and D=e)", "latest", "A1 B1 D1:5 C1 A2 B2 C2 B3 D2:1 E1:1", &["e1: a2b2e1d2"]),
            case("all B until C -> (E and D=e)", "", "B1 D1:5 C1 B2 D2:1 E1:1", &["e1: b1e1d2 b2e1d2"]),
            case("A -> all B until C -> all D until C -> (F and E=f)", "", "A1 B1 C1 D1 E1:5 C2 D2 E2:1 F1:1", &["f1: a1b1d1f1e2"]),
            // Its condition reads what it reads in the closure.
            case("A -> all B until C>1 -> (E and D=e)", "", "A1 B1 D1:5 C1:1 B2 C2:2 B3 D2:1 E1:1", &["e1: a1b1e1d2 a1b1b2e1d2"]),
            case("A -> all B until C=a -> (E and D=e)", "", "A1:3 B1 D1:5 C1:1 B2 C2:3 B3 D2:1 E1:1", &["e1: a1b1e1d2 a1b1b2e1d2"]),
            case("A -> all B until C=b -> (E and D=e)", "", "A1 B1:1 D1:5 B2:2 C1:1 B3:3 C2:3 B4:4 D2:7 E1:7", &["e1: a1b1e1d2 a1b1b2e1d2 a1b1b2b3e1d2"]),
            // The `and` is offered the C first, and holds it or takes it.
            case("A -> all B until D -> (E and D=e)", "", "A1 B1 D1:5 B2 D2:1 E1:1", &["e1: a1b1e1d2"]),
            case("A -> all B until D -> (E and D=e)", "", "A1 B1 D1:1 B2 E1:1", &["e1: a1b1e1d1"]),
            case("A -> all B until D>5 -> (E and D=e)", "", "A1 B1 D1:5 B2 D2:9 B3 D3:1 E1:1", &["e1: a1b1e1d3 a1b1b2e1d3"]),
            case("A -> all B until E -> (E and D=e)", "", "A1 B1 D1:5 B2 E1:1 B3 D2:1", &["d2: a1b1e1d2 a1b1b2e1d2"]),
            case("A -> all B until E -> (E and D=e)", "", "A1 B1 D1:1 B2 E1:1", &["e1: a1b1e1d1"]),
            case("A -> all B until B>5 -> (E and B=e:d)", "", "A1 B1:1 B2:9 B3:2 E1:9", &["e1: a1b1e1b2"]),
            case("A -> all B until B>5 -> (E and D=e)", "", "A1 B1:1 D1:5 B2:2 B3:9 B4:1 D2:1 E1:1", &["e1: a1b1e1d2 a1b1b2e1d2"]),
            // So does one that an absence forbids before it, which the `and` ends if it takes it.
            case("A -> all B until D>3 -> NOT D>3 -> (E and D=e)", "", "A1 B1 D1:5 B2 E1:5", &["e1: a1b1e1d1"]),
            case("A -> all B until D>3 -> NOT D>3 -> (E and D=e)", "", "A1 B1 D1:5 B2 D2:1 E1:1", &[]),
            case("A -> all B until C -> NOT X -> (E and D=e)", "", "A1 B1 D1:1 B2 C1 X1 B3 E1:1", &["e1: a1b1e1d1"]),
            case("A -> all B until C -> NOT X -> (E and D=e)", "", "A1 B1 D1:5 C1 B2 X1 D2:1 E1:1", &[]),
            // Out of the closure, and then at the `and`.
            case("A -> all B until C -> (E and D=e)", "", "A1 B1 B2 C1 D1:5 B3 D2:1 E1:1", &["e1: a1b1e1d2 a1b1b2e1d2"]),
            case("A -> all strict B until C -> (E and D=e)", "", "A1 B1 B2 D1:5 B3 C1 D2:1 E1:1", &["e1: a1b1e1d2 a1b1b2e1d2"]),
            // In an alternative of an `or`, and beside it.
            case("A -> all B until C -> ((E and D=e) or F)", "", "A1 B1 D1:5 C1 B2 D2:1 E1:1 F1", &["e1: a1b1e1d2"]),
            case("A -> all B until C -> ((E and D=e) or F)", "", "A1 B1 D1:5 B2 C1 B3 F1", &["f1: a1b1f1 a1b1b2f1"]),
            case("A -> all B until D -> ((E and D=e) or F)", "", "A1 B1 D1:5 B2 D2:1 E1:1", &["e1: a1b1e1d2"]),
            case("A -> all B until D -> ((E and D=e) or F)", "", "A1 B1 D1:5 B2 F1", &["f1: a1b1f1"]),
            // It lists 20 events, and takes those that come after.
            case(
                "A -> all B until C=b -> (E and D=e)",
                "longest",
                "A1 B1 B2 B3 B4 B5 B6 B7 B8 B9 B10 B11 B12 B13 B14 B15 B16 B17 B18 B19 B20 D1:5 B21 B22:3 C1 B23:4 C2:4 B24 D2:1 E1:1",
                &["e1: a1b1b2b3b4b5b6b7b8b9b10b11b12b13b14b15b16b17b18b19b20e1d2+3"],
            ),
        ],
    ),
    (
        "`until`: a C that is read late ends the closure at its time, and what came after it leaves",
        &[
            case("A -> all B until C -> D", "", "A1@1 B1@2 B2@6 C1@4 D1@8", &["d1: a1b1d1"]),
            case("A -> all B until C -> D", "longest", "A1@1 B1@2 B2@3 B3@6 B4@7 C1@4 B5@8 D1@9", &["d1: a1b1b2d1"]),
            case("A -> all B until C -> D", "subsets", "A1@1 B1@2 B2@3 B3@6 C1@5 D1@8", &["d1: a1b2d1 a1b1d1 a1b1b2d1"]),
            case("A -> all B until C -> D", "by=k", "A1:1@1 B1:1@2 B2:1@6 C1:2@4 C2:1@5 D1:1@8", &["d1: a1b1d1"]),
            // At one time, the order in which they are read says which came first.
            case("A -> all B until C -> D", "", "A1@1 B1@2 B2@4 B3@6 C1@4 D1@8", &["d1: a1b1d1 a1b1b2d1"]),
            // The run goes on from the time of the last event that stays.
            case("A -> all B until C -> D", "", "A1@1 B1@2 B2@6 C1@4 D1@5", &["d1: a1b1d1"]),
            case("A -> all B until C -> D", "", "A1@1 B1@3 B2@6 C1@4 D1@2 D2@5", &["d2: a1b1d2"]),
            // Each run has its own, and one that began after the C goes on.
            case("A -> all B until C -> D", "", "A1@1 B1@2 A2@3 B2@4 A3@6 B3@7 C1@5 B4@8 D1@9", &["d1: a1b1d1 a1b1b2d1 a2b2d1 a3b3d1 a3b3b4d1"]),
            case("all B until C -> D", "", "B1@1 B2@6 C1@4 D1@8", &["d1: b1d1 b2d1"]),
            // One that the run had not come to the closure by ends nothing, nor one that
            // comes once the closure is over.
            case("A -> all B until C -> D", "", "A1@1 B1@3 B2@6 C1@2 D1@8", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all B until C -> D", "", "A1@1 B1@2 B2@6 C1@7 C2@4 D1@8", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all B until C -> each D", "", "A1@1 B1@2 B2@4 D1@5 B3@8 C1@3 D2@9", &["d1: a1b1d1 a1b1b2d1", "d2: a1b1d2"]),
            case("A -> all strict B until C -> D", "", "A1@1 B1@2 B2@6 C1@4 D1@8", &["d1: a1b1d1"]),
            case("A -> all strict B until C -> D", "", "A1@1 B1@2 B2@6 X1@7 C1@4 D1@8", &["d1: a1b1d1 a1b1b2d1"]),
            // Its condition reads the last event that stays. Where it says no, nothing leaves.
            case("A -> all B until C=b -> D", "", "A1@1 B1:1@2 B2:2@6 C1:1@4 B3:3@7 D1@8", &["d1: a1b1d1"]),
            case("A -> all B until C=b -> D", "", "A1@1 B1:1@2 B2:2@6 C1:2@4 B3:3@7 D1@8", &["d1: a1b1d1 a1b1b2d1 a1b1b2b3d1"]),
            case("A -> all B until C=b -> D", "longest", "A1@1 B1:1@2 B2:2@6 C1:2@4 C2:2@7 B3:3@8 D1@9", &["d1: a1b1b2d1"]),
            case("A -> all B until C=b -> D", "", "A1@1 B1:1@2 B2:2@6 C1:2@4 D1@5 D2@8", &["d1: a1b1d1"]),
            case("A -> all B until C>1 -> D", "", "A1@1 B1@2 B2@6 C1:1@4 B3@7 D1@8", &["d1: a1b1d1 a1b1b2d1 a1b1b2b3d1"]),
            // It can be of the closure's own type.
            case("A -> all B until B>5 -> D", "", "A1@1 B1:1@2 B2:2@6 B3:9@4 B4:3@7 D1@8", &["d1: a1b1d1"]),
            // The next step is offered it first.
            case("A -> all B until C -> C", "", "A1@1 B1@2 B2@6 C1@4", &["c1: a1b1c1"]),
            case("A -> all B until C -> C>1", "", "A1@1 B1@2 B2@6 C1:1@4 C2:2@8", &["c2: a1b1c2"]),
            case("A -> all B until C -> (C or D)", "", "A1@1 B1@2 B2@6 C1@4 D1@8", &["c1: a1b1c1"]),
            case("A -> all B until C -> ((D -> E) or F)", "", "A1@1 B1@2 D1@3 B2@6 C1@4 F1@8 E1@9", &["f1: a1b1f1"]),
            // At the end of the pattern. What was given stays given.
            case("A -> all B until C", "", "A1@1 B1@2 B2@6 C1@4 B3@7", &["b1: a1b1", "b2: a1b1b2"]),
            case("A -> all B until C", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@9", &["c1: a1b1"]),
            case("A -> all B until C", "subsets", "A1@1 B1@2 B2@3 B3@6 C1@5", &["c1: a1b2 a1b1 a1b1b2"]),
            case("A -> all B until C", "longest within=10 late=30", "A1@1 B1@2 B2@6 A2@20 C1@4", &["c1: a1b1"]),
            case("A -> all B until C", "longest within=10 late=30", "A1@1 B1@2 B2@6 A2@20 C1@12 A3@50", &["a3: a1b1b2"]),
            // Absences are watched as where it was read in time.
            case("A -> all B until C -> NOT D", "within=10", "A1@1 B1@2 B2@6 C1@4 A2@20", &["a2: a1b1"]),
            case("A -> all B until C -> NOT D", "longest within=10", "A1@1 B1@2 B2@6 C1@4 D1@5 A2@20", &[]),
            case("A -> all B until C -> NOT X -> D", "", "A1@1 B1@2 B2@6 C1@4 X1@5 D1@8", &[]),
            case("A -> all B until C -> NOT C -> D", "", "A1@1 B1@2 B2@6 C1@4 D1@8", &[]),
            case("A -> all B until C -> NOT D=b -> E", "", "A1@1 B1:1@2 B2:2@3 D1:2@4 B3:3@7 C1@5 E1@9", &["e1: a1b1e1"]),
            case("A -> all B until C -> NOT D=b -> E", "", "A1@1 B1:1@2 D1:1@3 B2:2@7 C1@5 E1@9", &[]),
            case("A -> all B until C=b -> NOT D=b -> E", "", "A1@1 B1:1@2 B2:2@6 D1:2@7 C1:2@4 B3:3@8 E1@9", &["e1: a1b1e1 a1b1b2b3e1"]),
            // Two closures.
            case("A -> all B until C -> all D until E", "longest", "A1@1 B1@2 B2@6 C1@4 D1@5 D2@9 E1@7", &["e1: a1b1d1"]),
            case("A -> all B until C -> all D until C -> F", "", "A1@1 B1@2 B2@6 C1@4 D1@5 C2@7 D2@8 F1@9", &["f1: a1b1d1f1"]),
            case("A -> all B until C -> all D until C -> F", "", "A1@1 B1@2 C1@3 D1@5 D2@8 C2@6 F1@9", &["f1: a1b1d1f1"]),
            case("A -> all B until C -> all D until C -> F", "", "A1@1 B1@2 C1@4 D1@6 D2@8 C2@5 F1@9", &["f1: a1b1d1f1 a1b1d1d2f1"]),
            // At an `and`, before or after the event that waits there.
            case("A -> all B until C -> (E and D=e)", "", "A1@1 B1@2 D1:5@3 B2@6 C1@4 B3@7 D2:1@8 E1:1@9", &["e1: a1b1e1d2"]),
            case("A -> all B until C -> (E and D=e)", "", "A1@1 B1@2 B2@6 D1:5@7 C1@4 B3@8 D2:1@9 E1:1@10", &["e1: a1b1e1d2"]),
            case("A -> all B until C -> (E and D=e)", "", "A1@1 B1@2 B2@6 D1:1@7 C1@4 E1:1@10", &["e1: a1b1e1d1"]),
            case("A -> all B until C -> (E and D=e)", "", "A1@1 B1@2 B2@6 D1:5@7 C1@4 D2:1@5 E1:1@10", &["e1: a1b1e1d2"]),
            case("A -> all B until C -> (E and D=e)", "", "A1@1 B1@2 D1:5@3 B2@4 B3@6 C1@5 D2:1@8 E1:1@9", &["e1: a1b1e1d2 a1b1b2e1d2"]),
            case("A -> all B until C -> (E and D=e)", "", "A1@1 B1@3 D1:5@4 B2@6 C1@2 D2:1@8 E1:1@9", &["e1: a1b1e1d2 a1b1b2e1d2"]),
            case("A -> all B until C=b -> (E and D=e)", "", "A1@1 B1:1@2 D1:5@3 B2:2@6 C1:1@4 B3:3@7 D2:1@8 E1:1@9", &["e1: a1b1e1d2"]),
            case("A -> all B until C=b -> (E and D=e)", "", "A1@1 B1:1@2 D1:5@3 B2:2@6 C1:2@4 B3:3@7 D2:1@8 E1:1@9", &["e1: a1b1e1d2 a1b1b2e1d2 a1b1b2b3e1d2"]),
            case("A -> all B until C=b -> (E and D=e)", "", "A1@1 B1:1@2 B2:2@6 D1:5@7 C1:2@4 D2:1@5 B3:3@8 D3:1@9 E1:1@10", &["e1: a1b1e1d2"]),
            case("A -> all B until D>5 -> (E and D=e)", "", "A1@1 B1@2 D1:5@3 B2@6 D2:9@4 B3@7 E1:9@8", &["e1: a1b1e1d2"]),
            case("A -> all B until D>5 -> (E and D=e)", "", "A1@1 B1@2 B2@6 D1:5@7 D2:9@4 B3@8 E1:9@9", &["e1: a1b1e1d2"]),
            case("A -> all B until E -> (E and D=e)", "", "A1@1 B1@2 D1:5@3 B2@6 E1:1@4 B3@7 D2:1@8", &["d2: a1b1e1d2"]),
            case("A -> all B until C -> ((E and D=e) or F)", "", "A1@1 B1@2 D1:5@3 B2@6 C1@4 B3@7 F1@8", &["f1: a1b1f1"]),
            // Past the 20 events that it lists, the last alone is known.
            case(
                "A -> all B until C -> D",
                "longest",
                "A1@1 B1@2 B2@3 B3@4 B4@5 B5@6 B6@7 B7@8 B8@9 B9@10 B10@11 B11@12 B12@13 B13@14 B14@15 B15@16 B16@17 B17@18 B18@19 B19@20 B20@21 B21@22 B22@30 C1@25 B23@31 D1@40",
                &["d1: a1b1b2b3b4b5b6b7b8b9b10b11b12b13b14b15b16b17b18b19b20d1+1"],
            ),
            case("A -> all B until C -> D", "longest", "A1@1 B1@2 B2@3 B3@4 B4@5 B5@6 B6@7 B7@8 B8@9 B9@10 B10@11 B11@12 B12@13 B13@14 B14@15 B15@16 B16@17 B17@18 B18@19 B19@20 B20@21 B21@22 B22@30 C1@10 D1@40", &["d1: a1b1b2b3b4b5b6b7b8b9d1"]),
            case(
                "A -> all B until C=b -> D",
                "longest",
                "A1@1 B1@2 B2@3 B3@4 B4@5 B5@6 B6@7 B7@8 B8@9 B9@10 B10@11 B11@12 B12@13 B13@14 B14@15 B15@16 B16@17 B17@18 B18@19 B19@20 B20@21 B21:1@22 B22:2@30 C1:2@25 C2:2@10 C3:1@31 B23:3@32 C4:3@33 B24@34 D1@40",
                &["d1: a1b1b2b3b4b5b6b7b8b9b10b11b12b13b14b15b16b17b18b19b20d1+3"],
            ),
            case(
                "A -> all B until C=b -> (E and D=e)",
                "longest",
                "A1@1 B1@2 B2@3 B3@4 B4@5 B5@6 B6@7 B7@8 B8@9 B9@10 B10@11 B11@12 B12@13 B13@14 B14@15 B15@16 B16@17 B17@18 B18@19 B19@20 B20@21 D1:5@22 B21:1@23 D2:6@24 B22:2@30 C1:2@26 C2:1@27 B23:3@31 D3:1@32 E1:1@33",
                &["e1: a1b1b2b3b4b5b6b7b8b9b10b11b12b13b14b15b16b17b18b19b20e1d3+1"],
            ),
            // One that opens a run opens it at its time, whether it ends the closure of another.
            case("C -> all B until C -> D", "", "C1@1 B1@2 B2@6 C2@4 B3@7 D1@8", &["d1: c1b1d1 c2b3d1"]),
            case("C -> all B until C -> D", "stnm", "C1@1 B1@2 B2@6 C2@4 B3@7 D1@8", &["d1: c1b1d1 c2b3d1"]),
            case("C -> all B until C -> C:d", "stnm", "C1@1 B1@2 B2@6 C2@4 B3@7 C3@8", &["c2: c1b1c2"]),
        ],
    ),
    (
        "a step that is read late ends the closure at its time, and what came after it leaves",
        &[
            case("A -> all B -> C", "", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@9", &["c1: a1b1c1"]),
            case("A -> all B -> C", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@9", &["c1: a1b1c1"]),
            case("A -> all B -> C", "longest", "A1@1 B1@2 B2@3 B3@6 C1@4", &["c1: a1b1b2c1"]),
            case("A -> all B -> C", "subsets", "A1@1 B1@2 B2@3 B3@6 C1@4", &["c1: a1b2c1 a1b1c1 a1b1b2c1"]),
            case("A -> all B -> C", "latest", "A1@1 B1@2 B2@6 C1@4", &["c1: a1b1c1"]),
            case("A -> all B -> C", "longest stnm", "A1@1 B1@2 B2@6 C1@4", &["c1: a1b1c1"]),
            // At one time, the two come as they were read.
            case("A -> all B -> C", "longest", "A1@1 B1@2 B2@4 B3@6 C1@4", &["c1: a1b1b2c1"]),
            // Each run has its own: for one that the C comes before, it is no step.
            case("all B -> C", "longest", "B1@1 B2@6 C1@4 B3@7 C2@9", &["c1: b1c1", "c2: b2b3c2 b3c2"]),
            case("A -> all B -> C", "longest", "A1@1 B1@4 B2@6 C1@3 B3@7 C2@9", &["c2: a1b1b2b3c2"]),
            // One that the step refuses leaves the closure whole.
            case("A -> all B -> C>1", "longest", "A1@1 B1@2 B2@6 C1:1@4 B3@7 C2:2@9", &["c2: a1b1b2b3c2"]),
            case("A -> all B -> C>1", "longest", "A1@1 B1@2 B2@6 C1:1@4 C2:2@5", &["c2: a1b1c2"]),
            // Asked of each event of the closure, those after it are not there.
            case("A -> all B -> C=b", "", "A1@1 B1:1@2 B2:2@3 B3:1@6 C1:1@4 C2:2@5", &["c1: a1b1c1", "c2: a1b1b2c2"]),
            case("A -> all B -> C=b", "", "A1@1 B1:1@2 B2:2@6 C1:2@4 B3:2@7 C2:2@9", &["c2: a1b1b2c2 a1b1b2b3c2"]),
            case("A -> all B -> C=b", "longest", "A1@1 B1:1@2 B2:2@6 C1:1@4", &["c1: a1b1c1"]),
            // In an `or`, of the last that waits: X1 has answered B2.
            case("A -> all B -> (C=b or D)", "not=X=b", "A1@1 B1:1@2 B2:2@3 X1:2@3 B3:3@6 C1:1@4", &["c1: a1b1c1"]),
            case("A -> all B -> (C=b or D)", "not=X=b", "A1@1 B1:1@2 B2:2@3 X1:2@3 B3:2@6 C1:2@4 D1@8", &["d1: a1b1d1 a1b1b2b3d1"]),
            case("A -> all B -> (C or D)", "not=X=b", "A1@1 B1:1@2 X1:1@3 B2:2@6 C1@4 D1@8", &["d1: a1b1b2d1"]),
            // What follows goes on from there.
            case("A -> all B -> C -> D", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 D1@5", &["d1: a1b1c1d1"]),
            case("A -> all B -> all C -> D", "longest", "A1@1 B1@2 B2@6 C1@3 C2@5 D1@8", &["d1: a1b1c1c2d1"]),
            // A trend begins with the last event of the run, as it was then.
            case("A -> all B -> all C>c -> D", "longest", "A1@1 B1:1@2 B2:5@6 C1:2@4 C2:3@7 D1@8", &["d1: a1b1c1c2d1"]),
            case("A -> all B -> all C>c -> D", "longest", "A1@1 B1:3@2 B2:1@6 C1:2@4 C2:4@7 D1@8", &["d1: a1b1b2c2d1"]),
            // After `each`, the run stays in its closure, which has the others still.
            case("A -> all B -> each C", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@9", &["c1: a1b1c1", "c2: a1b1b2b3c2"]),
            case("A -> all B -> each C -> D", "longest", "A1@1 B1@2 B2@6 C1@4 C2@5 D1@8", &["d1: a1b1c1d1 a1b1c2d1"]),
            // And its events wait as they did: X1 has answered B2.
            case("A -> all B -> NOT X=b -> each C", "", "A1@1 B1:1@2 B2:2@6 X1:2@7 C1@4 C2@9", &["c1: a1b1c1", "c2: a1b1c2"]),
            // So has the run before an `or` that the event begins.
            case("A -> all B -> (C or D)", "longest", "A1@1 B1@2 B2@6 C1@4 D1@8", &["c1: a1b1c1"]),
            case("A -> all B -> ((C -> E) or D)", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 E1@8", &["e1: a1b1c1e1"]),
            case("A -> all B -> ((C -> E) or D)", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 D1@8", &["d1: a1b1b2b3d1"]),
            // And the one whose `and` holds it, until an operand takes it.
            case("A -> all B -> (C and D)", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 D1@5", &["d1: a1b1c1d1"]),
            case("A -> all B -> (D and C=d)", "longest", "A1@1 B1@2 B2@6 C1:1@4 B3@7 D1:1@5", &["d1: a1b1d1c1"]),
            case("A -> all B -> (D>1 and C=d)", "longest", "A1@1 B1@2 B2@6 C1:2@4 B3@7 D1:1@5 D2:2@8", &["d2: a1b1d2c1"]),
            // Until then the closure goes on beside it, with the others, in a copy of the run too.
            case("A -> all B -> (C and D=c)", "longest", "A1@1 B1@2 B2@6 D1:2@4 C1:1@8 D2:1@9", &["d2: a1b1b2c1d2"]),
            case("A -> all B -> ((C and D=c) or E)", "longest", "A1@1 B1@2 B2@6 D1:2@4 C1:1@8 D2:1@9", &["d2: a1b1b2c1d2"]),
            case("A -> all B -> (C and D=c)", "longest", "A1@1 B1@2 B2@8 D1:2@9 C1:1@5 D2:1@6", &["d2: a1b1c1d2"]),
            case("A -> all B -> (C and D=c)", "longest", "A1@1 B1@2 B2@8 D1:2@9 D2:1@6 C1:1@5", &["c1: a1b1c1d2"]),
            // The event that it holds comes after the closure's first, and so do the operands.
            case("A -> all B -> (C and D=c)", "longest", "A1@1 B1@4 B2@8 D1:1@6 C1:1@3 C2:1@9", &["c2: a1b1c2d1"]),
            // The absence between the two holds up to it.
            case("A -> all B -> NOT X -> C", "longest", "A1@1 B1@2 B2@6 C1@4 X1@5", &["c1: a1b1c1"]),
            case("A -> all B -> NOT X -> C", "longest", "A1@1 B1@2 B2@6 X1@3 C1@4", &[]),
            case("A -> all B -> NOT C>1 -> C", "longest", "A1@1 B1@2 B2@6 C1:2@4", &["c1: a1b1c1"]),
            // Past the end of the run, by the clock of the closure.
            case("A -> all B -> C", "longest within=10 late=30", "A1@1 B1@2 B2@6 A2@20 C1@4", &["c1: a1b1c1"]),
            // A step that is to take the next event hides it.
            case("A -> all B -> strict C", "longest", "A1@1 B1@2 B2@6 C1@4 C2@9", &["c2: a1b1b2c2"]),
            // So does a closure that is over, and so does a trend.
            case("A -> all strict B -> C", "longest", "A1@1 B1@2 B2@6 X1@7 C1@4 C2@9", &["c2: a1b1b2c2"]),
            case("A -> all B>b -> C", "longest", "A1@1 B1:1@2 B2:2@6 C1@4 B3:3@7 C2@9", &["c2: a1b1b2b3c2"]),
            // It can be of the closure's own type, and so can what the gap before it forbids.
            case("A -> all B -> B>5:c", "longest", "A1@1 B1:1@2 B2:2@6 B3:9@4 B4:9@7", &["b3: a1b1b3"]),
            case("A -> all B -> NOT B>5 -> C", "longest", "A1@1 B1:1@2 B2:2@6 C1@4 C2@9", &["c1: a1b1c1"]),
            // What stands before the closure is over by then.
            case("A -> NOT X -> all B -> C", "longest", "A1@1 B1@2 B2@6 X1@7 C1@4", &["c1: a1b1c1"]),
            case("A -> strict all B -> C", "longest", "A1@1 B1@2 B2@6 X1@7 C1@4", &["c1: a1b1c1"]),
            // An absence that asks each event of the closure asks those that stay. One that reads the
            // key alone says one thing of them all.
            case("A -> all B -> NOT X=b -> C", "", "A1@1 B1:1@2 B2:2@5 X1:2@3 C1@4", &["c1: a1b1c1"]),
            case("A -> all B -> NOT X=b -> C", "", "A1@1 B1:1@2 B2:2@5 X1:1@3 C1@4", &[]),
            case("A -> all B -> C", "not=X=b", "A1@1 B1:1@2 B2:2@5 X1:2@3 C1@4", &["c1: a1b1c1"]),
            case("A -> all B -> NOT X=b -> C", "longest by=k", "A1:1@1 B1:1@2 B2:1@6 C1:1@4", &["c1: a1b1c1"]),
            case("A -> all B -> C", "longest not=X=a", "A1:1@1 B1:1@2 B2:2@6 X1:2@7 C1@4", &["c1: a1b1c1"]),
        ],
    ),
    (
        "a step that is read late is hidden where the pattern makes something of what was read meanwhile",
        &[
            // To break a closure, or what is to come next: what is hidden breaks nothing.
            case("A -> all strict B -> C", "longest", "A1@1 B1@2 B2@6 C1@4", &[]),
            case("A -> all strict B -> C>5", "", "A1@1 B1@2 B2@6 C1:1@4 B3@9 C2:9@8", &[]),
            case("A -> all strict B -> C>5", "", "A1@1 B1@2 C1:1@4 B2@6 B3@9 C2:9@8", &["c2: a1b1c2"]),
            case("A -> all B -> C -> strict D", "longest", "A1@1 B1@2 B2@6 C1@4 D1@7 C2@8 D2@9", &["d2: a1b1b2c2d2"]),
            case("A -> all B -> each C -> strict D", "longest", "A1@1 B1@2 B2@6 C1@4 D1@7 C2@8 D2@9", &["d2: a1b1b2c2d2"]),
            case("A -> all B -> (C and E) -> strict D", "longest", "A1@1 B1@2 B2@6 C1@4 E1@7 D1@8 C2@9 D2@10", &["d2: a1b1b2e1c2d2"]),
            case("A -> all B -> C -> E -> strict D", "longest", "A1@1 B1@2 B2@6 C1@4 E1@7 D1@8", &[]),
            case("A -> all B -> all strict C -> D", "longest", "A1@1 B1@2 B2@6 C1@4 C2@7 D1@8", &["d1: a1b1b2c2d1"]),
            case("A -> all B -> C -> all strict E -> D", "longest", "A1@1 B1@2 B2@6 C1@4 C2@7 E1@8 D1@9", &["d1: a1b1b2c2e1d1"]),
            // To forbid what follows, or to end a closure there.
            case("A -> all B -> C -> NOT X -> D", "longest", "A1@1 B1@2 B2@6 X1@7 C1@4 D1@8", &[]),
            case("A -> all B -> C -> NOT X -> D", "longest", "A1@1 B1@2 B2@6 C1@4 C2@7 D1@8", &["d1: a1b1b2c2d1"]),
            case("A -> all B -> C -> NOT X", "longest within=10", "A1@1 B1@2 B2@6 X1@7 C1@4 A2@20", &[]),
            case("A -> all B -> C -> NOT X", "longest within=10", "A1@1 B1@2 B2@6 C1@4 C2@7 A2@20", &["a2: a1b1b2c2"]),
            case("A -> all B -> (C or D) -> NOT X", "longest within=10", "A1@1 B1@2 B2@6 C1@4 D1@7 A2@20", &["a2: a1b1b2d1"]),
            case("A -> all B -> all C until X=c -> D", "longest", "A1@1 B1@2 B2@6 X1:5@7 C1:5@4 C2:5@8 D1@9", &["d1: a1b1b2c2d1"]),
            case("A -> all B -> C -> all D until X -> E", "longest", "A1@1 B1@2 B2@6 C1@4 C2@7 D1@8 E1@9", &["e1: a1b1b2c2d1e1"]),
            // A `.not()` reads what the step takes, or one past it.
            case("A -> all B -> C -> D", "longest not=X=c", "A1@1 B1@2 B2@6 X1:5@7 C1:5@4 D1@8", &[]),
            case("A -> all B -> C -> D -> E", "longest not=X=d", "A1@1 B1@2 B2@6 X1:5@7 C1@4 D1:5@5 E1@8", &[]),
            case("A -> all B -> (C:x and D) -> E", "longest not=X=x", "A1@1 B1@2 B2@6 X1:5@7 C1:5@4 D1@5 E1@8", &[]),
        ],
    ),
    (
        "a step that is read late is hidden where an absence has read the last event of the closure",
        &[
            case("A -> all B -> NOT X=b -> C", "longest", "A1@1 B1:1@2 B2:2@5 X1:1@3 C1@4", &[]),
            case("A -> all B -> C", "longest not=X=b", "A1@1 B1:1@2 B2:2@5 X1:1@3 C1@4", &[]),
            case("A -> all B -> C -> D", "longest not=X=b", "A1@1 B1:1@2 B2:2@5 X1:1@3 C1@4 D1@8", &[]),
            // Each event of the last closure is asked, and the last of another.
            case("A -> all B -> NOT X=b -> all C", "", "A1@1 B1:1@2 B2:2@5 X1:1@3 C1@4", &[]),
            case("A -> all B -> all C -> D", "not=X=b", "A1@1 B1:1@2 B2:2@5 X1:1@3 C1@4 D1@8", &[]),
        ],
    ),
    (
        "a step that is read late is hidden where the pattern reads the closure's type again past it",
        &[
            case("A -> all B -> C -> B:d", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@8 B4@9", &["b4: a1b1b2b3c2b4"]),
            case("A -> all B -> C -> B:d", "", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@8 B4@9", &["b4: a1b1c2b4 a1b1b2c2b4 a1b1b2b3c2b4"]),
            case("A -> all B -> C -> D -> B:e", "longest", "A1@1 B1@2 B2@6 C1@4 C2@7 D1@8 B3@9", &["b3: a1b1b2c2d1b3"]),
            case("A -> all B -> NOT X -> C -> B:d", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@8 B4@9", &["b4: a1b1b2b3c2b4"]),
            case("A -> all B -> each C -> B:d", "longest", "A1@1 B1@2 B2@6 C1@4 C2@8 B3@9", &["b3: a1b1b2c2b3"]),
            case("A -> all B -> C -> all B:d -> E", "longest", "A1@1 B1@2 B2@6 C1@4 C2@8 B3@9 E1@10", &["e1: a1b1b2c2b3e1"]),
            case("A -> all B -> all B>5:c -> E", "longest", "A1@1 B1:1@2 B2:2@6 B3:9@4 B4:9@8 E1@10", &["e1: a1b1b2b4e1"]),
            // In an alternative of an `or`, past it, or in an `and`.
            case("A -> all B -> ((C -> B:d) or E)", "longest", "A1@1 B1@2 B2@6 C1@4 C2@8 B3@9", &["b3: a1b1b2c2b3"]),
            case("A -> all B -> ((C -> B:d) or E)", "longest", "A1@1 B1@2 B2@6 E1@4 E2@8", &["e2: a1b1b2e2"]),
            case("A -> all B -> (C or D) -> B:e", "longest", "A1@1 B1@2 B2@6 C1@4 D1@8 B3@9", &["b3: a1b1b2d1b3"]),
            case("A -> all B -> (C and D) -> B:e", "longest", "A1@1 B1@2 B2@6 C1@4 C2@7 D1@8 B3@9", &["b3: a1b1b2c2d1b3"]),
            case("A -> all B -> (C and B=c:d)", "longest", "A1@1 B1@2 B2:1@6 C1:1@4 C2:2@7 B3:2@8", &["b3: a1b1b2c2b3"]),
            case("A -> all B -> (C or B>5:d)", "longest", "A1@1 B1:1@2 B2:2@6 C1@4 B3:9@7", &["b3: a1b1b2b3"]),
            case("A -> all B -> (B>5:d or C)", "longest", "A1@1 B1:1@2 B2:2@6 C1@4 B3:9@7", &["b3: a1b1b2b3"]),
            // At `each`, where the run stays in its closure.
            case("A -> all B -> each B>5:d", "longest", "A1@1 B1:1@2 B2:2@6 B3:9@4 B4:9@8", &["b4: a1b1b2b4"]),
            case("A -> all B -> NOT X=b -> each B>5:d", "", "A1@1 B1:1@2 B2:2@6 X1:2@7 B3:9@4 B4:9@8", &["b4: a1b1b4"]),
            case("A -> all B -> C -> (B:d and E)", "longest", "A1@1 B1@2 B2@6 C1@4 C2@7 E1@8 B3@9", &["b3: a1b1b2c2e1b3"]),
            // One that is not taken changes nothing for the next one.
            case("A -> all B -> (C and D=c) -> B:e", "longest", "A1@1 B1:1@2 B2:2@6 D1:1@7 C1:1@4 C2:1@5 B3:3@8", &[]),
            case("A -> all B until E>8 -> (C and D=c) -> B:e", "longest", "A1@1 B1:1@2 B2:2@6 D1:1@7 E1:5@4 C1:1@5 B3:3@8", &[]),
            // To forbid it, or to end another closure.
            case("A -> all B -> C -> NOT B -> D", "longest", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@8 D1@9", &["d1: a1b1b2b3c2d1"]),
            case("A -> all B -> C -> NOT B", "longest within=20", "A1@1 B1@2 B2@6 C1@4 C2@8 A2@30", &["a2: a1b1b2c2"]),
            case("A -> all B -> C -> all D until B -> E", "longest", "A1@1 B1@2 B2@6 C1@4 C2@7 D1@8 E1@9", &["e1: a1b1b2c2d1e1"]),
            case("A -> all B -> all C until B=c -> D", "longest", "A1@1 B1@2 B2:5@6 C1:5@4 C2@7 D1@9", &["d1: a1b1b2c2d1"]),
        ],
    ),
    (
        "a step that is read late is hidden where an event that leaves the closure would be in no run",
        &[
            case("all B -> C", "longest stnm", "B1@1 B2@6 C1@4 B3@7 C2@9", &["c2: b1b2b3c2"]),
            case("all B -> C", "longest", "B1@1 B2@6 C1@4 B3@7 C2@9", &["c1: b1c1", "c2: b2b3c2 b3c2"]),
            case("all B -> C", "stnm", "B1@1 B2@6 C1@4 B3@7 C2@9", &["c2: b1c2 b1b2c2 b1b2b3c2"]),
            case("all B -> C", "longest stnm by=k", "B1:1@1 B2:2@2 B3:1@6 C1:1@4 C2:2@7 C3:1@9", &["c2: b2c2", "c3: b1b3c3"]),
            case("all B -> (C and D)", "longest stnm", "B1@1 B2@6 C1@4 D1@5 C2@8 D2@9", &["d2: b1b2c2d2"]),
            case("B:x -> all B -> C", "longest stnm", "B1@1 B2@2 B3@6 C1@4 B4@7 C2@9", &["c2: b1b2b3b4c2"]),
            case("(A or B:x) -> all B -> C", "longest stnm", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@9", &["c2: a1b1b2b3c2"]),
            // Elsewhere a B that no run has taken opens none.
            case("A -> all B -> C", "longest stnm", "A1@1 B1@2 B2@6 C1@4 B3@7 C2@9", &["c1: a1b1c1"]),
        ],
    ),
    (
        "`until` beside the other words",
        &[
            case("A -> strict all B until C -> D", "", "A1 B1 X1 B2 C1 B3 D1", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> strict all B until C -> D", "", "A1 X1 B1 D1", &[]),
            case("A -> all strict B until C -> D", "", "A1 B1 X1 B2 C1 D1", &["d1: a1b1d1"]),
            case("A -> all strict B until C -> D", "", "A1 B1 B2 C1 B3 D1", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all strict B until B>5", "longest", "A1 B1:1 B2:9 A2 B3:1 X1", &["b2: a1b1", "x1: a2b3"]),
            // The C is one of the events that the pattern reads.
            case("A -> all B until C -> strict D", "", "A1 B1 C1 D1", &[]),
            case("A -> all B until C -> strict D", "", "A1 B1 B2 D1 C1", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all B until C -> D", "latest", "A1 B1 A2 B2 C1 B3 D1", &["d1: a2b2d1"]),
            case("A -> all B until C -> D", "stnm", "A1 B1 B2 C1 B3 D1", &["d1: a1b1d1 a1b1b2d1"]),
            case("A -> all B until C -> D", "stnm", "A1 B1 C1 A2 B2 C2 B3 D1", &["d1: a1b1d1 a2b2d1"]),
            case("A -> all B until C -> D", "stnm longest", "A1 C1 B1 A2 B2 B3 C2 B4 D1", &["d1: a2b2b3d1"]),
            case("A -> all B until C -> D", "not=E", "A1 B1 C1 E1 D1", &[]),
            case("A -> all B until C -> D", "not=E=b", "A1 B1:1 B2:2 C1 E1:2 D1", &["d1: a1b1d1"]),
            case("A -> all B until C=b -> D", "not=E=b", "A1 B1:1 B2:2 E1:2 C1:1 B3:3 C2:3 B4 D1", &["d1: a1b1d1 a1b1b2b3d1"]),
            // It lists 20 events, and takes those that come after.
            case(
                "A -> all B until C -> D",
                "longest",
                "A1 B1 B2 B3 B4 B5 B6 B7 B8 B9 B10 B11 B12 B13 B14 B15 B16 B17 B18 B19 B20 B21 B22 C1 B23 D1",
                &["d1: a1b1b2b3b4b5b6b7b8b9b10b11b12b13b14b15b16b17b18b19b20d1+2"],
            ),
            case(
                "A -> all B until C=b -> D",
                "longest",
                "A1 B1 B2 B3 B4 B5 B6 B7 B8 B9 B10 B11 B12 B13 B14 B15 B16 B17 B18 B19 B20 B21 B22:3 C1 B23:4 C2:4 B24 D1",
                &["d1: a1b1b2b3b4b5b6b7b8b9b10b11b12b13b14b15b16b17b18b19b20d1+3"],
            ),
        ],
    ),
];

/// `engine`, for the words of [`Case::how`]: an emission or a selection mode, the time that
/// events come late by, the key, the most open runs, or what a `.not()` forbids.
pub fn set(mut engine: SaseEngine, how: &str) -> SaseEngine {
    for word in how.split_whitespace() {
        let (word, said) = word.split_once('=').unwrap_or((word, ""));
        let number = || said.parse().expect("a number");
        engine = match word {
            "within" => engine,
            "longest" => engine.with_emission_mode(EmissionMode::Longest),
            "subsets" => engine.with_emission_mode(EmissionMode::Subsets),
            "stnm" => engine.with_strategy(SelectionStrategy::SkipTillNextMatch),
            "latest" => engine.with_latest(),
            "late" => engine.with_max_out_of_orderness(Duration::from_secs(number())),
            "by" => engine.with_partition_by(said.to_string()),
            "most" => engine.with_max_runs(number() as usize),
            "not" => {
                let (event_type, condition, _) = event_of(said);
                engine.with_negation(event_type.to_string(), condition.map(predicate))
            }
            other => panic!("no such word: {other}"),
        };
    }
    engine
}

/// The `within` that `how` writes, in seconds.
pub fn within(how: &str) -> Option<u64> {
    let mut words = how.split_whitespace();
    let within = words.find_map(|word| word.strip_prefix("within="))?;
    Some(within.parse().expect("seconds"))
}

/// A match as [`Case::gives`] writes it, with how many events it has that it does not list.
pub fn listed(found: &MatchResult) -> String {
    let names = found.stack.iter().map(|entry| name(&entry.event));
    let names: String = names.collect();
    match found.unlisted {
        0 => names,
        unlisted => format!("{names}+{unlisted}"),
    }
}

/// The parts of `text` that `by` separates, outside its parentheses.
fn split<'t>(text: &'t str, by: &str) -> Vec<&'t str> {
    let (mut parts, mut from, mut depth) = (Vec::new(), 0, 0);
    for (at, read) in text.char_indices() {
        depth += i32::from(read == '(') - i32::from(read == ')');
        if depth == 0 && at >= from && text[at..].starts_with(by) {
            parts.push(&text[from..at]);
            from = at + by.len();
        }
    }
    parts.push(&text[from..]);
    parts
}

/// The alias of each step of `text` that takes events, and whether the step is a closure.
pub fn steps(text: &str) -> Vec<(String, bool)> {
    let read = text.replace(['(', ')'], "");
    let own = |part: &str| part.split(" until ").next().map(str::to_string);
    let read: Vec<String> = read.split(" -> ").filter_map(own).collect();
    let parts = read
        .iter()
        .map(String::as_str)
        .flat_map(|part| part.split(" and "));
    let parts = parts.flat_map(|part| part.split(" or "));
    let taking = parts.filter(|part| !part.starts_with("NOT"));
    let step = |part: &str| {
        let event = part.rsplit(' ').next().expect("an event");
        (event_of(event).2, part.contains("all "))
    };
    taking.map(step).collect()
}

/// A step's event, taken apart: its type, what its `k` is compared with, and its alias.
fn event_of(text: &str) -> (&str, Option<(&str, &str)>, String) {
    let (read, alias) = text.split_once(':').unwrap_or((text, ""));
    let (ty, condition) = read.split_at(1);
    let alias = match alias {
        "" => ty.to_lowercase(),
        alias => alias.to_string(),
    };
    let condition = (!condition.is_empty()).then(|| condition.split_at(1));
    (ty, condition, alias)
}

/// `k` compared by `is` with the `k` of the alias `of`, or with a number.
fn predicate((is, of): (&str, &str)) -> Predicate {
    let op = match is {
        "=" => CompareOp::Eq,
        ">" => CompareOp::Gt,
        other => panic!("no such comparison: {other}"),
    };
    let field = || "k".to_string();
    match of.parse() {
        Ok(value) => Predicate::Compare {
            field: field(),
            op,
            value: Value::Int(value),
        },
        Err(_) => Predicate::CompareRef {
            field: field(),
            op,
            ref_alias: of.to_string(),
            ref_field: field(),
        },
    }
}

/// The pattern that `text` writes ([`Case::pattern`]).
pub fn pattern(text: &str) -> SasePattern {
    let steps = split(text, " -> ");
    if steps.len() > 1 {
        return P::seq(steps.into_iter().map(pattern).collect());
    }
    for (word, joined) in [
        (" or ", P::or as fn(_, _) -> _),
        (" and ", P::and as fn(_, _) -> _),
    ] {
        let parts = split(text, word);
        if parts.len() > 1 {
            let parts = parts.into_iter().map(pattern);
            return parts.reduce(joined).expect("a part");
        }
    }
    if let Some(inside) = text.strip_prefix('(').and_then(|t| t.strip_suffix(')')) {
        return pattern(inside);
    }
    if let Some((closure, end)) = text.split_once(" until ") {
        let (event_type, condition, _) = event_of(end);
        let end = SasePattern::Event {
            event_type: event_type.to_string(),
            predicate: condition.map(predicate),
            alias: None,
        };
        return P::until(pattern(closure), end);
    }
    let mut words: Vec<&str> = text.split(' ').collect();
    let (event_type, condition, alias) = event_of(words.pop().expect("an event"));
    let event = SasePattern::Event {
        event_type: event_type.to_string(),
        predicate: condition.map(predicate),
        alias: Some(alias),
    };
    let beside = |step, word| match word {
        "strict" => P::strict(step),
        "all" => P::one_or_more(step),
        "each" => P::each(step),
        "NOT" => P::not(step),
        other => panic!("no such word: {other}"),
    };
    words.into_iter().rev().fold(event, beside)
}

/// The same in VPL.
pub fn vpl(text: &str) -> String {
    let steps = split(text, " -> ");
    if steps.len() > 1 {
        let steps: Vec<String> = steps.into_iter().map(vpl).collect();
        return steps.join(" -> ");
    }
    for word in [" or ", " and "] {
        let parts = split(text, word);
        if parts.len() > 1 {
            let parts: Vec<String> = parts.into_iter().map(vpl).collect();
            return parts.join(word);
        }
    }
    if let Some(inside) = text.strip_prefix('(').and_then(|t| t.strip_suffix(')')) {
        return format!("({})", vpl(inside));
    }
    if let Some((closure, end)) = text.split_once(" until ") {
        let end = vpl(&format!("NOT {end}"));
        return format!("{} until {}", vpl(closure), end.trim_start_matches("NOT "));
    }
    let (words, event) = text.rsplit_once(' ').unwrap_or(("", text));
    let (event_type, condition, alias) = event_of(event);
    let condition = condition.map(|(is, of)| {
        let is = if is == "=" { "==" } else { is };
        let of = match of.parse::<i64>() {
            Ok(value) => value.to_string(),
            Err(_) => format!("{of}.k"),
        };
        format!(" where k {is} {of}")
    });
    // An absence takes no event: it has no alias.
    let named = if words.ends_with("NOT") {
        String::new()
    } else {
        format!(" as {alias}")
    };
    let step = format!(
        "{words} {event_type}{}{named}",
        condition.unwrap_or_default()
    );
    step.trim_start().to_string()
}
