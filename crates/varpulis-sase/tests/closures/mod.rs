//! What a closure gives with `strict` around it: a table of cases, which the engine plays
//! whole here, and the runtime, from the text of a program, cut after each event
//! (`varpulis-runtime/tests/strict_and_closures.rs`).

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
/// and `C>0` compare otherwise, and `B:c` is `B as c`. The words after it are those of
/// [`set`]. An event is `B2:3@5`, of type `B` and called `b2`, with 3 as its `k` (0 where none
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
    let parts = read.split(" -> ").flat_map(|part| part.split(" and "));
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
