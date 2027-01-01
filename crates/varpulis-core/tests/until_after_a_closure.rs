//! What the checks say of `until C` after a closure (`A -> all B until C`): where it ends
//! nothing (E096), and of the event that it names, which is checked as that of an absence in
//! the same place, whether the closure starts a pattern or follows a step.

use varpulis_core::validate::session_reads::unbounded_reads;
use varpulis_core::validate::{validate, Severity};
use varpulis_parser::parse;

const EVENTS: &str = "\
event A:\n    v: int\n    k: str\n    own: int\n\
event B:\n    v: int\n    k: str\n\
event C:\n    v: int\n    k: str\n\
event D:\n    v: int\n    k: str\n";

/// What the checks say of `vpl`, but for the length of the list of a closure (W003): the code,
/// the message and the hint of each.
fn said(vpl: &str) -> Vec<(&'static str, String, String)> {
    let source = format!("{EVENTS}{vpl}");
    let program = parse(&source).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let said = validate(&source, &program).diagnostics.into_iter();
    said.filter(|d| d.code != Some("W003"))
        .map(|d| {
            let is_an_error = d.severity == Severity::Error;
            let code = d.code.unwrap_or("none");
            assert_eq!(code.starts_with('E'), is_an_error, "{code}\n{vpl}");
            (code, d.message, d.hint.unwrap_or_default())
        })
        .collect()
}

/// The programs that hold `steps`: a stream that writes them, and one that reads them by the
/// name of a pattern. `then`: the operators after them.
fn both(steps: &str, then: &str) -> [String; 2] {
    [
        format!("stream S = {steps}\n    .within(5m){then}\n    .emit(x: 1)\n"),
        format!("pattern P = {steps} within 5m\nstream S = P{then}\n    .emit(x: 1)\n"),
    ]
}

/// Each writing that `until` does not go with is refused once, with what to write.
#[test]
fn an_until_is_refused_where_it_ends_nothing() {
    let no_closure = (
        "`until C` after `B`, which is no closure",
        "`until` ends a closure: write `all B until C` for each `B` before the first `C`, or \
         `B -> C` for one `B`, then `C`",
    );
    let trend = "`until C` on a trend of `B`";
    let last = "a trend ends at the first event of its group that does not continue it: remove \
                `until C`";
    let before = "a trend that does not end the pattern skips the events that do not continue it: \
                  remove `until C`";
    let each = (
        "`each` and `until C` on `B`",
        "with `each B` the match goes on from each `B` by itself: write `all B until C`, or, in a \
         named pattern, `NOT C -> each B` for each `B` before the first `C`",
    );
    let at_each = (
        "every `B` ends `all B until B`",
        "say which of them does, `all B until B where …`; for one `B`, write `B`",
    );
    let strict = "under `.strict()` a closure ends at the first event that it does not take: \
                  remove one of the two";
    for (steps, then, (message, hint)) in [
        ("A as a -> B as b until C", "", no_closure),
        (
            "A as a -> B where v > 1 as b until C where v > b.v -> D",
            "",
            no_closure,
        ),
        ("A as a -> strict B as b until C -> D", "", no_closure),
        ("A as a -> each B as b until C", "", each),
        (
            "A as a -> all B.increasing(v) as b until C",
            "",
            (trend, last),
        ),
        (
            "A as a -> all B.decreasing(v) as b until C -> D",
            "",
            (trend, before),
        ),
        (
            "A as a -> all B where v > b.v as b until C",
            "",
            (trend, last),
        ),
        (
            "A as a -> all B where v > b.v as b until C -> D",
            "",
            (trend, before),
        ),
        (
            "A as a -> all B as b until C -> D",
            "\n    .strict()",
            ("`.strict()` on a sequence with `all B until C`", strict),
        ),
        (
            "all A as a until C -> D",
            "\n    .strict()",
            ("`.strict()` on a sequence with `all A until C`", strict),
        ),
        ("A as a -> all B as b until B", "", at_each),
        ("A as a -> all strict B as b until B -> D", "", at_each),
        ("all B as b until B -> D", "", at_each),
    ] {
        for vpl in both(steps, then) {
            let said = said(&vpl);
            let [(code, m, h)] = &said[..] else {
                panic!("{said:#?}\n{vpl}");
            };
            assert_eq!(
                (*code, m.as_str(), h.as_str()),
                ("E096", message, hint),
                "{vpl}"
            );
        }
    }
    // A named pattern alone writes an absence among its steps, and a stream alone a `.not()`.
    for (vpl, message, hint) in [
        (
            "pattern P = A as a -> NOT B until C -> D within 5m\n",
            "`until C` on `NOT B`",
            "an absence is watched until the step after it comes: write `NOT B -> C`",
        ),
        (
            "stream S = A as a -> D as d\n    .not(B until C where v > 1)\n    .within(5m)\n    \
             .emit(x: 1)\n",
            "`.not(B until C)`",
            "a `.not()` cancels a match at the first event that it names: remove `until C`",
        ),
    ] {
        let said = said(vpl);
        let [(code, m, h)] = &said[..] else {
            panic!("{said:#?}\n{vpl}");
        };
        assert_eq!(
            (*code, m.as_str(), h.as_str()),
            ("E096", message, hint),
            "{vpl}"
        );
    }
    // `each` and `all` do not go together, whatever ends the closure: that is said alone.
    for vpl in both("A as a -> each all B as b until C", "") {
        let said = said(&vpl);
        assert!(matches!(&said[..], [("E095", ..)]), "{said:#?}\n{vpl}");
    }
}

/// `until` goes with a closure at any place of a sequence, with `strict` on either side of its
/// `all`, under each other mode. One that ends the pattern loads without a bound in time.
#[test]
fn an_until_goes_with_any_closure_but_a_trend() {
    for steps in [
        "A as a -> all B as b until C",
        "A as a -> all B as b until C -> D",
        "A as a -> all B as b until C -> C as c",
        "A as a -> all B as b until B where v > 5",
        "A as a -> all B as b until A",
        "A as a -> strict all B as b until C -> D",
        "A as a -> all strict B as b until C -> D",
        "all A as a until C -> D",
        "all strict A as a until C -> all B as b until D",
        "A as a -> all B until C where v > a.v and k == a.k",
        "A as a -> all B as b until C where v > b.v",
        "A as a -> all B as b until C where v > C.v or v < b.v -> D",
    ] {
        for mode in ["", "each", "longest", "subsets", "stnm"] {
            let then = match mode {
                "" => String::new(),
                mode => format!("\n    .{mode}()"),
            };
            for vpl in both(steps, &then) {
                assert_eq!(said(&vpl), [], "{vpl}");
            }
        }
    }
}

/// Under `.subsets()` a match has any of the events of a closure, and the end of a later one can
/// read none of them (E056). What ends a closure reads the last event of its own.
#[test]
fn under_subsets_an_end_reads_no_closure_but_its_own() {
    let steps = "A as a -> all B as b until C -> all D as d until C where v > b.v and v > d.v";
    for vpl in both(steps, "\n    .subsets()") {
        let said = said(&vpl);
        let [("E056", message, _)] = &said[..] else {
            panic!("{said:#?}\n{vpl}");
        };
        let says = "the `where` of `until C` reads `b.v`, and under `.subsets()` a match has any";
        assert!(message.starts_with(says), "{message}\n{vpl}");
    }
    for mode in ["each", "longest"] {
        for vpl in both(steps, &format!("\n    .{mode}()")) {
            assert_eq!(said(&vpl), [], "{vpl}");
        }
    }
}

/// With no bound in time, a start is kept until the event that ends its closure (W045), unless
/// the closure ends at the first event that it refuses.
#[test]
fn with_no_bound_a_start_is_kept_until_the_event_that_ends_its_closure() {
    let kept = |by: &str| {
        format!(
            "a start that no {by} is kept, and once the engine holds as many as it may, it drops \
             each new start"
        )
    };
    let ends = |end: &str| Some(kept(&format!("`{end}` ends")));
    let step = Some(kept("later step completes"));
    for (steps, expected) in [
        ("A as a -> all B as b until C", ends("C")),
        ("A as a -> all B as b until B where v > 5", ends("B")),
        ("A as a -> strict all B as b until C", ends("C")),
        ("A as a -> all strict B as b until C", step.clone()),
        ("A as a -> strict all strict B as b until C", None),
        ("all A as a until C", ends("C")),
        ("all strict A as a until C", None),
        ("A as a -> all B as b until C -> D", step.clone()),
        ("all A as a until C -> D", step),
    ] {
        for mode in ["each", "longest", "subsets"] {
            let written = format!("stream S = {steps}\n    .{mode}()\n    .emit(x: 1)\n");
            let named =
                format!("pattern P = {steps}\nstream S = P\n    .{mode}()\n    .emit(x: 1)\n");
            for vpl in [written, named] {
                // A closure alone is a named pattern.
                if !(steps.contains("->") || vpl.starts_with("pattern")) {
                    continue;
                }
                let said = said(&vpl);
                match &expected {
                    None => assert_eq!(said, [], "{vpl}"),
                    Some(kept) => {
                        let [("W045", message, _)] = &said[..] else {
                            panic!("{said:#?}\n{vpl}");
                        };
                        assert!(message.ends_with(kept.as_str()), "{message}\n{vpl}");
                    }
                }
            }
        }
    }
}

/// The places of an end: after the closure that starts a sequence, after that of a later step,
/// and the same in a named pattern. `{end}` stands for the event and its condition.
const PLACES: [&str; 4] = [
    "stream S = all A as a until {end} -> D as d\n    .within(5m)\n    .emit(x: 1)\n",
    "stream S = D as d0 -> all A as a until {end} -> D as d\n    .within(5m)\n    .emit(x: 1)\n",
    "pattern P = all A as a until {end} -> D as d within 5m\nstream S = P\n    .emit(x: 1)\n",
    "pattern P = D as d0 -> all A as a until {end} -> D as d within 5m\nstream S = P\n    \
     .emit(x: 1)\n",
];

/// The event that ends a closure is checked as that of an absence in the same place, wherever
/// the closure stands.
#[test]
fn the_event_that_ends_a_closure_is_checked_as_that_of_an_absence() {
    for (before, end, code, message) in [
        ("", "Zed", "E033", "undefined event type or stream 'Zed'"),
        (
            "",
            "Zed where v > 1",
            "E033",
            "undefined event type or stream 'Zed'",
        ),
        (
            "pattern Q = A -> B within 5m\n",
            "Q",
            "E041",
            "pattern 'Q' is read as an event type here",
        ),
        (
            "event Low:\n    k: str\nstream Lows = C\n    .where(v < 3)\n    .emit as Low (k: k)\n",
            "Lows",
            "E043",
            "reads 'Lows', whose events are `Low` events",
        ),
        ("", "S", "E042", "stream 'S' reads its own name"),
        (
            "stream Keys = C\n    .select(k)\n",
            "Keys where v > 1",
            "E055",
            "`v` has no value here: the results of `Keys` hold `k` and nothing else",
        ),
        (
            "",
            "C where v > d.v",
            "E039",
            "the `where` of `until C` reads `d.`: `d` is bound by a later step",
        ),
        (
            "",
            "C where v > zz.v",
            "W034",
            "the `where` of `until C` reads `zz.`: no step before it is named `zz`, and 'C' \
             declares no field `zz`",
        ),
        (
            "",
            "C where a > 1",
            "W034",
            "reference to undeclared field 'a' on event 'C'",
        ),
        (
            "",
            "C where v",
            "W061",
            "the condition of the `where` of `until C` is a bare identifier 'v'",
        ),
        (
            "",
            "C where \"a\" * v > 1",
            "E062",
            "`\"a\" * v` has no value",
        ),
        ("", "C where nosuch(v)", "E050", "nosuch"),
    ] {
        for place in PLACES {
            let vpl = format!("{before}{}", place.replace("{end}", end));
            // A pattern is no stream: it reads itself through none.
            if code == "E042" && place.starts_with("pattern") {
                continue;
            }
            let said = said(&vpl);
            let found: Vec<_> = said.iter().filter(|(c, ..)| *c == code).collect();
            let [(_, m, _)] = found[..] else {
                panic!("{code}: {said:#?}\n{vpl}");
            };
            assert!(m.contains(message), "{m}\n{vpl}");
            assert_eq!(said.len(), 1, "{said:#?}\n{vpl}");
        }
    }
    // What the condition reads: its own event, the steps before, and the last event taken.
    for end in [
        "C where v > 1 and k == a.k",
        "C where v > C.v",
        "C where a.v > 3",
    ] {
        for place in PLACES {
            let vpl = place.replace("{end}", end);
            assert_eq!(said(&vpl), [], "{vpl}");
        }
    }
    // A step before the closure is read too; the condition of an earlier end reads no later step.
    let vpl = "stream S = D as d -> all A as a until C where v > d.v -> all B as b until C where \
               v > a.v and v > d.v\n    .within(5m)\n    .emit(x: 1)\n";
    assert_eq!(said(vpl), []);
    let vpl = "pattern P = D as d -> all A as a until C where v > b.v -> B as b within 5m\n";
    let found = said(vpl);
    let [("E039", _, hint)] = &found[..] else {
        panic!("{found:#?}");
    };
    assert_eq!(
        hint,
        "the condition after `until` reads the aliases of the steps before, and that of the \
         closure that it ends: compare in the later step"
    );
}

/// A `.where()` before a `->` is the condition of the step that it follows. After the `until` of
/// a closure, a reader can take it for that of either, and it is refused, with where each of the
/// two is written. What is written there loads, and so does a `.where()` of the match.
#[test]
fn a_where_after_an_until_is_refused() {
    let stream =
        |steps: &str| format!("stream S = {steps} -> D as d\n    .within(5m)\n    .emit(x: 1)\n");
    let why = "`.where(…)` after `until C` can be read as the condition of the closure or as that \
               of its end";
    for (before, closure, after) in [
        ("", "all A{} as a until C", ""),
        (
            "",
            "all strict A{} until C where v > 1",
            "\n    .partition_by(k)",
        ),
        ("D as d0 -> ", "all A{} as a until C", ""),
        ("D as d0 -> ", "all strict A{} until C where v > 1", ""),
        (
            "D as d0 -> all D as d1 until C -> ",
            "all A{} as a until C",
            "",
        ),
    ] {
        let alone = closure.replace("{}", "");
        // An `A` alone has the field. What a step reads of its own alias is not said as well.
        let named = closure.contains(" as a").then_some("a.own > 1");
        for condition in std::iter::once("own > 1").chain(named) {
            let vpl = stream(&format!(
                "{before}{alone}{after}\n    .where({condition})\n   "
            ));
            let said = said(&vpl);
            let [("E096", message, hint)] = &said[..] else {
                panic!("{said:#?}\n{vpl}");
            };
            assert_eq!(message, why, "{vpl}");
            let (written, _) = closure.split_once(" C").expect("an end");
            let written = format!("{} C", written.replace("{}", " where …"));
            let place = match before {
                "" => {
                    format!("name the pattern, where it has a place: `pattern P = {written} -> …`")
                }
                _ => format!("write `{written}`"),
            };
            let says = format!("for its end, write `until C where …`. For the closure, {place}");
            assert_eq!(hint, &says, "{vpl}");
        }
        // As the hint writes it.
        let filtered = closure.replace("{}", " where own > 1");
        if before.is_empty() {
            let named = format!("pattern P = {filtered} -> D as d within 5m\n");
            assert_eq!(said(&named), [], "{named}");
        } else {
            let vpl = stream(&format!("{before}{filtered}"));
            assert_eq!(said(&vpl), [], "{vpl}");
        }
    }
    let of_the_match = "stream S = A as a -> all B as b until C\n    .where(b.v > 1)\n    \
                        .within(5m)\n    .emit(x: 1)\n";
    assert_eq!(said(of_the_match), [], "{of_the_match}");
}

/// To end a closure at one of several events, a stream names them: the grammar takes the word
/// after the end for an operator between steps, or for one of its condition.
#[test]
fn an_until_names_one_event() {
    let either = "To end it at whichever of several events comes first, name a stream of them, \
                  `stream End = merge(C, D)`, and write `all B until End`";
    for (steps, code, message, hint) in [
        (
            "A as a -> all B until C or D",
            "E035",
            "`all B until C` inside `and` / `or`",
            "a closure is a step of its own: put it before or after the `and` / `or` with `->`. ",
        ),
        (
            "A as a -> all B until C where v > 1 or D",
            "W038",
            "the `where` of `until C` reads `D`, an event type, as a value",
            "a `where` takes `and` / `or` into its filter. ",
        ),
    ] {
        let vpl = format!("pattern P = {steps} within 5m\n");
        let found = said(&vpl);
        let [(c, m, h)] = &found[..] else {
            panic!("{found:#?}\n{vpl}");
        };
        let hint = format!("{hint}{either}");
        assert_eq!((*c, m.as_str(), h), (code, message, &hint), "{vpl}");
    }
    let vpl = "stream End = merge(C, D)\nstream S = A as a -> all B as b until End\n    \
               .within(5m)\n    .emit(x: 1)\n";
    assert_eq!(said(vpl), []);
    // An alias that some alternatives of an `or` have, read by the condition of an end.
    let vpl = "pattern P = (C as c or D as d) -> all B as b until A where v > c.v within 5m\n";
    let found = said(vpl);
    let [("W037", message, _)] = &found[..] else {
        panic!("{found:#?}");
    };
    assert!(message.starts_with("alias 'c' is bound by only some alternatives"));
}

/// A stream that nothing reads but as the end of a closure is read, and its circle is seen.
#[test]
fn a_stream_that_ends_a_closure_is_read() {
    for place in PLACES {
        let read = format!(
            "stream High = C\n    .where(v > 5)\n{}",
            place.replace("{end}", "High")
        );
        assert_eq!(said(&read), [], "{read}");
    }
    let unread = "stream High = C\n    .where(v > 5)\nstream S = A\n    .emit(x: v)\n";
    assert!(matches!(&said(unread)[..], [("W004", ..)]));
}

/// A pattern whose closure ends at an event waits for either of the two in a step of its own,
/// but where it starts with the closure: time closes it as it closes an absence (E017).
#[test]
fn a_session_window_read_as_an_end_is_refused_as_an_absence_is() {
    let reads = |vpl: &str| {
        let source = format!("{EVENTS}stream W = C\n    .window(session: 10s)\n{vpl}");
        unbounded_reads(&parse(&source).unwrap()).len()
    };
    for (steps, refused) in [
        ("all A as a until W -> D", 0),
        ("B as b -> all A as a until W -> D", 1),
        ("all A as a -> all B as b until W -> D", 1),
    ] {
        for vpl in both(steps, "") {
            assert_eq!(reads(&vpl), refused, "{vpl}");
        }
    }
    let absent = "pattern P = B as b -> NOT W -> D within 5m\nstream S = P\n    .emit(x: 1)\n";
    assert_eq!(reads(absent), 1);
    // Under `.longest()`, a closure that ends the pattern gives its match as time passes.
    for vpl in both("B as b -> all A as a until W", "\n    .longest()") {
        assert_eq!(reads(&vpl), 1, "{vpl}");
    }
}
