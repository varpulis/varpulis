//! `strict` and closures. Before `all`, the word is said of the closure's first event
//! (`A -> strict all B`); after `all`, of the events that follow it (`A -> all strict B`):
//! an event that the closure does not take ends the closure, and not the run. And `until`, the
//! event that ends a closure (`A -> all B until C`).
//!
//! Each case runs on the engines of [`common::engines`]. An engine asks nothing of the type
//! of what it is given: a host gives a pattern the types that it reads.

#[allow(dead_code)] // the runtime reads the cases as VPL
mod closures;
#[allow(dead_code)] // the other tables use the rest
mod common;

use std::sync::Arc;
use std::time::Duration;

use closures::{listed, pattern, set, within, CASES};
use common::{engines, events, name};
use varpulis_core::event_time::TIME_UNREADABLE_FIELD;
use varpulis_sase::{
    CompareOp, EmissionMode, PatternBuilder as P, Predicate, SaseEngine, SasePattern,
    SelectionStrategy,
};

/// What `engine` gives for each event of `text` that completes something.
fn given(engine: &mut SaseEngine, text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    for event in events(text) {
        let found = engine.process_shared(Arc::new(event.clone()));
        if !found.is_empty() {
            let found: Vec<String> = found.iter().map(listed).collect();
            lines.push(format!("{}: {}", name(&event), found.join(" ")));
        }
    }
    lines
}

/// `text`, the events of a run that A1 opens, with another type for each B that comes after
/// the event that closed `all strict B`: the first, once the closure has a B, that is no B
/// that `fits`.
fn without_the_later(text: &str, fits: impl Fn(&str) -> bool) -> String {
    let (mut open, mut closed) = (false, false);
    let read = text.split_whitespace().map(|word| {
        let taken = word.starts_with('B') && fits(word) && !closed;
        closed |= open && !taken;
        open |= taken;
        if closed && word.starts_with('B') {
            word.replacen('B', "X", 1)
        } else {
            word.to_string()
        }
    });
    read.collect::<Vec<_>>().join(" ")
}

/// What follows the closure in the patterns drawn.
const THEN: [&str; 20] = [
    // Under `.each()` alone: in the other modes, the end of the closure gives its match.
    "",
    " -> C",
    " -> strict C",
    " -> each C",
    " -> NOT D -> C",
    " -> C -> D",
    " -> (C and D)",
    " -> (D and C=d)",
    " -> ((D and C=d) or (E -> C))",
    " -> (C or (D -> E))",
    " -> C=b",
    " -> C>b -> D",
    " -> each C=b",
    " -> NOT D=b -> C",
    " -> all C -> D",
    " -> all strict C -> D",
    " -> all C>c -> D",
    " -> NOT D -> strict all C -> E",
    " -> NOT D -> (C or (E -> C))",
    " -> NOT D -> (C and D=c)",
];

/// Of these, those where the `and` holds an event that comes before the one that it reads: a C,
/// and a D.
const HOLDS: [&str; 2] = [" -> (D and C=d)", " -> NOT D -> (C and D=c)"];

/// Numbers below the one asked, drawn from `state`.
fn picker(mut state: u64) -> impl FnMut(usize) -> usize {
    move |n| {
        state = state.wrapping_mul(6_364_136_223_846_793_005);
        state = state.wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) as usize % n
    }
}

/// For one run, `all strict B` gives what `all B` gives on the events without the B's that
/// come after the one that closed it.
#[test]
fn a_closed_closure_reads_the_events_without_the_b_s_that_come_later() {
    let mut pick = picker(11);
    let (mut matches, mut changed) = (0, 0);
    for round in 0..800 {
        let then = THEN[round % THEN.len()];
        let condition = ["", "=a"][pick(2)];
        // Before `all` too: both patterns have it.
        let first = ["", "", "strict "][pick(3)];
        let mode = match pick(3) {
            0 if !then.is_empty() => EmissionMode::Longest,
            1 if !then.is_empty() => EmissionMode::Subsets,
            _ => EmissionMode::Each,
        };
        let words: Vec<String> = (1..=4 + pick(8))
            .map(|at| {
                let ty = ["B", "B", "B", "C", "D", "E", "X"][pick(7)];
                format!("{ty}{at}:{}", pick(2))
            })
            .collect();
        let text = format!("A0:0 {}", words.join(" "));
        let read = without_the_later(&text, |b| condition.is_empty() || b.ends_with(":0"));
        let with_the_word = format!("A -> {first}all strict B{condition}{then}");
        let without = format!("A -> {first}all B{condition}{then}");
        let plain = engines(&pattern(&without));
        for ((which, engine), (_, plain)) in
            engines(&pattern(&with_the_word)).into_iter().zip(plain)
        {
            let expected = given(&mut plain.with_emission_mode(mode), &read);
            assert_eq!(
                given(&mut engine.with_emission_mode(mode), &text),
                expected,
                "{with_the_word}, {mode:?}, {which}\n{text}\nread as\n{read}"
            );
            matches += expected.len();
            changed += usize::from(read != text);
        }
    }
    assert!(matches > 1_000 && changed > 2_500, "{matches} {changed}");
}

/// What comes before the closure with an end in the patterns drawn.
const BEFORE: [&str; 9] = [
    "",
    "",
    " -> NOT D",
    " -> F",
    " -> all F",
    " -> all F until E",
    " -> all F until E",
    " -> all F until X",
    " -> all F until E -> NOT D",
];

/// Whether an event with `k` fits `condition`, in a run that A0 opened with 0 and whose closure
/// took one with `last` as its last.
fn fits(k: &str, condition: &str, last: Option<&str>) -> bool {
    match condition {
        "" => true,
        "=a" => k == "0",
        "=b" => last == Some(k),
        more => k > more.trim_start_matches('>'),
    }
}

/// The type of the event `word` of a log, and its `k`.
fn read(word: &str) -> (&str, &str) {
    let (_, k) = word.split_once(':').expect("a number");
    (&word[..1], k)
}

/// `text`, the events of a run that A0 opens, with another type for each B from the first
/// event on that fits `end`, past the step `before` the closure `all B{condition}`: from the
/// first event of that step on, or past the one that ended it where that step is a closure
/// with an end of its own. Until then, a B that fits `end` is of neither. And the places of the
/// first event of the closure and of the one that ends it, where it took one by then.
fn without_those_past(
    text: &str,
    before: &str,
    condition: &str,
    end: &str,
) -> (String, Option<(usize, usize)>) {
    let (_, its_end) = before.split_once(" until ").unwrap_or_default();
    let (mut began, mut waits) = (!before.contains('F'), !before.contains('F'));
    let (mut last, mut ended) = (None, false);
    let (mut from, mut to) = (None, None);
    let words = text.split_whitespace().enumerate().map(|(place, word)| {
        let (ty, k) = read(word);
        let is_an_end = *ty == end[..1] && fits(k, &end[1..], last);
        let taken = ty == "B" && began && !is_an_end && fits(k, condition, last);
        if waits && is_an_end && !ended {
            (ended, to) = (true, Some(place));
        }
        from = from.or(taken.then_some(place));
        began |= ty == "F";
        // The closure before is over at its end, or at the first event that this one takes.
        waits |= began && (its_end.is_empty() || its_end.starts_with(ty) || taken);
        if ty == "B" && (ended || (is_an_end && began)) {
            return word.replacen('B', "Y", 1);
        }
        last = Some(k).filter(|_| taken).or(last);
        word.to_string()
    });
    let words: Vec<String> = words.collect();
    (words.join(" "), from.zip(to).filter(|(from, to)| from < to))
}

/// For one run, `all B until C` gives what `all B` gives on the events without the B's from
/// the first C on that comes past the step before.
#[test]
fn a_closure_with_an_end_reads_the_events_without_the_b_s_past_it() {
    let mut pick = picker(64_001);
    // Lines of matches, and logs read with another type for some of their B's: where the step
    // before has no end of its own, and where it has one.
    let (mut matches, mut changed) = ([0, 0], [0, 0]);
    for round in 0..1_600 {
        let then = THEN[round % THEN.len()];
        let beside = then.contains(" and ");
        let before = BEFORE[pick(BEFORE.len()) * usize::from(!beside || pick(3) == 0)];
        let mut strict = || ["", "", "strict "][pick(3)];
        let (first, others) = (strict(), strict());
        let condition = ["", "=a"][pick(2)];
        let end = ["E", "E>0", "E=a", "E=b", "C", "C>0", "D", "B>1", "B=b"][pick(9)];
        let mode = match pick(3) {
            0 if !then.is_empty() => EmissionMode::Longest,
            1 if !then.is_empty() => EmissionMode::Subsets,
            _ => EmissionMode::Each,
        };
        let strategy = match pick(3) {
            0 => SelectionStrategy::SkipTillNextMatch,
            _ => SelectionStrategy::SkipTillAnyMatch,
        };
        // Where the closure ends beside an `and` is seen once two events wait there, one on each
        // side of the end.
        let shape = ["B", "C", &end[..1], "B", "C", "D"];
        let long = 5 + pick(9);
        let words: Vec<String> = (0..long)
            .map(|at| {
                let drawn = ["B", "B", "B", "B", "C", "C", "D", "E", "F", "X"][pick(10)];
                let as_drawn = !beside || pick(5) == 0;
                let ty = if as_drawn {
                    drawn
                } else {
                    shape[at * shape.len() / long]
                };
                format!("{ty}{}:{}", at + 1, pick(3))
            })
            .collect();
        let text = format!("A0:0 {}", words.join(" "));
        let (read, _) = without_those_past(&text, before, condition, end);
        let without = format!("A{before} -> {first}all {others}B{condition}");
        let with_the_word = format!("{without} until {end}{then}");
        let plain = engines(&pattern(&format!("{without}{then}")));
        for ((which, engine), (_, plain)) in
            engines(&pattern(&with_the_word)).into_iter().zip(plain)
        {
            let lines = |engine: SaseEngine, text: &str| {
                let engine = engine.with_emission_mode(mode).with_strategy(strategy);
                given(&mut { engine }, text)
            };
            let expected = lines(plain, &read);
            assert_eq!(
                lines(engine, &text),
                expected,
                "{with_the_word}, {mode:?}, {strategy:?}, {which}\n{text}\nread as\n{read}"
            );
            let of = usize::from(before.contains("until"));
            matches[of] += expected.len();
            changed[of] += usize::from(read != text);
        }
    }
    let enough = |found: [usize; 2], least: [usize; 2]| found[0] > least[0] && found[1] > least[1];
    let seen = enough(matches, [1_000, 200]) && enough(changed, [1_500, 250]);
    assert!(seen, "{matches:?} {changed:?}");
}

/// An event that ends the closure and that is read late gives what it gives read in time, where
/// the run has read by then events of the closure alone, or others that say nothing to what it
/// waits for.
#[test]
fn an_end_read_late_gives_what_it_gives_in_time() {
    let mut pick = picker(64_002);
    // Lines of matches, and logs where some of the closure's events may leave it: in all, and
    // where an event may wait in the `and` after it when the end is read.
    let (mut matches, mut left, mut beside) = (0, 0, 0);
    for round in 0..2_800 {
        let then = match pick(4) {
            0 => HOLDS[pick(2)],
            _ => THEN[round % THEN.len()],
        };
        let before = BEFORE[pick(BEFORE.len())];
        let (first, others) = (["", "strict "][pick(2)], ["", "", "strict "][pick(3)]);
        let condition = ["", "=a"][pick(2)];
        let end = ["E", "E>0", "E=a", "E=b", "C", "C>0", "D", "B>1"][pick(8)];
        let mode = match pick(3) {
            0 => EmissionMode::Longest,
            1 => EmissionMode::Subsets,
            // What the closure gives as it takes an event stays given.
            _ if then.is_empty() => continue,
            _ => EmissionMode::Each,
        };
        if then.contains("all strict C") && end.starts_with('C') {
            // What leaves the closure is not read again after it, where it would end this one.
            continue;
        }
        let strategy = match pick(3) {
            0 => SelectionStrategy::SkipTillNextMatch,
            _ => SelectionStrategy::SkipTillAnyMatch,
        };
        // An event of this type waits in the `and`, before any that it compares itself with. The
        // D that an absence forbids comes before the C that ends it where it is read before.
        let waits = match then {
            _ if !others.is_empty() => "none",
            _ if then == HOLDS[0] => "C",
            _ if then == HOLDS[1] && !end.starts_with('C') => "D",
            _ => "none",
        };
        // What the pattern reads, in its order, with events of the closure on each side of the end.
        let of_before = ["F", "E", "X"]
            .into_iter()
            .filter(|ty| before.contains(*ty));
        let of_it = ["B", "B", waits, &end[..1], "B", waits, "B"];
        let shape = of_before.chain(of_it).chain(["C", "D", "E"]);
        let mut words: Vec<String> = (1..)
            .zip(shape)
            .map(|(at, asked)| {
                let drawn = ["B", "B", "C", "D", "E", "F", "X"][pick(7)];
                let as_drawn = asked == "none" || pick(5) == 0;
                format!("{}{at}:{}", if as_drawn { drawn } else { asked }, pick(3))
            })
            .collect();
        words.insert(0, "A0:0".to_string());
        let (_, at) = without_those_past(&words.join(" "), before, condition, end);
        let Some((from, at)) = at else { continue };
        let is_taken = |word: &String| {
            let (ty, k) = read(word);
            ty == "B" && fits(k, condition, None)
        };
        if !others.is_empty() && !words[from..at].iter().all(is_taken) {
            // Another event had ended it by then.
            continue;
        }
        // Any event says something where the run is to take the next one.
        let strict = !others.is_empty() || then.contains("strict");
        let says_nothing = |word: &String| {
            let (ty, k) = read(word);
            let of_the_closure = ty == "B" && (!strict || is_taken(word));
            let is_an_end = *ty == end[..1] && fits(k, &end[1..], None);
            (of_the_closure || ty == waits || (ty == "X" && !strict)) && !is_an_end
        };
        let may = words[at + 1..].iter().take_while(|word| says_nothing(word));
        let may = may.count();
        if may == 0 {
            continue;
        }
        let behind = 1 + pick(may);
        for (time, word) in words.iter_mut().enumerate() {
            *word += &format!("@{}", time + 1);
        }
        let in_time = words.join(" ");
        words[at..=at + behind].rotate_left(1);
        let late = words.join(" ");

        let text = format!("A{before} -> {first}all {others}B{condition} until {end}{then}");
        let (read_in_time, read_late) = (engines(&pattern(&text)), engines(&pattern(&text)));
        for ((which, engine), (_, other)) in read_late.into_iter().zip(read_in_time) {
            // Whichever event completes them: the end can be what the step after waits for.
            let found = |engine: SaseEngine, text: &str| {
                let engine = engine.with_emission_mode(mode).with_strategy(strategy);
                let lines = given(&mut { engine }, text).into_iter();
                let matches =
                    lines.map(|line| line.split_once(": ").expect("a name").1.to_string());
                matches.collect::<Vec<_>>()
            };
            let expected = found(other, &in_time);
            assert_eq!(
                found(engine, &late),
                expected,
                "{text}, {mode:?}, {strategy:?}, {which}\n{late}"
            );
            matches += expected.len();
        }
        let before_it = || words[..at + behind].iter().map(|word| read(word).0);
        if before_it().skip(at).any(|ty| ty == "B") {
            left += 1;
            beside += usize::from(before_it().any(|ty| ty == waits));
        }
    }
    let seen = matches > 1_000 && left > 500 && beside > 100;
    assert!(seen, "{matches} {left} {beside}");
}

/// An event whose time was not read came where it was read. It leaves the closure with one that
/// was read before it, and does not say that the run had begun by the time of the end.
#[test]
fn an_event_without_a_time_leaves_with_those_read_before_it() {
    for (text, without_a_time, expected) in [
        ("A1@1 B1@2 B2@6 B3@7 C1@4 D1@8", "b3", "d1: a1b1d1"),
        ("A1@1 B1@2 B2@3 B3@6 C1@4 D1@8", "b2", "d1: a1b1d1 a1b1b2d1"),
        ("A1@5 B1@6 B2@7 C1@3 D1@8", "b1", "d1: a1b1d1 a1b1b2d1"),
    ] {
        for (which, mut engine) in engines(&pattern("A -> all B until C -> D")) {
            let mut lines = Vec::new();
            for mut event in events(text) {
                if name(&event) == without_a_time {
                    event = event.with_field(TIME_UNREADABLE_FIELD, true);
                }
                let found = engine.process_shared(Arc::new(event.clone()));
                if !found.is_empty() {
                    let found: Vec<String> = found.iter().map(listed).collect();
                    lines.push(format!("{}: {}", name(&event), found.join(" ")));
                }
            }
            assert_eq!(
                lines,
                [expected],
                "{text}, {without_a_time} without a time, {which}"
            );
        }
    }
}

/// The end of a closure is no step of the pattern: read late, it is not counted among the steps
/// that came out of order, whether it ends a closure or none. An event of the closure is.
#[test]
fn an_end_read_late_is_no_step_out_of_order() {
    for (text, count) in [
        ("A1@1 B1@3 B2@6 C1@4", 0),
        ("A1@1 B1@3 B2@6 C1@2", 0),
        ("A1@1 B1@3 B2@6 B3@4", 1),
    ] {
        for (which, mut engine) in engines(&pattern("A -> all B until C -> D")) {
            assert!(given(&mut engine, text).is_empty(), "{which}, {text}");
            assert_eq!(engine.total_steps_out_of_order, count, "{which}, {text}");
        }
    }
}

/// A step read late that takes the event at its time is no loss, nor is one that refuses it there,
/// whatever it says of what the closure took since. It is one where it stays hidden and the step
/// would have taken it then, and where the closure would have taken it.
#[test]
fn what_a_step_read_late_is_counted_as() {
    for (steps, text, count) in [
        ("A -> all B -> C", "C1@4", 0),
        ("A -> all B -> C", "C1@1", 1),
        ("A -> all B -> C=b", "C1:1@4", 0),
        ("A -> all B -> C=b", "C1:2@4", 0),
        ("A -> all B -> all C>c -> D", "C1:1@4", 0),
        ("A -> all B -> C>5:c -> B:d", "C1:1@4", 0),
        // Hidden, for what may come between the step and the absence, or the next B.
        ("A -> all B -> C=b -> NOT X -> D", "C1:1@4", 1),
        ("A -> all B -> C=b -> NOT X -> D", "C1:2@4", 0),
        ("A -> all B -> (C=b or D) -> NOT X -> E", "C1:2@4", 0),
        ("A -> all B -> all C>c -> NOT X -> D", "C1:2@4", 1),
        ("A -> all B -> all C>c -> NOT X -> D", "C1:1@4", 0),
        ("A -> all B -> C -> B:d", "C1@4", 1),
        // The closure would have taken this one.
        ("A -> all B -> B>5:c -> D", "B3:1@4", 1),
        ("A -> all B -> B>5:c -> D", "B3:9@4", 0),
    ] {
        for how in ["", "longest"] {
            for (which, engine) in engines(&pattern(steps)) {
                let mut engine = set(engine, how);
                given(&mut engine, &format!("A1:1@1 B1:1@2 B2:2@6 {text}"));
                let counted = engine.total_steps_out_of_order;
                assert_eq!(counted, count, "{which}, {how}, {steps}, {text}");
            }
        }
    }
}

/// Of the events past its list, a closure knows the last alone. One that ends it at a time before
/// that of the last can leave others there that came after it: the run is counted. It is not where
/// none can have.
#[test]
fn a_closure_cut_past_its_list_is_counted() {
    // The list is full, from 2 s to 21 s.
    let listed = (1..=20).map(|n| format!("B{n}@{}", n + 1));
    let listed = listed.collect::<Vec<_>>().join(" ");
    let names = (1..=20).map(|n| format!("b{n}"));
    let names = names.collect::<Vec<_>>().concat();
    for (steps, text, gives, count) in [
        (
            "A -> all B until C -> D",
            "B21@22 B22@23 C1@24 D1@30",
            "d1+2",
            0,
        ),
        (
            "A -> all B until C -> D",
            "B21@22 B22@25 C1@24 D1@30",
            "d1+1",
            1,
        ),
        ("A -> all B until C -> D", "B21@25 C1@24 D1@30", "d1", 0),
        // What its condition reads of the closure is the last that is known: counted whatever
        // it says.
        (
            "A -> all B until C>5 -> D",
            "B21@22 B22@25 C1@24 D1@30",
            "d1+2",
            0,
        ),
        (
            "A -> all B until C=b -> D",
            "B21@22 B22@25 C1:5@24 D1@30",
            "d1+2",
            1,
        ),
        // An operand of the `and` after it ends it too: D2 was read after B23.
        (
            "A -> all B until C -> (E and D=e)",
            "B21@22 D1:1@23 B22@24 B23@27 D2:2@26 E1:2@30",
            "e1d2+2",
            1,
        ),
        // So does a step after the closure.
        ("A -> all B -> C", "B21@22 B22@23 C1@24", "c1+2", 0),
        ("A -> all B -> C", "B21@22 B22@25 C1@24", "c1+1", 1),
        // One refused by what it reads of the closure is counted: B21 may be what it is compared
        // with. One refused by itself is not.
        (
            "A -> all B -> C=b",
            "B21@22 B22@25 C1:5@24 C2@30",
            "c2+2",
            1,
        ),
        (
            "A -> all B -> C>5",
            "B21@22 B22@25 C1:5@24 C2:6@30",
            "c2+2",
            0,
        ),
        (
            "A -> all B -> (C>5 or D=b)",
            "B21@22 B22@25 C1:5@24 D1@30",
            "d1+2",
            0,
        ),
        (
            "A -> all B -> (C>5 or C=b:d)",
            "B21@22 B22@25 C1:5@24 C2:6@30",
            "c2+2",
            1,
        ),
        (
            "A -> all B -> (D=b and E)",
            "B21@22 B22@25 D1:5@24 D2@30 E1@31",
            "d2e1+2",
            1,
        ),
    ] {
        for (which, engine) in engines(&pattern(steps)) {
            let mut engine = set(engine, "longest");
            let found = given(&mut engine, &format!("A1@1 {listed} {text}"));
            let last = text.split_whitespace().last().expect("an event");
            let last = last.split([':', '@']).next().expect("a name");
            let expected = format!("{}: a1{names}{gives}", last.to_lowercase());
            assert_eq!(found, [expected], "{which}, {steps}, {text}");
            assert_eq!(engine.late_runs_cut(), count, "{which}, {steps}, {text}");
        }
    }
}

/// Under `.each()` a step that compares itself with the closure asks each event that it lists:
/// which of the others came before one read late changes nothing to what it says.
#[test]
fn a_step_that_asks_each_event_counts_no_run_it_refuses() {
    // B22 alone comes after C1.
    let listed = (1..=22).map(|n| format!("B{n}@{}", 2 * n));
    let listed = listed.collect::<Vec<_>>().join(" ");
    for (steps, count) in [("A -> all B -> C=b", 0), ("A -> all B -> (C=b or D)", 1)] {
        for (which, mut engine) in engines(&pattern(steps)) {
            let found = given(&mut engine, &format!("A1@1 {listed} C1:5@43"));
            assert!(found.is_empty(), "{which}, {steps}: {found:?}");
            assert_eq!(engine.late_runs_cut(), count, "{which}, {steps}");
        }
    }
}

/// Nor is one past the list among those that wait under `.each()`: an operand after the closure
/// reads the last that waits, listed as it is.
#[test]
fn a_step_read_late_reads_the_last_event_that_waits() {
    // X1 has answered B5. Past the list, B21 and B22 come before C1, and B23 after it.
    let listed = (1..=22).map(|n| format!("B{n}:{n}@{}", 2 * n));
    let listed = listed.collect::<Vec<_>>().join(" ");
    let steps = "A -> all B -> NOT X=b -> (C=b or D)";
    for (k, takes) in [(20, true), (22, false), (23, false)] {
        let text = format!("A1@1 {listed} X1:5@45 B23:23@50 C1:{k}@47");
        for (which, mut engine) in engines(&pattern(steps)) {
            let found = given(&mut engine, &text);
            assert_eq!(!found.is_empty(), takes, "{which}, {k}: {found:?}");
        }
    }
}

/// What an `until` read late has leave a closure is in the runs of its own that these events
/// have opened. Where an event that a run has taken opens none it is in no run, and the run that
/// it leaves is counted.
#[test]
fn a_closure_whose_later_events_are_in_no_run_is_counted() {
    for (steps, how, text, gives, count) in [
        (
            "all B until C -> D",
            "longest",
            "B1@1 B2@6 C1@4 B3@7 D1@9",
            "d1: b1d1 b2b3d1 b3d1",
            0,
        ),
        (
            "all B until C -> D",
            "longest stnm",
            "B1@1 B2@6 C1@4 B3@7 D1@9",
            "d1: b1d1 b3d1",
            1,
        ),
        // Nothing leaves it.
        (
            "all B until C -> D",
            "longest stnm",
            "B1@1 B2@2 C1@4 B3@7 D1@9",
            "d1: b1b2d1 b3d1",
            0,
        ),
        // Nor is one that ends nothing counted.
        (
            "all B until C=b -> D",
            "longest stnm",
            "B1@1 B2@6 C1:5@4 B3@7 D1@9",
            "d1: b1b2b3d1",
            0,
        ),
        // A B that leaves would open no run.
        (
            "A -> all B until C -> D",
            "longest stnm",
            "A1@1 B1@2 B2@6 C1@4 D1@9",
            "d1: a1b1d1",
            0,
        ),
        (
            "B:x -> all B until C -> D",
            "longest stnm",
            "B1@1 B2@2 B3@6 C1@4 D1@9",
            "d1: b1b2d1",
            1,
        ),
        (
            "(A and B:x) -> all B until C -> D",
            "longest stnm",
            "A1@1 B1@2 B2@3 B3@6 C1@4 D1@9",
            "d1: a1b1b2d1",
            1,
        ),
        // A pattern that is one closure holds one run at a time.
        (
            "all B until C",
            "longest",
            "B1@1 B2@6 B3@7 C1@4",
            "c1: b1",
            1,
        ),
        ("all B until C", "longest", "B1@1 B2@2 C1@4", "c1: b1b2", 0),
    ] {
        for (which, engine) in engines(&pattern(steps)) {
            let mut engine = set(engine, how);
            assert_eq!(
                given(&mut engine, text),
                [gives],
                "{which}, {steps}, {text}"
            );
            assert_eq!(
                engine.late_runs_cut(),
                count,
                "{which}, {steps}, {how}, {text}"
            );
        }
    }
}

/// A step read late that ends the closure before it is taken, and is none out of order. One that
/// stays hidden is, where the step would have taken it at its own time.
#[test]
fn a_step_read_late_is_counted_where_it_is_hidden() {
    for (steps, how, count) in [
        ("A -> all B -> C", "", 0),
        ("A -> all B -> C", "stnm", 0),
        ("A -> all B -> C -> B:d", "", 1),
        ("A -> all B -> strict C", "", 1),
        ("A -> all B>b -> C", "", 1),
        // What leaves the closure would be in no run.
        ("B:x -> all B -> C", "stnm", 1),
        ("(A and B:x) -> all B -> C", "stnm", 1),
        ("(A or B:x) -> all B -> C", "stnm", 1),
        // Compared with B2, the last of the closure at the time of C1, and not with B3.
        ("A -> all B -> C=b -> B:d", "", 1),
        ("A -> all B -> strict C=b", "", 1),
        ("A -> all B>b -> C=b", "", 1),
        ("B:x -> all B -> C=b", "stnm", 1),
        ("A -> all B -> (D and C=b) -> B:d", "", 1),
        ("A -> all B -> C>2 -> B:d", "", 0),
        // What was read meanwhile would have had something to say.
        ("A -> all B -> C -> strict D", "", 1),
        ("A -> all B -> all strict C -> D", "", 1),
        ("A -> all B -> C -> NOT D -> E", "", 1),
        ("A -> all B -> all C until D -> E", "", 1),
        ("A -> all B -> C -> D", "not=X=c", 1),
        ("A -> all B -> C>2 -> NOT D -> E", "", 0),
        // Or has said it of the last event of the closure.
        ("A -> all B -> NOT X=b -> C", "longest", 1),
        ("A -> all B -> NOT X=b -> C", "", 0),
        ("A -> all B -> C", "longest not=X=b", 1),
        ("A -> all B -> C", "not=X=b", 0),
        // For B3 it would have been one: it is not for it.
        ("A -> all B -> C>b", "", 0),
        // An absence that forbids it ends the run all the same.
        ("A -> all B -> NOT C -> C -> B:d", "", 1),
        ("A -> all B -> NOT C -> D", "", 0),
    ] {
        for (which, engine) in engines(&pattern(steps)) {
            let mut engine = set(engine, how);
            given(&mut engine, "A1@1 B1:1@2 B2:2@3 B3:3@6 C1:2@4");
            let counted = (engine.total_steps_out_of_order, engine.late_runs_cut());
            assert_eq!(counted, (count, 0), "{which}, {steps}, {how}");
        }
    }
}

/// One that stays hidden past the list of the closure is counted where the step can have taken it:
/// where it reads the last event of the closure, which is not known.
#[test]
fn a_step_hidden_past_the_list_is_counted_where_it_can_have_been_taken() {
    // B22 alone comes after C1.
    let listed = (1..=22).map(|n| format!("B{n}@{}", 2 * n));
    let listed = listed.collect::<Vec<_>>().join(" ");
    for (steps, count) in [
        ("A -> all B -> C=b -> B:d", 1),
        ("A -> all B -> C>5 -> B:d", 0),
    ] {
        for (which, engine) in engines(&pattern(steps)) {
            let mut engine = set(engine, "longest");
            given(&mut engine, &format!("A1@1 {listed} C1:5@43"));
            let counted = (engine.total_steps_out_of_order, engine.late_runs_cut());
            assert_eq!(counted, (count, 0), "{which}, {steps}");
        }
    }
}

/// Where each event of the closure waits for its own, the run ends with its closure once none
/// of them waits any more: it is no longer among the open runs.
#[test]
fn a_run_that_waits_for_nothing_ends_with_its_closure() {
    for (which, mut engine) in engines(&pattern("A -> all strict B -> NOT D=b -> C")) {
        let mut open_after = |text: &str| {
            assert!(given(&mut engine, text).is_empty(), "{which}, {text}");
            engine.stats().active_runs
        };
        assert_eq!(open_after("A1@1 B1:1@2 D1:1@3"), 0, "{which}");
        assert_eq!(
            open_after("A2@4 B2:2@5 B3:3@6 D2:2@7"),
            1,
            "{which}: B3 waits"
        );
    }
}

/// A host is told of the event that ends a closure: its type is one that the pattern reads, its
/// clock holds back the matches that time gives, and the pattern needs no `within`.
#[test]
fn a_host_is_told_of_the_event_that_ends_a_closure() {
    let told = |text: &str, how: &str| {
        let engine = set(SaseEngine::new(pattern(text)).with_event_time(), how);
        let reads = engine.has_interest("C");
        let holding = engine.holding_types().join(" ");
        (reads, holding, engine.closure_never_ends())
    };
    let holding = |types: &str| (true, types.to_string(), false);
    assert_eq!(told("A -> all B until C", "longest"), holding("B C"));
    assert_eq!(told("A -> all B until B=b", "longest").1, "B");
    assert_eq!(told("A -> all B until C", ""), holding(""));
    assert_eq!(told("all B until C", "subsets"), holding("B C"));
    assert_eq!(told("A -> all B until C -> D", "longest"), holding(""));
    let types = holding("B C D");
    assert_eq!(told("A -> all B until C -> NOT D", ""), types);
    let without = (false, "B".to_string(), true);
    assert_eq!(told("A -> all B", "longest"), without);
}

/// A condition that reads an event of the closure is asked once there is one, whatever else it
/// says: a C with 9 ends the closure, and neither the run before that nor the start of one.
#[test]
fn what_is_compared_with_the_closure_waits_for_its_first_event() {
    let nine = P::field_eq("k", varpulis_core::Value::Int(9));
    let either = Predicate::Or(Box::new(nine), Box::new(P::field_ref_eq("k", "b", "k")));
    let end = |event_type: &str| SasePattern::Event {
        event_type: event_type.to_string(),
        predicate: Some(either.clone()),
        alias: None,
    };
    let closure = |event_type: &str| P::until(pattern("all B"), end(event_type));
    let later = |event_type| P::seq(vec![pattern("A"), closure(event_type), pattern("D")]);
    let first = P::seq(vec![closure("B"), pattern("D")]);
    for (pattern, text, expected) in [
        (
            later("C"),
            "A1 C1:9 B1:1 C2:2 B2:2 C3:9 B3 D1",
            "d1: a1b1d1 a1b1b2d1",
        ),
        (later("C"), "A1 C1:9 B1:1 C2:1 B2 D1", "d1: a1b1d1"),
        (
            later("B"),
            "A1 B1:9 B2:1 B3:9 B4:1 D1",
            "d1: a1b1d1 a1b1b2d1",
        ),
        (first, "B1:9 B2:1 B3:1 D1", "d1: b1d1 b1b2d1 b2d1 b3d1"),
    ] {
        for (which, mut engine) in engines(&pattern) {
            assert_eq!(given(&mut engine, text), [expected], "{text}, {which}");
        }
    }
}

/// The runs of a trend read the events of their group. The one that ends it is of none.
#[test]
fn a_trend_ends_at_an_event_of_another_group() {
    let compared = |field: &str, op, alias: &str| Predicate::CompareRef {
        field: field.into(),
        op,
        ref_alias: alias.into(),
        ref_field: field.into(),
    };
    let of_a_group = compared("k", CompareOp::Eq, "a");
    let not_less = compared("p", CompareOp::Ge, "b");
    let trend = P::one_or_more(SasePattern::Event {
        event_type: "B".into(),
        predicate: Some(Predicate::And(Box::new(of_a_group), Box::new(not_less))),
        alias: Some("b".into()),
    });
    let pattern = P::seq(vec![
        pattern("A"),
        P::until(trend, P::event("C")),
        pattern("D"),
    ]);
    for (which, mut engine) in engines(&pattern) {
        let lines = given(&mut engine, "A1:1 A2:2 B1:1 B2:2 C1:2 B3:1 B4:2 D1");
        assert_eq!(lines, ["d1: a1b1d1 a2b2d1"], "{which}");
    }
}

/// Said of anything but a closure of one event, `until` says nothing.
#[test]
fn a_step_that_is_no_closure_has_no_end_of_its_own() {
    let until = |step| {
        let steps = vec![pattern("A"), P::until(step, pattern("C")), pattern("D")];
        P::seq(steps)
    };
    for (step, text, expected) in [
        ("B", "A1 C1 B1 C2 D1", "d1: a1b1d1"),
        ("NOT B", "A1 C1 D1", "d1: a1d1"),
        ("(B and E)", "A1 C1 B1 C2 E1 D1", "d1: a1b1e1d1"),
    ] {
        for (which, mut engine) in engines(&until(pattern(step))) {
            assert_eq!(given(&mut engine, text), [expected], "{step}, {which}");
        }
    }
}

/// Each case of the table, on the engines of [`common::engines`].
#[test]
fn each_case_of_the_table() {
    let mut wrong = Vec::new();
    for (point, cases) in CASES {
        for case in *cases {
            let mut pattern = pattern(case.pattern);
            if let Some(within) = within(case.how) {
                pattern = P::within(pattern, Duration::from_secs(within));
            }
            for (which, engine) in engines(&pattern) {
                let lines = given(&mut set(engine, case.how), case.events);
                if lines != case.gives {
                    wrong.push(format!(
                        "{point}\n  {} [{}], {which}\n  {}\n  gives {lines:?}\n  asked {:?}",
                        case.pattern, case.how, case.events, case.gives
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
