//! `strict` around the `all` of a closure, against its rule.
//!
//! `strict` before `all` is said of the closure's first event, `strict` after `all` of the
//! events that follow it:
//!
//! | Written | The first B | Each next B |
//! |---|---|---|
//! | `A -> all B` | the first that follows | each that follows |
//! | `A -> strict all B` | the event right after A | each that follows |
//! | `A -> all strict B` | the first that follows | the event right after the B before it |
//! | `A -> strict all strict B` | the event right after A | the event right after the B before it |
//!
//! "Right after" is what it is before a step. What goes with it:
//!
//! - An event that a closure held to the word does not take ends the closure, and not the run:
//!   it takes no more, and what follows goes on as after a closure that has its last event.
//! - What follows is offered each event first, the one that ends the closure too: a step, an
//!   `and`, an `or`, another closure. `strict` before it ends the run at an event that neither
//!   takes.
//! - At the end of the pattern the run is over with its closure, and gives the match that it
//!   has left to give. Before an absence at the end, it waits for the deadline.
//! - In a pattern with two closures the matches are one for each event of the second, each with
//!   the first closure whole; under `.subsets()`, one for each pair of subsets.
//!
//! The model is that of a step after `strict`. No condition reads the event of a closure that
//! another one follows, which the page does not say to be asked of each.

use super::*;

fn by_hand() -> Vec<Row> {
    type Set = fn(&mut Case);
    let plain: Set = |_| {};
    let latest: Set = |case| case.latest = true;
    let stnm: Set = |case| case.stnm = true;
    let longest: Set = |case| case.emission = Emission::Longest;
    let subsets: Set = |case| case.emission = Emission::Subsets;
    let keyed: Set = |case| case.keyed = true;
    let one_run: Set = |case| case.max_runs = Some(1);
    let not_x: Set = |case| case.not = Some(written("X")[0].takes()[0].clone());
    let then_no_x: Set = |case| case.last = Some(written("X")[0].takes()[0].clone());
    let longest_then_no_x: Set = |case| {
        case.emission = Emission::Longest;
        case.last = Some(written("X")[0].takes()[0].clone());
    };
    vec![
        // The four forms: the first B, then each next one.
        ("A *B C", plain, "AABC", &["1 3 4", "2 3 4"]),
        ("A strict:*B C", plain, "AABC", &["2 3 4"]),
        ("A *strict:B C", plain, "AABC", &["1 3 4", "2 3 4"]),
        ("A strict:*strict:B C", plain, "AABC", &["2 3 4"]),
        ("A *B C", plain, "ABABC", &["1 2 5", "1 2+4 5", "3 4 5"]),
        (
            "A strict:*B C",
            plain,
            "ABABC",
            &["1 2 5", "1 2+4 5", "3 4 5"],
        ),
        ("A *strict:B C", plain, "ABABC", &["1 2 5", "3 4 5"]),
        ("A strict:*strict:B C", plain, "ABABC", &["1 2 5", "3 4 5"]),
        ("A *strict:B C", plain, "ABBC", &["1 2 4", "1 2+3 4"]),
        // A type that the pattern does not name is not read, nor another key's event.
        ("A *strict:B C", plain, "ABDBC", &["1 2 5", "1 2+4 5"]),
        ("A strict:*B C", plain, "ADBC", &["1 3 4"]),
        ("A *strict:B C", plain, "ABaBC", &["1 2 5", "3 4 5"]),
        ("A *strict:B C", keyed, "ABaBC", &["1 2 5", "1 2+4 5"]),
        ("A strict:*B C", keyed, "AaBC", &["1 3 4"]),
        // One stamped before the last that the run took is hidden from it, and one past its
        // `within`.
        (
            "A *strict:B C",
            plain,
            "A1B5A3B6C7",
            &["1 2 5", "1 2+4 5", "3 4 5"],
        ),
        ("A strict:*B C", plain, "A5A3B6C7", &["1 3 4", "2 3 4"]),
        ("A *strict:B C", plain, "A1B2A20B5C6", &["1 2 5", "1 2+4 5"]),
        ("A *strict:B C", plain, "A1B2A13B5C6", &["1 2 5"]),
        // The step that follows, read late, ends the closure at its own time: what it took later
        // leaves, but for a run that stays in it.
        ("A *B C", longest, "A1B2B6C4", &["1 2 4"]),
        ("A strict:*B C", plain, "A1B2B4B6C5", &["1 2 5", "1 2+3 5"]),
        ("A *B (C&D)", longest, "A1B2B6C4D5", &["1 2 4 5"]),
        ("A *B *C D", longest, "A1B2B6C4C5D7", &["1 2 4+5 6"]),
        ("A *B X!C", longest, "A1B2B6C4X5", &["1 2 4"]),
        (
            "A *B each:C",
            plain,
            "A1B2B6C4C9",
            &["1 2 4", "1 2 5", "1 2+3 5"],
        ),
        // It stays hidden where an event that is not taken ends what the run has; where an absence
        // stands past it; where the pattern takes the type of the closure past it, or in a step
        // that is for more than one event; and under `.stnm()` where such an event opens a run.
        ("A *B strict:C", longest, "A1B2B6C4C9", &["1 2+3 5"]),
        ("A *strict:B C", plain, "A1B2B6C4", &[]),
        (
            "A *strict:B each:C",
            plain,
            "A1B2B6C4C9",
            &["1 2 5", "1 2+3 5"],
        ),
        ("A *B C strict:D", longest, "A1B2B6C4D7", &[]),
        ("A *B C X!D", longest, "A1B2B6C4D7", &[]),
        ("A *B C B", longest, "A1B2B6C4B7C8B9", &["1 2+3+5 6 7"]),
        ("A *B each:B", longest, "A1B2B6B4B8", &["1 2 3", "1 2+3 5"]),
        ("*B C", stnm, "B1B6C4C9", &["1 4", "1+2 4"]),
        ("A *B C", stnm, "A1B2B6C4", &["1 2 4"]),
        // The step that follows is offered each event first.
        ("A *strict:B B", plain, "ABBB", &["1 2 3"]),
        ("A *strict:B C", plain, "ABCBC", &["1 2 3"]),
        ("A *strict:B strict:C", plain, "ABBC", &["1 2 4", "1 2+3 4"]),
        ("A *strict:B strict:C", plain, "ABAC", &[]),
        ("A *B strict:C", plain, "ABABC", &["3 4 5"]),
        // The run that stays past a C is out of its closure.
        ("A *strict:B each:C", plain, "ABCBC", &["1 2 3", "1 2 5"]),
        (
            "A *B each:C",
            plain,
            "ABCBC",
            &["1 2 3", "1 2 5", "1 2+4 5"],
        ),
        // Of an event that the step and the closure both fit, the copy takes one place and the
        // closure the other.
        (
            "A *strict:B each:B",
            plain,
            "ABBAB",
            &["1 2 3", "1 2 5", "1 2+3 5"],
        ),
        // An absence, watched from the closure's first event.
        ("A *strict:B X!C", plain, "ABABC", &["1 2 5", "3 4 5"]),
        ("A *strict:B X!C", plain, "ABAXC", &[]),
        ("A *strict:B X!C", plain, "AXBAC", &["1 3 5"]),
        ("A X!strict:*B C", plain, "ABBC", &["1 2 4", "1 2+3 4"]),
        ("A X!strict:*B C", plain, "AABC", &["2 3 4"]),
        ("A X!*strict:B C", plain, "AXBC", &[]),
        ("A X!*strict:B C", plain, "ABXBC", &["1 2 5"]),
        ("A *strict:B", then_no_x, "ABABX20", &["1 2", "3 4"]),
        ("A *strict:B", then_no_x, "ABAXX20", &[]),
        ("A *strict:B", longest_then_no_x, "ABBAX20", &["1 2+3"]),
        (
            "A strict:*B",
            longest_then_no_x,
            "AABABX20",
            &["2 3+5", "4 5"],
        ),
        // Both, in any order, and an alternative.
        (
            "A *strict:B (C&D)",
            plain,
            "ABABCD",
            &["1 2 5 6", "3 4 5 6"],
        ),
        ("A *strict:B (B&C)", plain, "ABBBC", &["1 2 3 5"]),
        (
            "(A&B) strict:*C D",
            plain,
            "ABCCD",
            &["1 2 3 5", "1 2 3+4 5"],
        ),
        ("(A&B) strict:*C D", plain, "AABCD", &["1 3 4 5", "2 3 4 5"]),
        ("(A&B) strict:*C D", plain, "ABACD", &["3 2 4 5"]),
        ("A *strict:B (C>D|X)", plain, "ABCBX", &["1 2 0 0 5"]),
        (
            "A *B (C>D|X)",
            plain,
            "ABCBX",
            &["1 2 0 0 5", "1 2+4 0 0 5"],
        ),
        (
            "A (B|C) strict:*D C",
            plain,
            "ABDDC",
            &["1 2 0 3 5", "1 2 0 3+4 5"],
        ),
        ("A (B|C) strict:*D C", plain, "ABADC", &[]),
        // The word binds the copy, and not the run that stays.
        ("A each:B strict:*C D", plain, "ABBCD", &["1 3 4 5"]),
        (
            "A each:B *strict:C D",
            plain,
            "ABCBCD",
            &["1 2 3 6", "1 4 5 6"],
        ),
        // Another closure: the first is whole.
        (
            "A *strict:B *strict:C D",
            plain,
            "ABACCAD",
            &["1 2 4 7", "1 2 4+5 7"],
        ),
        ("A *B strict:*C D", plain, "ABACD", &[]),
        (
            "A *B strict:*C D",
            plain,
            "ABBCCD",
            &["1 2+3 4 6", "1 2+3 4+5 6"],
        ),
        (
            "A *B *strict:C",
            subsets,
            "ABBCA20",
            &["1 2+3 4", "1 3 4", "1 2 4"],
        ),
        // At the end of the pattern.
        ("A *strict:B", plain, "ABBAB", &["1 2", "1 2+3", "4 5"]),
        ("A strict:*B", plain, "AABAB", &["2 3", "2 3+5", "4 5"]),
        ("A *strict:B", longest, "ABBAB", &["1 2+3"]),
        ("A *strict:B", longest, "ABBB20", &["1 2+3"]),
        ("A strict:*B", longest, "AABAB20", &["2 3"]),
        ("A *strict:B", subsets, "ABBA", &["1 2+3", "1 3", "1 2"]),
        // At its start.
        ("*strict:A B C", plain, "ACABC", &["1 4 5", "3 4 5"]),
        ("*A B C", plain, "ACABC", &["1 4 5", "1+3 4 5", "3 4 5"]),
        (
            "*strict:A B C",
            plain,
            "AABC",
            &["1 3 4", "1+2 3 4", "2 3 4"],
        ),
        // An A that a closed closure does not take opens a run of its own.
        ("*strict:A B C", stnm, "ACABC", &["1 4 5", "3 4 5"]),
        ("*A B C", stnm, "ACABC", &["1 4 5", "1+3 4 5"]),
        ("*strict:A B C", stnm, "AABC", &["1 3 4", "1+2 3 4"]),
        ("A *strict:B C", latest, "ABABC", &["3 4 5"]),
        ("A *strict:B C", not_x, "ABXBC", &[]),
        ("A *strict:B C", longest, "ABBAC", &["1 2+3 5"]),
        (
            "A *strict:B C",
            subsets,
            "ABBAC",
            &["1 2+3 5", "1 3 5", "1 2 5"],
        ),
        // A run out of its closure holds its place, and one that has ended does not.
        ("A *strict:B C", one_run, "ABABC", &["1 2 5"]),
        ("A strict:*B C", one_run, "AABC", &["2 3 4"]),
        ("A *strict:B", one_run, "ABAB", &["1 2", "3 4"]),
    ]
}

#[test]
fn the_model_gives_what_the_rule_says() {
    the_model_gives(by_hand());
}

#[test]
fn the_engine_gives_what_the_rule_says() {
    the_engine_gives(by_hand());
}

impl Case {
    /// With the words of its closures taken away.
    fn without_words(&self) -> Self {
        let mut case = self.clone();
        for part in &mut case.parts {
            if let Part::All(all) = part {
                (all.first, all.next) = (false, false);
            }
        }
        case
    }

    /// Something of the pattern ends its last closure, but the `within`: without one, the
    /// others are refused (E045).
    fn can_end(&self) -> bool {
        let Some(all) = self.closure() else {
            return true;
        };
        let refuses = !matches!(all.takes.pred, Pred::Nothing);
        let absences = self.parts.iter().filter_map(Part::absence);
        let steps = self.parts.iter().flat_map(Part::takes);
        let mut others = steps.chain(absences).chain(&self.not);
        all.next && (refuses || others.any(|of| of.ty != all.takes.ty))
    }

    /// The names of the closures, their words and places, and of what goes with them.
    fn forms_of_closures(&self) -> BTreeSet<&'static str> {
        let mut forms: BTreeSet<&str> = self.settings().collect();
        forms.extend((self.closures().count() == 2).then_some("two closures"));
        for (i, part) in self.parts.iter().enumerate() {
            let Part::All(all) = part else { continue };
            forms.insert(match (all.first, all.next) {
                (false, false) => "`all`",
                (true, false) => "`strict all`",
                (false, true) => "`all strict`",
                (true, true) => "`strict all strict`",
            });
            forms.insert(match i.checked_sub(1).map(|i| &self.parts[i]) {
                None => "first",
                Some(Part::One(step)) if step.word == Word::Each => "after `each`",
                Some(Part::One(_)) => "after a step",
                Some(Part::All(_)) => "after a closure",
                Some(Part::Either(..)) => "after an `or`",
                Some(Part::Both(..)) => "after an `and`",
            });
            forms.extend(all.no.is_some().then_some("after an absence"));
            let (takes, reads) = (&all.takes.pred, |of: &&Filter| of.reads(&all.alias));
            forms.extend((!matches!(takes, Pred::Nothing)).then_some("a condition on it"));
            let mut of_after = self.parts[i + 1..].iter().flat_map(Part::takes);
            forms.extend(
                of_after
                    .any(|of| reads(&of))
                    .then_some("read by a step after it"),
            );
            let mut absences = self
                .parts
                .iter()
                .filter_map(Part::absence)
                .chain(&self.last);
            forms.extend(
                absences
                    .any(|of| reads(&of))
                    .then_some("read by an absence after it"),
            );
            let after = self.parts.get(i + 1);
            forms.extend(
                after
                    .is_some_and(|part| part.absence().is_some())
                    .then_some("before an absence"),
            );
            forms.insert(match after {
                None if self.last.is_some() => "before an absence at the end",
                None => "last",
                Some(Part::One(step)) => match step.word {
                    Word::Nothing => "before a step",
                    Word::Strict => "before `strict`",
                    Word::Each => "before `each`",
                },
                Some(Part::All(_)) => "before a closure",
                Some(Part::Either(..)) => "before an `or`",
                Some(Part::Both(..)) => "before an `and`",
            });
        }
        forms
    }
}

/// A pattern of two parts to four with a closure, or two.
fn gen(rng: &mut Rng) -> Case {
    let stnm = rng.chance(15);
    let steps: &[&'static str] = if stnm {
        &["B", "B", "C", "A", "A"]
    } else {
        &["B", "B", "C", "C", "A"]
    };
    let emission = match rng.below(10) {
        0..=2 => Emission::Longest,
        3 => Emission::Subsets,
        _ => Emission::Each,
    };
    // Which parts are closures.
    let count = rng.range(2, 4) as usize;
    let mut closures = vec![rng.below(count)];
    if rng.chance(20) {
        closures.push(rng.below(count));
    }
    let the_last = closures.iter().copied().max();
    let mut names = 0;
    let mut alias = || {
        names += 1;
        format!("e{}", names - 1)
    };
    // The aliases that a condition can read, but those of the closures.
    let mut read: Vec<String> = Vec::new();
    let mut closure: Option<String> = None;
    let mut parts = Vec::new();
    for i in 0..count {
        let types: &[&'static str] = if i == 0 { &["A"] } else { steps };
        // What reads the event of the last closure is asked of each of its events.
        let mut theirs = read.clone();
        if emission != Emission::Subsets {
            theirs.extend(closure.iter().chain(&closure).cloned());
        }
        let each = emission == Emission::Each;
        let absence = i > 0 && rng.chance(20);
        let no = absence.then(|| filter(rng, &FORBIDDEN, if each { &theirs } else { &read }));
        if closures.contains(&i) {
            let (takes, name) = (filter(rng, types, &read), alias());
            let (first, next) = match rng.below(20) {
                0 => (false, false),
                1..=5 => (true, false),
                6..=12 => (false, true),
                _ => (true, true),
            };
            if Some(i) == the_last {
                closure = Some(name.clone());
            }
            let first = first && i > 0;
            parts.push(Part::All(All {
                no,
                first,
                next,
                ..All::of(takes, name)
            }));
            continue;
        }
        match rng.below(20) {
            0..=2 => parts.push(Part::Either(no, either(rng, types, &read, &mut alias))),
            3..=5 => {
                let types = if i == 0 { &["A", "B"] } else { steps };
                let mut operand = || (filter(rng, types, &read), alias());
                let two = [operand(), operand()];
                read.extend(two.iter().map(|(_, alias)| alias.clone()));
                parts.push(Part::Both(no, two));
            }
            _ => {
                let word = match rng.below(20) {
                    0..=4 if i > 0 => Word::Strict,
                    5..=8 if i > 0 && !stnm => Word::Each,
                    _ => Word::Nothing,
                };
                let (takes, alias) = (filter(rng, types, &theirs), alias());
                read.push(alias.clone());
                parts.push(Part::One(Step {
                    no,
                    word,
                    takes,
                    alias,
                }));
            }
        }
    }
    for part in &mut parts {
        if let Part::Either(..) = part {
            for step in part.after_a_step(true) {
                step.word = match rng.below(20) {
                    0..=4 => Word::Strict,
                    5..=7 if !stnm => Word::Each,
                    _ => Word::Nothing,
                };
            }
        }
    }
    let theirs: Vec<String> = match emission {
        Emission::Each => read.iter().chain(&closure).cloned().collect(),
        _ => read.clone(),
    };
    let last = rng.chance(15).then(|| filter(rng, &FORBIDDEN, &theirs));
    let both_first = matches!(parts[0], Part::Both(..));
    let the_first = usize::from(matches!(parts[0], Part::One(_)));
    let not = (!both_first && rng.chance(10)).then(|| filter(rng, &["Y"], &read[..the_first]));
    let mut case = Case {
        parts,
        last,
        not,
        emission,
        latest: false,
        stnm,
        strict: false,
        keyed: rng.chance(35),
        inline: false,
        within: *rng.pick(&[6500, 15_500, 60_500, 60_500, NO_END]),
        watermark: None,
        max_runs: None,
        events: vec![],
        lagging: false,
        restarts: [0; 2],
    };
    if case.within == NO_END && (case.last.is_some() || case.ends_open() && !case.can_end()) {
        case.within = 60_500;
    }
    let all_first = matches!(case.parts[0], Part::All(..));
    case.latest =
        rng.chance(20) && !case.at_the_deadline() && !case.asks_each() && (stnm || !all_first);
    let plain = |part: &Part| match part {
        Part::One(step) => step.no.is_none(),
        Part::All(all) => all.no.is_none(),
        _ => false,
    };
    // The first source of a stream takes `all` or a `where`, and not both.
    let both = match &case.parts[0] {
        Part::All(all) => !all.takes.stream && !matches!(all.takes.pred, Pred::Nothing),
        _ => false,
    };
    let inline = case.last.is_none() && !both && case.parts.iter().all(plain);
    case.inline = inline && rng.chance(50);
    let ends_on_both = matches!(case.parts.last(), Some(Part::Both(..)));
    case.lagging = !(case.latest && (both_first || ends_on_both)) && rng.chance(30);
    let divides = case.asks_each()
        || case.parts.iter().any(|part| match part {
            Part::Either(..) => true,
            Part::One(step) => step.word == Word::Each,
            _ => false,
        });
    if !case.lagging && !divides && !case.latest && rng.chance(35) {
        case.max_runs = Some(rng.range(1, 3) as usize);
    }
    events(rng, &mut case);
    case
}

/// Closures with the words, apart and together, in each place of a pattern, before each kind of
/// step, under each emission, read in time order or not, with room for every run or for a few,
/// whole, restarted twice and in batches.
#[test]
fn a_closure_held_to_the_very_next_event_ends_and_its_run_goes_on() {
    play_all(62_500, gen, Case::without_words, Case::forms_of_closures);
}
