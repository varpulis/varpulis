//! The programs with a step after a closure, and the logs that they read, drawn.

use super::*;

/// What comes before the closure: `?` is a condition.
const BEFORE: [&str; 12] = [
    "",
    "",
    "",
    "A? as a",
    "A? as a",
    "A? as a",
    "A? as a",
    "A as a -> F? as f",
    "A as a -> (F? as f or G? as g)",
    "A as a -> all F? as f",
    "(A as a and F as f)",
    "A as a -> NOT G -> F as f",
];

/// What comes after it. The log of each type named here lags, but for that of `B`.
const AFTER: [&str; 44] = [
    "C? as c",
    "C? as c",
    "C? as c",
    "C? as c",
    "C? as c -> D? as d",
    "C? as c -> D? as d",
    "each C? as c",
    "each C? as c -> D? as d",
    "C? as c -> each D? as d",
    "NOT X? -> C? as c",
    "NOT X? -> C? as c",
    "NOT X? -> NOT Y? -> C? as c",
    "NOT X? -> C? as c -> D? as d",
    "NOT C? -> C? as c",
    "C? as c -> NOT X? -> D? as d",
    "(C? as c or D? as d)",
    "(C? as c or D? as d) -> E? as e",
    "((C? as c -> E? as e) or D? as d)",
    "((C? as c -> E? as e) or (D? as d -> E? as i))",
    "((C? as c -> E? as e) or (C? as d -> D? as i))",
    "(NOT X? -> C? as c or D? as d)",
    "(C as c and D as d)",
    "(C? as c and D? as d)",
    "(C as c and D where w == c.w as d)",
    "(C as c and D where w == c.w as d)",
    "(C as c and D where w == c.w as d) -> E? as e",
    "NOT X -> (C as c and D where w == c.w as d)",
    "((C as c and D where w == c.w as d) or E? as e)",
    "all C? as c",
    "all C? as c -> D? as d",
    "all C? as c -> D? as d",
    "all C? as c until E -> D? as d",
    "C? as c -> all D? as d",
    "C? as c -> all D? as d -> E? as e",
    "C? as c -> all D? as d until E",
    "C? as c -> NOT X?",
    "C? as c -> all D? as d -> NOT X?",
    "NOT X?",
    "NOT X? -> NOT Y?",
    "until C? -> D? as d",
    "until C?",
    "until C? -> NOT X? -> D? as d",
    "until C? -> (D as d and E where w == d.w as e)",
    "until C? -> all D? as d -> E? as e",
];

/// What comes after it where its step takes events of the closure's own type.
const OF_ITS_TYPE: [&str; 9] = [
    "B where x > 1 as c",
    "B where x > 1 as c",
    "B where x > 1 as c",
    "B where x > 1 as c -> D? as d",
    "NOT X? -> B where x > 1 as c",
    "B where x > 1 as c -> B where x > 1 as d",
    "each B where x > 1 as c",
    "(B where x > 1 as c or D? as d)",
    "(B where x > 1 as c and D? as d)",
];

/// A condition of `steps` in the place of each `?`: on its own event, or on what the run took
/// by then. `closure` is the last it can read of the steps before.
fn conditions(rng: &mut Rng, steps: &str, read: &[&str]) -> String {
    let mut out = String::new();
    for (i, part) in steps.split('?').enumerate() {
        if i > 0 {
            let asks = match rng.below(20) {
                0 | 1 => format!(" where x > {}", rng.range(0, 1)),
                2..=5 if !read.is_empty() => format!(" where w == {}.w", rng.pick(read)),
                6 if !read.is_empty() => format!(" where x >= {}.x", rng.pick(read)),
                _ => String::new(),
            };
            out.push_str(&asks);
        }
        out.push_str(part);
    }
    out
}

pub(super) fn gen(rng: &mut Rng) -> Case {
    let before = *rng.pick(&BEFORE);
    let of_its_type = rng.chance(12);
    let after = *rng.pick(if of_its_type {
        &OF_ITS_TYPE[..]
    } else {
        &AFTER
    });
    let ends_the_pattern = after == "until C?";
    // The aliases that each match has an event under.
    let read = ["a", "f"].into_iter();
    let read = read.filter(|alias| before.contains(&format!(" as {alias}")));
    let sure = |alias: &&str| !(*alias == "f" && before.contains(" or "));
    let read: Vec<&str> = read.filter(sure).collect();
    let closure = if after.starts_with("until") || rng.chance(70) {
        "all B as b"
    } else {
        "all B? as b"
    };
    let closure = if of_its_type {
        "all B where x < 2 as b"
    } else {
        closure
    };
    let emission = match rng.below(10) {
        0..=3 => Emission::Longest,
        4 => Emission::Subsets,
        // A closure that ends the pattern has given a match for each of its events by then.
        _ if ends_the_pattern => Emission::Longest,
        _ => Emission::Each,
    };
    let first = conditions(rng, before, &read[..0]);
    let closure = conditions(rng, closure, &read);
    let of_all: Vec<&str> = read.iter().copied().chain(["b", "b"]).collect();
    // Left out: an absence right after the closure that reads the last event of the closure. It
    // is judged as it is read, and the last may have come after it.
    let step = after.find(" as ").unwrap_or(after.len());
    let gap_first = after.find("NOT").is_some_and(|gap| gap < step);
    let asks_the_last = gap_first && emission != Emission::Each;
    let last = conditions(rng, after, if asks_the_last { &read } else { &of_all });
    let until = after.starts_with("until");
    let between = if until { " " } else { " -> " };
    let steps = [first, closure]
        .into_iter()
        .filter(|piece| !piece.is_empty());
    let steps: Vec<String> = steps.collect();
    let steps = steps.join(" -> ") + between + &last;

    // A group, an absence and a condition on the first step are written in a pattern with a name.
    let first_asks = steps
        .split(" as ")
        .next()
        .is_some_and(|step| step.contains(" where "));
    let steps_of_a_pattern = steps.contains('(') || steps.contains("NOT") || first_asks;
    // Left out where a run takes the events of the closure for good: an absence. It is judged as
    // it is read, and ends the run with those that came after it.
    let stnm = rng.chance(15) && !(before.is_empty() && after.contains("NOT"));
    let for_good = before.is_empty() && (stnm || ends_the_pattern);
    let ends_open = last.ends_with("as c") && last.contains("all C") && !last.contains("->")
        || last.contains("all D") && last.ends_with("as d")
        || last.ends_with("NOT X")
        || last.contains("NOT X where")
            && !last.rsplit("NOT X").next().unwrap_or("").contains("->")
        || last.contains("NOT Y") && !last.rsplit("NOT Y").next().unwrap_or("").contains("->");
    // The clock of a log read out of order is that of its latest event: no deadline is near.
    let limits = [4_000, 9_000, 20_000, 60_000];
    let limits = &limits[if of_its_type { 3 } else { 0 }..];
    let within = (ends_open || rng.chance(60)).then(|| *rng.pick(limits));
    // One run a key under `.latest()`: another that opens takes the place of the one that waits.
    let latest = !before.is_empty() && !stnm && rng.chance(15);
    // A `.not()` that reads the closure asks each event of it under `.each()`, where no other
    // closure follows. One that reads the last is left out, as an absence is.
    let mut of_not = of_all[..read.len()].to_vec();
    if emission == Emission::Each && !after.contains("all ") && !until {
        of_not.push("b");
    }
    if after.starts_with("C? as c") {
        of_not.push("c");
    }
    let mut case = Case {
        steps,
        emission,
        stnm,
        latest,
        keyed: rng.chance(25),
        inline: !steps_of_a_pattern && rng.chance(25),
        within,
        not: (!for_good && rng.chance(12)).then(|| conditions(rng, "N?", &of_not)),
        lag: *rng.pick(&[1_550, 3_050, 6_050, 30_050, 100_050]),
        of_its_type,
        events: Vec::new(),
    };
    log(&mut case, rng);
    case
}

/// The log in time order.
fn log(case: &mut Case, rng: &mut Rng) {
    let of = types(&case.steps);
    let after: Vec<&str> = of.iter().copied().filter(|ty| is_late(ty)).collect();
    let before: Vec<&str> = of.iter().copied().filter(|ty| !is_late(ty)).collect();
    let count = rng.range(4, 13);
    let mut ts = T0;
    let mut events: Vec<Ev> = Vec::new();
    let keys: &[&str] = if case.keyed { &["u", "u", "v"] } else { &["u"] };
    for n in 0..count {
        ts += 100 * rng.range(1, 24);
        let ty = match rng.below(20) {
            _ if n == 0 => before[0],
            0..=8 => "B",
            9 | 10 => rng.pick(&before),
            _ if case.not.is_some() && rng.chance(20) => "N",
            _ if after.is_empty() => "B",
            _ => rng.pick(&after),
        };
        let fields = BTreeMap::from([
            ("x".to_string(), Val::Int(rng.range(0, 2))),
            ("w".to_string(), Val::Int(rng.range(0, 1))),
            ("k".to_string(), Val::Str((*rng.pick(keys)).to_string())),
        ]);
        events.push(Ev {
            ty: ty.to_string(),
            ts,
            fields,
        });
    }
    if case.latest {
        // One that opens a run, for each key.
        let mut opened: BTreeSet<String> = BTreeSet::new();
        events.retain(|ev| {
            let Val::Str(key) = &ev.fields["k"] else {
                return true;
            };
            ev.ty != "A" || opened.insert(key.clone())
        });
    }
    // Past every deadline, on the clock of each type: those of the last steps first.
    let mut ends: Vec<&str> = of
        .iter()
        .copied()
        .chain(case.not.is_some().then_some("N"))
        .collect();
    ends.sort_by_key(|ty| (!is_late(ty), std::cmp::Reverse(*ty)));
    ts += 200_000;
    for ty in ends {
        ts += 100;
        let mut end = events[0].clone();
        (end.ty, end.ts) = (ty.to_string(), ts);
        events.push(end);
    }
    for (n, event) in events.iter_mut().enumerate() {
        event.fields.insert("n".to_string(), Val::Int(n as i64 + 1));
    }
    case.events = events;
    if case.ends_before_it_begins() {
        case.events.retain(|ev| ev.ty != "C");
    }
}
