//! The programs with `until` and the logs that they read, drawn.

use super::*;

/// What stands between the first step and the closure: `?` is a condition, `%` the type of what
/// ends the closure, `*F` is `all F`.
const BEFORE: [&str; 24] = [
    "",
    "",
    "",
    "",
    "",
    "",
    "",
    "",
    "NOT X?",
    "NOT X?",
    "F? as f",
    "F? as f",
    "F? as f",
    "F? as f -> NOT X?",
    "NOT X? -> F? as f",
    "strict F? as f",
    "(F? as f or G? as g)",
    "(F? as f and G? as g)",
    "(F as f and G where w == f.w as g)",
    "((F? as f -> G? as g) or H? as h)",
    "*F as f",
    "*F as f until G",
    "*F as f until G? -> NOT X?",
    "*F as f until %",
];

/// What follows the closure, and the type of an operand that waits for its sibling.
const AFTER: [(&str, &str); 40] = [
    ("", ""),
    ("", ""),
    ("", ""),
    ("", ""),
    ("", ""),
    ("", ""),
    ("D? as d", ""),
    ("D? as d", ""),
    ("D? as d", ""),
    ("D? as d", ""),
    ("strict D? as d", ""),
    ("each D? as d", ""),
    ("NOT X? -> D? as d", ""),
    ("D? as d -> E? as e", ""),
    ("(D? as d or E? as e)", ""),
    ("((D? as d -> E? as e) or I? as i)", ""),
    ("((D? as d -> E? as e) or I? as i)", ""),
    ("(D as d and E as e)", ""),
    ("(D as d and E where w == d.w as e)", "E"),
    ("(D as d and E where w == d.w as e)", "E"),
    ("(D as d and E where w == d.w as e) -> NOT X?", "E"),
    ("((D as d and E where w == d.w as e) or I as i)", "E"),
    ("NOT X -> (D as d and E where w == d.w as e)", "E"),
    ("(D as d and E where w == d.w as e) -> I? as i", "E"),
    ("(E as e and B where w == e.w as d)", "B"),
    ("*D? as d -> E? as e", ""),
    ("strict *D? as d -> E? as e", ""),
    ("*D? as d until E", ""),
    ("*D? as d until % -> E? as e", ""),
    ("*D? as d until E? -> I? as i", ""),
    ("D? as d -> *E? as e until %", ""),
    ("NOT X?", ""),
    ("NOT X?", ""),
    ("NOT X?", ""),
    ("NOT %", ""),
    ("D? as d -> NOT X?", ""),
    ("%? as d", ""),
    ("% as d -> E? as e", ""),
    ("B? as d", ""),
    ("B? as d -> D? as e", ""),
];

/// A condition, `read` the steps that it can read.
fn asks(rng: &mut Rng, read: &[&'static str]) -> Asks {
    match rng.below(20) {
        0..=2 => Asks::Above(rng.range(0, 1)),
        3 | 4 => Asks::Stream(rng.range(0, 1)),
        5 | 6 if !read.is_empty() => Asks::From(read[rng.below(read.len())]),
        7..=9 if !read.is_empty() => Asks::Same(read[rng.below(read.len())]),
        _ => Asks::Nothing,
    }
}

fn of(ty: char) -> &'static str {
    let types = ["A", "B", "C", "D", "E", "F", "G", "H", "I", "X"];
    types
        .into_iter()
        .find(|of| of.starts_with(ty))
        .unwrap_or("Z")
}

/// The pieces that `text` writes, each `?` with a condition of its own.
fn pieces(rng: &mut Rng, text: &str, end: &Filter, read: &[&'static str]) -> Vec<Piece> {
    let mut pieces: Vec<Piece> = Vec::new();
    let mut inside = 0;
    for step in text.split(" -> ").filter(|step| !step.is_empty()) {
        let mut written = String::new();
        let mut letters = step.chars().peekable();
        while let Some(c) = letters.next() {
            let ty = if c == '%' { end.ty } else { of(c) };
            if letters.peek() == Some(&'?') {
                letters.next();
                let asks = asks(rng, read);
                written += &Filter { ty, asks }.text(None);
            } else if c == '%' {
                written += ty;
            } else {
                written.push(c);
            }
        }
        // The steps of a group are of one piece.
        if inside > 0 {
            if let Some(Piece::Steps(group)) = pieces.last_mut() {
                let _ = write!(group, " -> {written}");
            }
        } else if let Some((before, _)) = step.split_once('*') {
            let after = &step[before.len() + 1..];
            let (closure, until) = after
                .split_once(" until ")
                .map_or((after, None), |two| (two.0, Some(two.1)));
            let filter = |rng: &mut Rng, text: &str| {
                let c = text.chars().next().unwrap_or('Z');
                let ty = if c == '%' { end.ty } else { of(c) };
                let asks = if text[1..].starts_with('?') {
                    asks(rng, read)
                } else {
                    Asks::Nothing
                };
                Filter { ty, asks }
            };
            let takes = filter(rng, closure);
            let alias = closure.split_once(" as ").map_or("z", |(_, alias)| alias);
            let alias = ["d", "e", "f"]
                .into_iter()
                .find(|of| *of == alias)
                .unwrap_or("z");
            pieces.push(Piece::All(All {
                words: [before == "strict ", false],
                other: asks(rng, read),
                takes,
                alias,
                until: until.map(|end| filter(rng, end)),
            }));
        } else if let Some(absence) = written.strip_prefix("NOT ") {
            pieces.push(Piece::Not(absence.to_string()));
        } else {
            pieces.push(Piece::Steps(written));
        }
        inside += step.matches('(').count() as i32 - step.matches(')').count() as i32;
    }
    pieces
}

pub(super) fn gen(rng: &mut Rng) -> Case {
    let stnm = rng.chance(15);
    let emission = match rng.below(10) {
        0..=3 => Emission::Longest,
        4 | 5 => Emission::Subsets,
        _ => Emission::Each,
    };
    let first = rng.chance(18);
    let mut before = if first { "" } else { *rng.pick(&BEFORE) };
    // Beside an `and` the end has the most to decide.
    let beside = rng.chance(25);
    let follows = AFTER
        .iter()
        .filter(|(_, waits)| !beside || !waits.is_empty());
    let (mut after, mut waits) = **rng.pick(&follows.collect::<Vec<_>>());
    if stnm && after.contains("each ") {
        (after, waits) = ("D? as d", "");
    }
    let takes = if rng.chance(7) && !first { "A" } else { "B" };
    // Left out, where the closure comes first. Before another closure with an end: where that one
    // begins is of each run, and the events of a stretch open several. Under `.stnm()`, before a
    // step of its own type: an event that the step takes opens no run, and a stretch read apart
    // does not see it.
    if first && (after.contains(" until ") || stnm && after.contains('B')) {
        (after, waits) = ("D? as d", "");
    }
    let end = *rng.pick(&[
        "C", "C", "C", "C", "C", "C", "C", "D", "D", "E", "X", "A", takes, takes,
    ]);
    if before.contains('%') && end == takes {
        before = "*F as f until G";
    }
    let latest = rng.chance(20);
    let read: &[&'static str] = match (first, before.starts_with("F?") || before.contains("-> F?"))
    {
        (true, _) => &[],
        (_, true) => &["a", "f"],
        _ => &["a"],
    };
    // What a step after the closure reads: its own events too, each for itself.
    let ends_at_an_absence = after.starts_with("NOT X?") && !after.contains("->");
    let mut theirs = read.to_vec();
    let asks_each = match emission {
        Emission::Each => !latest,
        Emission::Longest => !latest && !ends_at_an_absence,
        Emission::Subsets => false,
    };
    if asks_each && !after.contains('(') && !after.contains('*') {
        theirs.extend(["b", "b"]);
    }
    let closure = asks(rng, read);
    let mut other = asks(rng, read);
    if other == closure {
        other = if closure == Asks::Nothing {
            Asks::Above(0)
        } else {
            Asks::Nothing
        };
    }
    let mut ends = match rng.below(20) {
        0..=2 => Asks::Over("b"),
        3 | 4 => Asks::Same("b"),
        _ => asks(rng, read),
    };
    if end == takes && ends == Asks::Nothing {
        ends = Asks::Above(1);
    }
    let end = Filter {
        ty: end,
        asks: ends,
    };
    let word = |rng: &mut Rng| rng.chance(12);
    let words = [
        !first && word(rng) && !before.ends_with("*F as f"),
        word(rng),
    ];
    let mut all = Vec::new();
    if !first {
        all.push(Piece::Steps("A as a".to_string()));
        all.extend(pieces(rng, before, &end, &["a"]));
    }
    all.push(Piece::All(All {
        words,
        takes: Filter {
            ty: takes,
            asks: closure,
        },
        other,
        alias: "b",
        until: Some(end),
    }));
    all.extend(pieces(rng, after, &end, &theirs));
    let mut case = Case {
        pieces: all,
        emission,
        stnm,
        latest,
        keyed: rng.chance(35),
        inline: false,
        within: *rng.pick(&[Some(6500), Some(15_500), Some(60_500), None, None]),
        not: rng
            .chance(8)
            .then(|| ["N", "N where x > 0"][rng.below(2)].to_string()),
        marked: rng.chance(40),
        events: vec![],
        restarts: [0; 2],
        way: *rng.pick(&[
            Way::InBatches,
            Way::Restarted,
            Way::InAnother,
            Way::InAnother,
        ]),
    };
    if matches!(case.pieces.last(), Some(Piece::Not(_))) && case.within.is_none() {
        case.within = Some(60_500);
    }
    let text = case.steps(case.pieces.len(), false, true);
    // An event that is taken out of the reach of one step stays within that of the others.
    let named = types(&(text.clone() + " " + case.not.as_deref().unwrap_or("")));
    let count = |ty: &str| named.iter().filter(|of| *of == ty).count();
    let shared = count("A") > 1 || case.closures().any(|(_, all)| count(all.takes.ty) > 1);
    let strict = text.contains("strict ");
    case.marked |= shared || strict;
    case.latest &= !case.at_the_deadline() && !first && !after.contains("each ");
    let plain = !text.contains('(') && !text.contains("NOT ");
    // The first source of a stream takes `all` or a `where`, and a closure alone has a name.
    let asks_first = case
        .first()
        .is_some_and(|all| case.marked || [all.takes.asks, all.other] != [Asks::Nothing; 2]);
    case.inline = plain && !asks_first && case.pieces.len() > 1 && rng.chance(50);
    if case.marked && !first {
        case.pieces[0] = Piece::Steps("A where o == 1 as a".to_string());
    }
    if case.first().is_some() && case.pieces.len() == 1 && case.gives_at_its_end() {
        // Its `within` is counted from each of its events, and a stretch of them has several:
        // left out, so the end alone gives the match.
        case.within = None;
    }
    events(rng, &mut case, waits, stnm && count("A") > 1);
    case
}

/// The events go along the steps of the pattern, one after another, with others between them.
fn events(rng: &mut Rng, case: &mut Case, waits: &str, one_opens: bool) {
    let text = case.steps(case.pieces.len(), false, true);
    let mut read: Vec<String> = types(&text);
    read.extend(case.not.iter().map(|_| "N".to_string()));
    read.sort();
    read.dedup();
    // Runs so many that the engine files them by what they wait for.
    let many =
        !one_opens && case.first().is_none() && case.emission != Emission::Subsets && rng.chance(8);
    let ahead = if many { 70 } else { 0 };
    let count = ahead
        + match case.emission {
            Emission::Subsets => rng.range(7, 12),
            _ => rng.range(9, 20),
        } as usize;
    let mut walk: Vec<String> = vec!["A".to_string(); ahead];
    while walk.len() < count {
        for (i, piece) in case.pieces.iter().enumerate() {
            let mut of: Vec<String> = Vec::new();
            match piece {
                Piece::Not(_) => {}
                Piece::Steps(text) => {
                    of = types(text);
                    if text.contains(" or ") {
                        of.retain(|_| rng.chance(70));
                    }
                    if rng.chance(30) {
                        of.reverse();
                    }
                }
                Piece::All(all) => {
                    let ty = all.takes.ty.to_string();
                    let some = |rng: &mut Rng, lo, hi| vec![ty.clone(); rng.range(lo, hi) as usize];
                    let beside = !waits.is_empty() && i + 1 < case.pieces.len();
                    let end = all.until.map(|end| end.ty.to_string());
                    if beside && rng.chance(85) {
                        // One waits on each side of the end, with a B past it.
                        of.extend(some(rng, 1, 2));
                        of.push(waits.to_string());
                        of.extend(some(rng, 0, 1));
                        of.extend(end);
                        of.extend(some(rng, 1, 2));
                        of.push(waits.to_string());
                    } else {
                        if rng.chance(10) {
                            of.extend(end.clone());
                        }
                        of.extend(some(rng, 1, 2));
                        if rng.chance(65) {
                            of.extend(end);
                            of.extend(some(rng, 0, 2));
                        }
                    }
                }
            }
            for ty in of {
                match rng.below(20) {
                    0 => walk.push("Z".to_string()),
                    1..=3 => walk.push(rng.pick(&read).clone()),
                    _ => {}
                }
                walk.push(ty);
            }
        }
    }
    walk.truncate(count);
    let mut ts = T0;
    let mut events = Vec::new();
    for (i, ty) in walk.into_iter().enumerate() {
        let is_ahead = i < ahead;
        if !is_ahead {
            ts += *rng.pick(&[0, 1000, 1000, 2000, 3000]);
        }
        let keys = if is_ahead {
            &["u"][..]
        } else {
            &["u", "u", "u", "v"]
        };
        let key = (*rng.pick(keys)).to_string();
        let most = if is_ahead { 7 } else { 1 };
        let fields = BTreeMap::from([
            ("x".to_string(), Val::Int(rng.range(0, 2))),
            ("w".to_string(), Val::Int(rng.range(0, most))),
            ("k".to_string(), Val::Str(key)),
            ("o".to_string(), Val::Int(i64::from(rng.chance(85)))),
        ]);
        events.push(Ev { ty, ts, fields });
    }
    // Beside an `and`, the last event to wait before its sibling is the one that this one takes,
    // and those before it go on waiting: there is one on each side of the end.
    if !waits.is_empty() {
        let sibling = if waits == "E" { "D" } else { "E" };
        let (mut next, mut taken) = (None, false);
        for event in events.iter_mut().rev() {
            if event.ty == sibling {
                (next, taken) = (event.fields.get("w").cloned(), false);
            } else if event.ty == waits {
                if let Some(Val::Int(w)) = next {
                    let w = if taken { 1 - w } else { w };
                    event.fields.insert("w".to_string(), Val::Int(w));
                    taken = true;
                }
            }
        }
    }
    if one_opens {
        let opens = |e: &Ev| e.ty == "A" && e.fields["o"] == Val::Int(1);
        for event in events.iter_mut().filter(|e| opens(e)).skip(1) {
            event.fields.insert("o".to_string(), Val::Int(0));
        }
    }
    // Past every deadline, on the clock of each type.
    if case.at_the_deadline() && case.within.is_some() {
        for ty in &read {
            let mut end = events.last().unwrap().clone();
            (end.ty, end.ts) = (ty.clone(), ts + 200_000);
            if one_opens {
                end.fields.insert("o".to_string(), Val::Int(0));
            }
            events.push(end);
        }
    }
    for (n, event) in events.iter_mut().enumerate() {
        event.fields.insert("n".to_string(), Val::Int(n as i64 + 1));
        for i in 0..case.pieces.len() {
            event.fields.insert(format!("q{i}"), Val::Int(1));
        }
    }
    // Most often between two events of a closure.
    let of_closures = |event: &Ev| case.closures().any(|(_, all)| all.takes.ty == event.ty);
    let places = (1..)
        .zip(&events)
        .filter(|(_, event)| of_closures(event))
        .map(|(n, _)| n);
    let places: Vec<i64> = places.collect();
    let mut restarts = [(); 2].map(|()| {
        if places.is_empty() || rng.chance(30) {
            rng.range(1, events.len() as i64)
        } else {
            *rng.pick(&places)
        }
    });
    restarts.sort_unstable();
    case.restarts = restarts;
    case.events = events;
}
