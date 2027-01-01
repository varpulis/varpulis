//! The programs with an `or` after a closure, and the logs that they read, drawn.

use super::*;

const TYPES: [&str; 6] = ["D", "E", "F", "G", "H", "I"];

/// A piece of a pattern: its text, the types of the events that complete it, in an order that
/// does, and its aliases.
#[derive(Clone, Debug)]
struct Piece {
    text: String,
    takes: Vec<&'static str>,
    aliases: Vec<String>,
}

struct Draw<'r> {
    rng: &'r mut Rng,
    named: u32,
    /// The types of the next steps.
    types: Vec<&'static str>,
    /// That of the last step of each alternative, where one event completes several.
    last: Option<&'static str>,
}

impl Draw<'_> {
    fn ty(&mut self) -> &'static str {
        self.types[self.rng.below(self.types.len())]
    }

    fn alias(&mut self) -> String {
        self.named += 1;
        format!("s{}", self.named)
    }

    fn step(&mut self, ty: &'static str) -> Piece {
        let alias = self.alias();
        Piece {
            text: format!("{ty} as {alias}"),
            takes: vec![ty],
            aliases: vec![alias],
        }
    }

    /// A step that is not the first, where `each` can stand.
    fn next(&mut self) -> Piece {
        let ty = self.ty();
        self.next_of(ty)
    }

    fn last(&mut self) -> Piece {
        let ty = self.last.unwrap_or_else(|| self.ty());
        self.next_of(ty)
    }

    fn next_of(&mut self, ty: &'static str) -> Piece {
        let mut step = self.step(ty);
        if self.rng.chance(20) {
            step.text.insert_str(0, "each ");
            step.takes.push(ty);
        }
        step
    }

    /// An `and` of two steps, the second of which can read the first.
    fn and(&mut self, first: &'static str) -> Piece {
        let mut other = self.last.unwrap_or(first);
        while other == first {
            other = self.ty();
        }
        let (one, two) = (self.alias(), self.alias());
        // The first event is of the one that is read, or it waits for it.
        let asks = match self.rng.below(4) {
            0 | 1 => String::new(),
            _ => format!(" where w == {one}.w"),
        };
        let text = if self.rng.chance(50) {
            format!("({first} as {one} and {other}{asks} as {two})")
        } else {
            format!("({other} as {one} and {first}{asks} as {two})")
        };
        Piece {
            text,
            takes: vec![first, other],
            aliases: vec![one, two],
        }
    }

    /// One of `pieces`: the events are those of one.
    fn or(&mut self, pieces: &[Piece]) -> Piece {
        let texts: Vec<&str> = pieces.iter().map(|piece| piece.text.as_str()).collect();
        Piece {
            text: format!("({})", texts.join(" or ")),
            takes: self.rng.pick(pieces).takes.clone(),
            aliases: pieces.iter().flat_map(|p| p.aliases.clone()).collect(),
        }
    }

    /// An alternative whose first event is a `first`.
    fn alternative(&mut self, first: &'static str) -> Piece {
        match self.rng.below(20) {
            0..=4 => self.step(self.last.unwrap_or(first)),
            5..=10 => in_order(vec![self.step(first), self.last()]),
            11 | 12 => in_order(vec![self.step(first), self.next(), self.last()]),
            13..=16 => self.and(first),
            17 => in_order(vec![self.and(first), self.last()]),
            _ => {
                let other = self.ty();
                let pieces = [self.alternative(first), self.step(other)];
                in_order(vec![self.or(&pieces), self.last()])
            }
        }
    }

    /// What comes after the `or`.
    fn after(&mut self) -> Option<Piece> {
        match self.rng.below(20) {
            0 | 1 => Some(self.next()),
            2 | 3 => {
                // A step that asks each B: an event of each value.
                let ty = self.ty();
                let mut step = self.step(ty);
                step.text = step.text.replace(" as ", " where w == b.w as ");
                step.takes.push(ty);
                Some(step)
            }
            4..=6 => {
                let firsts = [self.ty(), self.ty()];
                let pieces = firsts.map(|first| self.alternative(first));
                Some(self.or(&pieces))
            }
            _ => None,
        }
    }
}

/// One after the other.
fn in_order(pieces: Vec<Piece>) -> Piece {
    let texts: Vec<&str> = pieces.iter().map(|piece| piece.text.as_str()).collect();
    Piece {
        text: format!("({})", texts.join(" -> ")),
        takes: pieces.iter().flat_map(|p| p.takes.clone()).collect(),
        aliases: pieces.iter().flat_map(|p| p.aliases.clone()).collect(),
    }
}

fn shuffle<T>(rng: &mut Rng, items: &mut [T]) {
    for i in (1..items.len()).rev() {
        items.swap(i, rng.below(i + 1));
    }
}

/// The events after the Bs, each with its `v` and its `w`. Each alternative begins, and an X then
/// takes a B from those that have not. They complete in the other order, more often than not.
fn wanted(
    rng: &mut Rng,
    alternatives: &[Piece],
    after: Option<&Piece>,
    of_b: &[i64],
) -> Vec<(&'static str, i64, i64)> {
    // An `and` most often finds the `w` that it asks for.
    let of = |rng: &mut Rng, ty: &'static str| (ty, rng.range(0, 3), i64::from(rng.chance(12)));
    let other = |rng: &mut Rng, forbids: u32| {
        let ty = if rng.chance(forbids) {
            "X"
        } else {
            *rng.pick(&TYPES)
        };
        of(rng, ty)
    };
    if rng.chance(8) {
        // In any order.
        return (0..rng.range(4, 9)).map(|_| other(rng, 30)).collect();
    }
    let mut order: Vec<&Piece> = alternatives.iter().collect();
    shuffle(rng, &mut order);
    // One of a single step cannot begin without its end.
    order.sort_by_key(|piece| piece.takes.len() == 1);
    // One B at least stays, more often than not.
    let mut forbidden = of_b.to_vec();
    shuffle(rng, &mut forbidden);
    let mut forbidden = forbidden[usize::from(rng.chance(90))..].iter().cycle();
    let mut wanted = Vec::new();
    let mut rest: Vec<&[&'static str]> = Vec::new();
    for piece in order {
        let begins = rng.below(piece.takes.len()).max(1);
        let (first, last) = piece.takes.split_at(begins.min(piece.takes.len() - 1));
        wanted.extend(first.iter().map(|ty| of(rng, ty)));
        rest.push(last);
        if !first.is_empty() && rng.chance(95) {
            wanted.extend(forbidden.next().map(|v| ("X", *v, 0)));
        }
    }
    if rng.chance(90) {
        rest.reverse();
    }
    wanted.extend(rest.into_iter().flatten().map(|ty| of(rng, ty)));
    // Others in between.
    if rng.chance(35) {
        for _ in 0..rng.range(1, 3) {
            let at = rng.below(wanted.len() + 1);
            wanted.insert(at, other(rng, 15));
        }
    }
    // One of each `w` for a step that asks each B.
    let after = after.map_or(&[][..], |piece| &piece.takes);
    let from = rng.range(0, 1);
    wanted.extend((from..).zip(after).map(|(i, ty)| (*ty, 0, i % 2)));
    wanted
}

pub(super) fn gen(rng: &mut Rng) -> Case {
    let count = *rng.pick(&[2, 2, 3]);
    let mut types = TYPES;
    shuffle(rng, &mut types);
    // The types of an alternative are its own, more often than not.
    let of_its_own = rng.chance(60);
    let last = rng.chance(40).then(|| types[5]);
    let mut draw = Draw {
        rng,
        named: 0,
        types: types.to_vec(),
        last,
    };
    let mut alternatives: Vec<Piece> = Vec::new();
    while alternatives.len() < count {
        let own = 2 * alternatives.len();
        if of_its_own {
            draw.types = types[own..own + 2].to_vec();
        }
        let next = draw.alternative(types[own]);
        // One at least has two steps.
        if !alternatives.is_empty() || next.takes.len() > 1 {
            alternatives.push(next);
        }
    }
    (draw.types, draw.last) = (types.to_vec(), None);
    let or = draw.or(&alternatives);
    let after = draw.after();
    let absence = if rng.chance(95) {
        "NOT X where v == b.v -> "
    } else {
        ""
    };
    let mut steps = format!("A as a -> all B as b -> {absence}{}", or.text);
    if let Some(after) = &after {
        let _ = write!(steps, " -> {}", after.text);
    }
    // The types that are read behind the others, and by how much. Past the end of the runs: all
    // that comes after the closure, or all but the first event of one alternative.
    let all = || TYPES.iter().copied().chain(["X"]);
    let (late, lag): (Vec<&str>, i64) = match rng.below(20) {
        0..=2 => (vec![*rng.pick(&TYPES)], *rng.pick(&[1_550, 3_050])),
        3 | 4 => (all().filter(|_| rng.chance(50)).collect(), 3_050),
        5 | 6 => (all().collect(), 200_050),
        7..=9 => (
            all().filter(|ty| *ty != "X" && *ty != types[0]).collect(),
            200_050,
        ),
        _ => (Vec::new(), 0),
    };
    let mut case = Case {
        steps,
        alternatives: alternatives.iter().map(|p| p.aliases.clone()).collect(),
        after: after.as_ref().map_or(Vec::new(), |p| p.aliases.clone()),
        within: (lag > 60_000 || rng.chance(20)).then_some(60_000),
        keyed: rng.chance(25),
        events: Vec::new(),
    };
    let keys: &[&str] = if case.keyed { &["u", "v"] } else { &["u"] };
    for key in keys {
        log(&mut case, rng, &alternatives, after.as_ref(), key);
    }
    let behind = |ev: &Ev| {
        if late.contains(&ev.ty.as_str()) {
            lag
        } else {
            0
        }
    };
    case.events.sort_by_key(|ev| ev.ts + behind(ev));
    for (n, event) in case.events.iter_mut().enumerate() {
        event.fields.insert("n".to_string(), Val::Int(n as i64 + 1));
    }
    case
}

/// The log of one key, in time order.
fn log(case: &mut Case, rng: &mut Rng, alternatives: &[Piece], after: Option<&Piece>, key: &str) {
    let mut rows = vec![("A", 0, 0)];
    // Two Bs can have one value: an X then takes both.
    let of_b = (0..rng.range(2, 4)).map(|i| if rng.chance(85) { i } else { rng.range(0, 1) });
    let of_b: Vec<i64> = of_b.collect();
    for v in &of_b {
        rows.push(("B", *v, rng.range(0, 1)));
        if rng.chance(8) {
            // Another run, which has the Bs that come after.
            rows.push(("A", 0, 0));
        }
    }
    rows.extend(wanted(rng, alternatives, after, &of_b));
    let mut ts = T0;
    let mut push = |ty: &str, v: i64, w: i64, ts: i64| {
        let key = Val::Str(key.to_string());
        let fields = [("v", Val::Int(v)), ("w", Val::Int(w)), ("k", key)];
        case.events.push(Ev {
            ty: ty.to_string(),
            ts,
            fields: fields.map(|(name, val)| (name.to_string(), val)).into(),
        });
    };
    for (ty, v, w) in rows {
        push(ty, v, w, ts);
        ts += 100 * rng.range(1, 12);
    }
    if let Some(within) = case.within {
        // Past the end of the runs, on the clock of the types that are read in time.
        push("A", 0, 0, T0 + within + 10_000);
    }
}
