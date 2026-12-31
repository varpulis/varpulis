//! An `and` after a closure, where an operand reads a sibling, against its rule.
//!
//! In `A -> all B as b -> (E as c and D where v == c.v as d)` a D can come before the E that its
//! condition reads. It waits, and the E says later whether the `and` takes it. sase-patterns.md,
//! "Where a closure ends": the closure ends at the first event that the next step takes, and "an
//! event that an `and` would only keep waiting for a sibling is not taken by it, and is the
//! closure's when its condition fits it". So an event that waits ends nothing, and
//!
//! **the closure holds the events that came before the first event that the `and` takes**:
//! first in the log, whenever it was taken. What the closure took after a D that waited leaves
//! it when the `and` takes that D, and stays when the `and` refuses it. What leaves is offered to
//! the operands, as any event that comes after the first of the `and` is.
//!
//! What goes with it, from the same page:
//!
//! - The closure takes its first event whatever the next step says of it. Then each event is
//!   offered to the next step first.
//! - An event takes the first operand, in source order, that it satisfies, and each operand takes
//!   a different event. Of the events that wait, the first that came is asked first.
//! - An event that the equalities rule out of the match, through any number of siblings, is not
//!   taken and does not wait.
//! - An absence between the closure and the `and` is watched from the closure's first event to
//!   the first that the `and` takes: after an X, only what waited before it can begin the `and`.
//!   Once none of that can, the X has cancelled the run, which takes no event more.
//! - After `all strict B`, the first event that the closure does not take ends it, waiting or not.
//! - Where an operand reads a field of `b` that can differ from one B to the next, the first event
//!   that waits ends the closure too: `b` is then the B that every operand is compared with.
//! - "Every alternative is followed at once": each alternative of an `or` has the closure that it
//!   would have alone. The first to be complete gives the match, the leftmost of two.
//! - Under `.stnm()` an event that a run takes, in its closure or in its `and`, opens no run, and
//!   one that waits opens its own.
//! - A closure lists twenty events. The match counts those past them in `_kleene_truncated`. One
//!   that leaves the closure is offered to no operand, and counts in `closure_events_unasked`: at
//!   the least when one would have taken it, at the most when one of its type has no event.
//!
//! The simulator below plays each run by hand, one event after another. Logs are in time order,
//! no event is stamped at a deadline, and fewer than the twenty events that a run can hold wait at
//! once.

mod rows;

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::differential::evt_text;
use crate::engine::{self, Feeding};
use crate::model::{Ev, Val, T0};
use crate::rng::Rng;

/// How many events a closure lists.
const LISTED: usize = 20;

/// The aliases of the operands, three for each alternative.
const ALIASES: [&str; 6] = ["c", "d", "e", "f", "g", "h"];

/// What a condition compares a field of the event with.
#[derive(Clone, Copy, Debug)]
enum With {
    Number(i64),
    /// The field of `a`, the first event of the pattern.
    First,
    /// The field of a sibling written before, by its place in the `and`.
    Sibling(usize),
    /// The field of `b`, the last event of the closure.
    Closure,
}

/// `v == c.v`: a field, a comparison, and what it is compared with.
type Ask = (&'static str, &'static str, With);

/// `D where v == c.v and w > 0`.
#[derive(Clone, Debug)]
struct Filter {
    ty: &'static str,
    asks: Vec<Ask>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Emission {
    Each,
    Longest,
    Subsets,
}

/// An event of the log. Its place there, from 1, is its field `n`.
#[derive(Clone, Copy, Debug)]
struct Seen {
    ty: &'static str,
    /// In milliseconds.
    at: i64,
    v: i64,
    w: i64,
    k: &'static str,
}

/// `A as a -> all B as b -> NOT X -> (…)`, and a log.
#[derive(Clone, Debug)]
struct Case {
    closure: Filter,
    /// `all strict B`.
    strict: bool,
    absence: Option<Filter>,
    /// The `and`, or each alternative of an `or`: a step alone is an `and` of one.
    ways: Vec<Vec<Filter>>,
    emission: Emission,
    stnm: bool,
    /// `partition by k`.
    keyed: bool,
    within: i64,
    log: Vec<Seen>,
    /// The program is restored from its snapshot after this event.
    restart: usize,
    /// Not the rule: the closure ends at the first event that waits. Says where the rule decides.
    ends_at_a_wait: bool,
}

/// What the program says of the events that leave a closure from past its list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Unasked {
    Nothing,
    /// An operand of their type has no event as they leave: it may count them.
    Perhaps,
    /// An operand would have taken one, or kept it waiting: it counts it.
    Said,
}

/// A run in one alternative. An event is its place in the log.
#[derive(Clone, Debug)]
struct Way {
    a: usize,
    closure: Vec<usize>,
    /// Nothing has ended the closure.
    open: bool,
    /// The events that wait for a sibling, in the order of the log.
    waits: Vec<usize>,
    /// Those that the closure had listed, and that left it.
    left: Vec<usize>,
    /// Those that it had taken past its list.
    past: Vec<usize>,
    /// The event of each operand.
    took: Vec<Option<usize>>,
    /// The first X after the closure's first event.
    forbidden: Option<usize>,
    /// It can give no match.
    over: bool,
    /// What the program says of these.
    unasked: Unasked,
}

#[derive(Clone, Debug)]
struct Match {
    /// The event that completes it.
    by: usize,
    a: usize,
    /// The event that `b` names, and those that the match lists.
    b: usize,
    listed: Vec<usize>,
    /// How many the closure took past its list.
    more: usize,
    /// The alternative, and the event of each of its operands.
    way: usize,
    took: Vec<usize>,
    /// One of these had left the closure.
    from_closure: bool,
}

impl Seen {
    fn field(&self, name: &str) -> i64 {
        match name {
            "v" => self.v,
            "w" => self.w,
            _ => i64::from(self.k == "z"),
        }
    }
}

impl Case {
    /// The field of what a condition compares with. `None`: a sibling that has no event yet.
    fn other(&self, with: With, field: &str, way: &Way) -> Option<i64> {
        let event = match with {
            With::Number(n) => return Some(n),
            With::First => way.a,
            With::Sibling(i) => way.took[i]?,
            // Under `.each()` the last of those that wait: a closure lists those.
            With::Closure if self.emission == Emission::Each => {
                way.closure[way.closure.len().min(LISTED) - 1]
            }
            With::Closure => way.closure[way.closure.len() - 1],
        };
        Some(self.log[event].field(field))
    }

    /// Whether an event satisfies `filter`. `None`: a sibling that it reads has no event yet, and
    /// nothing else in the condition is false.
    fn fits(&self, filter: &Filter, event: usize, way: &Way) -> Option<bool> {
        let mut fits = Some(self.log[event].ty == filter.ty);
        for (field, is, with) in &filter.asks {
            let of = self.log[event].field(field);
            let holds = self.other(*with, field, way).map(|other| match *is {
                "==" => of == other,
                "!=" => of != other,
                ">=" => of >= other,
                _ => of <= other,
            });
            if fits != Some(false) && holds != Some(true) {
                fits = holds;
            }
        }
        fits
    }

    /// The equalities rule an event out of the operand `i`: through any number of siblings, they
    /// hold a field of it to that of an event of the run where it has another value.
    fn ruled_out(&self, operands: &[Filter], i: usize, event: usize, way: &Way) -> bool {
        ["v", "w", "k"].iter().any(|field| {
            let equal = |i: usize| {
                let asks = operands[i].asks.iter();
                asks.filter(|(of, is, _)| of == field && *is == "==")
            };
            let reads = |i, j| equal(i).any(|ask| matches!(ask.2, With::Sibling(of) if of == j));
            let mut same = vec![i];
            let mut at = 0;
            while let Some(&i) = same.get(at) {
                let tied = (0..operands.len()).filter(|j| reads(i, *j) || reads(*j, i));
                let tied: Vec<usize> = tied.filter(|j| !same.contains(j)).collect();
                same.extend(tied);
                at += 1;
            }
            let of = self.log[event].field(field);
            let differs = |with| {
                self.other(with, field, way)
                    .is_some_and(|other| other != of)
            };
            same.into_iter().any(|i| {
                differs(With::Sibling(i))
                    || equal(i).any(|ask| !matches!(ask.2, With::Number(_)) && differs(ask.2))
            })
        })
    }

    /// An operand reads a field of `b` that nothing holds equal in all the events of the closure.
    fn tells_apart(&self, operands: &[Filter]) -> bool {
        let equal = |field: &str| {
            let mut asks = self.closure.asks.iter();
            self.keyed && field == "k" || asks.any(|ask| ask.0 == field && ask.1 == "==")
        };
        let mut asks = operands.iter().flat_map(|of| &of.asks);
        asks.any(|(field, _, with)| matches!(with, With::Closure) && !equal(field))
    }

    /// An operand of one of the alternatives does.
    fn apart(&self) -> bool {
        self.ways.iter().any(|operands| self.tells_apart(operands))
    }

    /// Offers an event to a run in one alternative, and says whether the run takes it.
    fn offer(&self, way: &mut Way, operands: &[Filter], event: usize) -> bool {
        let fits_closure = self.fits(&self.closure, event, way) == Some(true);
        if way.closure.is_empty() {
            way.closure.extend(fits_closure.then_some(event));
            return fits_closure;
        }
        // The operand without an event that this one satisfies, or that it can satisfy later.
        let operand = |way: &Way, event: usize, fits: Option<bool>| {
            let mut free = (0..operands.len()).filter(|i| way.took[*i].is_none());
            free.find(|i| {
                self.fits(&operands[*i], event, way) == fits
                    && !self.ruled_out(operands, *i, event, way)
            })
        };
        let begun = way.took.iter().any(Option::is_some);
        let mut takes = true;
        let mut next = operand(way, event, Some(true)).map(|i| (event, i));
        if next.is_some() {
            way.open = false;
            let mut unasked = way.unasked;
            while let Some((event, i)) = next {
                way.took[i] = Some(event);
                way.waits.retain(|other| *other != event);
                way.begin();
                let mut free = operands.iter().zip(&way.took);
                if !way.past.is_empty()
                    && free.any(|(of, took)| took.is_none() && of.ty == self.closure.ty)
                {
                    unasked = unasked.max(Unasked::Perhaps);
                }
                // What waits is asked again, from the first that came, after each that is taken.
                let takes = |event: &usize| Some((*event, operand(way, *event, Some(true))?));
                next = way.waits.iter().filter_map(takes).find(|(event, _)| {
                    let past = way.past.contains(event);
                    if past {
                        unasked = Unasked::Said;
                    }
                    !past
                });
            }
            let mut waits = std::mem::take(&mut way.waits);
            waits.retain(|event| operand(way, *event, None).is_some());
            if waits.iter().any(|event| way.past.contains(event)) {
                unasked = Unasked::Said;
            }
            way.unasked = unasked;
            waits.retain(|event| !way.past.contains(event));
            way.waits = waits;
        } else if way.open && fits_closure {
            way.closure.push(event);
        } else {
            takes = false;
            let waits = operand(way, event, None).is_some();
            way.waits.extend(waits.then_some(event));
            let absence = self.absence.as_ref().filter(|_| !begun);
            let forbidden = absence.is_some_and(|x| self.fits(x, event, way) == Some(true));
            way.forbidden = way.forbidden.or(forbidden.then_some(event));
            let ends = waits && (self.ends_at_a_wait || self.tells_apart(operands));
            way.open &= !(self.strict || forbidden || ends);
        }
        if let Some(x) = way.forbidden {
            let mut first = way.took.iter().flatten().chain(&way.waits);
            way.over = !first.any(|event| *event < x);
        }
        takes && !way.over
    }

    /// The matches, in the order of the events that complete them, then of the runs.
    fn play(&self) -> (Vec<Match>, Unasked) {
        let mut runs: Vec<Vec<Way>> = Vec::new();
        let (mut matches, mut unasked) = (Vec::new(), Unasked::Nothing);
        let named = |ty: &str| self.filters().any(|filter| filter.ty == ty) || ty == "A";
        for (event, seen) in self.log.iter().enumerate().filter(|(_, e)| named(e.ty)) {
            let mut taken = false;
            runs.retain_mut(|ways| {
                let a = self.log[ways[0].a];
                if self.keyed && a.k != seen.k || seen.at > a.at + self.within {
                    return true;
                }
                for (way, operands) in ways.iter_mut().zip(&self.ways) {
                    taken |= !way.over && self.offer(way, operands, event);
                    unasked = unasked.max(way.unasked);
                }
                let first = ways.iter().enumerate().find_map(|(i, way)| {
                    let took = way.complete().filter(|_| !way.over)?;
                    Some(self.gives(way, i, took, event))
                });
                let goes_on = first.is_none() && ways.iter().any(|way| !way.over);
                matches.extend(first.into_iter().flatten());
                goes_on
            });
            if seen.ty == "A" && !(self.stnm && taken) {
                runs.push(self.ways.iter().map(|of| Way::new(event, of)).collect());
            }
        }
        (matches, unasked)
    }

    /// The matches of a run that is complete, one by its emission mode or several.
    fn gives(&self, way: &Way, place: usize, took: Vec<usize>, by: usize) -> Vec<Match> {
        let listed = &way.closure[..way.closure.len().min(LISTED)];
        let of = |listed: Vec<usize>, b: usize| Match {
            by,
            a: way.a,
            b,
            listed,
            more: way.closure.len().saturating_sub(LISTED),
            way: place,
            took: took.clone(),
            from_closure: took.iter().any(|event| way.left.contains(event)),
        };
        match self.emission {
            Emission::Each => (0..listed.len())
                .map(|i| of(listed[..=i].to_vec(), listed[i]))
                .collect(),
            Emission::Longest => vec![of(listed.to_vec(), way.closure[way.closure.len() - 1])],
            Emission::Subsets => (1..1_usize << listed.len())
                .map(|subset| {
                    let held = (0..listed.len()).filter(|i| subset >> i & 1 == 1);
                    let held: Vec<usize> = held.map(|i| listed[i]).collect();
                    let last = held[held.len() - 1];
                    of(held, last)
                })
                .collect(),
        }
    }

    /// The fields that the engine gives for a match.
    fn shown(&self, found: &Match) -> String {
        let places: Vec<String> = found.listed.iter().map(|b| (b + 1).to_string()).collect();
        let held = found.listed.len() + 1 + found.took.len();
        let past = if self.emission == Emission::Longest {
            found.more
        } else {
            0
        };
        let mut fields = BTreeMap::from([
            ("a", (found.a + 1).to_string()),
            ("b", (found.b + 1).to_string()),
            ("bs", format!("[{}]", places.join(","))),
            ("held", (held + past).to_string()),
            ("more", found.more.to_string()),
        ]);
        for (way, operands) in self.ways.iter().enumerate() {
            for i in 0..operands.len() {
                let took = (way == found.way).then(|| found.took[i] + 1);
                fields.insert(ALIASES[3 * way + i], took.unwrap_or(0).to_string());
            }
        }
        let fields = fields.iter().map(|(name, value)| format!("{name}={value}"));
        fields.collect::<Vec<String>>().join(" ")
    }

    /// What the pattern takes after its first event, and forbids.
    fn filters(&self) -> impl Iterator<Item = &Filter> {
        let first = std::iter::once(&self.closure).chain(&self.absence);
        first.chain(self.ways.iter().flatten())
    }

    fn vpl(&self) -> String {
        let text = |filter: &Filter, way: usize| {
            let ask = |(field, is, with): &Ask| match with {
                With::Number(n) => format!("{field} {is} {n}"),
                With::First => format!("{field} {is} a.{field}"),
                With::Sibling(i) => format!("{field} {is} {}.{field}", ALIASES[3 * way + i]),
                With::Closure => format!("{field} {is} b.{field}"),
            };
            let asks: Vec<String> = filter.asks.iter().map(ask).collect();
            let condition = if asks.is_empty() { "" } else { " where " };
            format!("{}{condition}{}", filter.ty, asks.join(" and "))
        };
        let strict = if self.strict { "strict " } else { "" };
        let mut out = format!("pattern P = A as a\n    -> all {strict}{} as b\n", {
            text(&self.closure, 0)
        });
        if let Some(absence) = &self.absence {
            let _ = writeln!(out, "    -> NOT {}", text(absence, 0));
        }
        let mut aliases = Vec::new();
        let ways: Vec<String> = (self.ways.iter().enumerate())
            .map(|(way, operands)| {
                let operand = |(i, filter): (usize, &Filter)| {
                    aliases.push(ALIASES[3 * way + i]);
                    format!("{} as {}", text(filter, way), ALIASES[3 * way + i])
                };
                let operands: Vec<String> = operands.iter().enumerate().map(operand).collect();
                match operands.len() {
                    1 => operands[0].clone(),
                    _ => format!("({})", operands.join(" and ")),
                }
            })
            .collect();
        let both = format!("({})", ways.join("\n        or "));
        let both = if ways.len() == 1 { &ways[0] } else { &both };
        let _ = writeln!(out, "    -> {both}\n    within {}ms", self.within);
        out.push_str(if self.keyed {
            "    partition by k\n"
        } else {
            ""
        });
        out.push_str("\nstream S = P\n");
        out.push_str(if self.stnm { "    .stnm()\n" } else { "" });
        out.push_str(match self.emission {
            Emission::Each => "",
            Emission::Longest => "    .longest()\n",
            Emission::Subsets => "    .subsets()\n",
        });
        // Nothing is 0: the aliases of an alternative that the match did not take.
        let operands: Vec<String> = aliases.iter().map(|a| format!("{a}: {a}.n ?? 0")).collect();
        let closure = "a: a.n, b: b.n, bs: collect(b.n), more: _kleene_truncated ?? 0";
        let _ = writeln!(
            out,
            "    .emit({closure}, held: match_count, {})",
            operands.join(", ")
        );
        out
    }

    fn events(&self) -> Vec<Ev> {
        let event = |(place, seen): (usize, &Seen)| Ev {
            ty: seen.ty.to_string(),
            ts: T0 + seen.at,
            fields: BTreeMap::from([
                ("n".to_string(), Val::Int(place as i64 + 1)),
                ("v".to_string(), Val::Int(seen.v)),
                ("w".to_string(), Val::Int(seen.w)),
                ("k".to_string(), Val::Str(seen.k.to_string())),
            ]),
        };
        self.log.iter().enumerate().map(event).collect()
    }

    /// `None` when the engine gives the matches of the rule, each at the event that completes it,
    /// and says that it let go of nothing else: whole, then restored from a snapshot, `restarts`.
    fn differs(&self, restarts: Feeding) -> Option<String> {
        let (vpl, events) = (self.vpl(), self.events());
        // One list for each event, and one for the end of the input.
        let mut rule: Vec<Vec<String>> = vec![Vec::new(); events.len() + 1];
        let (matches, unasked) = self.play();
        for found in matches {
            rule[found.by].push(format!("{} @{}", self.shown(&found), self.log[found.by].at));
        }
        let mut out = String::new();
        for feeding in [Feeding::OneByOne, restarts] {
            let given = match engine::run(&vpl, &events, feeding) {
                Ok(given) => given,
                Err(e) => return Some(format!("the run failed: {e}")),
            };
            let says = given.losses > 0;
            if says && unasked == Unasked::Nothing || !says && unasked == Unasked::Said {
                let _ = writeln!(out, "{feeding:?}: {} losses, not {unasked:?}", given.losses);
            }
            for (i, (found, times)) in given.trace.iter().zip(&given.times).enumerate() {
                let shown = |(found, at): (&crate::model::Rec, &i64)| {
                    let fields = found.fields.iter();
                    let fields = fields.map(|(name, value)| format!("{name}={}", value.json()));
                    format!("{} @{}", fields.collect::<Vec<_>>().join(" "), at - T0)
                };
                let mut given: Vec<String> = found.iter().zip(times).map(shown).collect();
                // The page gives no order to the subsets of a closure, nor to the copies of a run
                // that an `or` makes.
                if self.emission == Emission::Subsets || self.ways.len() > 1 {
                    given.sort();
                    rule[i].sort();
                }
                if given != rule[i] {
                    let _ = writeln!(
                        out,
                        "{feeding:?}, at event {}:\n  the rule: {:#?}\n  the engine: {given:#?}",
                        i + 1,
                        rule[i]
                    );
                    break;
                }
            }
        }
        (!out.is_empty()).then_some(out)
    }

    /// The case with one thing less, each in turn.
    fn smaller(&self) -> Vec<Self> {
        let mut out = Vec::new();
        let mut with = |change: &dyn Fn(&mut Self)| {
            let mut case = self.clone();
            change(&mut case);
            out.push(case);
        };
        for i in 0..self.log.len() {
            with(&|case| {
                case.log.remove(i);
                case.restart -= usize::from(case.restart > 0 && i <= case.restart);
            });
        }
        for i in 0..self.ways.len() {
            if self.ways.len() > 1 {
                with(&|case| drop(case.ways.remove(i)));
            }
            for (j, filter) in self.ways[i].iter().enumerate() {
                for ask in 0..filter.asks.len() {
                    with(&|case| {
                        case.ways[i][j].asks.remove(ask);
                    });
                }
            }
        }
        for ask in 0..self.closure.asks.len() {
            with(&|case| {
                case.closure.asks.remove(ask);
            });
        }
        if self.absence.is_some() {
            with(&|case| case.absence = None);
        }
        if self.stnm {
            with(&|case| case.stnm = false);
        }
        if self.keyed {
            with(&|case| case.keyed = false);
        }
        for (i, seen) in self.log.iter().enumerate() {
            if seen.v != 0 {
                with(&|case| case.log[i].v = 0);
            }
            if seen.w != 0 {
                with(&|case| case.log[i].w = 0);
            }
        }
        out
    }
}

impl Way {
    fn new(a: usize, operands: &[Filter]) -> Self {
        Self {
            a,
            closure: Vec::new(),
            open: true,
            waits: Vec::new(),
            left: Vec::new(),
            past: Vec::new(),
            took: vec![None; operands.len()],
            forbidden: None,
            over: false,
            unasked: Unasked::Nothing,
        }
    }

    /// The closure ends before the first event that the `and` has. What it took since waits with
    /// the others.
    fn begin(&mut self) {
        let first = self.took.iter().flatten().min();
        let has = |event: &&usize| first.is_none_or(|first| *event < first);
        let kept = self.closure.iter().take_while(has).count();
        let left = self.closure.split_off(kept);
        let listed = left.len().min(LISTED.saturating_sub(kept));
        self.past.extend(&left[listed..]);
        self.left.extend(&left[..listed]);
        self.waits.extend(left);
        self.waits.sort_unstable();
    }

    /// The events of the operands, once each has its own.
    fn complete(&self) -> Option<Vec<usize>> {
        self.took.iter().copied().collect()
    }
}

/// A pattern with a closure before an `and`, and a log.
fn gen(rng: &mut Rng) -> Case {
    let emission = match rng.below(10) {
        0..=4 => Emission::Each,
        5..=7 => Emission::Longest,
        _ => Emission::Subsets,
    };
    // One case in fifteen begins with enough events of the closure to fill its list, or nearly.
    let long = emission != Emission::Subsets && rng.chance(9);
    let opening = if long { rng.range(17, 26) } else { 1 } as usize;
    // Of the others, one in five is a control: no operand reads a sibling, or the closure is held
    // to `strict`. Another tenth has an operand that reads `b`.
    let control = if long { 9 } else { rng.below(10) };
    let (reads, strict, reads_b) = (control != 0, control == 1, control == 2);
    let of_closure = if rng.chance(25) { "A" } else { "B" };
    let both = |rng: &mut Rng, count: usize| {
        let mut operands: Vec<Filter> = Vec::new();
        // The third takes what leaves the closure once the second, which waited, is taken.
        let leaves = count == 3 && reads && rng.chance(40);
        for i in 0..count {
            let ty = match rng.below(12) {
                0 | 1 => of_closure,
                2 => "A",
                n => ["C", "D", "E"][n % 3],
            };
            let mut asks: Vec<Ask> = Vec::new();
            for (field, reads) in [
                ("v", if reads { 65 } else { 0 }),
                ("w", if reads { 25 } else { 0 }),
            ] {
                let with = match rng.below(10) {
                    _ if i > 0 && rng.chance(reads) => With::Sibling(rng.below(i)),
                    0 => With::First,
                    1 => With::Number(1),
                    _ => continue,
                };
                let is = *rng.pick(&["==", "==", "==", "==", ">=", "<="]);
                asks.push((field, is, with));
            }
            // The events that fill the list are no operand's as they come.
            let fills = long && ty == of_closure;
            let ty = if leaves && i == 2 { of_closure } else { ty };
            operands.push(match i {
                0 if fills => Filter { ty: "C", asks },
                _ if fills || leaves && i > 0 => Filter {
                    ty,
                    asks: vec![("v", "==", With::Sibling(rng.below(i)))],
                },
                _ => Filter { ty, asks },
            });
        }
        let sibling = |ask: &Ask| matches!(ask.2, With::Sibling(_));
        if reads && count > 1 && !operands.iter().any(|of| of.asks.iter().any(sibling)) {
            operands[count - 1].asks = vec![("v", "==", With::Sibling(0))];
        }
        operands
    };
    let count = if rng.chance(35) { 3 } else { 2 };
    let mut ways = vec![both(rng, count)];
    if rng.chance(30) {
        // A step alone, or another `and`.
        let count = if rng.chance(30) { 2 } else { 1 };
        let mut other = both(rng, count);
        if rng.chance(70) {
            other[0].ty = "F";
        }
        ways.insert(rng.below(2), other);
    }
    let own = |rng: &mut Rng, asks: &[Ask]| match rng.below(10) {
        0..=2 => vec![("v", "==", With::First)],
        3..=5 => vec![asks[rng.below(asks.len())]],
        _ => Vec::new(),
    };
    let number = With::Number;
    let some = [
        ("w", "!=", number(0)),
        ("w", "==", number(0)),
        ("v", ">=", number(1)),
    ];
    let closure = Filter {
        ty: of_closure,
        asks: own(rng, &some),
    };
    let absence = rng.chance(25).then(|| Filter {
        ty: "X",
        asks: own(rng, &some),
    });
    let count = match emission {
        Emission::Subsets => rng.range(5, 9),
        _ => rng.range(7, 16),
    } as usize
        + opening;
    // The log goes through an alternative, its operands in any order, then through another. Before
    // the event of each come some that an operand which reads a sibling refuses, and some of the
    // closure's. The others have the values that satisfy a condition.
    let mut types: Vec<(&'static str, bool)> = vec![(of_closure, true); opening + 1];
    types[0].0 = "A";
    while types.len() < count {
        let way = rng.pick(&ways);
        let sibling = |of: &&Filter| of.asks.iter().any(|ask| matches!(ask.2, With::Sibling(_)));
        let reads: Vec<&Filter> = way.iter().filter(sibling).collect();
        let mut operands: Vec<&Filter> = way.iter().collect();
        while !operands.is_empty() {
            // The first reads no other: when it comes last, the others have waited for it.
            let place = match operands.len() {
                1 => 0,
                2 if rng.chance(60) => 1,
                3 if rng.chance(60) => 1,
                others => rng.below(others),
            };
            let operand = operands.remove(place);
            for _ in 0..rng.range(1, 2) {
                if !reads.is_empty() && (long || rng.chance(75)) {
                    types.push((rng.pick(&reads).ty, false));
                }
                if long || rng.chance(60) {
                    types.push((of_closure, rng.chance(90)));
                }
            }
            if rng.chance(10) {
                types.push((*rng.pick(&["A", "X", "Z"]), true));
            }
            types.push((operand.ty, rng.chance(90)));
        }
    }
    types.truncate(count);
    let mut at = 0;
    let log: Vec<Seen> = types
        .into_iter()
        .map(|(ty, satisfies)| {
            at += *rng.pick(&[0, 0, 1000, 1000, 2000]);
            let mut value = || {
                if satisfies {
                    1
                } else {
                    *rng.pick(&[0, 0, 1, 2, 2])
                }
            };
            let (v, w) = (value(), value());
            let k = if rng.chance(12) { "z" } else { "u" };
            Seen { ty, at, v, w, k }
        })
        .collect();
    let within = *rng.pick(&[6500, 10_500, 60_500, 60_500, 60_500]);
    let mut case = Case {
        closure,
        strict,
        absence,
        ways,
        emission,
        stnm: rng.chance(25),
        keyed: rng.chance(30),
        within: if long { 60_500 } else { within },
        restart: rng.below(log.len()),
        log,
        ends_at_a_wait: false,
    };
    if reads_b {
        let (field, is) = *rng.pick(&[
            ("v", "=="),
            ("w", "!="),
            ("w", ">="),
            ("w", "<="),
            ("k", "=="),
        ]);
        let way = rng.below(case.ways.len());
        let operand = rng.below(case.ways[way].len());
        let asks = &mut case.ways[way][operand].asks;
        asks.retain(|ask| ask.0 != field || !matches!(ask.2, With::Number(_)));
        asks.push((field, is, With::Closure));
        // A subset has several events, and an operand reads one: such a program is refused.
        if emission == Emission::Subsets && case.apart() {
            case.emission = Emission::Longest;
        }
    }
    case
}

impl Case {
    /// What stands in the case.
    fn forms(&self, matches: &[Match]) -> Vec<&'static str> {
        let operands = || self.ways.iter().flatten();
        let sibling = |ask: &Ask| matches!(ask.2, With::Sibling(_));
        let reads = operands().any(|of| of.asks.iter().any(sibling));
        let of_b = |ask: &Ask| matches!(ask.2, With::Closure);
        let reads_b = operands().any(|of| of.asks.iter().any(of_b));
        let took_what_left = matches.iter().any(|found| found.from_closure);
        let forms = [
            ("`.each()`", self.emission == Emission::Each),
            ("`.longest()`", self.emission == Emission::Longest),
            ("`.subsets()`", self.emission == Emission::Subsets),
            ("`.stnm()`", self.stnm),
            ("a key", self.keyed),
            ("an absence", self.absence.is_some()),
            ("an `or`", self.ways.len() > 1),
            ("three operands", self.ways.iter().any(|of| of.len() > 2)),
            (
                "an operand of the closure's type",
                operands().any(|of| of.ty == self.closure.ty),
            ),
            ("what left the closure is an operand's", took_what_left),
            ("past the list", matches.iter().any(|found| found.more > 0)),
            (
                "an operand reads what all the Bs share",
                reads_b && !self.apart(),
            ),
            ("control: no operand reads a sibling", !reads),
            ("control: `all strict`", self.strict),
            ("control: an operand tells the Bs apart", self.apart()),
            ("no control", reads && !self.strict && !self.apart()),
        ];
        let forms = forms.into_iter();
        forms.filter_map(|(form, is)| is.then_some(form)).collect()
    }
}

/// Patterns of each form, played whole and restored once from a snapshot.
#[test]
fn an_event_that_waits_ends_no_closure() {
    let total = crate::cases();
    let seed = std::env::var("VARPULIS_SILENT_SEED").map_or(3_000_000, |_| crate::first_seed(0));
    // Of each form, its cases, those with a match, those where the rule decides, those that differ.
    let mut by: BTreeMap<&str, [u64; 4]> = BTreeMap::new();
    let (mut wrong, mut differ, mut elsewhere) = (Vec::new(), Vec::new(), Vec::new());
    for seed in seed..seed + total {
        let case = gen(&mut Rng::new(seed));
        let restarts = |case: &Case| case.differs(Feeding::RestoreAfter([case.restart; 2]));
        let (matches, unasked) = case.play();
        let shown = |matches: &[Match]| matches.iter().map(|m| case.shown(m)).collect::<Vec<_>>();
        let without = Case {
            ends_at_a_wait: true,
            ..case.clone()
        };
        let decides = shown(&matches) != shown(&without.play().0);
        let why = restarts(&case);
        let past = (unasked == Unasked::Said).then_some("what left the closure is past its list");
        for form in case.forms(&matches).into_iter().chain(past).chain(["all"]) {
            let of = by.entry(form).or_default();
            for (n, counts) in [true, !matches.is_empty(), decides, why.is_some()]
                .into_iter()
                .enumerate()
            {
                of[n] += u64::from(counts);
            }
        }
        let Some(mut why) = why else { continue };
        differ.push(seed);
        elsewhere.extend((!decides).then_some(seed));
        if wrong.len() < 3 {
            let mut small = case;
            while let Some((less, w)) = (small.smaller().into_iter())
                .find_map(|less| restarts(&less).map(|why| (less, why)))
            {
                (small, why) = (less, w);
            }
            let (vpl, events) = (small.vpl(), evt_text(&small.events()));
            wrong.push(format!("--- seed {seed} ---\n{vpl}{events}{why}"));
        }
    }
    println!(
        "{total} cases from seed {seed}, {} differ: {:?}\nthe rule decides none of these {}: {:?}",
        differ.len(),
        &differ[..differ.len().min(60)],
        elsewhere.len(),
        &elsewhere[..elsewhere.len().min(60)]
    );
    for (form, [cases, matched, decides, differ]) in &by {
        println!(
            "{form}: {cases} cases, {matched} match, the rule decides {decides}, {differ} differ"
        );
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // Counts of few cases say nothing.
    let [_, matched, decides, _] = by["all"];
    let past = by
        .get("past the list")
        .map_or(0, |[_, _, decides, _]| *decides);
    assert!(
        total < 250 || matched * 2 >= total && decides * 25 >= total,
        "the generator has drifted: {matched} match, {decides} decide, of {total}"
    );
    assert!(
        total < 2500 || past * 250 >= total,
        "the generator has drifted: {past} decide past the list, of {total}"
    );
}
