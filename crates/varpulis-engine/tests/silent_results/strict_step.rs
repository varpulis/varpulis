//! `strict` before a step, `A -> strict B`, against its rule.
//!
//! The rule: the event that comes right after the one that A took, among those that the pattern
//! reads (the types that it names, in the run's own key), is a B that the step's condition
//! accepts, or the run ends there. `.strict()` says it for every step. What goes with it, from
//! sase-patterns.md:
//!
//! - "An event stamped earlier is hidden from the run": it does not end it. No more does one
//!   stamped past the `within` of the run.
//! - "The step after a closure is not hidden by what the closure took after it", with the
//!   exceptions that the page gives.
//! - A type is named by a step, by an absence, in the middle or at the end, or by a `.not()`. An
//!   event that the filter of a named stream refuses is still one of its type.
//! - After an `and`, the step is offered what comes right after the event that completes it.
//!   After a closure, "the event that breaks contiguity is the first that neither the closure
//!   nor the step after it takes", and once the step has taken its event for some of the
//!   closure's, the others are over too: that was the event right after.
//! - After `each`, the copy is held to the word, and the run that stays is not. In an `or`, the
//!   copy that goes on in an alternative is, and the run that is open to the others is not.
//! - Under `.strict()` the operands of an `and` and the events of a closure, its first too,
//!   follow one another as well; the event that starts an alternative is the next event of the
//!   run, which starts no other later unless its closure takes that event too.
//! - `.stnm()`: "An event that a run takes, to extend it or to complete it, does not also open
//!   a new run".
//! - A pattern holds as many open runs as its host says, for each key. Where there is no place
//!   it opens none, and counts it: a run that `strict` has ended holds no place, nor does one
//!   past its `within`. One that waits for its deadline, at an absence or in a closure that ends
//!   the pattern, holds its own until the clock of what it waits for has passed it.
//!
//! The model plays every run by hand, one event after another, in the order that they are read.
//! What it says of `each`, of closures, absences and alternatives is what `each_step` says. No
//! event is stamped at a `within` deadline, what a `.not()` names is of a type that no step
//! takes, and the bound is played in time order, on patterns whose runs do not divide.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::differential::{evt_text, reduce};
use crate::engine::{self, Feeding};
use crate::model::{Ev, Rec, Val, T0};
use crate::rng::Rng;

mod closures;

/// A pattern without a `within`.
const NO_END: i64 = 1 << 50;

/// What a `where` asks of the event's `x`.
#[derive(Clone, Debug)]
enum Pred {
    Nothing,
    Above(i64),
    /// `x == e1.x`
    Same(String),
    /// `x >= e1.x`
    From(String),
}

/// What a step takes, or what an absence forbids.
#[derive(Clone, Debug)]
struct Filter {
    ty: &'static str,
    pred: Pred,
    /// Its condition is that of a stream, which the step names.
    stream: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Word {
    Nothing,
    Each,
    Strict,
}

#[derive(Clone, Debug)]
struct Step {
    /// The absence before it.
    no: Option<Filter>,
    word: Word,
    takes: Filter,
    alias: String,
}

/// `strict all strict B as e1`.
#[derive(Clone, Debug)]
struct All {
    /// The absence before it.
    no: Option<Filter>,
    /// `strict` before `all`, which is said of the first event.
    first: bool,
    /// `strict` after `all`, which is said of those that follow it.
    next: bool,
    takes: Filter,
    alias: String,
}

#[derive(Clone, Debug)]
enum Part {
    One(Step),
    All(All),
    /// `((B -> strict C) or D)`, and the absence before it.
    Either(Option<Filter>, Vec<Vec<Step>>),
    /// `(B and C)`, and the absence before it.
    Both(Option<Filter>, [(Filter, String); 2]),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Emission {
    Each,
    Longest,
    Subsets,
}

#[derive(Clone, Debug)]
struct Case {
    parts: Vec<Part>,
    /// The absence at the end of the pattern.
    last: Option<Filter>,
    /// `.not(Y)`.
    not: Option<Filter>,
    emission: Emission,
    latest: bool,
    stnm: bool,
    /// `.strict()`.
    strict: bool,
    keyed: bool,
    /// Written in the stream, and not as a pattern with a name.
    inline: bool,
    within: i64,
    watermark: Option<i64>,
    max_runs: Option<usize>,
    /// In the order that they are read.
    events: Vec<Ev>,
    lagging: bool,
    /// The events after which the program restarts from its snapshot, by their place.
    restarts: [usize; 2],
}

/// The event of each alias, by its place in the input; of a closure the last one, with all that
/// it held then, a bit for each.
type Took = BTreeMap<String, (usize, u64)>;

#[derive(Clone, Debug)]
struct Run {
    /// The event that opened it, and the time that the `within` is counted from.
    opened: usize,
    from: i64,
    /// What is stamped before is hidden from it.
    latest: i64,
    /// The absence that it waits at is watched from there.
    watched: i64,
    /// The part that it waits for, by its place.
    at: usize,
    took: Took,
    /// What gives a match each: the run, or the events of its closure.
    ways: Vec<Took>,
    /// The closure before `at` still takes events, and these are those that it holds.
    grows: bool,
    held: u64,
    /// In an `or`, which passage through one (0 for none), the alternative that it is in with
    /// the step that it waits for, and those that it can still start.
    passage: usize,
    inside: Option<(usize, usize)>,
    open: Vec<usize>,
    /// The operands of an `and` that have their event.
    has: [bool; 2],
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    /// In the list, where the run was.
    Here,
    /// At the end of the list.
    Made,
    /// Complete: its matches, in the place of the run.
    Gives,
}

/// What an event makes of a run.
struct Then {
    run: Run,
    place: Place,
    /// The passage through an `or` and the alternative that it is in, or that it has completed.
    through: Option<(usize, usize)>,
    completes: bool,
}

struct Match {
    /// The event that completes it: none is the deadline.
    by: Option<usize>,
    /// None where the page gives no time.
    time: Option<i64>,
    took: Took,
}

#[derive(Default)]
struct Played {
    matches: Vec<Match>,
    /// Starts for which there was no place.
    dropped: u64,
    /// The events after which a run waits at a step with `strict`, in an alternative or not.
    waits: Vec<usize>,
}

impl Filter {
    fn text(&self) -> String {
        let ty = self.ty;
        match &self.pred {
            Pred::Nothing => ty.to_string(),
            Pred::Above(n) if self.stream => format!("{ty}Over{n}"),
            Pred::Above(n) => format!("{ty} where x > {n}"),
            Pred::Same(alias) => format!("{ty} where x == {alias}.x"),
            Pred::From(alias) => format!("{ty} where x >= {alias}.x"),
        }
    }

    fn reads(&self, of: &str) -> bool {
        matches!(&self.pred, Pred::Same(alias) | Pred::From(alias) if alias == of)
    }
}

impl Step {
    fn text(&self) -> String {
        let no = self.no.as_ref().map(|no| format!("NOT {} -> ", no.text()));
        let word = match self.word {
            Word::Nothing => "",
            Word::Each => "each ",
            Word::Strict => "strict ",
        };
        let takes = self.takes.text();
        format!("{}{word}{takes} as {}", no.unwrap_or_default(), self.alias)
    }
}

impl All {
    fn of(takes: Filter, alias: String) -> Self {
        Self {
            no: None,
            first: false,
            next: false,
            takes,
            alias,
        }
    }
}

impl Part {
    fn text(&self) -> String {
        let not = |no: &Option<Filter>| match no {
            Some(no) => format!("NOT {} -> ", no.text()),
            None => String::new(),
        };
        match self {
            Self::One(step) => step.text(),
            Self::All(all) => {
                let word = |strict| if strict { "strict " } else { "" };
                let (first, next) = (word(all.first), word(all.next));
                let (no, takes, alias) = (not(&all.no), all.takes.text(), &all.alias);
                format!("{no}{first}all {next}{takes} as {alias}")
            }
            Self::Either(no, alternatives) => {
                let of = |steps: &Vec<Step>| {
                    let steps: Vec<String> = steps.iter().map(Step::text).collect();
                    match steps.len() {
                        1 => steps[0].clone(),
                        _ => format!("({})", steps.join(" -> ")),
                    }
                };
                let alternatives: Vec<String> = alternatives.iter().map(of).collect();
                format!("{}({})", not(no), alternatives.join(" or "))
            }
            Self::Both(no, [(one, a), (two, b)]) => {
                format!(
                    "{}({} as {a} and {} as {b})",
                    not(no),
                    one.text(),
                    two.text()
                )
            }
        }
    }

    /// What its steps take.
    fn takes(&self) -> Vec<&Filter> {
        match self {
            Self::One(step) => vec![&step.takes],
            Self::All(all) => vec![&all.takes],
            Self::Either(_, alternatives) => {
                alternatives.iter().flatten().map(|s| &s.takes).collect()
            }
            Self::Both(_, two) => two.iter().map(|(takes, _)| takes).collect(),
        }
    }

    fn absence(&self) -> Option<&Filter> {
        match self {
            Self::One(Step { no, .. })
            | Self::All(All { no, .. })
            | Self::Either(no, _)
            | Self::Both(no, _) => no.as_ref(),
        }
    }

    fn aliases(&self) -> Vec<&String> {
        match self {
            Self::One(step) => vec![&step.alias],
            Self::All(all) => vec![&all.alias],
            Self::Either(_, alternatives) => {
                alternatives.iter().flatten().map(|s| &s.alias).collect()
            }
            Self::Both(_, two) => two.iter().map(|(_, alias)| alias).collect(),
        }
    }

    /// Its steps where a word can stand, `first` for the first part of the pattern.
    fn after_a_step(&mut self, first: bool) -> Vec<&mut Step> {
        match self {
            Self::One(step) if !first => vec![step],
            Self::Either(_, alternatives) => {
                let past_the_first = alternatives.iter_mut().flat_map(|steps| &mut steps[1..]);
                past_the_first.collect()
            }
            _ => vec![],
        }
    }
}

impl Case {
    /// Every filter that the program names.
    fn filters(&self) -> Vec<&Filter> {
        let of = |part| -> Vec<&Filter> {
            let part: &Part = part;
            part.takes().into_iter().chain(part.absence()).collect()
        };
        let parts = self.parts.iter().flat_map(of);
        parts.chain(&self.last).chain(&self.not).collect()
    }

    fn closures(&self) -> impl DoubleEndedIterator<Item = &All> {
        self.parts.iter().filter_map(|part| match part {
            Part::All(all) => Some(all),
            _ => None,
        })
    }

    /// The last one, whose events give a match each: one before it is over by then, and whole.
    fn closure(&self) -> Option<&All> {
        self.closures().next_back()
    }

    /// A closure ends the pattern.
    fn ends_open(&self) -> bool {
        self.last.is_none() && matches!(self.parts.last(), Some(Part::All(..)))
    }

    /// Its matches come when the `within` passes.
    fn at_the_deadline(&self) -> bool {
        self.last.is_some() || self.ends_open() && self.emission != Emission::Each
    }

    /// Something after the closure is asked of each of its events.
    fn asks_each(&self) -> bool {
        let reads = |alias: &String| self.filters().iter().any(|filter| filter.reads(alias));
        self.closure().is_some_and(|all| reads(&all.alias))
    }

    fn vpl(&self) -> String {
        let mut out = String::new();
        let mut streams = BTreeSet::new();
        for filter in self.filters() {
            if let (Pred::Above(n), true) = (&filter.pred, filter.stream) {
                let (name, ty) = (filter.text(), filter.ty);
                streams.insert(format!("stream {name} = {ty}.where(x > {n})\n"));
            }
        }
        out.extend(streams);
        let mut steps: Vec<String> = self.parts.iter().map(Part::text).collect();
        steps.extend(self.last.iter().map(|no| format!("NOT {}", no.text())));
        let steps = steps.join("\n    -> ");
        let within = |written: String| match self.within {
            NO_END => String::new(),
            _ => written,
        };
        if self.inline {
            let within = within(format!("    .within({}ms)\n", self.within));
            let _ = write!(out, "stream S = {steps}\n{within}");
            out.push_str(if self.keyed {
                "    .partition_by(k)\n"
            } else {
                ""
            });
        } else {
            let within = within(format!("\n    within {}ms", self.within));
            let key = if self.keyed {
                "\n    partition by k"
            } else {
                ""
            };
            let _ = write!(out, "pattern P = {steps}{within}{key}\n\nstream S = P\n");
        }
        for (word, written) in [
            (".strict()", self.strict),
            (".stnm()", self.stnm),
            (".longest()", self.emission == Emission::Longest),
            (".subsets()", self.emission == Emission::Subsets),
            (".latest()", self.latest),
        ] {
            if written {
                let _ = writeln!(out, "    {word}");
            }
        }
        if let Some(held_back) = self.watermark {
            let _ = writeln!(out, "    .watermark(out_of_order: {held_back}ms)");
        }
        if let Some(not) = &self.not {
            let _ = writeln!(out, "    .not({})", not.text());
        }
        let mut fields = Vec::new();
        for part in &self.parts {
            // Nothing is 0: the aliases of an alternative that the match did not take.
            fields.extend(part.aliases().iter().map(|a| format!("{a}: {a}.n ?? 0")));
            if let Part::All(All { alias, .. }) = part {
                fields.push(format!("of_{alias}: count({alias})"));
                fields.push(format!("in_{alias}: sum({alias}.p)"));
            }
        }
        let _ = writeln!(out, "    .emit({})", fields.join(", "));
        out
    }

    fn number(&self, event: usize, field: &str) -> i64 {
        match self.events[event].fields.get(field) {
            Some(Val::Int(n)) => *n,
            _ => unreachable!("every event has {field}"),
        }
    }

    fn ts(&self, event: usize) -> i64 {
        self.events[event].ts
    }

    /// The two are of one key, as all are where there is none.
    fn of_one_key(&self, one: usize, other: usize) -> bool {
        let key = |event: usize| self.events[event].fields.get("k");
        !self.keyed || key(one) == key(other)
    }

    fn fits(&self, filter: &Filter, event: usize, took: &Took) -> bool {
        let x = self.number(event, "x");
        let of = |alias: &String| took.get(alias).map(|(e, _)| self.number(*e, "x"));
        self.events[event].ty == filter.ty
            && match &filter.pred {
                Pred::Nothing => true,
                Pred::Above(n) => x > *n,
                Pred::Same(alias) => of(alias) == Some(x),
                Pred::From(alias) => of(alias).is_some_and(|theirs| x >= theirs),
            }
    }

    /// `run` comes to the next part.
    fn arrives(&self, run: &mut Run) {
        run.at += 1;
        (run.passage, run.inside, run.has) = (0, None, [false; 2]);
        run.open = match self.parts.get(run.at) {
            Some(Part::Either(_, alternatives)) => (0..alternatives.len()).collect(),
            _ => vec![],
        };
    }

    /// `run` once the step that it waits for has taken `event` for these of its ways.
    fn goes_on(&self, run: &Run, ways: Vec<Took>, alias: &str, event: usize) -> Run {
        let mut on = Run {
            ways,
            ..run.clone()
        };
        for took in on.ways.iter_mut().chain([&mut on.took]) {
            took.insert(alias.to_string(), (event, 0));
        }
        (on.latest, on.watched, on.grows) = (self.ts(event), self.ts(event), false);
        match (run.inside, &self.parts[run.at]) {
            (Some((a, step)), Part::Either(_, of)) if step + 1 < of[a].len() => {
                on.inside = Some((a, step + 1));
            }
            _ => self.arrives(&mut on),
        }
        on
    }

    /// What `run` has become, `alternative` the one that it was in or has started.
    fn then(&self, was: &Run, alternative: usize, run: Run, place: Place) -> Then {
        let complete = run.at == self.parts.len() && self.last.is_none() && !self.ends_open();
        Then {
            place: if complete { Place::Gives } else { place },
            through: (was.passage != 0).then_some((was.passage, alternative)),
            completes: was.passage != 0 && run.passage == 0,
            run,
        }
    }

    /// The closure that `run` is in, while it takes events.
    fn open(&self, run: &Run) -> Option<&All> {
        match run.at.checked_sub(1).map(|i| &self.parts[i]) {
            Some(Part::All(all)) if run.grows => Some(all),
            _ => None,
        }
    }

    fn is_the_last(&self, all: &All) -> bool {
        self.closure().is_some_and(|last| last.alias == all.alias)
    }

    /// Each event of `all` gives a match of its own.
    fn gives_each(&self, all: &All) -> bool {
        self.emission == Emission::Each && !self.ends_open() && self.is_the_last(all)
    }

    /// The closure that `run` is in takes `event`, where it fits it.
    fn grows(&self, run: &mut Run, event: usize) -> bool {
        let Some(all) = self.open(run) else {
            return false;
        };
        if !self.fits(&all.takes, event, &run.took) {
            return false;
        }
        run.held |= 1 << event;
        let mut way = run.took.clone();
        way.insert(all.alias.clone(), (event, run.held));
        if !self.gives_each(all) {
            run.ways.clear();
        }
        if !self.is_the_last(all) {
            run.took = way.clone();
        }
        run.ways.push(way);
        run.latest = self.ts(event);
        true
    }

    /// Whether `run` is still open once `event` has come at the absence `no`. The events of a
    /// closure are each asked, unless `==` gives all of them one value.
    fn outlives(&self, no: &Filter, run: &mut Run, event: usize) -> bool {
        let ts = self.ts(event);
        if ts > run.from + self.within {
            return true;
        }
        let asked = self.closure().filter(|all| {
            no.reads(&all.alias) && !matches!(all.takes.pred, Pred::Same(_)) //
        });
        let Some(All { alias, .. }) = asked else {
            let way = run.ways.last().unwrap_or(&run.took);
            return ts < run.watched || !self.fits(no, event, way);
        };
        let right_after = matches!(self.parts[run.at - 1], Part::All(..));
        let watched = run.watched;
        run.ways.retain(|way| {
            let from = if right_after {
                self.ts(way[alias].0)
            } else {
                watched
            };
            ts < from || !self.fits(no, event, way)
        });
        run.grows || !run.ways.is_empty()
    }

    /// What `event` makes of `run`, and whether the run took it.
    fn offered(&self, run: &Run, event: usize) -> (Vec<Then>, bool) {
        if let Some(then) = self.ends_late(run, event) {
            return (then, true);
        }
        let (then, step, closure) = self.reads(run, event);
        (then, step || closure)
    }

    /// What `event` makes of `run`, which hides it, where the step after its closure takes it at
    /// its own time. What the closure took later leaves it, but for a run that stays in it.
    fn ends_late(&self, run: &Run, event: usize) -> Option<Vec<Then>> {
        let all = self.open(run)?;
        let (was, later) = self.at_the_time_of(run, all, event)?;
        let (mut then, taken, _) = self.reads(&was, event);
        if !taken {
            return None;
        }
        let of = |way: &Took| way[&all.alias].0;
        for Then { run: on, .. } in &mut then {
            if on.at != run.at || !on.grows {
                continue;
            }
            for &its in &later {
                assert!(self.grows(on, its), "it has taken it before");
            }
            // One that waited no more still does not.
            let waited = |way: &Took| run.ways.iter().any(|was| of(was) == of(way));
            on.ways
                .retain(|way| !later.contains(&of(way)) || waited(way));
        }
        Some(then)
    }

    /// `run` as it was at the time of `event`, which it hides, and what its closure `all` has
    /// taken since. `None` where it had not come to the closure by then, or hides the event all
    /// the same.
    fn at_the_time_of(&self, run: &Run, all: &All, event: usize) -> Option<(Run, Vec<usize>)> {
        let ts = self.ts(event);
        let hidden = ts < run.latest && self.of_one_key(run.opened, event);
        if !hidden || run.at == self.parts.len() || self.hides(all, run.at) {
            return None;
        }
        let by_time = |e: &usize| (self.ts(*e), *e);
        let held = (0..self.events.len()).filter(|e| run.held & (1 << e) != 0);
        let (stay, mut later): (Vec<usize>, Vec<usize>) = held.partition(|e| self.ts(*e) <= ts);
        later.sort_by_key(by_time);
        let last = stay.iter().copied().max_by_key(by_time)?;
        let mut was = run.clone();
        let held = stay.iter().map(|e| 1 << e).sum();
        (was.held, was.latest) = (held, self.ts(last));
        if self.gives_each(all) {
            was.ways.retain(|way| stay.contains(&way[&all.alias].0));
        } else {
            for took in was.ways.iter_mut().chain([&mut was.took]) {
                if let Some(taken) = took.get_mut(&all.alias) {
                    *taken = (last, held);
                }
            }
        }
        Some((was, later))
    }

    /// Whether the part `at`, which follows `all`, stays hidden where it is read late: the
    /// pattern makes something of what was read since. `all strict`, or a part from there on that
    /// is to take the next event, ends the run at an event that it does not take; past the part
    /// stands an absence; or one past it takes events of the type of the closure, as it does
    /// itself for more than one. And under `.stnm()` any, where an event of that type opens a run.
    fn hides(&self, all: &All, at: usize) -> bool {
        let own = |filter: &Filter| filter.ty == all.takes.ty;
        let next = |part: &Part| match part {
            Part::One(step) => step.word == Word::Strict,
            Part::All(all) => all.first || all.next,
            Part::Either(_, alternatives) => {
                (alternatives.iter().flatten()).any(|step| step.word == Word::Strict)
            }
            Part::Both(..) => false,
        };
        let (part, past) = (&self.parts[at], &self.parts[at + 1..]);
        let held = all.next || self.parts[at..].iter().any(next);
        let watched = self.last.is_some() || past.iter().any(|part| part.absence().is_some());
        let for_one = matches!(part, Part::One(step) if step.word != Word::Each);
        let past_it = past.iter().flat_map(Part::takes).any(own);
        let takes_them = past_it || !for_one && part.takes().into_iter().any(own);
        let opens = match &self.parts[0] {
            Part::Either(_, alternatives) => alternatives.iter().any(|s| own(&s[0].takes)),
            first => first.takes().into_iter().any(own),
        };
        self.strict || held || watched || takes_them || self.stnm && opens
    }

    /// What `event` makes of `run` as it is, and whether a step took it, or its closure.
    fn reads(&self, run: &Run, event: usize) -> (Vec<Then>, bool, bool) {
        let was_in = run.inside.map_or(usize::MAX, |(a, _)| a);
        let same = |run: Run, place| Then {
            place,
            through: (run.passage != 0).then_some((run.passage, was_in)),
            completes: false,
            run,
        };
        if !self.of_one_key(run.opened, event) {
            return (vec![same(run.clone(), Place::Here)], false, false);
        }
        let ts = self.ts(event);
        let in_time = ts <= run.from + self.within;
        if let Some(not) = &self.not {
            if in_time && ts >= run.from && self.fits(not, event, &run.took) {
                return (vec![], false, false);
            }
        }
        let hidden = ts < run.latest;
        let seen = !hidden && in_time;
        // A run in a closure none of whose events waits any more has nothing to go on with.
        let waits = !run.ways.is_empty();
        let mut out = Vec::new();
        let mut stays = Some(run.clone());
        // Whether the run is held to the next event, and where it is if it goes on.
        let (mut strict, mut place) = (self.strict, Place::Here);
        let mut taken = false;
        let no;
        let step = match (self.parts.get(run.at), run.inside) {
            (Some(Part::One(step)), _) => Some(step),
            (Some(Part::Either(_, of)), Some((a, step))) => Some(&of[a][step]),
            _ => None,
        };
        match self.parts.get(run.at) {
            _ if step.is_some() => {
                let step = step.unwrap();
                strict |= step.word == Word::Strict;
                no = step.no.as_ref();
                let fits = |way: &Took| seen && self.fits(&step.takes, event, way);
                let (goes, others): (Vec<Took>, Vec<Took>) =
                    run.ways.iter().cloned().partition(fits);
                if !goes.is_empty() {
                    taken = true;
                    let on = self.goes_on(run, goes, &step.alias, event);
                    if step.word == Word::Each {
                        out.push(self.then(run, was_in, on, Place::Made));
                    } else {
                        out.push(self.then(run, was_in, on, Place::Here));
                        // The others wait on for theirs: it was not the next event for them.
                        let wait = !others.is_empty() && !strict;
                        stays = wait.then(|| Run {
                            ways: others,
                            grows: false,
                            ..run.clone()
                        });
                        place = Place::Made;
                    }
                }
            }
            Some(Part::Either(before, of)) => {
                no = before.as_ref();
                let starts =
                    |a: &usize| seen && waits && self.fits(&of[*a][0].takes, event, &run.took);
                let (starts, open): (Vec<usize>, Vec<usize>) =
                    run.open.iter().partition(|a| starts(a));
                for (i, &a) in starts.iter().enumerate() {
                    taken = true;
                    let itself = of[a].len() == 1 || open.is_empty() && i + 1 == starts.len();
                    let into = Run {
                        inside: Some((a, 0)),
                        ..run.clone()
                    };
                    let on = self.goes_on(&into, run.ways.clone(), &of[a][0].alias, event);
                    let place = if itself { Place::Here } else { Place::Made };
                    out.push(self.then(run, a, on, place));
                }
                stays = (!open.is_empty()).then(|| Run {
                    open,
                    ..run.clone()
                });
            }
            Some(Part::Both(before, two)) => {
                no = before.as_ref().filter(|_| run.has == [false; 2]);
                let fits = |i: &usize| {
                    seen && waits && !run.has[*i] && self.fits(&two[*i].0, event, &run.took)
                    //
                };
                if let Some(i) = (0..2).find(fits) {
                    let on = self.operand(run, two, i, event);
                    out.push(self.then(run, was_in, on, Place::Here));
                    return (out, true, false);
                }
            }
            Some(Part::All(all)) => {
                if seen && self.fits(&all.takes, event, &run.took) {
                    return (self.enters(run, event), true, false);
                }
                strict |= all.first;
                no = all.no.as_ref();
            }
            _ => no = self.last.as_ref(),
        }
        // What the step takes is not in the gap. The absence is asked before the closure.
        if let (Some(no), Some(run)) = (no, &mut stays) {
            if !self.outlives(no, run, event) {
                stays = None;
            }
        }
        let grew = stays
            .as_mut()
            .is_some_and(|run| seen && self.grows(run, event));
        let ended = self.open(run).is_some_and(|all| all.next);
        if (strict || ended) && seen && !grew {
            // The closure alone is over, but where a step is held to the word.
            let at_the_end = run.at == self.parts.len();
            let holds = stays.take().filter(|_| at_the_end || !strict);
            if self.last.is_some() || !at_the_end {
                let holds = holds.filter(|run| !run.ways.is_empty());
                stays = holds.map(|run| Run {
                    grows: false,
                    ..run
                });
            } else if let Some(run) = holds.filter(|_| self.emission != Emission::Each) {
                out.push(same(run, Place::Gives));
            }
        }
        if let Some(run) = stays {
            if grew
                && run.at == self.parts.len()
                && self.ends_open()
                && self.emission == Emission::Each
            {
                out.push(same(run.clone(), Place::Gives));
            }
            out.push(same(run, place));
        }
        (out, taken, grew)
    }

    /// The operand `i` of an `and` takes `event`.
    fn operand(&self, run: &Run, two: &[(Filter, String); 2], i: usize, event: usize) -> Run {
        let mut on = Run {
            grows: false,
            ..run.clone()
        };
        for took in on.ways.iter_mut().chain([&mut on.took]) {
            took.insert(two[i].1.clone(), (event, 0));
        }
        on.has[i] = true;
        if on.has == [true; 2] {
            let times = two.each_ref().map(|(_, alias)| self.ts(on.took[alias].0));
            let (first, last) = (times[0].min(times[1]), times[0].max(times[1]));
            // What the operands hold has no order: the `within` is counted from the earliest.
            on.from = if run.at == 0 { first } else { on.from };
            (on.latest, on.watched) = (last, last);
            self.arrives(&mut on);
        }
        on
    }

    /// The closure that `run` waits for takes its first event.
    fn enters(&self, run: &Run, event: usize) -> Vec<Then> {
        let mut on = run.clone();
        self.arrives(&mut on);
        (on.grows, on.held, on.watched) = (true, 0, self.ts(event));
        on.ways.clear();
        assert!(self.grows(&mut on, event), "it fits its first event");
        let then = |place| Then {
            run: on.clone(),
            place,
            through: None,
            completes: false,
        };
        let at_the_end = on.at == self.parts.len() && self.last.is_none();
        let gives = at_the_end && self.emission == Emission::Each;
        let gives = gives.then(|| then(Place::Gives));
        gives.into_iter().chain([then(Place::Here)]).collect()
    }

    /// The runs that `event` opens, one or those of the alternatives that it starts.
    fn opens(&self, event: usize) -> Vec<Then> {
        let ts = self.ts(event);
        let empty = Run {
            opened: event,
            from: ts,
            latest: ts,
            watched: ts,
            at: 0,
            took: Took::new(),
            ways: vec![Took::new()],
            grows: false,
            held: 0,
            passage: 0,
            inside: None,
            open: vec![],
            has: [false; 2],
        };
        let fits = |filter: &Filter| self.fits(filter, event, &empty.took);
        match &self.parts[0] {
            Part::One(step) if fits(&step.takes) => {
                let on = self.goes_on(&empty, empty.ways.clone(), &step.alias, event);
                vec![self.then(&empty, 0, on, Place::Made)]
            }
            Part::All(all) if fits(&all.takes) => {
                // As every start, after the copies that the event makes.
                let place = |then: Then| match then.place {
                    Place::Here => Then {
                        place: Place::Made,
                        ..then
                    },
                    _ => then,
                };
                self.enters(&empty, event).into_iter().map(place).collect()
            }
            Part::Either(_, of) => {
                let mut out = Vec::new();
                for (a, steps) in of.iter().enumerate().filter(|(_, s)| fits(&s[0].takes)) {
                    let into = Run {
                        passage: usize::MAX,
                        inside: Some((a, 0)),
                        ..empty.clone()
                    };
                    let on = self.goes_on(&into, into.ways.clone(), &steps[0].alias, event);
                    out.push(self.then(&into, a, on, Place::Made));
                }
                out
            }
            Part::Both(_, two) => {
                let first = (0..2).find(|i| fits(&two[*i].0));
                let of = |i| {
                    // An operand can be stamped before it, by as much as the `within`.
                    let empty = Run {
                        latest: ts - self.within,
                        ..empty.clone()
                    };
                    let on = self.operand(&empty, two, i, event);
                    self.then(&empty, 0, on, Place::Made)
                };
                first.map(of).into_iter().collect()
            }
            _ => vec![],
        }
    }

    /// The time that says, once `event` is read, whether `run` is past its `within`: that of
    /// the event, or for a run that its deadline completes the pattern's one clock, the latest
    /// time read of each type that can cancel or extend such a run: the type of a closure that
    /// an absence follows, whether the run's has ended or not, and any of the pattern's for a
    /// closure held to the word at the end of the pattern.
    fn clock(&self, run: &Run, event: usize) -> i64 {
        if run.at < self.parts.len() || !self.at_the_deadline() {
            return self.ts(event);
        }
        let closure = match self.parts.last() {
            Some(Part::All(all)) => Some(all),
            _ => None,
        };
        let held = closure.is_some_and(|all| all.next || self.strict);
        let types: Vec<&Filter> = if held && self.ends_open() {
            self.filters()
        } else {
            let closure = closure.map(|all| &all.takes);
            self.last.iter().chain(&self.not).chain(closure).collect()
        };
        let read = |ty: &str| {
            let of = self.events[..=event].iter().filter(|ev| ev.ty == ty);
            of.map(|ev| ev.ts).max().unwrap_or(i64::MIN)
        };
        types
            .iter()
            .map(|filter| read(filter.ty))
            .min()
            .unwrap_or(i64::MIN)
    }

    /// Whether a word says something of `run`: at a step, at a closure, or in one, which it may
    /// have ended.
    fn waits_strictly(&self, run: &Run) -> bool {
        let before = run.at.checked_sub(1).map(|i| &self.parts[i]);
        let at = match (self.parts.get(run.at), run.inside) {
            (Some(Part::One(step)), _) => step.word == Word::Strict,
            (Some(Part::Either(_, of)), Some((a, step))) => of[a][step].word == Word::Strict,
            (Some(Part::All(all)), _) => all.first,
            _ => false,
        };
        at || matches!(before, Some(Part::All(all)) if all.next)
    }

    fn play(&self) -> Played {
        let named: BTreeSet<&str> = self.filters().iter().map(|filter| filter.ty).collect();
        let mut played = Played::default();
        let mut runs: Vec<Run> = Vec::new();
        let mut passages = 0;
        for event in 0..self.events.len() {
            if !named.contains(self.events[event].ty.as_str()) {
                continue;
            }
            let (mut then, mut taken) = (Vec::new(), false);
            for run in &runs {
                let (of, took) = self.offered(run, event);
                then.extend(of);
                taken |= took;
            }
            let mut then = first_complete(then);
            if !(self.stnm && taken) {
                let opened = first_complete(self.opens(event));
                let open = then.iter().filter(|then| {
                    then.place != Place::Gives
                        && self.of_one_key(then.run.opened, event)
                        && then.run.from + self.within >= self.clock(&then.run, event)
                });
                if !opened.is_empty() && self.max_runs.is_some_and(|max| open.count() >= max) {
                    played.dropped += 1;
                } else {
                    then.extend(opened);
                }
            }
            let mut gives: Vec<&Run> = Vec::new();
            let of = |place| then.iter().filter(move |then| then.place == place);
            gives.extend(of(Place::Gives).map(|then| &then.run));
            if self.latest {
                // The run that began last and, of its copies, the last one made.
                let began = |(i, run): &(usize, &Run)| (self.ts(run.opened), *i);
                let last = gives.into_iter().enumerate().max_by_key(began);
                gives = last.map(|(_, run)| run).into_iter().collect();
            }
            for run in gives {
                let time = (!self.at_the_deadline()).then_some(run.latest);
                self.gives(run, Some(event), time, &mut played.matches);
            }
            runs = of(Place::Here)
                .chain(of(Place::Made))
                .map(|then| then.run.clone())
                .collect();
            let mut passage = 0;
            for run in &mut runs {
                let at_an_or = matches!(self.parts.get(run.at), Some(Part::Either(..)));
                if run.passage == usize::MAX {
                    // Those that one event opens in several alternatives go together.
                    if passage == 0 {
                        passages += 1;
                        passage = passages;
                    }
                    run.passage = passage;
                } else if at_an_or && run.passage == 0 {
                    passages += 1;
                    run.passage = passages;
                }
            }
            if runs.iter().any(|run| self.waits_strictly(run)) {
                played.waits.push(event);
            }
        }
        let read_until = self.events.iter().map(|ev| ev.ts).max();
        for run in runs.iter().filter(|run| run.at == self.parts.len()) {
            let deadline = run.from + self.within;
            // A deadline that the input does not reach gives nothing.
            if self.at_the_deadline() && Some(deadline) <= read_until {
                self.gives(run, None, Some(deadline), &mut played.matches);
            }
        }
        played
    }

    /// The matches of a run that is complete.
    fn gives(&self, run: &Run, by: Option<usize>, time: Option<i64>, matches: &mut Vec<Match>) {
        for way in &run.ways {
            let mut given = vec![way.clone()];
            let subsets = self.closures();
            for All { alias, .. } in subsets.filter(|_| self.emission == Emission::Subsets) {
                let all = way[alias].1;
                let mut of = all;
                let whole = std::mem::take(&mut given);
                while of != 0 {
                    let last = 63 - of.leading_zeros() as usize;
                    given.extend(whole.iter().cloned().map(|mut took| {
                        took.insert(alias.clone(), (last, of));
                        took
                    }));
                    of = (of - 1) & all;
                }
            }
            matches.extend(given.into_iter().map(|took| Match { by, time, took }));
        }
    }

    /// A match as the engine says it, and its time.
    fn shown(&self, found: &Match) -> String {
        let mut fields = BTreeMap::new();
        for part in &self.parts {
            for alias in part.aliases() {
                let took = found.took.get(alias);
                let n = took.map_or(0, |(event, _)| self.number(*event, "n"));
                fields.insert(alias.clone(), Val::Int(n));
                if let (Part::All(..), Some((_, held))) = (part, took) {
                    let held = (0..self.events.len()).filter(|e| held & (1 << e) != 0);
                    let places: Vec<i64> = held.map(|e| self.number(e, "p")).collect();
                    fields.insert(format!("of_{alias}"), Val::Int(places.len() as i64));
                    fields.insert(format!("in_{alias}"), Val::Int(places.iter().sum()));
                }
            }
        }
        let stream = "S".to_string();
        let time = found.time.filter(|_| self.has_times());
        let at = time.map_or_else(String::new, |time| format!(" @{}", time - T0));
        format!("{}{at}", Rec { stream, fields }.canon())
    }

    /// Whether the page gives a time to every match: not to that of a closure which an event
    /// ends before its `within`, by its word or under `.strict()`.
    fn has_times(&self) -> bool {
        let ends = self.strict || self.closure().is_some_and(|all| all.next);
        !(ends && self.ends_open() && self.emission != Emission::Each)
    }

    /// With the words `of` taken away.
    fn without(&self, of: Word) -> Self {
        let mut case = self.clone();
        for (i, part) in case.parts.iter_mut().enumerate() {
            for step in part.after_a_step(i == 0) {
                step.word = if step.word == of {
                    Word::Nothing
                } else {
                    step.word
                };
            }
        }
        case
    }

    /// The names of the places where the word stands, and of what goes with it.
    fn forms(&self) -> BTreeSet<&'static str> {
        let mut forms = BTreeSet::new();
        let mut word = false;
        for (i, part) in self.parts.iter().enumerate() {
            match part {
                Part::One(step) if step.word == Word::Strict => {
                    word = true;
                    let before = i.checked_sub(1).map(|i| &self.parts[i]);
                    let reads = |alias: &String| step.takes.reads(alias);
                    forms.extend(step.no.is_some().then_some("after an absence"));
                    forms.insert(match before {
                        Some(Part::All(all)) if reads(&all.alias) => "after a closure it reads",
                        Some(Part::All(..)) => "after a closure",
                        Some(Part::Both(..)) => "after an `and`",
                        Some(Part::Either(..)) => "after an `or`",
                        Some(Part::One(Step {
                            word: Word::Each, ..
                        })) => "after `each`",
                        _ => "after a step",
                    });
                    let last = i + 1 == self.parts.len() && self.last.is_none();
                    forms.insert(if last {
                        "on the last step"
                    } else {
                        "before others"
                    });
                }
                Part::Either(_, of) if of.iter().flatten().any(|s| s.word == Word::Strict) => {
                    word = true;
                    forms.insert("in an alternative");
                }
                _ => {}
            }
        }
        if !(word || self.strict) {
            forms.insert("without the word");
            return forms;
        }
        let first = match self.parts[0] {
            Part::One(_) => None,
            Part::All(..) => Some("a closure first"),
            Part::Either(..) => Some("an `or` first"),
            Part::Both(..) => Some("an `and` first"),
        };
        forms.extend(first);
        forms.extend(self.settings());
        forms
    }

    /// The names of what goes with the steps.
    fn settings(&self) -> impl Iterator<Item = &'static str> {
        let with = [
            (".strict()", self.strict),
            ("an absence at the end", self.last.is_some()),
            (".not()", self.not.is_some()),
            (".longest()", self.emission == Emission::Longest),
            (".subsets()", self.emission == Emission::Subsets),
            (".latest()", self.latest),
            (".stnm()", self.stnm),
            ("a key", self.keyed),
            ("no `within`", self.within == NO_END),
            ("a lag", self.lagging && self.watermark.is_none()),
            (
                "a lag and a watermark",
                self.lagging && self.watermark.is_some(),
            ),
            ("few open runs", self.max_runs.is_some()),
            (
                "a step on a stream",
                self.filters().iter().any(|filter| filter.stream),
            ),
        ];
        with.into_iter()
            .filter_map(|(form, holds)| holds.then_some(form))
    }
}

/// The first alternative to be complete ends the others, the leftmost where one event completes
/// several; every way through it goes on.
fn first_complete(mut then: Vec<Then>) -> Vec<Then> {
    let mut complete: BTreeMap<usize, usize> = BTreeMap::new();
    for (passage, a) in then
        .iter()
        .filter(|t| t.completes)
        .filter_map(|t| t.through)
    {
        let first = complete.entry(passage).or_insert(a);
        *first = a.min(*first);
    }
    let over = |(passage, a)| complete.get(&passage).is_some_and(|first| *first != a);
    then.retain(|then| !then.through.is_some_and(over));
    then
}

fn pred(rng: &mut Rng, read: &[String]) -> Pred {
    match rng.below(12) {
        0 | 1 => Pred::Above(rng.range(0, 1)),
        2 if !read.is_empty() => Pred::Same(rng.pick(read).clone()),
        3 | 4 if !read.is_empty() => Pred::From(rng.pick(read).clone()),
        _ => Pred::Nothing,
    }
}

fn filter(rng: &mut Rng, types: &[&'static str], read: &[String]) -> Filter {
    let ty = *rng.pick(types);
    let pred = pred(rng, read);
    let stream = matches!(pred, Pred::Above(_)) && rng.chance(40);
    Filter { ty, pred, stream }
}

/// The alternatives of an `or`, each of one step to three.
fn either(
    rng: &mut Rng,
    types: &[&'static str],
    read: &[String],
    alias: &mut dyn FnMut() -> String,
) -> Vec<Vec<Step>> {
    let alternatives = rng.range(2, 3);
    let of = |_| {
        let mut own = read.to_vec();
        let count = [1, 2, 2, 3][rng.below(4)];
        let step = |_| {
            let takes = filter(rng, types, &own);
            let (no, word, alias) = (None, Word::Nothing, alias());
            own.push(alias.clone());
            Step {
                no,
                word,
                takes,
                alias,
            }
        };
        (0..count).map(step).collect()
    };
    (0..alternatives).map(of).collect()
}

const FORBIDDEN: [&str; 5] = ["X", "X", "X", "B", "C"];

fn gen(rng: &mut Rng) -> Case {
    let strict = rng.chance(12);
    let stnm = !strict && rng.chance(15);
    let steps: &[&'static str] = if stnm {
        &["B", "B", "C", "A", "A"]
    } else {
        &["B", "B", "C", "C", "A"]
    };
    let mut emission = match rng.below(10) {
        0 | 1 => Emission::Longest,
        2 => Emission::Subsets,
        _ => Emission::Each,
    };
    let mut names = 0;
    let mut alias = || {
        names += 1;
        format!("e{}", names - 1)
    };
    // The aliases that a condition can read, but that of the closure.
    let mut read: Vec<String> = Vec::new();
    let mut closure: Option<String> = None;
    let mut parts = Vec::new();
    match rng.below(20) {
        0 | 1 => parts.push(Part::Either(None, either(rng, steps, &[], &mut alias))),
        2 | 3 => {
            let mut operand = || (filter(rng, &["A", "B"], &[]), alias());
            let two = [operand(), operand()];
            read.extend(two.iter().map(|(_, alias)| alias.clone()));
            parts.push(Part::Both(None, two));
        }
        4 | 5 => {
            let name = alias();
            parts.push(Part::All(All::of(filter(rng, &["A"], &[]), name.clone())));
            closure = Some(name);
        }
        _ => {
            let (takes, alias) = (filter(rng, &["A"], &[]), alias());
            read.push(alias.clone());
            let (no, word) = (None, Word::Nothing);
            parts.push(Part::One(Step {
                no,
                word,
                takes,
                alias,
            }));
        }
    }
    let after = rng.range(1, 3) as usize;
    while parts.len() <= after {
        let kind = rng.below(20);
        let no =
            |rng: &mut Rng, read: &[String]| rng.chance(22).then(|| filter(rng, &FORBIDDEN, read));
        match kind {
            0..=3 if closure.is_none() => {
                let name = alias();
                parts.push(Part::All(All::of(filter(rng, steps, &read), name.clone())));
                closure = Some(name);
            }
            4..=6 => {
                let no = no(rng, &read);
                parts.push(Part::Either(no, either(rng, steps, &read, &mut alias)));
            }
            7 | 8 => {
                let no = no(rng, &read);
                let mut operand = || (filter(rng, steps, &read), alias());
                let two = [operand(), operand()];
                read.extend(two.iter().map(|(_, alias)| alias.clone()));
                parts.push(Part::Both(no, two));
            }
            _ => {
                // A step after the closure reads its event now and then, and so does an
                // absence, where the events of the closure are each asked.
                let mut theirs = read.clone();
                if emission != Emission::Subsets {
                    theirs.extend(closure.iter().chain(&closure).cloned());
                }
                let each = emission == Emission::Each;
                let no = no(rng, if each { &theirs } else { &read });
                let (takes, alias) = (filter(rng, steps, &theirs), alias());
                read.push(alias.clone());
                let word = Word::Nothing;
                parts.push(Part::One(Step {
                    no,
                    word,
                    takes,
                    alias,
                }));
            }
        }
    }
    let mut places: Vec<&mut Step> = Vec::new();
    for (i, part) in parts.iter_mut().enumerate() {
        places.extend(part.after_a_step(i == 0));
    }
    if !strict {
        for step in &mut places {
            step.word = match rng.below(20) {
                0..=8 => Word::Strict,
                9..=12 if !stnm => Word::Each,
                _ => Word::Nothing,
            };
        }
        // One case in ten can be without the word.
        let word = places.iter().any(|step| step.word == Word::Strict);
        if !places.is_empty() && !word && rng.chance(90) {
            let n = places.len();
            places[rng.below(n)].word = Word::Strict;
        }
    }
    let words: Vec<Word> = places.iter().map(|step| step.word).collect();
    if closure.is_none() {
        emission = Emission::Each;
    }
    let last = rng.chance(15).then(|| filter(rng, &FORBIDDEN, &read));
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
        strict,
        keyed: rng.chance(40),
        inline: false,
        within: *rng.pick(&[6500, 15_500, 60_500, 60_500, NO_END]),
        watermark: None,
        max_runs: None,
        events: vec![],
        lagging: false,
        restarts: [0; 2],
    };
    if case.within == NO_END && (case.last.is_some() || case.ends_open()) {
        case.within = 60_500;
    }
    let all_first = matches!(case.parts[0], Part::All(..));
    case.latest =
        rng.chance(20) && !case.at_the_deadline() && !case.asks_each() && (stnm || !all_first);
    let plain = |part: &Part| match part {
        Part::One(step) => step.no.is_none(),
        Part::All(..) => true,
        _ => false,
    };
    let inline = case.last.is_none() && !all_first && case.parts.iter().all(plain);
    case.inline = inline && rng.chance(50);
    // Nothing stays to be read later where a step has a word, nor under `.strict()`.
    let arrival = strict || words.iter().any(|word| *word != Word::Nothing);
    let ends_on_both = matches!(case.parts.last(), Some(Part::Both(..)));
    case.lagging = arrival && !(case.latest && (both_first || ends_on_both)) && rng.chance(30);
    let divides = words.contains(&Word::Each)
        || case
            .parts
            .iter()
            .any(|part| matches!(part, Part::Either(..)))
        || case.asks_each();
    if !case.lagging && !divides && !case.latest && rng.chance(35) {
        case.max_runs = Some(rng.range(1, 3) as usize);
    }
    events(rng, &mut case);
    case
}

/// Its events: they go along the steps of the pattern, one after another, with others between
/// them one time in four.
fn events(rng: &mut Rng, case: &mut Case) {
    let types: BTreeSet<&'static str> = case.filters().iter().map(|filter| filter.ty).collect();
    let types: Vec<&'static str> = types.into_iter().collect();
    let count = match case.emission {
        Emission::Subsets => rng.range(7, 11),
        _ => rng.range(9, 20),
    } as usize;
    let mut walk: Vec<&'static str> = Vec::new();
    while walk.len() < count {
        for part in &case.parts {
            let mut of: Vec<&'static str> = match part {
                Part::Either(_, of) => rng.pick(of).iter().map(|step| step.takes.ty).collect(),
                _ => part.takes().iter().map(|filter| filter.ty).collect(),
            };
            match part {
                Part::Both(..) if rng.chance(50) => of.reverse(),
                Part::All(all) if all.first || all.next => {
                    of.extend((0..rng.range(0, 2)).map(|_| all.takes.ty));
                    if rng.chance(35) {
                        // Now and then an event that ends it, and one more that fits it.
                        of.extend([*rng.pick(&types), all.takes.ty]);
                    }
                }
                Part::All(..) if rng.chance(50) => of.push(of[0]),
                _ => {}
            }
            for ty in of {
                match rng.below(20) {
                    0 => walk.push("Z"),
                    1..=4 => walk.push(*rng.pick(&types)),
                    _ => {}
                }
                walk.push(ty);
            }
        }
    }
    walk.truncate(count);
    let mut ts = T0;
    let mut events = Vec::new();
    for ty in walk {
        ts += *rng.pick(&[0, 1000, 1000, 2000, 3000]);
        let key = (*rng.pick(&["u", "u", "u", "v"])).to_string();
        let fields = BTreeMap::from([
            ("x".to_string(), Val::Int(rng.range(0, 2))),
            ("k".to_string(), Val::Str(key)),
        ]);
        let ty = ty.to_string();
        events.push(Ev { ty, ts, fields });
    }
    // Past every deadline, on the clock of each type.
    if case.at_the_deadline() {
        for ty in &types {
            let mut end = events.last().unwrap().clone();
            (end.ty, end.ts) = (ty.to_string(), ts + 200_000);
            events.push(end);
        }
    }
    for (n, event) in events.iter_mut().enumerate() {
        event.fields.insert("n".to_string(), Val::Int(n as i64 + 1));
        event.fields.insert("p".to_string(), Val::Int(1 << n));
    }
    if case.lagging {
        // Each source comes late by as much as another time, in its own order or, where a
        // watermark covers it, behind it.
        let lags: BTreeMap<&str, i64> = types
            .iter()
            .map(|ty| (*ty, *rng.pick(&[0, 0, 2500, 6500, 45_000])))
            .collect();
        case.watermark = rng.chance(50).then_some(10_000);
        let jitter = if case.watermark.is_some() { 4 } else { 0 };
        let mut read: Vec<(i64, Ev)> = events
            .into_iter()
            .map(|ev| {
                let lag = lags.get(ev.ty.as_str()).copied().unwrap_or(0);
                (ev.ts + lag + 2100 * rng.range(0, jitter), ev)
            })
            .collect();
        read.sort_by_key(|(at, _)| *at);
        events = read.into_iter().map(|(_, ev)| ev).collect();
    }
    case.events = events;
    let waits = case.play().waits;
    case.restarts = [(); 2].map(|()| {
        // Now and then where a run is held to the next event.
        if waits.is_empty() || rng.chance(40) {
            rng.below(case.events.len())
        } else {
            *rng.pick(&waits)
        }
    });
}

/// `None` when the engine gives the matches of the rule, at the event that completes them and
/// in their order, and counts what it did not open.
fn differs(case: &Case) -> Option<String> {
    let played = case.play();
    let mut want: Vec<Vec<String>> = vec![Vec::new(); case.events.len() + 1];
    for found in &played.matches {
        want[found.by.unwrap_or(case.events.len())].push(case.shown(found));
    }
    // The page gives no order to the events of a closure that wait each for its own, to its
    // subsets, nor to the alternatives under `.strict()`.
    let or = case
        .parts
        .iter()
        .any(|part| matches!(part, Part::Either(..)));
    let ordered = !(case.lagging
        || case.asks_each()
        || case.at_the_deadline()
        || case.emission == Emission::Subsets
        || case.strict && or);
    let mut out = String::new();
    for feeding in [
        Feeding::OneByOne,
        Feeding::RestoreAfter(case.restarts),
        Feeding::Batches(3),
    ] {
        let got = match engine::run_at_most(&case.vpl(), &case.events, feeding, case.max_runs) {
            Ok(got) => got,
            Err(e) => return Some(format!("the run failed: {e}")),
        };
        let late = if case.lagging { got.out_of_order } else { 0 };
        if got.losses != late + played.dropped {
            let _ = writeln!(
                out,
                "{feeding:?}: {} losses, not {}",
                got.losses, played.dropped
            );
        }
        let shown = |(recs, times): (&Vec<Rec>, &Vec<i64>)| -> Vec<String> {
            let shown = |(rec, at): (&Rec, &i64)| {
                if case.has_times() {
                    format!("{} @{}", rec.canon(), at - T0)
                } else {
                    rec.canon()
                }
            };
            recs.iter().zip(times).map(shown).collect()
        };
        let mut given: Vec<Vec<String>> = got.trace.iter().zip(&got.times).map(shown).collect();
        let mut expected = want.clone();
        if case.at_the_deadline() || matches!(feeding, Feeding::Batches(_)) {
            (given, expected) = (vec![given.concat()], vec![expected.concat()]);
        }
        for (i, (mut want, mut got)) in expected.into_iter().zip(given).enumerate() {
            if !ordered {
                want.sort();
                got.sort();
            }
            if want != got {
                let when = case.events.get(i).map_or_else(
                    || "at the end".to_string(),
                    |e| format!("at event {} (@{}ms {})", i + 1, e.ts - T0, e.ty),
                );
                let _ = writeln!(
                    out,
                    "{feeding:?}, {when}:\n  the rule: {want:#?}\n  engine:   {got:#?}"
                );
                break;
            }
        }
    }
    (!out.is_empty()).then_some(out)
}

/// The steps that `text` writes, `A strict:B`: `X!B` is `NOT X -> B`, `*B` is `all B` and
/// `strict:*strict:B` is `strict all strict B`, `(A&B)` is `(A and B)` and `(B>strict:C|D)` is
/// `((B -> strict C) or D)`. The aliases are `e0` on.
fn written(text: &str) -> Vec<Part> {
    let types = ["A", "B", "C", "D", "X"];
    let of = |ty: &str| Filter {
        ty: types.into_iter().find(|of| *of == ty).unwrap(),
        pred: Pred::Nothing,
        stream: false,
    };
    let mut names = 0;
    let mut alias = || {
        names += 1;
        format!("e{}", names - 1)
    };
    let mut step = |text: &str| {
        let absence = text.split_once('!');
        let text = absence.map_or(text, |(_, text)| text);
        let (word, ty) = match text.split_once(':') {
            Some(("strict", ty)) => (Word::Strict, ty),
            Some((_, ty)) => (Word::Each, ty),
            None => (Word::Nothing, text),
        };
        let (no, takes) = (absence.map(|(no, _)| of(no)), of(ty));
        let alias = alias();
        Step {
            no,
            word,
            takes,
            alias,
        }
    };
    let part = |text: &str| {
        let inner = text.trim_start_matches('(').trim_end_matches(')');
        if let Some((before, after)) = text.split_once('*') {
            let absence = before.split_once('!');
            let (takes, next) = match after.strip_prefix("strict:") {
                Some(ty) => (ty, true),
                None => (after, false),
            };
            Part::All(All {
                no: absence.map(|(no, _)| of(no)),
                first: before.ends_with("strict:"),
                next,
                ..All::of(of(takes), step(takes).alias)
            })
        } else if let Some((one, two)) = inner.split_once('&') {
            let mut operand = |ty: &str| (of(ty), step(ty).alias);
            Part::Both(None, [operand(one), operand(two)])
        } else if text.starts_with('(') {
            let mut steps = |text: &str| text.split('>').map(&mut step).collect();
            Part::Either(None, inner.split('|').map(&mut steps).collect())
        } else {
            Part::One(step(text))
        }
    };
    text.split(' ').map(part).collect()
}

/// What the rule says, by hand: the steps, what goes with them, the events as they are read and
/// the matches. An event is its type, of a second key where it is written small, and its second:
/// where there is none, one after the event before. A match is the places of its events, those of
/// the aliases in their order, `2+3` for a closure of two and 0 for none.
type Row = (
    &'static str,
    fn(&mut Case),
    &'static str,
    &'static [&'static str],
);

fn by_hand() -> Vec<Row> {
    type Set = fn(&mut Case);
    let plain: Set = |_| {};
    let strict: Set = |case| case.strict = true;
    let latest: Set = |case| case.latest = true;
    let stnm: Set = |case| case.stnm = true;
    let longest: Set = |case| case.emission = Emission::Longest;
    let subsets: Set = |case| case.emission = Emission::Subsets;
    let keyed: Set = |case| case.keyed = true;
    let one_run: Set = |case| case.max_runs = Some(1);
    let then_no_x: Set = |case| case.last = Some(written("X")[0].takes()[0].clone());
    let not_x: Set = |case| case.not = Some(written("X")[0].takes()[0].clone());
    vec![
        ("A strict:B", plain, "AB", &["1 2"]),
        // A type that the pattern does not name is not read.
        ("A strict:B", plain, "ADB", &["1 3"]),
        ("A strict:B", plain, "AAB", &["2 3"]),
        ("A strict:B", plain, "ABB", &["1 2"]),
        ("A strict:B C", plain, "ABDC", &["1 2 4"]),
        ("A strict:B C", plain, "ACBC", &[]),
        // The word is of its step alone.
        ("A strict:B C", plain, "ABBC", &["1 2 4"]),
        ("A B strict:C", plain, "ABBC", &[]),
        ("A B strict:C", plain, "AABC", &["1 3 4", "2 3 4"]),
        ("A strict:B strict:C", plain, "ABCABAC", &["1 2 3"]),
        // An absence names its type.
        ("A X!strict:C", plain, "ADC", &["1 3"]),
        ("A X!strict:C", plain, "AXC", &[]),
        ("A X!B strict:C", plain, "ABXC", &[]),
        // Another key's events are not the run's.
        ("A strict:B", plain, "AabB", &["2 3"]),
        ("A strict:B", keyed, "AabB", &["2 3", "1 4"]),
        // An event stamped before the last that the run took is hidden from it.
        ("A strict:B", plain, "A5A3B6", &["1 3", "2 3"]),
        ("A strict:B", plain, "A5B3B6", &["1 3"]),
        ("A strict:B", plain, "A5A5B6", &["2 3"]),
        // One stamped past its `within` is hidden from it too.
        ("A strict:B", plain, "A1A20B5", &["1 3"]),
        ("A strict:B", plain, "A1A13B5", &[]),
        // Right after the event that completes the `and`.
        ("(A&B) strict:C", plain, "AABC", &["1 3 4", "2 3 4"]),
        ("(A&B) strict:C", plain, "ABAC", &["3 2 4"]),
        ("(A&B) C", strict, "AABC", &["2 3 4"]),
        ("A (B&C) strict:D", plain, "ABBCD", &["1 2 4 5"]),
        ("A (B&C) strict:D", plain, "ABCBD", &[]),
        // Right after the last event of the closure, which the word does not hold.
        ("A *B strict:C", plain, "ACBC", &["1 3 4"]),
        ("A *B C", strict, "ACBC", &[]),
        ("A *B strict:C", plain, "ABBC", &["1 2 4", "1 2+3 4"]),
        ("A *B strict:C", longest, "ABBC", &["1 2+3 4"]),
        (
            "A *B strict:C",
            subsets,
            "ABBC",
            &["1 2+3 4", "1 3 4", "1 2 4"],
        ),
        ("A *B strict:C", plain, "ABABC", &["3 4 5"]),
        ("A *B strict:B", plain, "ABBB", &["1 2 3"]),
        ("*A strict:B", plain, "AAB", &["1 3", "1+2 3", "2 3"]),
        // The copy is held to the word, and the run that stays is not.
        ("A each:B strict:C", plain, "ABBCC", &["1 3 4"]),
        ("A each:B strict:C", plain, "ABCBC", &["1 2 3", "1 4 5"]),
        ("A strict:B each:C", plain, "ABCBC", &["1 2 3", "1 2 5"]),
        // In an alternative.
        ("A (B>strict:C|D)", plain, "ABCD", &["1 2 3 0"]),
        ("A (B>strict:C|D)", plain, "ABBD", &["1 0 0 4"]),
        ("A (B>strict:C|D)", plain, "ABBC", &[]),
        ("A (B|C) strict:D", plain, "ACD", &["1 0 2 3"]),
        ("A (B|C) strict:D", plain, "ACBD", &[]),
        ("A (B>C|D)", strict, "ABCD", &["1 2 3 0"]),
        ("A (B>C|D)", strict, "ABD", &[]),
        // No event ends the wait for the deadline.
        ("A strict:B", then_no_x, "ABAX20", &["1 2"]),
        ("A strict:B", not_x, "ADB", &["1 3"]),
        ("A B strict:C", latest, "AABC", &["2 3 4"]),
        ("A strict:A", stnm, "AAAA", &["1 2", "3 4"]),
        // The place of a run that has ended is free.
        ("A strict:B", one_run, "AAB", &["2 3"]),
    ]
}

/// The case of a row.
fn case((steps, set, read, _): Row) -> Case {
    let mut events: Vec<Ev> = Vec::new();
    for (at, ty) in read.char_indices().filter(|(_, c)| c.is_ascii_alphabetic()) {
        let digits = read[at + 1..].split(|c: char| !c.is_ascii_digit()).next();
        let after = events.last().map_or(T0, |before| before.ts + 1000);
        let ts = digits
            .and_then(|d| d.parse::<i64>().ok())
            .map_or(after, |s| T0 + 1000 * s);
        let n = events.len() as i64;
        let key = if ty.is_ascii_lowercase() { "v" } else { "u" };
        let fields = BTreeMap::from([
            ("n".to_string(), Val::Int(n + 1)),
            ("p".to_string(), Val::Int(1 << n)),
            ("x".to_string(), Val::Int(0)),
            ("k".to_string(), Val::Str(key.to_string())),
        ]);
        let ty = ty.to_ascii_uppercase().to_string();
        events.push(Ev { ty, ts, fields });
    }
    let mut case = Case {
        parts: written(steps),
        last: None,
        not: None,
        emission: Emission::Each,
        latest: false,
        stnm: false,
        strict: false,
        keyed: false,
        inline: false,
        within: 12_500,
        watermark: None,
        max_runs: None,
        restarts: [events.len() / 2, events.len() - 2],
        lagging: events.windows(2).any(|two| two[0].ts > two[1].ts),
        events,
    };
    set(&mut case);
    case
}

fn the_model_gives(rows: Vec<Row>) {
    for row in rows {
        let ((steps, _, read, expected), case) = (row, case(row));
        let of = |(at, held): &(usize, u64)| match held {
            0 => (at + 1).to_string(),
            _ => {
                let held = (0..64).filter(|e| held & (1 << e) != 0);
                let places: Vec<String> = held.map(|e| (e + 1).to_string()).collect();
                places.join("+")
            }
        };
        let places = |found: &Match| {
            let aliases = case.parts.iter().flat_map(Part::aliases);
            let of = |alias: &String| found.took.get(alias).map_or("0".to_string(), of);
            aliases.map(of).collect::<Vec<String>>().join(" ")
        };
        let given: Vec<String> = case.play().matches.iter().map(places).collect();
        assert_eq!(given, expected, "{steps}: {read}\n{}", case.vpl());
    }
}

fn the_engine_gives(rows: Vec<Row>) {
    let differ = |row: Row| {
        let case = case(row);
        let (steps, vpl, events) = (row.0, case.vpl(), evt_text(&case.events));
        differs(&case).map(|why| format!("{steps}\n{vpl}{events}{why}"))
    };
    let wrong: Vec<String> = rows.into_iter().filter_map(differ).collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn the_model_gives_what_the_rule_says() {
    the_model_gives(by_hand());
}

#[test]
fn the_engine_gives_what_the_rule_says() {
    the_engine_gives(by_hand());
}

/// Patterns with the word in each place where it can stand, beside `each`, or under `.strict()`,
/// with a key or without, read in time order or not, with room for every run or for a few,
/// whole, restarted twice and in batches.
#[test]
fn a_step_after_strict_takes_the_very_next_event_or_the_run_is_over() {
    let without = |case: &Case| case.without(Word::Strict);
    play_all(61_500, gen, without, Case::forms);
}

/// The cases of `gen` from the seed `first`, `without` the words to say where they decide.
fn play_all(
    first: u64,
    gen: fn(&mut Rng) -> Case,
    without: fn(&Case) -> Case,
    forms: fn(&Case) -> BTreeSet<&'static str>,
) {
    let total = crate::cases();
    let first = std::env::var("VARPULIS_SILENT_SEED").map_or(first, |_| crate::first_seed(0));
    let mut wrong = Vec::new();
    // Of each form, its cases, those with a match, those that differ, and those where the word
    // decides.
    let mut by: BTreeMap<&str, [u64; 4]> = BTreeMap::new();
    let (mut matched, mut differ) = (0u64, Vec::new());
    for seed in first..first + total {
        let case = gen(&mut Rng::new(seed));
        let shown = |case: &Case| -> Vec<String> {
            let matches = case.play().matches;
            matches.iter().map(|found| case.shown(found)).collect()
        };
        let want = shown(&case);
        let decides = shown(&without(&case)) != want;
        matched += u64::from(!want.is_empty());
        let why = differs(&case);
        differ.extend(why.is_some().then_some(seed));
        for form in forms(&case) {
            let of = by.entry(form).or_default();
            of[0] += 1;
            of[1] += u64::from(!want.is_empty());
            of[2] += u64::from(why.is_some());
            of[3] += u64::from(decides);
        }
        if let Some(why) = why.filter(|_| wrong.len() < 3) {
            let with = |events: &[Ev]| Case {
                events: events.to_vec(),
                ..case.clone()
            };
            let small = with(&reduce(&case.events, |evs| differs(&with(evs)).is_some()));
            let why = differs(&small).unwrap_or(why);
            let (vpl, events) = (small.vpl(), evt_text(&small.events));
            let (restarts, most) = (small.restarts, small.max_runs);
            wrong.push(format!(
                "--- seed {seed} ---\n{vpl}{events}{why}\n{restarts:?} {most:?}"
            ));
        }
    }
    let count = differ.len();
    println!("{total} cases from seed {first}, {matched} with a match, {count} differ");
    println!("{:?}", &differ[..count.min(60)]);
    for (form, [cases, match_, differ, decides]) in &by {
        println!(
            "{form}: {cases} cases, {match_} match, {differ} differ, the word decides in {decides}"
        );
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        matched * 2 >= total,
        "the generator has drifted: {matched} of {total} match"
    );
}
