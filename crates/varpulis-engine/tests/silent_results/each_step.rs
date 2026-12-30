//! `each` before a step, `A -> each B`, against the docs.
//!
//! The rules, from sase-patterns.md ("Every event that follows (`each`)", and what it says of
//! sequences, absences, closures and alternatives):
//!
//! - "An event that the step takes is taken by a copy of the run, and the run stays where it
//!   was and waits for the next one"; the `within` "is counted from the start, for the run
//!   and for its copies".
//! - "An absence before the step is watched by the run that stays: the event that it forbids
//!   ends that run, and not the copies that went on". "The event that takes the step after
//!   the absence is not inside the gap, even when it fits the forbidden filter": so for the
//!   copy, and that event ends the run that stays.
//! - Once a closure has taken an event, "the events after it are offered to the next step
//!   first. The first one that step takes ends the closure". After `each` the closure goes on,
//!   and takes that event too where it fits it, in the run that stays.
//!   Under `.each()` what comes after the closure "is asked of each" of its events.
//! - "The first alternative to be complete ends the others", the leftmost "when one event
//!   completes several", and "every way through it goes on".
//! - "The matches of one event come in the order the copies were made", and those of runs
//!   without a copy in the order that they began. Under `.latest()` "a copy began when its run
//!   did": an event "gives the match of the run that began last and, of its copies, the last
//!   one made".
//! - "A run takes a step only with an event stamped at or after the latest event it holds",
//!   and a pattern with `each` takes what is read after the event that opens its run.
//!
//! The page does not say how the runs that an `or` divides are counted. They count as every
//! copy does: an event that starts an alternative of several steps while another is still to
//! start is taken by a copy, and the run starts the last one itself.
//!
//! The model is a recursion: for each event that can start the pattern, every way through the
//! steps. No event is stamped at a `within` deadline, and what a `.not()` names is of a type
//! that no step takes.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::differential::{evt_text, reduce};
use crate::engine::{self, Feeding};
use crate::model::{Ev, Rec, Val, T0};
use crate::rng::Rng;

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
}

#[derive(Clone, Debug)]
struct Step {
    /// The absence before it.
    no: Option<Filter>,
    each: bool,
    takes: Filter,
    alias: String,
}

#[derive(Clone, Debug)]
enum Part {
    One(Step),
    /// `all B as e1`.
    All(Filter, String),
    /// `((B -> each C) or D)`, and the absence before it.
    Either(Option<Filter>, Vec<Vec<Step>>),
    /// `(B and C)`.
    Both([(Filter, String); 2]),
}

#[derive(Clone, Debug)]
struct Case {
    /// The first is an event or an `or`.
    parts: Vec<Part>,
    /// The absence at the end of the pattern.
    last: Option<Filter>,
    /// `.not(X)`.
    not: Option<Filter>,
    longest: bool,
    latest: bool,
    keyed: bool,
    /// Written in the stream, and not as a pattern with a name.
    inline: bool,
    within: i64,
    /// In the order that they are read.
    events: Vec<Ev>,
    lagging: bool,
    /// The events after which the program restarts from its snapshot, by their place.
    restarts: [usize; 2],
}

/// A way through the steps, as far as it has come.
#[derive(Clone, Debug)]
struct Way {
    /// The event of each alias, by its place in the input, and how many a closure held then.
    took: BTreeMap<String, (usize, usize)>,
    /// Its first event, and the last that it took.
    start: usize,
    last: usize,
    /// The latest by its time: not the last where the operands of an `and` came in another
    /// order.
    latest: usize,
    /// The events at which a run was made for it, the last one first, then the one that it
    /// started at, which comes after the copies made at that event.
    made: Vec<usize>,
}

impl Way {
    fn with(&self, alias: &str, event: usize, held: usize) -> Self {
        let mut way = self.clone();
        way.took.insert(alias.to_string(), (event, held));
        (way.last, way.latest) = (event, event);
        way
    }

    /// Of a copy made for its last event.
    fn copied(&mut self) {
        self.made.insert(0, self.last);
    }
}

/// A match: what completes it (none is the deadline) and its time, and the way it took.
struct Match {
    by: Option<usize>,
    time: i64,
    way: Way,
}

type Closure<'a> = Option<(&'a Filter, &'a str)>;

impl Filter {
    fn text(&self) -> String {
        let pred = match &self.pred {
            Pred::Nothing => String::new(),
            Pred::Above(n) => format!(" where x > {n}"),
            Pred::Same(alias) => format!(" where x == {alias}.x"),
            Pred::From(alias) => format!(" where x >= {alias}.x"),
        };
        format!("{}{pred}", self.ty)
    }

    fn reads(&self, of: &str) -> bool {
        matches!(&self.pred, Pred::Same(alias) | Pred::From(alias) if alias == of)
    }
}

impl Step {
    fn text(&self) -> String {
        let no = self.no.as_ref().map(|no| format!("NOT {} -> ", no.text()));
        let each = if self.each { "each " } else { "" };
        let takes = self.takes.text();
        format!("{}{each}{takes} as {}", no.unwrap_or_default(), self.alias)
    }
}

impl Part {
    fn text(&self) -> String {
        match self {
            Self::One(step) => step.text(),
            Self::All(takes, alias) => format!("all {} as {alias}", takes.text()),
            Self::Either(no, alternatives) => {
                let no = no.as_ref().map(|no| format!("NOT {} -> ", no.text()));
                let of = |steps: &Vec<Step>| {
                    let steps: Vec<String> = steps.iter().map(Step::text).collect();
                    match steps.len() {
                        1 => steps[0].clone(),
                        _ => format!("({})", steps.join(" -> ")),
                    }
                };
                let alternatives: Vec<String> = alternatives.iter().map(of).collect();
                format!("{}({})", no.unwrap_or_default(), alternatives.join(" or "))
            }
            Self::Both([(one, a), (two, b)]) => {
                format!("({} as {a} and {} as {b})", one.text(), two.text())
            }
        }
    }

    /// What its steps take.
    fn takes(&self) -> Vec<&Filter> {
        match self {
            Self::One(step) => vec![&step.takes],
            Self::All(takes, _) => vec![takes],
            Self::Either(_, alternatives) => alternatives
                .iter()
                .flatten()
                .map(|step| &step.takes)
                .collect(),
            Self::Both(two) => two.iter().map(|(takes, _)| takes).collect(),
        }
    }

    /// What its steps take, and what the absence before it forbids.
    fn filters(&self) -> Vec<&Filter> {
        let no = match self {
            Self::One(Step { no, .. }) | Self::Either(no, _) => no.as_ref(),
            Self::All(..) | Self::Both(_) => None,
        };
        self.takes().into_iter().chain(no).collect()
    }

    fn aliases(&self) -> Vec<&String> {
        match self {
            Self::One(step) => vec![&step.alias],
            Self::All(_, alias) => vec![alias],
            Self::Either(_, alternatives) => {
                alternatives.iter().flatten().map(|s| &s.alias).collect()
            }
            Self::Both(two) => two.iter().map(|(_, alias)| alias).collect(),
        }
    }

    /// Its steps where the word can stand, `first` for the first part of the pattern.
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
    fn vpl(&self) -> String {
        let mut steps: Vec<String> = self.parts.iter().map(Part::text).collect();
        steps.extend(self.last.iter().map(|no| format!("NOT {}", no.text())));
        let (steps, within) = (steps.join("\n    -> "), self.within);
        let mut out = if self.inline {
            let key = if self.keyed {
                "    .partition_by(k)\n"
            } else {
                ""
            };
            format!("stream S = {steps}\n    .within({within}ms)\n{key}")
        } else {
            let key = if self.keyed { " partition by k" } else { "" };
            format!("pattern P = {steps}\n    within {within}ms{key}\n\nstream S = P\n")
        };
        for (word, written) in [(".longest()", self.longest), (".latest()", self.latest)] {
            if written {
                let _ = writeln!(out, "    {word}");
            }
        }
        if let Some(not) = &self.not {
            let _ = writeln!(out, "    .not({})", not.text());
        }
        let mut fields = Vec::new();
        for part in &self.parts {
            // Nothing is 0: the aliases of an alternative that the match did not take.
            fields.extend(part.aliases().iter().map(|a| format!("{a}: {a}.n ?? 0")));
            if let Part::All(_, alias) = part {
                fields.push(format!("of_{alias}: count({alias})"));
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

    fn fits(&self, filter: &Filter, event: usize, way: &Way) -> bool {
        let x = self.number(event, "x");
        let of = |alias: &String| way.took.get(alias).map(|(e, _)| self.number(*e, "x"));
        self.events[event].ty == filter.ty
            && match &filter.pred {
                Pred::Nothing => true,
                Pred::Above(n) => x > *n,
                Pred::Same(alias) => of(alias) == Some(x),
                Pred::From(alias) => of(alias).is_some_and(|theirs| x >= theirs),
            }
    }

    /// Whether the run of `way`, whose latest event is `latest`, sees `event`: one of its key,
    /// stamped at or after that event, within the pattern's time from its start.
    fn sees(&self, event: usize, way: &Way, latest: usize) -> bool {
        let (ts, key) = (
            |e: usize| self.events[e].ts,
            |e: usize| self.events[e].fields.get("k"),
        );
        (!self.keyed || key(event) == key(way.start))
            && ts(event) >= ts(latest)
            && ts(event) <= ts(way.start) + self.within
    }

    /// The ways on from `way` by the next step, after the events of `closure` if there is one,
    /// and those that wait for the step still when the input ends. `takes` is none for the
    /// absence at the end of the pattern: what waits is what it lets through.
    fn step(
        &self,
        closure: Closure<'_>,
        no: Option<&Filter>,
        takes: Option<&Step>,
        way: &Way,
    ) -> (Vec<Way>, Vec<Way>) {
        let mut on = Vec::new();
        // What waits for the step: the run, or each event of its closure.
        let mut waiting = Vec::from_iter(closure.is_none().then(|| way.clone()));
        let (mut grows, mut held, mut latest) = (closure, 0, way.latest);
        let mut first: Option<Way> = None;
        for event in way.last + 1..self.events.len() {
            if waiting.is_empty() && grows.is_none() {
                break;
            }
            // It takes no event stamped before the latest that it holds.
            let seen = self.sees(event, way, latest);
            let each = takes.is_some_and(|step| step.each);
            let mut taken = false;
            if let Some(step) = takes.filter(|_| seen) {
                let goes_on = |way: &Way| self.fits(&step.takes, event, way);
                for way in waiting.iter().filter(|way| goes_on(way)) {
                    on.push(way.with(&step.alias, event, 0));
                    taken = true;
                }
                if !each {
                    waiting.retain(|way| !goes_on(way));
                    // What the step takes ends the closure.
                    grows = grows.filter(|_| !taken);
                }
            }
            if let Some(no) = no {
                let forbids =
                    |way: &Way| self.sees(event, way, way.latest) && self.fits(no, event, way);
                match (&first, closure) {
                    // Watched from the closure's first event on.
                    (Some(first), Some((_, alias))) if !no.reads(alias) => {
                        if forbids(first) {
                            return (on, Vec::new());
                        }
                    }
                    _ => waiting.retain(|way| !forbids(way)),
                }
            }
            if let Some((filter, alias)) = grows.filter(|_| seen) {
                if self.fits(filter, event, way) {
                    (held, latest) = (held + 1, event);
                    if self.longest {
                        waiting.clear();
                    }
                    waiting.push(way.with(alias, event, held));
                    first = first.or_else(|| waiting.last().cloned());
                }
            }
        }
        (on, waiting)
    }

    /// Every way on from `way` through `parts`, after the events of `closure`.
    fn through(&self, closure: Closure<'_>, parts: &[Part], way: &Way) -> Vec<Way> {
        let Some((part, rest)) = parts.split_first() else {
            // A closure that ends the pattern: a match for each of its events, or one.
            let step = |filter: &Filter| Step {
                no: None,
                each: true,
                takes: filter.clone(),
                alias: closure.unwrap().1.to_string(),
            };
            let Some((filter, alias)) = closure else {
                return vec![way.clone()];
            };
            let mut ways = self.step(None, None, Some(&step(filter)), way).0;
            for (i, way) in ways.iter_mut().enumerate() {
                way.took.get_mut(alias).unwrap().1 = i + 1;
            }
            return ways.split_off(if self.longest {
                ways.len().max(1) - 1
            } else {
                0
            });
        };
        let ways = match part {
            Part::All(takes, alias) => return self.through(Some((takes, alias)), rest, way),
            Part::One(step) => {
                let mut ways = self.step(closure, step.no.as_ref(), Some(step), way).0;
                // The last step gives its match in the place of the run that stays.
                if step.each && !(rest.is_empty() && self.last.is_none()) {
                    ways.iter_mut().for_each(Way::copied);
                }
                ways
            }
            Part::Either(no, alternatives) => {
                let ends = rest.is_empty() && self.last.is_none();
                self.either(closure, no.as_ref(), alternatives, way, ends)
            }
            Part::Both(two) => self.both(two, way).into_iter().collect(),
        };
        let on = |way: &Way| self.through(None, rest, way);
        ways.iter().flat_map(on).collect()
    }

    /// Every way through the alternative that is complete first. An event that starts one of
    /// several steps while another is still to start is taken by a copy: the run starts the
    /// last itself, of those that one event starts the last written.
    fn either(
        &self,
        closure: Closure<'_>,
        no: Option<&Filter>,
        alternatives: &[Vec<Step>],
        way: &Way,
        ends: bool,
    ) -> Vec<Way> {
        let into = |steps: &Vec<Step>| self.step(closure, no, Some(&steps[0]), way).0;
        let mut into: Vec<Vec<Way>> = alternatives.iter().map(into).collect();
        // Where a closure has several events, one run holds them all: they start it as one.
        let start = |ways: &Vec<Way>| ways.iter().map(|way| way.last).min();
        let starts: Vec<Option<usize>> = into.iter().map(start).collect();
        let last = (0..starts.len()).max_by_key(|&i| (starts[i].is_none(), starts[i], i));
        let through = |(i, (ways, steps)): (usize, (&mut Vec<Way>, &Vec<Step>))| {
            if steps.len() > 1 && Some(i) != last {
                ways.iter_mut().for_each(Way::copied);
            }
            let on = |way: &Way| self.past_the_first(&steps[1..], way, ends);
            ways.iter().flat_map(on).collect()
        };
        let alternatives = into.iter_mut().zip(alternatives).enumerate();
        first_complete(alternatives.map(through).collect())
    }

    /// Every way on from `way` through these steps of an alternative. `ends`: the pattern
    /// ends with the `or`.
    fn past_the_first(&self, steps: &[Step], way: &Way, ends: bool) -> Vec<Way> {
        let Some((step, others)) = steps.split_first() else {
            return vec![way.clone()];
        };
        let mut ways = self.step(None, None, Some(step), way).0;
        if step.each && !(ends && others.is_empty()) {
            ways.iter_mut().for_each(Way::copied);
        }
        let on = |way: &Way| self.past_the_first(others, way, ends);
        ways.iter().flat_map(on).collect()
    }

    /// The operands of an `and`, in any order: an event is of the first that it fits.
    fn both(&self, two: &[(Filter, String); 2], way: &Way) -> Option<Way> {
        let mut way = way.clone();
        let mut taken = [false; 2];
        for event in way.last + 1..self.events.len() {
            // What the operands hold has no order: each is after the step before.
            let before = way.clone();
            let fits = |i: usize| self.fits(&two[i].0, event, &before);
            if !self.sees(event, &before, before.latest) {
                continue;
            }
            if let Some(i) = (0..2).find(|i| !taken[*i] && fits(*i)) {
                taken[i] = true;
                way.took.insert(two[i].1.clone(), (event, 0));
                if taken == [true; 2] {
                    let two = two.iter().map(|(_, alias)| way.took[alias].0);
                    way.latest = two.max_by_key(|&e| self.events[e].ts).unwrap();
                    way.last = event;
                    return Some(way);
                }
            }
        }
        None
    }

    /// Whether a `.not()` names an event read between the start of `way` and what completes it.
    fn cancelled(&self, way: &Way, by: Option<usize>) -> bool {
        let Some(not) = &self.not else { return false };
        let until = by.unwrap_or(self.events.len());
        (way.start + 1..until).any(|event| {
            self.sees(event, way, way.start) && {
                // What the way had taken when the event came.
                let mut then = way.clone();
                then.took.retain(|_, (taken, _)| *taken < event);
                self.fits(not, event, &then)
            }
        })
    }

    /// The documented matches, in the order that they come where one event completes several.
    fn matches(&self) -> Vec<Match> {
        let mut matches = Vec::new();
        let read_until = self.events.iter().map(|ev| ev.ts).max();
        let (first, rest) = self.parts.split_first().unwrap();
        for start in 0..self.events.len() {
            let empty = Way {
                took: BTreeMap::new(),
                start,
                last: start,
                latest: start,
                made: vec![start, usize::MAX],
            };
            let opens = |step: &Step| {
                self.fits(&step.takes, start, &empty)
                    .then(|| empty.with(&step.alias, start, 0))
            };
            let ways = match first {
                Part::One(step) => Vec::from_iter(opens(step)),
                Part::Either(_, alternatives) => {
                    let ends = rest.is_empty() && self.last.is_none();
                    let through = |steps: &Vec<Step>| {
                        let on = |way| self.past_the_first(&steps[1..], &way, ends);
                        opens(&steps[0]).into_iter().flat_map(on).collect()
                    };
                    first_complete(alternatives.iter().map(through).collect())
                }
                Part::All(..) | Part::Both(_) => unreachable!("never the first"),
            };
            for way in &ways {
                let ways = match &self.last {
                    Some(no) => self.to_the_absence(rest, no, way),
                    None => self.through(None, rest, way),
                };
                let at_the_deadline = self.last.is_some()
                    || self.longest && matches!(rest.last(), Some(Part::All(..)));
                for way in ways {
                    let (by, time) = if at_the_deadline {
                        (None, self.events[start].ts + self.within)
                    } else {
                        (Some(way.last), self.events[way.latest].ts)
                    };
                    // A deadline that the input does not reach gives nothing.
                    if Some(time) <= read_until && !self.cancelled(&way, by) {
                        matches.push(Match { by, time, way });
                    }
                }
            }
        }
        matches.sort_by(|a, b| {
            let key = |m: &Match| (m.by.is_none(), m.by, m.time, m.way.made.clone());
            key(a).cmp(&key(b))
        });
        if self.latest {
            let made = |m: &Match| {
                let start = self.events[m.way.start].ts;
                (start, m.way.made.clone())
            };
            // "The event that completes a match is the latest of its events, whichever was
            // read last."
            let by = |m: &Match| (m.by, m.way.latest);
            let mut last = BTreeMap::new();
            for found in &matches {
                let of = last.entry(by(found)).or_insert_with(|| made(found));
                *of = made(found).max(of.clone());
            }
            matches.retain(|found| made(found) == last[&by(found)]);
        }
        matches
    }

    /// Every way on through `parts` that `no`, the absence at the end, lets through.
    fn to_the_absence(&self, parts: &[Part], no: &Filter, way: &Way) -> Vec<Way> {
        let (closure, before) = match parts.split_last() {
            Some((Part::All(takes, alias), before)) => (Some((takes, alias.as_str())), before),
            _ => (None, parts),
        };
        let on = |way: &Way| self.step(closure, Some(no), None, way).1;
        self.through(None, before, way)
            .iter()
            .flat_map(on)
            .collect()
    }

    /// A match as the engine says it, and its time.
    fn shown(&self, found: &Match) -> String {
        let mut fields = BTreeMap::new();
        for part in &self.parts {
            for alias in part.aliases() {
                let took = found.way.took.get(alias);
                let n = took.map_or(0, |(event, _)| self.number(*event, "n"));
                fields.insert(alias.clone(), Val::Int(n));
                if let (Part::All(..), Some((_, held))) = (part, took) {
                    fields.insert(format!("of_{alias}"), Val::Int(*held as i64));
                }
            }
        }
        let stream = "S".to_string();
        format!("{} @{}", Rec { stream, fields }.canon(), found.time - T0)
    }

    /// Without the word.
    fn without(&self) -> Self {
        let mut case = self.clone();
        for (i, part) in case.parts.iter_mut().enumerate() {
            part.after_a_step(i == 0)
                .iter_mut()
                .for_each(|step| step.each = false);
        }
        case
    }

    /// The names of the places where the word stands, and of what goes with it.
    fn forms(&self) -> BTreeSet<&'static str> {
        let mut forms = BTreeSet::new();
        for (i, part) in self.parts.iter().enumerate() {
            let last = i + 1 == self.parts.len() && self.last.is_none();
            let mut each = false;
            match part {
                Part::One(step) if step.each => {
                    each = true;
                    forms.insert(match (i.checked_sub(1).map(|i| &self.parts[i]), &step.no) {
                        (Some(Part::All(..)), Some(_)) => "after a closure and an absence",
                        (Some(Part::All(..)), None) => "after a closure",
                        (_, Some(_)) => "after an absence",
                        _ => "after a step",
                    });
                }
                Part::Either(_, alternatives) => {
                    each = alternatives.iter().flatten().any(|step| step.each);
                }
                _ => {}
            }
            if each {
                let or = matches!(part, Part::Either(..));
                forms.extend(or.then_some("in an alternative"));
                forms.insert(if last {
                    "on the last step"
                } else {
                    "before others"
                });
                forms.extend(self.last.is_some().then_some("an absence at the end"));
                forms.extend(self.not.is_some().then_some(".not()"));
                forms.extend(self.longest.then_some(".longest()"));
                forms.extend(self.latest.then_some(".latest()"));
                forms.extend(self.keyed.then_some("a key"));
                forms.extend(self.lagging.then_some("a lag"));
                let before = &self.parts[i + 1..];
                let closure = before.iter().any(|part| matches!(part, Part::All(..)));
                forms.extend(closure.then_some("before a closure"));
            }
        }
        forms
    }
}

/// The ways of the alternative that is complete first, the leftmost where one event completes
/// several.
fn first_complete(alternatives: Vec<Vec<Way>>) -> Vec<Way> {
    let first = |ways: &Vec<Way>| ways.iter().map(|way| way.last).min();
    let complete = alternatives.into_iter().filter(|ways| !ways.is_empty());
    complete.min_by_key(first).unwrap_or_default()
}

fn pred(rng: &mut Rng, read: &[String]) -> Pred {
    match rng.below(12) {
        0 => Pred::Above(rng.range(0, 1)),
        1 if !read.is_empty() => Pred::Same(rng.pick(read).clone()),
        2 | 3 if !read.is_empty() => Pred::From(rng.pick(read).clone()),
        _ => Pred::Nothing,
    }
}

fn gen(rng: &mut Rng) -> Case {
    const STEPS: [&str; 5] = ["B", "B", "C", "C", "A"];
    let mut names = 0;
    let mut alias = || {
        names += 1;
        format!("e{}", names - 1)
    };
    // The aliases that a condition can read, but that of the closure.
    let mut read: Vec<String> = Vec::new();
    let longest = rng.chance(35);
    let of_one = |rng: &mut Rng, types: &[&'static str], read: &[String]| {
        let ty = *rng.pick(types);
        let pred = pred(rng, read);
        Filter { ty, pred }
    };
    let filter = |rng: &mut Rng, read: &[String]| of_one(rng, &STEPS, read);
    let forbids = |rng: &mut Rng, read: &[String]| of_one(rng, &["X", "X", "X", "B", "C"], read);
    let either = |rng: &mut Rng, read: &[String], alias: &mut dyn FnMut() -> String| {
        let alternatives = rng.range(2, 3);
        let of = |_| {
            let mut own = read.to_vec();
            let steps = rng.range(1, 3);
            let step = |_| {
                let step = Step {
                    no: None,
                    each: false,
                    takes: filter(rng, &own),
                    alias: alias(),
                };
                own.push(step.alias.clone());
                step
            };
            (0..steps).map(step).collect()
        };
        (0..alternatives).map(of).collect::<Vec<Vec<Step>>>()
    };
    let mut parts = Vec::new();
    if rng.chance(12) {
        parts.push(Part::Either(None, either(rng, &[], &mut alias)));
    } else {
        let takes = Filter {
            ty: "A",
            pred: pred(rng, &[]),
        };
        let first = alias();
        read.push(first.clone());
        parts.push(Part::One(Step {
            no: None,
            each: false,
            takes,
            alias: first,
        }));
    }
    let mut closure: Option<String> = None;
    let after = rng.range(1, 3) as usize;
    while parts.len() <= after {
        let follows = matches!(parts.last(), Some(Part::All(..)));
        let own = closure.iter().filter(|_| follows).cloned();
        match rng.below(20) {
            0..=4 if closure.is_none() => {
                let name = alias();
                let takes = filter(rng, &read);
                parts.push(Part::All(takes, name.clone()));
                closure = Some(name);
            }
            5..=8 => {
                let no = rng.chance(20).then(|| forbids(rng, &read));
                parts.push(Part::Either(no, either(rng, &read, &mut alias)));
            }
            9 if !follows => {
                let mut operand = || (filter(rng, &read), alias());
                let two = [operand(), operand()];
                read.extend(two.iter().map(|(_, alias)| alias.clone()));
                parts.push(Part::Both(two));
            }
            _ => {
                // The step after a closure reads its event now and then, and so does an
                // absence where each event is asked.
                let mut theirs = read.clone();
                theirs.extend(own.clone());
                theirs.extend(own);
                let absent = if longest { &read } else { &theirs };
                let name = alias();
                parts.push(Part::One(Step {
                    no: rng.chance(30).then(|| forbids(rng, absent)),
                    each: false,
                    takes: filter(rng, &theirs),
                    alias: name.clone(),
                }));
                read.push(name);
            }
        }
    }
    let mut places: Vec<&mut Step> = Vec::new();
    for (i, part) in parts.iter_mut().enumerate() {
        places.extend(part.after_a_step(i == 0));
    }
    for step in &mut places {
        step.each = rng.chance(50);
    }
    // One case in ten can be without the word.
    if !places.is_empty() && !places.iter().any(|step| step.each) && rng.chance(90) {
        let n = places.len();
        places[rng.below(n)].each = true;
    }
    let each = places.iter().any(|step| step.each);
    let last = rng.chance(15).then(|| forbids(rng, &read));
    let the_first = usize::from(matches!(parts[0], Part::One(_)));
    let not = rng.chance(10).then(|| Filter {
        ty: "Y",
        pred: pred(rng, &read[..the_first]),
    });
    let reads_the_closure = |of: &String| {
        let mut filters = parts.iter().flat_map(Part::filters);
        filters.any(|filter| filter.reads(of))
    };
    let at_the_deadline = longest && matches!(parts.last(), Some(Part::All(..)));
    let latest = rng.chance(25)
        && last.is_none()
        && !at_the_deadline
        && !closure.as_ref().is_some_and(reads_the_closure);
    let plain = |part: &Part| match part {
        Part::One(step) => step.no.is_none(),
        Part::All(..) => true,
        _ => false,
    };
    let inline = last.is_none() && parts.iter().all(plain) && rng.chance(50);
    // Three events in four are of a type that a step takes.
    let steps: Vec<&str> = parts
        .iter()
        .flat_map(Part::takes)
        .map(|filter| filter.ty)
        .collect();
    let filters = parts
        .iter()
        .flat_map(Part::filters)
        .chain(&last)
        .chain(&not);
    let types: BTreeSet<&str> = filters.map(|filter| filter.ty).collect();
    let types: Vec<&str> = types.into_iter().collect();
    let lagging = each && rng.chance(30);
    let mut ts = T0;
    let mut events = Vec::new();
    for n in 1..=rng.range(10, 22) {
        ts += *rng.pick(&[0, 1000, 1000, 2000, 3000]);
        let mut fields = BTreeMap::new();
        fields.insert("n".to_string(), Val::Int(n));
        fields.insert("x".to_string(), Val::Int(rng.range(0, 2)));
        let key = (*rng.pick(&["u", "u", "u", "v"])).to_string();
        fields.insert("k".to_string(), Val::Str(key));
        let ty = match rng.below(20) {
            0 => "Z",
            1..=4 => *rng.pick(&types),
            _ => *rng.pick(&steps),
        };
        events.push(Ev {
            ty: ty.to_string(),
            ts,
            fields,
        });
    }
    // Past every deadline, on the clock of each type.
    if last.is_some() || at_the_deadline {
        for ty in &types {
            let mut end = events.last().unwrap().clone();
            (end.ty, end.ts) = (ty.to_string(), ts + 200_000);
            events.push(end);
        }
    }
    if lagging {
        let lags: BTreeMap<String, i64> = types
            .iter()
            .map(|ty| (ty.to_string(), *rng.pick(&[0, 0, 2500, 6500, 45_000])))
            .collect();
        events.sort_by_key(|ev| ev.ts + lags.get(&ev.ty).copied().unwrap_or(0));
    }
    let restarts = [rng.below(events.len()), rng.below(events.len())];
    Case {
        restarts,
        parts,
        last,
        not,
        longest: longest && closure.is_some(),
        latest,
        keyed: rng.chance(40),
        inline,
        within: *rng.pick(&[6500, 15_500, 60_500]),
        events,
        lagging,
    }
}

/// `None` when the engine gives the documented matches: at the event that completes them,
/// in their order.
fn differs(case: &Case) -> Option<String> {
    let mut want: Vec<Vec<String>> = vec![Vec::new(); case.events.len() + 1];
    for found in case.matches() {
        want[found.by.unwrap_or(case.events.len())].push(case.shown(&found));
    }
    let of_the_closure = |part: &Part| match part {
        Part::All(_, alias) => Some(alias.clone()),
        _ => None,
    };
    let closure = case.parts.iter().find_map(of_the_closure);
    let asks_each = closure.is_some_and(|closure| {
        let mut filters = case.parts.iter().flat_map(Part::filters).chain(&case.last);
        filters.any(|filter| filter.reads(&closure))
    });
    let at_the_deadline =
        case.last.is_some() || case.longest && matches!(case.parts.last(), Some(Part::All(..)));
    // The page gives no order to the events of a closure that wait each for its own, which
    // leave it one by one.
    let ordered = !(case.lagging || asks_each || at_the_deadline);
    let mut out = String::new();
    for feeding in [
        Feeding::OneByOne,
        Feeding::RestoreAfter(case.restarts),
        Feeding::Batches(3),
    ] {
        let got = match engine::run(&case.vpl(), &case.events, feeding) {
            Ok(got) => got,
            Err(e) => return Some(format!("the run failed: {e}")),
        };
        let late = if case.lagging { got.out_of_order } else { 0 };
        if got.losses != late {
            let _ = writeln!(out, "{feeding:?}: {} losses", got.losses);
        }
        let shown = |(recs, times): (&Vec<Rec>, &Vec<i64>)| -> Vec<String> {
            let shown = |(rec, at): (&Rec, &i64)| format!("{} @{}", rec.canon(), at - T0);
            recs.iter().zip(times).map(shown).collect()
        };
        let mut given: Vec<Vec<String>> = got.trace.iter().zip(&got.times).map(shown).collect();
        let mut expected = want.clone();
        if at_the_deadline || matches!(feeding, Feeding::Batches(_)) {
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
                    "{feeding:?}, {when}:\n  documented: {want:#?}\n  engine:     {got:#?}"
                );
                break;
            }
        }
    }
    (!out.is_empty()).then_some(out)
}

/// The steps that `text` writes, `A each:B`: `X!B` is `NOT X -> B`, `*B` is `all B`, and
/// `(B>each:C|D)` is `((B -> each C) or D)`. The aliases are `e0` on.
fn written(text: &str) -> Vec<Part> {
    let types = ["A", "B", "C", "D", "X"];
    let of = |ty: &str| Filter {
        ty: types.into_iter().find(|of| *of == ty).unwrap(),
        pred: Pred::Nothing,
    };
    let mut names = 0;
    let mut alias = || {
        names += 1;
        format!("e{}", names - 1)
    };
    let mut step = |text: &str| {
        let (no, text) = text
            .split_once('!')
            .map_or((None, text), |(no, of)| (Some(no), of));
        let ty = text.trim_start_matches("each:");
        Step {
            no: no.map(of),
            each: ty != text,
            takes: of(ty),
            alias: alias(),
        }
    };
    let part = |text: &str| {
        if let Some(ty) = text.strip_prefix('*') {
            return Part::All(of(ty), step(ty).alias);
        }
        let Some(alternatives) = text.strip_prefix('(') else {
            return Part::One(step(text));
        };
        let alternatives = alternatives.trim_end_matches(')').split('|');
        let mut steps = |text: &str| text.split('>').map(&mut step).collect();
        Part::Either(None, alternatives.map(&mut steps).collect())
    };
    text.split(' ').map(part).collect()
}

/// What the rules above say, by hand: the model gives it, and so does the engine. An event
/// is its type, a second after the one before, and a match the places of its events, those
/// of the aliases in their order, 0 for none.
#[test]
fn the_model_gives_what_the_page_says() {
    let plain = |_: &mut Case| {};
    let longest = |case: &mut Case| case.longest = true;
    let latest = |case: &mut Case| case.latest = true;
    let then_no_x = |case: &mut Case| {
        let (ty, pred) = ("X", Pred::Nothing);
        case.last = Some(Filter { ty, pred });
    };
    type Set = fn(&mut Case);
    let rows: [(&str, Set, &str, &[&str]); 21] = [
        ("A B", plain, "ABB", &["1 2"]),
        ("A each:B", plain, "ABB", &["1 2", "1 3"]),
        ("A each:B C", plain, "ABBC", &["1 2 4", "1 3 4"]),
        ("A each:B C", plain, "ABBCC", &["1 2 4", "1 3 4"]),
        (
            "A each:B each:C",
            plain,
            "ABCBC",
            &["1 2 3", "1 2 5", "1 4 5"],
        ),
        // In the order that the copies were made.
        (
            "A each:B C",
            plain,
            "AABBC",
            &["1 3 5", "2 3 5", "1 4 5", "2 4 5"],
        ),
        ("A each:B C", latest, "AABBC", &["2 4 5"]),
        // Twelve seconds from the start, for the copies too.
        (
            "A each:B",
            plain,
            "ABDDDDDDDDDBBB",
            &["1 2", "1 12", "1 13"],
        ),
        ("A each:B C", plain, "ADDDDDBDDDDDDDC", &[]),
        // The absence is that of the run that stays.
        ("A X!each:B C", plain, "ABXBC", &["1 2 5"]),
        ("A B!each:B C", plain, "ABBC", &["1 2 4"]),
        ("A each:B X!C", plain, "ABXBC", &["1 4 5"]),
        ("A each:B", then_no_x, "ABXBDDDDDDDDDDX", &["1 4"]),
        // The closure goes on.
        ("A *B each:C", plain, "ABCBC", &["1 2 3", "1 2 5", "1 4 5"]),
        ("A *B each:C", longest, "ABCBC", &["1 2 3", "1 4 5"]),
        ("A *B each:B", plain, "ABBB", &["1 2 3", "1 2 4", "1 3 4"]),
        ("A each:B *C", plain, "ABCBC", &["1 2 3", "1 2 5", "1 4 5"]),
        // The first alternative to be complete, and every way through it.
        ("A (B>each:C|D)", plain, "ABCDC", &["1 2 3 0", "1 2 5 0"]),
        ("A (B>each:C|D)", plain, "ABDC", &["1 0 0 3"]),
        (
            "A (B>each:C|D>C) D",
            plain,
            "ABDCCD",
            &["1 2 4 0 0 6", "1 2 5 0 0 6"],
        ),
        ("A (D>C|B>each:C) D", plain, "ABDCCD", &["1 3 4 0 0 6"]),
    ];
    for (steps, set, read, expected) in rows {
        let event = |(i, ty): (usize, char)| Ev {
            ty: ty.to_string(),
            ts: T0 + 1000 * i as i64,
            fields: BTreeMap::from([
                ("n".to_string(), Val::Int(i as i64 + 1)),
                ("x".to_string(), Val::Int(0)),
            ]),
        };
        let mut case = Case {
            parts: written(steps),
            last: None,
            not: None,
            longest: false,
            latest: false,
            keyed: false,
            inline: false,
            within: 12_500,
            events: read.chars().enumerate().map(event).collect(),
            lagging: false,
            restarts: [read.len() / 2, read.len() - 2],
        };
        set(&mut case);
        let places = |found: &Match| {
            let aliases = case.parts.iter().flat_map(Part::aliases);
            let of = |alias: &String| found.way.took.get(alias).map_or(0, |(at, _)| at + 1);
            let places: Vec<String> = aliases.map(|alias| of(alias).to_string()).collect();
            places.join(" ")
        };
        let given: Vec<String> = case.matches().iter().map(places).collect();
        assert_eq!(given, expected, "the model, {steps}: {read}");
        let why = differs(&case);
        assert!(
            why.is_none(),
            "{steps}: {read}\n{}",
            why.unwrap_or_default()
        );
    }
}

/// Sequences with `each` in each place where it can stand, with a key or without, read in
/// time order or not, whole, restarted after each event and in batches.
#[test]
fn every_event_that_a_step_after_each_takes_continues_the_match() {
    let total = crate::cases();
    // Seeds from 59500 on, and one where a copy that starts an alternative is the last made,
    // of a run that is not.
    let first = std::env::var("VARPULIS_SILENT_SEED").map_or(59_500, |_| crate::first_seed(0));
    let seeds = (first..first + total).chain([81_624]);
    let mut wrong = Vec::new();
    // Of each form, its cases, those that differ, and those where the word decides.
    let mut by: BTreeMap<&str, [u64; 4]> = BTreeMap::new();
    let (mut matched, mut differ) = (0u64, 0u64);
    for seed in seeds {
        let case = gen(&mut Rng::new(seed));
        let shown = |case: &Case| -> Vec<String> {
            case.matches()
                .iter()
                .map(|found| case.shown(found))
                .collect()
        };
        let want = shown(&case);
        matched += u64::from(!want.is_empty());
        let decides = shown(&case.without()) != want;
        let why = differs(&case);
        differ += u64::from(why.is_some());
        let mut forms = case.forms();
        if forms.is_empty() {
            forms.insert("without the word");
        }
        for form in forms {
            let of = by.entry(form).or_default();
            of[0] += 1;
            of[1] += u64::from(why.is_some());
            of[2] += u64::from(decides);
            of[3] += u64::from(!want.is_empty());
        }
        if let Some(why) = why.filter(|_| wrong.len() < 3) {
            let with = |events: &[Ev]| Case {
                events: events.to_vec(),
                ..case.clone()
            };
            let small = with(&reduce(&case.events, |evs| differs(&with(evs)).is_some()));
            let why = differs(&small).unwrap_or(why);
            let events = evt_text(&small.events);
            wrong.push(format!(
                "--- seed {seed} ---\n{}{events}{why}\n{:?}",
                small.vpl(),
                small.restarts
            ));
        }
    }
    println!("{total} cases from seed {first}, {matched} with a match, {differ} differ");
    for (form, [cases, differ, decides, match_]) in &by {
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
