//! The log as the law reads it, and the engine on it.

use varpulis_engine::{Emit, Program};

use super::*;
use crate::engine::{record, total};

/// A match.
#[derive(Clone, Debug)]
pub(super) struct Found {
    /// The event that gives it, by its place, or the end of the input.
    pub(super) at: usize,
    time: i64,
    /// The event of the first step, by its number.
    a: i64,
    what: String,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Given {
    pub(super) found: Vec<Found>,
    pub(super) losses: u64,
}

/// A program with its snapshot before the first event, to begin again from.
struct Host {
    program: Program,
    empty: Vec<u8>,
}

impl Host {
    fn of(vpl: &str) -> Result<Self, String> {
        let program = Program::compile(vpl).map_err(|e| format!("{e}\n{vpl}"))?;
        let empty = program.snapshot().map_err(|e| e.to_string())?;
        Ok(Self { program, empty })
    }
}

/// What `hosts` give for `events`, read `batch` at a time where that is not 0. After each of
/// `stops`, an event by its number, the next of them goes on from the snapshot of the one that
/// read it.
fn play(hosts: &mut [Host], events: &[Ev], stops: &[i64], batch: usize) -> Result<Given, String> {
    fn error(e: varpulis_engine::Error) -> String {
        e.to_string()
    }
    let mut given = Given::default();
    let lost = |hosts: &[Host]| hosts.iter().map(|host| total(&host.program)).sum::<u64>();
    let mut push = |at: usize, emits: Vec<Emit>| {
        for (rec, time) in emits.iter().map(record) {
            let a = match rec.fields.get("a") {
                Some(Val::Int(n)) => *n,
                _ => 0,
            };
            let what = rec.canon();
            given.found.push(Found { at, time, a, what });
        }
    };
    let before = lost(hosts);
    let mut on = 0;
    let Host { program, empty } = &mut hosts[0];
    program.restore(empty).map_err(error)?;
    if batch > 0 {
        for (i, chunk) in events.chunks(batch).enumerate() {
            let of = |ev: &Ev| varpulis_engine::event_from_json(&ev.ty, ev.json().as_bytes());
            let batch: Result<Vec<_>, _> = chunk.iter().map(of).collect();
            push(i, program.feed_batch(batch.map_err(error)?).map_err(error)?);
        }
    } else {
        for (i, ev) in events.iter().enumerate() {
            let read = hosts[on].program.feed_json(&ev.ty, ev.json().as_bytes());
            push(i, read.map_err(error)?);
            for _ in stops.iter().filter(|n| ev.fields["n"] == Val::Int(**n)) {
                let snapshot = hosts[on].program.snapshot().map_err(error)?;
                on = (on + 1) % hosts.len();
                hosts[on].program.restore(&snapshot).map_err(error)?;
            }
        }
    }
    let end = hosts[on].program.end_of_input().map_err(error)?;
    push(events.len(), end);
    given.losses = lost(hosts) - before;
    Ok(given)
}

/// What the program of `case` gives for its log, one event at a time or in `way`.
pub(super) fn given(case: &Case, way: Option<Way>) -> Result<Given, String> {
    let of = |other| Host::of(&case.vpl(case.pieces.len(), other, true));
    let mut hosts = vec![of(false)?];
    let (stops, batch) = match way {
        None => (&[][..], 0),
        Some(Way::InBatches) => (&[][..], 3),
        Some(way) => {
            hosts.push(of(way == Way::InAnother)?);
            (&case.restarts[..], 0)
        }
    };
    play(&mut hosts, &case.events, stops, batch)
}

/// The matches as lines, `whole` for a log that is read at once.
pub(super) fn lines(given: &Given, whole: bool) -> Vec<String> {
    let line = |found: &Found| {
        let at = if whole { 0 } else { found.at + 1 };
        format!("{at}: {} @{}", found.what, found.time - T0)
    };
    let mut lines: Vec<String> = given.found.iter().map(line).collect();
    lines.sort();
    lines
}

/// What a closure with an end has of the log, for one run: its first event, what ends it by the
/// word, and the event at which it is over, with whether that is the first of the closure after.
#[derive(Clone, Copy, Debug)]
pub(super) struct Span {
    pub(super) piece: usize,
    pub(super) began: Option<usize>,
    pub(super) ended: Option<usize>,
    over: Option<(usize, bool)>,
}

/// The log as the runs read it that have the same end.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Reading {
    /// The events that a closure, by the place of its piece, does not take.
    out: BTreeSet<(usize, usize)>,
    /// The C that gives the match, where the closure ends the pattern.
    gives: Option<usize>,
    /// Of a closure that comes first, the events that are of these runs.
    own: BTreeSet<usize>,
}

/// The program without the word, and the pattern before each closure played by itself.
pub(super) struct Law<'a> {
    case: &'a Case,
    /// The events after which the other condition holds, and after which it holds no more.
    stops: Vec<i64>,
    /// By the number of pieces that they have.
    hosts: BTreeMap<usize, Vec<Host>>,
    /// Each reading of the log, with the events that open its runs.
    readings: BTreeMap<Reading, BTreeSet<usize>>,
    pub(super) spans: Vec<Span>,
}

impl<'a> Law<'a> {
    pub(super) fn of(case: &'a Case, way: Option<Way>) -> Result<Self, String> {
        let other = way == Some(Way::InAnother);
        let stops = case.restarts.iter().filter(|_| other).copied().collect();
        let mut law = Self {
            case,
            stops,
            hosts: BTreeMap::new(),
            readings: BTreeMap::new(),
            spans: Vec::new(),
        };
        if let Some(all) = case.first() {
            law.stretches(all);
        } else {
            for opener in (0..case.events.len()).filter(|e| case.opens(*e)) {
                let reading = law.read_by(opener)?;
                law.readings.entry(reading).or_default().insert(opener);
            }
        }
        Ok(law)
    }

    /// Plays the pattern as far as the piece `to`, without the word.
    fn play(&mut self, to: usize, log: &[Ev], stops: &[i64]) -> Result<Given, String> {
        if !self.hosts.contains_key(&to) {
            let others: &[bool] = if self.stops.is_empty() {
                &[false]
            } else {
                &[false, true]
            };
            let host = |other: &bool| Host::of(&self.case.vpl(to, *other, false));
            let hosts: Result<Vec<Host>, String> = others.iter().map(host).collect();
            self.hosts.insert(to, hosts?);
        }
        let hosts = self.hosts.get_mut(&to).expect("just made");
        play(hosts, log, stops, 0)
    }

    /// Whether the closure takes the event, one that does not end it.
    fn takes(&self, all: &All, event: usize, took: &Took) -> bool {
        let n = self.case.number(event, "n");
        let other = matches!(self.stops[..], [from, to] if from < n && n <= to);
        let asks = if other { all.other } else { all.takes.asks };
        !self.ends(all, event, took) && self.case.fits(&Filter { asks, ..all.takes }, event, took)
    }

    fn ends(&self, all: &All, event: usize, took: &Took) -> bool {
        all.until
            .is_some_and(|end| self.case.fits(&end, event, took))
    }

    /// What the closure of the piece `i` has past the event `past`, `began` its first event
    /// where that one is.
    fn span(&self, i: usize, past: usize, mut began: Option<usize>, took: &mut Took) -> Span {
        let case = self.case;
        let mut after = case.pieces[i + 1..]
            .iter()
            .filter(|piece| !matches!(piece, Piece::Not(_)));
        let next = after.next();
        let mut read = types(&case.steps(case.pieces.len(), false, true));
        read.extend(case.not.iter().flat_map(|not| types(not)));
        let next_takes = |event: usize, took: &Took| match next {
            Some(Piece::All(next)) => self.takes(next, event, took),
            _ => false,
        };
        let Piece::All(all) = &case.pieces[i] else {
            unreachable!("the piece {i} is a closure");
        };
        let of = |began: Option<usize>, ended, over| Span {
            piece: i,
            began,
            ended,
            over,
        };
        for event in (past + 1..case.events.len()).filter(|e| case.of_one_key(past, *e)) {
            let taken = began.is_some() && next_takes(event, took);
            if self.ends(all, event, took) {
                return of(began, Some(event), began.map(|_| (event, taken)));
            }
            if taken {
                return of(began, None, Some((event, true)));
            }
            if self.takes(all, event, took) {
                began = began.or(Some(event));
                took.insert(all.alias.to_string(), event);
            } else if all.words[1] && began.is_some() && read.contains(&case.events[event].ty) {
                // `all strict` ends at the first event that the closure does not take.
                return of(began, None, Some((event, false)));
            }
        }
        of(began, None, None)
    }

    /// How the run that `opener` opens reads the log: what comes past each end is out.
    fn read_by(&mut self, opener: usize) -> Result<Reading, String> {
        let case = self.case;
        let mut took = Took::from([("a".to_string(), opener)]);
        let mut reading = Reading::default();
        // The event that the step before has, where that is known, and whether it is the first of
        // the closure.
        let mut past = Some((opener, false));
        for (i, piece) in case.pieces.iter().enumerate().skip(1) {
            let all = match piece {
                Piece::Not(_) => continue,
                Piece::All(all) if all.until.is_some() => all,
                _ => {
                    past = None;
                    continue;
                }
            };
            if past.is_none() {
                past = self
                    .has_come_to(i, opener, &reading, &mut took)?
                    .map(|e| (e, false));
            }
            let Some((from, is_first)) = past else { break };
            if is_first {
                took.insert(all.alias.to_string(), from);
            }
            // An event that the closure after names as its end is no event of it, nor does it end
            // it while this one is open.
            let mut after = case.pieces.iter().enumerate().skip(i + 1);
            if let Some((next, Piece::All(all))) =
                after.find(|(_, piece)| !matches!(piece, Piece::Not(_)))
            {
                let ends =
                    |e: &usize| case.events[*e].ty == all.takes.ty && self.ends(all, *e, &took);
                let its_ends = (from + 1..case.events.len()).filter(ends);
                reading.out.extend(its_ends.map(|e| (next, e)));
            }
            let span = self.span(i, from, Some(from).filter(|_| is_first), &mut took);
            self.spans.push(span);
            if let Some(ended) = span.ended {
                let later = ended..case.events.len();
                let of_it = later.filter(|e| case.events[*e].ty == all.takes.ty);
                reading.out.extend(of_it.map(|e| (i, e)));
                let until = case.within.map(|within| case.events[opener].ts + within);
                let in_time = until.is_none_or(|until| case.events[ended].ts <= until);
                let gives = i + 1 == case.pieces.len() && case.gives_at_its_end();
                reading.gives = Some(ended).filter(|_| gives && in_time && began(&span));
            }
            past = span.over;
            // Before a step, the pattern up to there says where the run has come to.
            let mut after = case.pieces[i + 1..].iter();
            let before_a_step = matches!(
                after.find(|piece| !matches!(piece, Piece::Not(_))),
                Some(Piece::Steps(_))
            );
            if past.is_none() && !before_a_step {
                break;
            }
        }
        Ok(reading)
    }

    /// The event with which the run of `opener` comes to the piece `to`: that of the first match
    /// of what stands before. It says what the steps took.
    fn has_come_to(
        &mut self,
        to: usize,
        opener: usize,
        reading: &Reading,
        took: &mut Took,
    ) -> Result<Option<usize>, String> {
        let case = self.case;
        let is_a_step = |piece: &Piece| !matches!(piece, Piece::Not(_));
        let to = case.pieces[..to]
            .iter()
            .rposition(is_a_step)
            .map_or(0, |last| last + 1);
        let log = self.log(&BTreeSet::from([opener]), reading);
        let stops = self.stops.clone();
        let given = self.play(to, &log, &stops)?;
        let Some(first) = given.found.first() else {
            return Ok(None);
        };
        // `S { a=n:1.000000000e0 f=n:2.000000000e0 }`
        for (alias, n) in first
            .what
            .split_whitespace()
            .filter_map(|word| word.split_once("=n:"))
        {
            let n = n.parse().unwrap_or(0.0) as i64;
            let event = (0..case.events.len()).find(|e| case.number(*e, "n") == n);
            took.extend(event.map(|event| (alias.to_string(), event)));
        }
        Ok(Some(first.at))
    }

    /// The runs of a closure that comes first, by what ends them: each stretch of its events
    /// between two ends, for each key.
    fn stretches(&mut self, all: &All) {
        let case = self.case;
        let mut keys: Vec<Option<&Val>> = Vec::new();
        for event in &case.events {
            let key = event.fields.get("k").filter(|_| case.keyed);
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        for key in keys {
            let of_it = |e: &usize| !case.keyed || case.events[*e].fields.get("k") == key;
            let mut took = Took::new();
            let mut own: BTreeSet<usize> = BTreeSet::new();
            let places: Vec<usize> = (0..case.events.len()).filter(of_it).collect();
            for event in places.into_iter().map(Some).chain([None]) {
                let ends = event.is_none_or(|event| self.ends(all, event, &took));
                if ends && !own.is_empty() {
                    let own = std::mem::take(&mut own);
                    let began = own.first().copied();
                    let gives = event.filter(|_| case.pieces.len() == 1 && case.gives_at_its_end());
                    self.spans.push(Span {
                        piece: 0,
                        began,
                        ended: event,
                        over: None,
                    });
                    let reading = Reading {
                        gives,
                        own: own.clone(),
                        ..Reading::default()
                    };
                    self.readings.insert(reading, own);
                }
                if ends {
                    took.clear();
                }
                // An event that ends a closure for what it is beside the last one opens another.
                if let Some(event) = event.filter(|event| self.takes(all, *event, &took)) {
                    own.insert(event);
                    took.insert(all.alias.to_string(), event);
                }
            }
        }
    }

    /// The log for the runs of `openers`, as `reading` has it.
    fn log(&self, openers: &BTreeSet<usize>, reading: &Reading) -> Vec<Ev> {
        let case = self.case;
        let mut log = case.events.clone();
        for (e, event) in log.iter_mut().enumerate() {
            let not_its_own = |all: &All| all.takes.ty == event.ty && !reading.own.contains(&e);
            let out_of_first = case.first().is_some_and(not_its_own);
            let opens_another = case.first().is_none() && case.opens(e) && !openers.contains(&e);
            let closures = case.closures().map(|(i, _)| i);
            let is_out = |i: &usize| reading.out.contains(&(*i, e)) || *i == 0 && out_of_first;
            let mut marks: Vec<String> = closures.filter(is_out).map(|i| format!("q{i}")).collect();
            marks.extend(opens_another.then(|| "o".to_string()));
            if case.marked {
                event
                    .fields
                    .extend(marks.into_iter().map(|mark| (mark, Val::Int(0))));
            } else if !marks.is_empty() {
                event.ty = "Y".to_string();
            }
        }
        if let (Some(gives), Some(all)) = (reading.gives, case.last()) {
            // The match has been given there. What comes later is not read, but what says that
            // the `within` has passed.
            for event in &mut log[gives + 1..] {
                event.ty = "Y".to_string();
            }
            let mut past = log[gives].clone();
            (past.ty, past.ts) = (all.takes.ty.to_string(), past.ts + 10 * HOUR);
            log.push(past);
        }
        log
    }

    /// For each reading of the log, what the program without the word gives.
    pub(super) fn says(&mut self) -> Result<Given, String> {
        let case = self.case;
        let mut given = Given::default();
        for (reading, openers) in self.readings.clone() {
            let log = self.log(&openers, &reading);
            let mut stops = self.stops.clone();
            if let Some(gives) = reading.gives {
                // The match has been given when the program stops later.
                stops.retain(|after| *after < case.number(gives, "n"));
            }
            let Given { mut found, losses } = self.play(case.pieces.len(), &log, &stops)?;
            if let Some(gives) = reading.gives {
                // `strict` can have ended it before.
                for found in found.iter_mut().filter(|found| found.at > gives) {
                    (found.at, found.time) = (gives, case.events[gives].ts);
                }
            }
            given.found.extend(found);
            given.losses += losses;
        }
        if case.latest {
            // Of the matches of one event, those of the run that began last.
            let mut last: BTreeMap<usize, i64> = BTreeMap::new();
            for found in &given.found {
                let of = last.entry(found.at).or_default();
                *of = found.a.max(*of);
            }
            given.found.retain(|found| last[&found.at] == found.a);
        }
        Ok(given)
    }

    /// Whether the word changes the matches: without it the closures take what comes later.
    pub(super) fn decides(&mut self, played: &Given) -> Result<bool, String> {
        let case = self.case;
        let mut log = case.events.clone();
        if let (Some(all), Some(mut past)) = (case.last(), log.last().cloned()) {
            (past.ty, past.ts) = (all.takes.ty.to_string(), past.ts + 10 * HOUR);
            log.push(past);
        }
        let without = self.play(case.pieces.len(), &log, &[])?;
        let contents = |given: &Given| -> Vec<String> {
            let mut contents: Vec<_> = given.found.iter().map(|found| found.what.clone()).collect();
            contents.sort();
            contents
        };
        let (with, without) = (contents(played), contents(&without));
        // With no bound in time the word alone ends a closure at the end of the pattern.
        let unbounded = case.gives_at_its_end() && case.within.is_none();
        Ok(if unbounded {
            with.iter().any(|what| !without.contains(what))
        } else {
            with != without
        })
    }

    /// The readings as text, with the program that reads them.
    pub(super) fn told(&self) -> String {
        let mut out = self.case.vpl(self.case.pieces.len(), false, false);
        for (reading, openers) in &self.readings {
            let gives = reading.gives.map(|e| e + 1);
            let _ = write!(
                out,
                "{openers:?}, gives at {gives:?}\n{}",
                evt_text(&self.log(openers, reading))
            );
        }
        out
    }
}

/// The closure has an event.
fn began(span: &Span) -> bool {
    span.began.is_some()
}
