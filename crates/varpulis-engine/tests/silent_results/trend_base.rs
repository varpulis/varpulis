//! The base of a trend past an absence, `A -> NOT X -> B -> all C.increasing(v)`, against its rule.
//!
//! The rule, point 2 of "One run per trend" in sase-patterns.md: until the trend's first point,
//! the base moves to each event that completes the anchor step for the run. Past an absence, an
//! event completes it only when nothing that the absence forbids has come since the step before:
//!
//! - an event that takes the step closes the gap and is not inside it, when the absence forbids it
//!   too: it is the base, and no later one is;
//! - the run is not cancelled by what comes once its gap is closed;
//! - what the trend does not take as its first point can be what the absence forbids.
//!
//! Between the anchor and the trend a match waits with its base in front of any number of absences,
//! and what one of them forbids ends it.
//!
//! The model plays each run by hand, from the event that opens it, and looks at every event of the
//! gap each time an event could be the base. An event stamped before the latest that the run took is
//! hidden from the run, and lies in the gap when it is stamped after the step before the absence. No
//! event is stamped at a `within` deadline.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::differential::{evt_text, reduce};
use crate::engine::{self, Feeding};
use crate::model::{Ev, Rec, Val, T0};
use crate::rng::Rng;

/// What a step takes, or what an absence forbids.
#[derive(Clone, Copy, Debug)]
struct Filter {
    ty: &'static str,
    /// `v < 3`, which reads the event alone.
    low: bool,
    /// `g == a.g`, which reads the first step.
    same: bool,
}

impl Filter {
    fn text(&self) -> String {
        let mut parts = Vec::new();
        parts.extend(self.low.then_some("v < 3"));
        parts.extend(self.same.then_some("g == a.g"));
        let condition = parts.join(" and ");
        let word = if parts.is_empty() { "" } else { " where " };
        format!("{}{word}{condition}", self.ty)
    }

    fn fits(&self, event: &Ev, first: &Ev) -> bool {
        event.ty == self.ty
            && (!self.low || num(event, "v").is_some_and(|v| v < 3))
            && (!self.same || num(event, "g") == num(first, "g"))
    }
}

fn num(event: &Ev, field: &str) -> Option<i64> {
    match event.fields.get(field) {
        Some(Val::Int(n)) => Some(*n),
        _ => None,
    }
}

/// `a -> all B as x -> NOT .. -> NOT .. -> anchor -> NOT .. -> NOT .. -> all C.increasing(v) as c
/// -> d`.
#[derive(Clone, Debug)]
struct Case {
    first: &'static str,
    /// `all B as x`, before the absences.
    closure: bool,
    /// Those before the anchor.
    absences: Vec<Filter>,
    /// `each` before the anchor.
    each: bool,
    /// One step, `b`, or the two of an `or`, `b` and `e`.
    anchor: Vec<Filter>,
    /// Those between the anchor and the trend.
    between: Vec<Filter>,
    /// The step through which the trend's condition reads its key, `g`.
    key: Option<&'static str>,
    /// The step after the trend, `d`.
    then: Option<Filter>,
    /// `.each()`, or `.longest()`.
    of_each: bool,
    /// `partition by k`.
    keyed: bool,
    within: Option<i64>,
    watermark: Option<i64>,
    /// In the order that they are read.
    events: Vec<Ev>,
    lagging: bool,
    /// The events after which the program restarts from its snapshot, by their place.
    restarts: [usize; 2],
}

/// The aliases of the steps, in their order.
const STEPS: [&str; 6] = ["a", "x", "b", "e", "c", "d"];

/// A match: the event of each of [`STEPS`] by its place, counted from 1, 0 for none, how many the
/// trend took, and the place of the event that completes it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Match {
    took: [usize; 6],
    points: usize,
    by: usize,
}

impl Case {
    fn vpl(&self) -> String {
        let mut steps = vec![format!("{} as a", self.first)];
        steps.extend(self.closure.then(|| "all B as x".to_string()));
        let not = |filter: &Filter| format!("NOT {}", filter.text());
        steps.extend(self.absences.iter().map(not));
        let aliases = ["b", "e"].iter().zip(&self.anchor);
        let anchor: Vec<String> = aliases
            .map(|(alias, filter)| format!("{} as {alias}", filter.text()))
            .collect();
        steps.push(match &anchor[..] {
            [one] if self.each => format!("each {one}"),
            [one] => one.clone(),
            two => format!("({})", two.join(" or ")),
        });
        steps.extend(self.between.iter().map(not));
        steps.push(match self.key {
            None => "all C.increasing(v) as c".to_string(),
            Some(of) => format!("all C where v > c.v and g == {of}.g as c"),
        });
        steps.extend(self.then.iter().map(|then| format!("{} as d", then.text())));
        let mut out = format!("pattern P = {}", steps.join("\n    -> "));
        if let Some(within) = self.within {
            let _ = write!(out, "\n    within {within}ms");
        }
        if self.keyed {
            out.push_str("\n    partition by k");
        }
        out.push_str("\n\nstream S = P\n");
        out.push_str(if self.of_each {
            "    .each()\n"
        } else {
            "    .longest()\n"
        });
        if let Some(held_back) = self.watermark {
            let _ = writeln!(out, "    .watermark(out_of_order: {held_back}ms)");
        }
        let fields: Vec<String> = self
            .aliases()
            .iter()
            .map(|a| format!("{a}: {a}.n ?? 0"))
            .collect();
        let _ = writeln!(out, "    .emit({}, points: count(c))\n", fields.join(", "));
        out
    }

    fn aliases(&self) -> Vec<&'static str> {
        let has = |alias: &&str| match *alias {
            "x" => self.closure,
            "e" => self.anchor.len() > 1,
            "d" => self.then.is_some(),
            _ => true,
        };
        STEPS.iter().copied().filter(has).collect()
    }

    /// Every match, by the event that completes it. The base moves to any event that the anchor
    /// step takes when `asks` is false: what came before that event is not asked.
    fn play(&self, asks: bool) -> Vec<Match> {
        let mut found = Vec::new();
        for at in 0..self.events.len() {
            if self.events[at].ty == self.first {
                self.play_from(at, asks, &mut found);
            }
        }
        found
    }

    /// The matches of the run that the event at `start` opens.
    fn play_from(&self, start: usize, asks: bool, found: &mut Vec<Match>) {
        let events = &self.events;
        let first = &events[start];
        // Those that the run is offered: of its key, and inside its `within`.
        let offered: Vec<usize> = (start + 1..events.len())
            .filter(|&i| !self.keyed || events[i].fields["k"] == first.fields["k"])
            .filter(|&i| self.within.is_none_or(|w| events[i].ts <= first.ts + w))
            .collect();
        let mut run = Run {
            took: [start + 1, 0, 0, 0, 0, 0],
            latest: first.ts,
        };
        // Where the gap of the absences starts: at the step before them, or at the closure's first
        // event.
        let mut from = (!self.closure).then_some(start);
        let anchors = |i: usize| {
            let fits = |filter: &Filter| filter.fits(&events[i], first);
            self.anchor.iter().position(fits)
        };
        let forbidden = |i: usize| self.absences.iter().any(|not| not.fits(&events[i], first));
        // Whether nothing that is forbidden has come since `from`, up to the event at `to`.
        let clear = |from: usize, to: usize| {
            let mut gap = offered.iter().filter(|&&i| from < i && i < to);
            !gap.any(|&i| events[i].ts >= events[from].ts && forbidden(i))
        };
        for &i in &offered {
            if self.closure && events[i].ty == "B" && events[i].ts >= run.latest {
                from.get_or_insert(i);
                run.latest = events[i].ts;
                run.took[1] = i + 1;
                continue;
            }
            let Some(from) = from else {
                continue;
            };
            // Hidden from the step, it can lie in the gap.
            let which = anchors(i).filter(|_| events[i].ts >= run.latest);
            if which.is_none() && !clear(from, i + 1) {
                return;
            }
            let Some(which) = which else {
                continue;
            };
            let mut waiting = run.clone();
            waiting.anchored(&events[i], i, which);
            let base = |i: usize| (!asks || clear(from, i)).then(|| anchors(i)).flatten();
            self.play_trend(waiting, &offered, base, found);
            if !self.each || !clear(from, i + 1) {
                return;
            }
        }
    }

    /// The matches of a run that waits for the first point of its trend; `base` says which
    /// alternative of the anchor an event completes for it.
    fn play_trend(
        &self,
        mut run: Run,
        offered: &[usize],
        base: impl Fn(usize) -> Option<usize>,
        found: &mut Vec<Match>,
    ) {
        let events = &self.events;
        let first = &events[run.took[0] - 1];
        let mut last = run.took[2].max(run.took[3]) - 1;
        let since = last;
        let of_the_group = |i: usize, last: usize| match self.key {
            None => true,
            Some("a") => num(&events[i], "g") == num(first, "g"),
            Some(_) => num(&events[i], "g") == num(&events[last], "g"),
        };
        let rises = |i: usize, last: usize| {
            let (own, before) = (num(&events[i], "v"), num(&events[last], "v"));
            let above = own.is_some() && before.is_none_or(|before| own > Some(before));
            events[i].ty == "C" && above && of_the_group(i, last)
        };
        let mut points: Vec<usize> = Vec::new();
        let mut give = |run: &Run, points: &[usize], by: usize| {
            let whole = if self.of_each { 0 } else { points.len() - 1 };
            for (nth, point) in points.iter().enumerate().skip(whole) {
                let mut took = run.took;
                took[4] = point + 1;
                // One of `.each()` counts the events up to its own, and waits for the step after.
                let points = nth + 1;
                let at_once = self.of_each && self.then.is_none();
                let by = if at_once { *point } else { by };
                found.push(Match { took, points, by });
            }
        };
        for &i in offered.iter().filter(|&&i| i > since) {
            if events[i].ts < run.latest {
                continue;
            }
            if points.is_empty() {
                if rises(i, last) {
                    points.push(i);
                } else if (self.between.iter()).any(|not| not.fits(&events[i], first)) {
                    return;
                } else if let Some(which) = base(i).filter(|_| {
                    let says_something = events[i].ty != "C" || num(&events[i], "v").is_some();
                    !self.each && says_something && of_the_group(i, last)
                }) {
                    run.anchored(&events[i], i, which);
                    last = i;
                    continue;
                } else {
                    continue;
                }
            } else if self.then.is_some_and(|then| then.fits(&events[i], first)) {
                run.took[5] = i + 1;
                return give(&run, &points, i);
            } else if rises(i, last) {
                points.push(i);
            } else if self.then.is_none()
                && events[i].ty == "C"
                && num(&events[i], "v").is_some()
                && of_the_group(i, last)
            {
                return give(&run, &points, i);
            } else {
                continue;
            }
            last = i;
            run.latest = events[i].ts;
        }
        // The last events are past its `within`. Without one the trend goes on: it has given what
        // `.each()` gives, and `.longest()` nothing.
        if self.then.is_none() && !points.is_empty() && (self.of_each || self.within.is_some()) {
            give(&run, &points, events.len());
        }
    }

    fn shown(&self, found: &Match) -> String {
        let mut fields = BTreeMap::new();
        for alias in self.aliases() {
            let at = STEPS.iter().position(|step| *step == alias).unwrap();
            let taken = found.took[at].checked_sub(1);
            let number = taken.and_then(|at| num(&self.events[at], "n")).unwrap_or(0);
            fields.insert(alias.to_string(), Val::Int(number));
        }
        fields.insert("points".to_string(), Val::Int(found.points as i64));
        let stream = "S".to_string();
        Rec { stream, fields }.canon()
    }

    /// The forms that the case is of.
    fn forms(&self) -> Vec<&'static str> {
        let some = |test: &dyn Fn(&Filter) -> bool| self.absences.iter().any(test);
        let of_type = |ty: &'static str| move |not: &Filter| not.ty == ty;
        let anchors = |not: &Filter| self.anchor.iter().any(|step| step.ty == not.ty);
        let then = self.then.map_or("", |then| then.ty);
        [
            ("no absence before the anchor", self.absences.is_empty()),
            ("one absence", self.absences.len() == 1),
            ("two absences", self.absences.len() == 2),
            ("a type of its own is forbidden", some(&of_type("X"))),
            ("the type of the trend is", some(&of_type("C"))),
            ("the type of the anchor is", some(&anchors)),
            ("the type of the first step is", some(&of_type(self.first))),
            ("the type of the last step is", some(&of_type(then))),
            (
                "an absence without a filter",
                some(&|not| !not.low && !not.same),
            ),
            ("a filter on the event alone", some(&|not| not.low)),
            ("a filter that reads an earlier step", some(&|not| not.same)),
            (
                "a closure before the absences",
                self.closure && !self.absences.is_empty(),
            ),
            ("`or` for the anchor", self.anchor.len() > 1),
            ("`each` before the anchor", self.each),
            ("an absence before the trend", self.between.len() == 1),
            ("two absences before the trend", self.between.len() == 2),
            (
                "one type for the anchor and the trend",
                self.anchor.iter().any(|step| step.ty == "C"),
            ),
            (
                "one type for the first step and the anchor",
                self.anchor.iter().any(|step| step.ty == self.first),
            ),
            (".each()", self.of_each),
            (".longest()", !self.of_each),
            ("a step after the trend", self.then.is_some()),
            ("the trend ends the pattern", self.then.is_none()),
            ("a key of the partition", self.keyed),
            ("a key of the trend", self.key.is_some()),
            ("a within", self.within.is_some()),
            ("a lag", self.lagging && self.watermark.is_none()),
            (
                "a lag and a watermark",
                self.lagging && self.watermark.is_some(),
            ),
        ]
        .into_iter()
        .filter_map(|(form, is)| is.then_some(form))
        .collect()
    }
}

/// What a run took, until its trend.
#[derive(Clone, Debug)]
struct Run {
    took: [usize; 6],
    /// The time of the latest: an event stamped before it is hidden.
    latest: i64,
}

impl Run {
    /// It takes `event`, at the place `at`, at the alternative `which` of the anchor.
    fn anchored(&mut self, event: &Ev, at: usize, which: usize) {
        self.took[2] = 0;
        self.took[3] = 0;
        self.took[2 + which] = at + 1;
        self.latest = event.ts;
    }
}

fn gen(rng: &mut Rng) -> Case {
    let first = *rng.pick(&["A", "A", "A", "D", "C"]);
    let or = rng.chance(20);
    let filter = |rng: &mut Rng, ty: &'static str, some: u32| Filter {
        ty,
        low: rng.chance(some),
        same: rng.chance(some),
    };
    let anchor = if or {
        vec![filter(rng, "D", 15), filter(rng, "F", 15)]
    } else {
        let ty = *rng.pick(&["D", "D", "D", "C"]);
        vec![filter(rng, ty, 15)]
    };
    let closure = rng.chance(20);
    let count = *rng.pick(&[0, 1, 1, 1, 2]);
    let then = rng.chance(35).then(|| {
        let ty = *rng.pick(&["Z", "Z", "D"]);
        filter(rng, ty, 10)
    });
    let forbidden = |rng: &mut Rng| {
        let mut types = vec!["X", "X", "X", "C", "C", first, "Z"];
        types.extend(anchor.iter().map(|step| step.ty));
        let ty = *rng.pick(&types);
        filter(rng, ty, 35)
    };
    let absences: Vec<Filter> = (0..count).map(|_| forbidden(rng)).collect();
    let count = *rng.pick(&[0, 0, 0, 0, 0, 0, 0, 0, 1, 2]);
    let before_the_trend = |_| {
        let ty = *rng.pick(&["Y", "C", "D"]);
        filter(rng, ty, 40)
    };
    let between: Vec<Filter> = (0..count).map(before_the_trend).collect();
    let key = *rng.pick(&[None, None, Some("a"), Some("c"), Some("b")]);
    let mut case = Case {
        first,
        closure,
        absences,
        each: !or && !closure && rng.chance(10),
        between,
        key: key.filter(|of| !(or && *of == "b")),
        then,
        of_each: rng.chance(50),
        keyed: rng.chance(35),
        within: rng.chance(25).then(|| 500 + 1000 * rng.range(6, 25)),
        watermark: None,
        events: Vec::new(),
        lagging: false,
        restarts: [0, 0],
        anchor,
    };
    case.lagging = case.within.is_none() && rng.chance(20);
    draw_events(&mut case, rng);
    case
}

/// Events of the types that the case names, most of them where they can move its base.
fn draw_events(case: &mut Case, rng: &mut Rng) {
    let anchors: Vec<&'static str> = case.anchor.iter().map(|step| step.ty).collect();
    let mut noise: Vec<&'static str> = vec!["C", "X", case.first];
    noise.extend(&anchors);
    noise.extend(case.absences.iter().flat_map(|not| [not.ty, not.ty]));
    noise.extend(case.between.iter().map(|not| not.ty));
    // The pattern, walked once or twice: the step before, the anchor and what can come between two
    // of its events, the points of a trend, the step after it.
    let mut walk: Vec<(&'static str, i64)> = Vec::new();
    while walk.len() < 9 {
        walk.push((case.first, rng.range(0, 4)));
        let closed = if case.closure { rng.range(1, 2) } else { 0 };
        walk.extend((0..closed).map(|_| ("B", 0)));
        for _ in 0..rng.range(1, 3) {
            walk.push((*rng.pick(&anchors), rng.range(0, 4)));
            let between = rng.below(3);
            walk.extend((0..between).map(|_| (*rng.pick(&noise), rng.range(0, 3))));
        }
        for point in 0..rng.range(1, 3) {
            walk.push(("C", 4 + 2 * point + rng.range(0, 2)));
            if rng.chance(15) {
                walk.push((*rng.pick(&noise), rng.range(0, 6)));
            }
        }
        walk.extend(case.then.iter().map(|then| (then.ty, rng.range(0, 3))));
    }
    let mut ts = T0;
    let mut events = Vec::new();
    let several = case.key.is_some() || rng.chance(40);
    for (ty, v) in walk {
        ts += *rng.pick(&[0, 1000, 1000, 2000, 3000]);
        let mut fields = BTreeMap::from([
            ("v".to_string(), Val::Int(v)),
            (
                "g".to_string(),
                Val::Int(i64::from(several && rng.chance(20))),
            ),
            (
                "k".to_string(),
                Val::Int(i64::from(case.keyed && rng.chance(20))),
            ),
        ]);
        if ty == "C" && rng.chance(4) {
            fields.remove("v");
        }
        let ty = ty.to_string();
        events.push(Ev { ty, ts, fields });
    }
    // The end of every trend, in each group.
    for (k, g) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
        let ends = [("v", -1000), ("g", g), ("k", k)];
        let fields = ends.map(|(name, n)| (name.to_string(), Val::Int(n)));
        events.push(Ev {
            ty: "C".to_string(),
            ts: ts + 200_000,
            fields: BTreeMap::from(fields),
        });
    }
    if case.lagging {
        // Each source comes late by as much as another time, in its own order or, where a
        // watermark covers it, behind it.
        let types: BTreeSet<String> = events.iter().map(|ev| ev.ty.clone()).collect();
        let lag = |ty: String| (ty, *rng.pick(&[0, 0, 2500, 6500]));
        let lags: BTreeMap<String, i64> = types.into_iter().map(lag).collect();
        case.watermark = rng.chance(50).then_some(10_000);
        let jitter = if case.watermark.is_some() { 4 } else { 0 };
        let mut read: Vec<(i64, Ev)> = events
            .into_iter()
            .map(|ev| (ev.ts + lags[&ev.ty] + 2100 * rng.range(0, jitter), ev))
            .collect();
        read.sort_by_key(|(at, _)| *at);
        events = read.into_iter().map(|(_, ev)| ev).collect();
    }
    for (n, event) in events.iter_mut().enumerate() {
        event.fields.insert("n".to_string(), Val::Int(n as i64 + 1));
    }
    case.restarts = [(); 2].map(|()| rng.below(events.len()));
    case.events = events;
}

/// `None` when the engine gives the matches of the rule, played whole and restarted twice.
fn differs(case: &Case) -> Option<String> {
    let ordered = !case.lagging && case.within.is_none();
    let calls = if ordered { case.events.len() + 1 } else { 1 };
    let mut want: Vec<Vec<String>> = vec![Vec::new(); calls];
    for found in case.play(true) {
        want[if ordered { found.by } else { 0 }].push(case.shown(&found));
    }
    for of in &mut want {
        of.sort();
    }
    let has_no_value = |event: &Ev| !event.fields.contains_key("v");
    let mut out = String::new();
    for feeding in [Feeding::OneByOne, Feeding::RestoreAfter(case.restarts)] {
        let got = match engine::run(&case.vpl(), &case.events, feeding) {
            Ok(got) => got,
            Err(e) => return Some(format!("the run failed: {e}")),
        };
        if got.losses != 0 && !case.lagging && !case.events.iter().any(has_no_value) {
            let _ = writeln!(out, "{feeding:?}: {} losses", got.losses);
        }
        let mut given: Vec<Vec<String>> = vec![Vec::new(); calls];
        for (call, recs) in got.trace.iter().enumerate() {
            given[if ordered { call } else { 0 }].extend(recs.iter().map(Rec::canon));
        }
        for of in &mut given {
            of.sort();
        }
        for (call, (want, given)) in want.iter().zip(&given).enumerate() {
            if want != given {
                let _ = writeln!(
                    out,
                    "{feeding:?}, call {}:\n  the rule: {want:?}\n  the engine: {given:?}",
                    call + 1
                );
            }
        }
    }
    (!out.is_empty()).then_some(out)
}

/// Patterns with an absence or two before the step that a trend starts from, or none, read in time
/// order or not, whole and restarted twice.
#[test]
fn the_base_of_a_trend_moves_where_nothing_forbidden_has_come() {
    let total = crate::cases();
    let first = std::env::var("VARPULIS_SILENT_SEED").map_or(71_500, |_| crate::first_seed(0));
    let mut wrong = Vec::new();
    // Of each form, its cases, those with a match, those where an absence holds a base where it is,
    // and those that differ.
    let mut by: BTreeMap<&str, [u64; 4]> = BTreeMap::new();
    let (mut matched, mut differ) = (0u64, Vec::new());
    for seed in first..first + total {
        let case = gen(&mut Rng::new(seed));
        let rule = case.play(true);
        let decides = case.play(false) != rule;
        let gives = !rule.is_empty();
        matched += u64::from(gives);
        let why = differs(&case);
        differ.extend(why.is_some().then_some(seed));
        for form in case.forms() {
            let of = by.entry(form).or_default();
            of[0] += 1;
            of[1] += u64::from(gives);
            of[2] += u64::from(decides);
            of[3] += u64::from(why.is_some());
        }
        if let Some(why) = why.filter(|_| wrong.len() < 3) {
            let with = |events: &[Ev]| Case {
                events: events.to_vec(),
                ..case.clone()
            };
            let small = with(&reduce(&case.events, |evs| differs(&with(evs)).is_some()));
            let why = differs(&small).unwrap_or(why);
            let (vpl, events) = (small.vpl(), evt_text(&small.events));
            let restarts = small.restarts;
            wrong.push(format!(
                "--- seed {seed} ---\n{vpl}{events}{why}\n{restarts:?}"
            ));
        }
    }
    let count = differ.len();
    println!("{total} cases from seed {first}, {matched} with a match, {count} differ");
    println!("{:?}", &differ[..count.min(60)]);
    for (form, [cases, gives, decides, differ]) in &by {
        println!(
            "{form}: {cases} cases, {gives} match, the rule decides in {decides}, {differ} differ"
        );
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        matched * 2 >= total,
        "the generator has drifted: {matched} of {total} match"
    );
}

/// The events that `text` names, each numbered in `n` by its place, from 1: `B=0g1k2@4.5` is of
/// type `B`, with 0 in `v`, 1 in `g` and 2 in `k`, stamped 4.5 s after the start. Without a time
/// it comes a second after the one before; without a value it has 0 in `g` and `k`, and no `v`. The
/// time of `B?` cannot be read.
fn events(text: &str) -> Vec<Ev> {
    let mut ts = T0;
    let mut events = Vec::new();
    for (place, word) in text.split_whitespace().enumerate() {
        let (what, at) = word.split_once('@').unwrap_or((word, ""));
        ts = match at.parse::<f64>() {
            Ok(seconds) => T0 + (seconds * 1000.0) as i64,
            Err(_) => ts + 1000,
        };
        let int = |n: &str| Val::Int(n.parse().unwrap_or_else(|_| panic!("{word}")));
        let mut fields = BTreeMap::from([("n".to_string(), Val::Int(place as i64 + 1))]);
        let (ty, rest) = what.split_at(1);
        let mut rest = rest.trim_end_matches('?');
        if what.ends_with('?') {
            fields.insert("@time_unreadable".to_string(), Val::Bool(true));
        }
        for (name, mark) in [("k", 'k'), ("g", 'g'), ("v", '=')] {
            let (before, value) = rest.split_once(mark).unwrap_or((rest, ""));
            if !(value.is_empty() && name == "v") {
                let value = if value.is_empty() { "0" } else { value };
                fields.insert(name.to_string(), int(value));
            }
            rest = before;
        }
        assert!(rest.is_empty(), "{word}");
        let ty = ty.to_string();
        events.push(Ev { ty, ts, fields });
    }
    events
}

/// What `S`, the matches of `steps`, gives for the events of `text`, each match as the numbers
/// of the events that `aliases` hold, and what the program let go of: one event at a time,
/// restarted from a snapshot after each, and in batches.
fn given(steps: &str, aliases: &str, operations: &str, text: &str) -> (Vec<String>, u64) {
    let fields: Vec<String> = (aliases.chars().map(|a| format!("{a}: {a}.n ?? 0"))).collect();
    let fields = fields.join(", ");
    let vpl = format!("pattern P = {steps}\n\nstream S = P.each(){operations}.emit({fields})\n");
    let events = events(text);
    let play = |feeding| {
        let got = engine::run(&vpl, &events, feeding).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
        let shown = |rec: &Rec| {
            let taken = rec.fields.iter().filter_map(|(alias, n)| match n {
                Val::Int(n) if *n > 0 => Some(format!("{alias}{n}")),
                _ => None,
            });
            taken.collect::<Vec<_>>().join(" ")
        };
        let matches: Vec<String> = got.trace.iter().flatten().map(shown).collect();
        (matches, got.losses)
    };
    let first = play(Feeding::OneByOne);
    let whole = Feeding::Batches(events.len());
    for feeding in [Feeding::RestoreEachEvent, Feeding::Batches(2), whole] {
        assert_eq!(play(feeding), first, "{feeding:?}\n{vpl}{text}");
    }
    first
}

/// The matches of one pattern: its steps, the aliases that are given, the operations of its
/// stream, and what it gives for some events.
type Row = (
    &'static str,
    &'static str,
    &'static str,
    &'static [(&'static str, &'static [&'static str])],
);

/// The rule, a row for each thing that it says.
const RULE: &[Row] = &[
    (
        "A as a -> NOT X -> B as b -> all C.increasing(v) as c",
        "abc",
        "",
        &[
            ("A B=0 B=0 C=3", &["a1 b3 c4"]),
            // From the X on, the B before it is the base, and the match goes on.
            ("A B=0 X B=0 C=3", &["a1 b2 c5"]),
            ("A B=0 B=1 X B=2 C=3 C=4", &["a1 b3 c6", "a1 b3 c7"]),
            // Each match has its own.
            ("A B=0 X C=3 A B=0 B=0 C=3", &["a1 b2 c4", "a5 b7 c8"]),
        ],
    ),
    (
        "A as a -> NOT X -> NOT Y -> B as b -> all C.increasing(v) as c",
        "abc",
        "",
        &[
            ("A B=0 X B=0 C=3", &["a1 b2 c5"]),
            ("A B=0 Y B=0 C=3", &["a1 b2 c5"]),
        ],
    ),
    // An event that takes the step is not inside the gap that it closes, the first one too.
    (
        "A as a -> NOT B where v < 3 -> B as b -> all C.increasing(v) as c",
        "abc",
        "",
        &[
            ("A B=5 B=1 B=4 C=9", &["a1 b3 c5"]),
            ("A B=1 B=5 C=9", &["a1 b2 c4"]),
        ],
    ),
    // What the trend does not take as its first point is in the gap of the next base: a value
    // that does not rise, or of another group.
    (
        "A as a -> NOT C -> B as b -> all C.increasing(v) as c",
        "abc",
        "",
        &[("A B=5 C=4 B=0 C=6", &["a1 b2 c5"])],
    ),
    (
        "A as a -> NOT C -> B as b -> all C where v > c.v and g == b.g as c",
        "abc",
        "",
        &[
            ("A B=0 C=9g1 B=0 C=3", &["a1 b2 c5"]),
            ("A A B=0 C=9g1 B=0 C=3", &["a1 b3 c6", "a2 b3 c6"]),
        ],
    ),
    // The filter reads the steps before it, and the match has its own key.
    (
        "A as a -> NOT X where g == a.g -> B as b -> all C.increasing(v) as c",
        "abc",
        "",
        &[
            ("A B=0 Xg1 B=0 C=3", &["a1 b4 c5"]),
            ("A B=0 X B=0 C=3", &["a1 b2 c5"]),
        ],
    ),
    (
        "A as a -> NOT X -> B as b -> all C.increasing(v) as c partition by k",
        "abc",
        "",
        &[
            ("A B=0 Xk1 B=0 C=3", &["a1 b4 c5"]),
            ("A B=0 X B=0 C=3", &["a1 b2 c5"]),
        ],
    ),
    // An absence between the anchor and the trend ends the match, as it does without the other.
    (
        "A as a -> NOT X -> B as b -> NOT Y -> all C.increasing(v) as c",
        "abc",
        "",
        &[
            ("A B=0 B=0 C=3", &["a1 b3 c4"]),
            ("A B=0 X B=0 C=3", &["a1 b2 c5"]),
            ("A B=0 Y B=0 C=3", &[]),
        ],
    ),
    // No base moves past an anchor step of several events, after `each`, nor after `strict`.
    (
        "A as a -> NOT X -> (B as b and D as d) -> all C.increasing(v) as c",
        "abdc",
        "",
        &[("A B=0 D=0 X B=0 D=0 C=3", &["a1 b2 c7 d3"])],
    ),
    (
        "A as a -> NOT X -> each B as b -> all C.increasing(v) as c",
        "abc",
        "",
        &[("A B=0 B=1 X B=2 C=3", &["a1 b2 c6", "a1 b3 c6"])],
    ),
    (
        "A as a -> NOT X -> strict B as b -> all C.increasing(v) as c",
        "abc",
        "",
        &[("A B=0 X B=0 C=3", &["a1 b2 c5"])],
    ),
];

/// The forms that are not drawn, or rarely.
const FORMS: &[Row] = &[
    // An event that no match takes can open one, and the first goes on beside it.
    (
        "A as a -> NOT X -> A as b -> all C.increasing(v) as c",
        "abc",
        ".stnm()",
        &[
            ("A=0 A=0 A=0 A=0 C=3", &["a1 b4 c5"]),
            (
                "A=0 A=0 X A=0 C=3 A=3 C=4",
                &["a1 b2 c5", "a1 b2 c7", "a4 b6 c7"],
            ),
        ],
    ),
    // Two steps in any order, or a trend, before the absence.
    (
        "(A as a and D as d) -> NOT X -> B as b -> all C.increasing(v) as c",
        "adbc",
        "",
        &[("A D B=0 X B=0 C=3", &["a1 b3 c6 d2"])],
    ),
    (
        "all D.increasing(v) as d -> NOT X -> B as b -> all C.increasing(v) as c",
        "dbc",
        "",
        &[
            ("D=0 D=1 B=0 B=0 C=3", &["b4 c5 d2"]),
            ("D=0 D=1 B=0 X B=0 C=3", &["b3 c6 d2"]),
        ],
    ),
    // Two trends: what holds the base of one says nothing of the other.
    (
        "A as a -> NOT X -> B as b -> all C.increasing(v) as c -> D as d \
         -> all E.increasing(v) as e",
        "abcde",
        "",
        &[("A B=0 X B=0 C=3 D=0 D=1 E=3", &["a1 b2 c5 d7 e8"])],
    ),
    (
        "A as a -> B as b -> all C.increasing(v) as c -> NOT X -> D as d \
         -> all E.increasing(v) as e",
        "abcde",
        "",
        &[("A B=0 X B=0 C=3 D=0 X D=1 E=3", &["a1 b4 c5 d6 e9"])],
    ),
    // One alias for two steps: the filter reads the first.
    (
        "A as a -> NOT X where g == a.g -> B as a -> all C.increasing(v) as c",
        "ac",
        "",
        &[
            ("A B=0g1 X B=0g1 C=3", &["a2 c5"]),
            ("A B=0g1 Xg1 B=0g1 C=3", &["a4 c5"]),
        ],
    ),
    (
        "A as a -> NOT X where g == a.g -> (B as a or D as d) -> all C.increasing(v) as c",
        "adc",
        "",
        &[
            ("A B=0g1 D=0g1 X B=0g1 C=3", &["a1 c6 d3"]),
            ("A B=0g1 D=0g1 Xg1 B=0g1 C=3", &["a5 c6"]),
        ],
    ),
    // A filter that reads the closure before, its last event, and one on its own type.
    (
        "A as a -> all D as d -> NOT X where v > d.v -> B as b -> all C.increasing(v) as c",
        "adbc",
        "",
        &[
            ("A D=1 D=5 B=0 X=3 B=0 C=3", &["a1 b6 c7 d3"]),
            ("A D=1 D=5 B=0 X=7 B=0 C=3", &["a1 b4 c7 d3"]),
        ],
    ),
    (
        "A as a -> all D as d -> NOT D where v < 3 -> B as b -> all C.increasing(v) as c",
        "adbc",
        "",
        &[
            ("A D=1 B=0 D=5 B=0 C=3", &["a1 b5 c6 d2"]),
            ("A D=1 B=0 D=1 B=0 C=3", &["a1 b3 c6 d2"]),
        ],
    ),
    // Several matches wait, and the event is of another group than their trends.
    (
        "A as a -> NOT X -> B as b -> all C where v > c.v and g == b.g as c",
        "abc",
        "",
        &[("A A B=0 Xg1 B=0 C=3", &["a1 b3 c6", "a2 b3 c6"])],
    ),
    (
        "A as a -> NOT X -> B as b -> NOT Y -> all C where v > c.v and g == b.g as c \
         partition by k",
        "abc",
        "",
        &[("A A B=0 Xg1 B=0 C=3", &["a1 b3 c6", "a2 b3 c6"])],
    ),
    // Read after the base, an event is in the gap of the next one by its time: from the step
    // before the absence on, the first event of a closure.
    (
        "A as a -> NOT X -> B as b -> all C.increasing(v) as c",
        "abc",
        ".watermark(out_of_order: 5s)",
        &[
            ("A@2 B=0@5 X@3 B=0@6 C=3@7", &["a1 b2 c5"]),
            ("A@2 B=0@5 X@2 B=0@6 C=3@7", &["a1 b2 c5"]),
            ("A@2 B=0@5 X@1 B=0@6 C=3@7", &["a1 b4 c5"]),
            ("A@2 B=0@5 X@3 X@1 B=0@6 C=3@7", &["a1 b2 c6"]),
            // It is judged as it is read, before a base of an earlier time too.
            ("A@2 B=0@5 X@7 B=0@6 C=3@8", &["a1 b2 c5"]),
        ],
    ),
    (
        "A as a -> NOT X -> B as b -> NOT Y -> all C.increasing(v) as c",
        "abc",
        ".watermark(out_of_order: 5s)",
        &[
            ("A@2 B=0@5 X@3 B=0@6 C=3@7", &["a1 b2 c5"]),
            ("A@2 B=0@5 X@1 B=0@6 C=3@7", &["a1 b4 c5"]),
            ("A@2 B=0@5 Y@3 B=0@6 C=3@7", &["a1 b4 c5"]),
        ],
    ),
    (
        "A as a -> all D as d -> NOT X -> B as b -> NOT Y -> all C.increasing(v) as c",
        "adbc",
        ".watermark(out_of_order: 5s)",
        &[
            ("A@1 D@2 D@4 B=0@5 X@3 B=0@6 C=3@7", &["a1 b4 c7 d3"]),
            ("A@1 D@2 D@4 B=0@5 X@1.5 B=0@6 C=3@7", &["a1 b6 c7 d3"]),
        ],
    ),
    (
        "(A as a and D as d) -> NOT X -> B as b -> NOT Y -> all C.increasing(v) as c",
        "adbc",
        ".watermark(out_of_order: 5s)",
        &[
            ("A@3 D@2 B=0@5 X@3.5 B=0@6 C=3@7", &["a1 b3 c6 d2"]),
            ("A@3 D@2 B=0@5 X@2.5 B=0@6 C=3@7", &["a1 b5 c6 d2"]),
        ],
    ),
    // At the end of the `within` an event is in it, and past it in no gap.
    (
        "A as a -> NOT X -> B as b -> all C.increasing(v) as c within 10s",
        "abc",
        ".watermark(out_of_order: 5s)",
        &[
            ("A@0 B=0@1 X@10 B=0@10 C=3@10", &["a1 b2 c5"]),
            ("A@0 B=0@1 X@11 B=0@10 C=3@10", &["a1 b4 c5"]),
        ],
    ),
];

/// Patterns that give the same whatever the number of absences between the anchor and the trend,
/// written `..`: a run waits there with its base, which moves. `!` is an event that one of them
/// forbids, whichever it is.
const WAITS: &[Row] = &[
    // The anchor is the first step: the match that opens takes the place of the one that waits.
    (
        "B as b -> .. all C.increasing(v) as c",
        "bc",
        "",
        &[
            ("B=0 B=0 C=3 C=4", &["b2 c3", "b2 c4"]),
            ("B=0 ! B=0 C=3", &["b3 c4"]),
            ("B=0 B=0 ! C=3", &[]),
            // Once the trend has its first point, nothing is forbidden.
            ("B=0 B=0 C=3 ! C=4", &["b2 c3", "b2 c5"]),
        ],
    ),
    (
        "(B as b or D as d) -> .. all C.increasing(v) as c",
        "bdc",
        "",
        &[("B=0 D=0 C=3", &["c3 d2"]), ("D=0 ! B=0 C=3", &["b3 c4"])],
    ),
    (
        "(B as b and D as d) -> .. all C.increasing(v) as c",
        "bdc",
        "",
        &[
            ("B=0 D=0 B=1 D=1 C=3", &["b3 c5 d4"]),
            ("B=0 D=0 ! C=3", &[]),
        ],
    ),
    // One base in each group.
    (
        "B as b -> .. all C where v > c.v and g == b.g as c",
        "bc",
        "",
        &[("B=0 B=0g1 B=1 C=3 C=3g1", &["b3 c4", "b2 c5"])],
    ),
    // The anchor comes after a step: it moves in place, and the match ends with its wait.
    (
        "A as a -> B as b -> .. all C.increasing(v) as c -> D as d",
        "abcd",
        "",
        &[
            ("A B=0 B=0 C=3 D", &["a1 b3 c4 d5"]),
            ("A B=0 ! B=0 C=3 D", &[]),
            ("A B=0 B=0 ! C=3 D", &[]),
            ("A B=0 B=0 C=3 ! D", &["a1 b3 c4 d6"]),
        ],
    ),
    (
        "A as a -> (B as b or D as d) -> .. all C.increasing(v) as c",
        "abdc",
        "",
        &[("A B=0 D=0 C=3", &["a1 c4 d3"]), ("A D=0 B=0 ! C=3", &[])],
    ),
    // It stays where it is with several events in the anchor, after `each` and after `strict`.
    (
        "A as a -> (B as b and D as d) -> .. all C.increasing(v) as c",
        "abdc",
        "",
        &[("A B=0 D=0 B=1 D=1 C=3", &["a1 b2 c6 d3"])],
    ),
    (
        "A as a -> each B as b -> .. all C.increasing(v) as c",
        "abc",
        "",
        &[
            ("A B=0 B=0 C=3", &["a1 b2 c4", "a1 b3 c4"]),
            ("A B=0 ! B=0 C=3", &["a1 b4 c5"]),
        ],
    ),
    (
        "A as a -> strict B as b -> .. all C.increasing(v) as c",
        "abc",
        "",
        &[("A B=0 B=0 C=3", &["a1 b2 c4"])],
    ),
    // After an absence too, which can hold the base.
    (
        "A as a -> NOT E -> B as b -> .. all C.increasing(v) as c",
        "abc",
        "",
        &[
            ("A B=0 B=0 C=3", &["a1 b3 c4"]),
            ("A B=0 E B=0 C=3", &["a1 b2 c5"]),
            ("A B=0 E B=0 ! C=3", &[]),
        ],
    ),
    // Each is watched from the base on.
    (
        "A as a -> B as b -> .. all C.increasing(v) as c",
        "abc",
        ".watermark(out_of_order: 5s)",
        &[
            ("A@2 B=0@5 !@4 B=0@6 C=3@7", &["a1 b4 c5"]),
            ("A@2 B=0@5 !@5 B=0@6 C=3@7", &[]),
        ],
    ),
];

/// What is wrong in what `steps` gives for the events of `text`: other matches than those
/// `expected`, or something that the program let go of.
fn not_as_expected(
    steps: &str,
    aliases: &str,
    operations: &str,
    text: &str,
    expected: &[&str],
) -> String {
    let (matches, losses) = given(steps, aliases, operations, text);
    if matches == *expected && losses == 0 {
        return String::new();
    }
    format!("{steps} {operations}\n  {text}\n  {matches:?}, {losses} lost: not {expected:?}\n")
}

/// What the rule says, and the forms that are not drawn, by hand.
#[test]
fn the_base_of_a_trend_past_an_absence_by_hand() {
    let mut wrong = String::new();
    for (steps, aliases, operations, played) in RULE.iter().chain(FORMS) {
        for (text, expected) in *played {
            wrong += &not_as_expected(steps, aliases, operations, text, expected);
        }
    }
    assert!(wrong.is_empty(), "{wrong}");
}

/// The base moves in front of any number of absences, and each of them, wherever it is, reads the
/// base that the match holds.
#[test]
fn the_base_moves_before_any_number_of_absences() {
    let mut wrong = String::new();
    for forbidden in ["", "Y", "YZ", "ZY", "XYZ"] {
        let absences: Vec<String> = (forbidden.chars())
            .map(|ty| format!("NOT {ty} -> "))
            .collect();
        for (steps, aliases, operations, played) in WAITS {
            let steps = steps.replace(".. ", &absences.concat());
            for (text, expected) in *played {
                let types = if text.contains('!') { forbidden } else { "-" };
                for ty in types.chars() {
                    let text = text.replace('!', &ty.to_string());
                    wrong += &not_as_expected(&steps, aliases, operations, &text, expected);
                }
            }
        }
    }
    let above = "NOT Y where v > b.v";
    for absences in [
        above.to_string(),
        format!("{above} -> NOT Z"),
        format!("NOT Z -> {above}"),
    ] {
        let steps = format!("A as a -> B as b -> {absences} -> all C.increasing(v) as c");
        wrong += &not_as_expected(&steps, "abc", "", "A B=5 B=1 Y=3 C=9", &[]);
        wrong += &not_as_expected(&steps, "abc", "", "A B=1 B=5 Y=3 C=9", &["a1 b3 c5"]);
    }
    assert!(wrong.is_empty(), "{wrong}");
}

/// The gap has no first time after a step whose event has none: what is read from there on is
/// inside.
#[test]
fn a_gap_after_an_event_without_a_time_has_what_is_read() {
    let steps = "A as a -> NOT X -> B as b -> all C.increasing(v) as c";
    for (text, expected) in [
        ("A? B=0@5 X@3 B=0@6 C=3@7", "a1 b2 c5"),
        ("A? B=0@5 B=0@6 C=3@7", "a1 b3 c4"),
    ] {
        let (matches, _) = given(steps, "abc", ".watermark(out_of_order: 5s)", text);
        assert_eq!(matches, [expected], "{text}");
    }
}

/// An event without the value that a filter reads counts once, before the base and after it,
/// whatever the number of matches that wait.
#[test]
fn a_value_that_a_filter_lacks_counts_once_an_event() {
    // One that says nothing of the trend, as it lacks its value, is one that the absence forbids.
    let steps = "A as a -> NOT C -> B as b -> all C.increasing(v) as c";
    assert_eq!(
        given(steps, "abc", "", "A B=5 C B=0 C=6"),
        (vec!["a1 b2 c5".to_string()], 1)
    );
    for filter in ["v < 3", "v < a.v", "v < a.v and v < 3"] {
        let steps = format!("A as a -> NOT X where {filter} -> B as b -> all C.increasing(v) as c");
        for (text, matches) in [
            ("A=9 A=9 B=0 X B=0 C=3", ["a1 b5 c6", "a2 b5 c6"]),
            ("A=9 A=9 X B=0 B=0 C=3", ["a1 b5 c6", "a2 b5 c6"]),
        ] {
            assert_eq!(
                given(&steps, "abc", "", text),
                (matches.map(str::to_string).to_vec(), 1),
                "{filter}, {text}"
            );
        }
    }
}
