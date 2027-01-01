//! `until C` after a closure, `A -> all B until C -> D`, against its law.
//!
//! The law: a run's closure takes no B from the first C on that comes past the step before it. So
//! a program gives, for each A, what the same program without the word gives on the events
//! without the other As, and without the Bs that come after the first C past that A. Both sides
//! are the engine: one reads the word, and the other never sees it.
//!
//! What goes with it:
//!
//! - An event that is a C is no B of that closure, where its type is that of the closure too.
//! - A C before the first B ends the run: no B can come any more. A condition of C that reads
//!   the closure's own event, `until C where x > b.x`, is not asked before there is one; then it
//!   reads the last that the closure took.
//! - "Past the step before": where that step is a closure, past its first event. Where it has an
//!   end of its own, past the event that ended it: its own end, the first event that the next
//!   closure takes, or under `all strict` the first that it does not take itself.
//! - Where the closure comes first, each of its events opens a run, and those between two Cs have
//!   the same end.
//! - At the end of the pattern `.longest()` and `.subsets()` give their match at the C, or when
//!   the `within` passes. Without the word, it comes when the `within` passes.
//!
//! The word has the pattern read one type more, and that says something by itself: of what the
//! very next event is, for a `strict`, and of when a `within` has passed. So the program without
//! the word names that type in a `.not()` that fits nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::differential::{evt_text, reduce};
use crate::model::{Ev, Val, T0};
use crate::rng::Rng;

mod draw;
mod law;

use law::{given, lines, Given, Law, Span};

/// What a `where` asks of an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Asks {
    Nothing,
    /// `x > 1`
    Above(i64),
    /// The same, said by the stream that the step names.
    Stream(i64),
    /// `x >= a.x`
    From(&'static str),
    /// `x > b.x`
    Over(&'static str),
    /// `w == a.w`
    Same(&'static str),
}

/// What a closure takes, or what ends it.
#[derive(Clone, Copy, Debug)]
struct Filter {
    ty: &'static str,
    asks: Asks,
}

/// `strict all strict B as b until C`.
#[derive(Clone, Debug)]
struct All {
    /// `strict` before `all`, and after it.
    words: [bool; 2],
    takes: Filter,
    /// What the program with another condition asks of its events.
    other: Asks,
    alias: &'static str,
    until: Option<Filter>,
}

#[derive(Clone, Debug)]
enum Piece {
    Steps(String),
    /// `NOT X`, an absence.
    Not(String),
    All(All),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Emission {
    Each,
    Longest,
    Subsets,
}

#[derive(Clone, Debug)]
struct Case {
    pieces: Vec<Piece>,
    emission: Emission,
    stnm: bool,
    latest: bool,
    keyed: bool,
    /// Written in the stream, and not as a pattern with a name.
    inline: bool,
    within: Option<i64>,
    /// `.not(N)`.
    not: Option<String>,
    /// The first step and the closures ask for a mark, which an event taken out of their reach
    /// loses. Without it, that event is of a type that no step reads.
    marked: bool,
    events: Vec<Ev>,
    /// The events after which the program restarts, by their number.
    restarts: [i64; 2],
    way: Way,
}

/// How the log is played, beside one event at a time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    InBatches,
    /// The program restarts twice from its snapshot.
    Restarted,
    /// Between the two, another program goes on from it, where the closures have another
    /// condition.
    InAnother,
}

impl Filter {
    /// The step, `mark` what it asks beside.
    fn text(&self, mark: Option<String>) -> String {
        let ty = self.ty;
        let asks = match self.asks {
            Asks::Nothing | Asks::Stream(_) => None,
            Asks::Above(n) => Some(format!("x > {n}")),
            Asks::From(alias) => Some(format!("x >= {alias}.x")),
            Asks::Over(alias) => Some(format!("x > {alias}.x")),
            Asks::Same(alias) => Some(format!("w == {alias}.w")),
        };
        let over = match self.asks {
            Asks::Stream(n) => format!("Over{n}"),
            _ => String::new(),
        };
        let asks: Vec<String> = mark.into_iter().chain(asks).collect();
        match asks.len() {
            0 => format!("{ty}{over}"),
            _ => format!("{ty}{over} where {}", asks.join(" and ")),
        }
    }
}

/// The types that `text` names: a capital alone, or before `Over`.
fn types(text: &str) -> Vec<String> {
    let words = text.split(|c: char| !c.is_ascii_alphanumeric());
    words
        .filter(|word| {
            word.starts_with(|c: char| c.is_ascii_uppercase())
                && (word.len() == 1 || word[1..].starts_with("Over"))
        })
        .map(|word| word[..1].to_string())
        .collect()
}

impl Piece {
    /// What it writes; `other` for the program with another condition, and `word` for that with
    /// the word. `i` is its place.
    fn text(&self, i: usize, case: &Case, other: bool, word: bool) -> String {
        match self {
            Self::Steps(text) => text.clone(),
            Self::Not(text) => format!("NOT {text}"),
            Self::All(all) => {
                let strict = |said| if said { "strict " } else { "" };
                let asks = if other { all.other } else { all.takes.asks };
                let takes = Filter { asks, ..all.takes };
                let takes = takes.text(case.marked.then(|| format!("q{i} == 1")));
                let until = match &all.until {
                    Some(end) if word => format!(" until {}", end.text(None)),
                    _ => String::new(),
                };
                let (first, next, alias) = (strict(all.words[0]), strict(all.words[1]), all.alias);
                format!("{first}all {next}{takes} as {alias}{until}")
            }
        }
    }
}

impl Case {
    fn closures(&self) -> impl Iterator<Item = (usize, &All)> {
        let pieces = self.pieces.iter().enumerate();
        pieces.filter_map(|(i, piece)| match piece {
            Piece::All(all) => Some((i, all)),
            _ => None,
        })
    }

    /// The closure that opens the pattern.
    fn first(&self) -> Option<&All> {
        match &self.pieces[0] {
            Piece::All(all) => Some(all),
            _ => None,
        }
    }

    /// The closure that ends the pattern.
    fn last(&self) -> Option<&All> {
        match self.pieces.last() {
            Some(Piece::All(all)) => Some(all),
            _ => None,
        }
    }

    /// The closure that ends the pattern gives one match, as it ends.
    fn gives_at_its_end(&self) -> bool {
        self.last().is_some() && self.emission != Emission::Each
    }

    /// Time completes its matches.
    fn at_the_deadline(&self) -> bool {
        self.gives_at_its_end() || matches!(self.pieces.last(), Some(Piece::Not(_)))
    }

    /// The pattern up to the piece `to`, `NOT` at its end left out.
    fn steps(&self, to: usize, other: bool, word: bool) -> String {
        let text = |(i, piece): (usize, &Piece)| piece.text(i, self, other, word);
        let steps: Vec<String> = self.pieces[..to].iter().enumerate().map(text).collect();
        steps.join("\n    -> ")
    }

    /// The program, as far as the piece `to`.
    fn vpl(&self, to: usize, other: bool, word: bool) -> String {
        let whole = to == self.pieces.len();
        let steps = self.steps(to, other, word);
        let mut out = String::new();
        let mut streams = BTreeSet::new();
        let whole_text = self.steps(to, false, word) + "\n" + &steps;
        for name in whole_text.split(|c: char| !c.is_ascii_alphanumeric()) {
            if let Some((ty, n)) = name.split_once("Over") {
                streams.insert(format!("stream {name} = {ty}.where(x > {n})\n"));
            }
        }
        out.extend(streams);
        // Without the word, a closure at the end of the pattern needs a `within`.
        let within = self.within.unwrap_or(HOUR);
        let open = matches!(self.pieces[to - 1], Piece::All(_));
        let bounded = self.within.is_some() || !word && open;
        if self.inline && whole {
            let _ = writeln!(out, "stream S = {steps}");
            if bounded {
                let _ = writeln!(out, "    .within({within}ms)");
            }
            out.push_str(if self.keyed {
                "    .partition_by(k)\n"
            } else {
                ""
            });
        } else {
            let _ = write!(out, "pattern P = {steps}");
            if bounded {
                let _ = write!(out, "\n    within {within}ms");
            }
            out.push_str(if self.keyed {
                "\n    partition by k"
            } else {
                ""
            });
            out.push_str("\n\nstream S = P\n");
        }
        for (said, written) in [
            (".stnm()", self.stnm),
            (".longest()", whole && self.emission == Emission::Longest),
            (".subsets()", whole && self.emission == Emission::Subsets),
            (".latest()", whole && self.latest),
        ] {
            if written {
                let _ = writeln!(out, "    {said}");
            }
        }
        if whole {
            // What the word reads, the program without it reads too.
            let ends = self.closures().filter_map(|(_, all)| all.until);
            let named: BTreeSet<&str> = ends.filter(|_| !word).map(|end| end.ty).collect();
            let none = named.into_iter().map(|ty| format!("{ty} where x > 99"));
            for not in none.chain(self.not.clone()) {
                let _ = writeln!(out, "    .not({not})");
            }
        }
        let mut fields = Vec::new();
        for piece in &self.pieces[..to] {
            match piece {
                // Nothing is 0: the aliases of an alternative that the match did not take.
                Piece::Steps(text) => {
                    fields.extend(aliases(text).map(|a| format!("{a}: {a}.n ?? 0")));
                }
                Piece::Not(_) => {}
                Piece::All(All { alias, .. }) => {
                    fields.push(format!("{alias}: collect({alias}.n)"));
                    fields.push(format!("of_{alias}: count({alias})"));
                    fields.push(format!("sum_{alias}: sum({alias}.n)"));
                }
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

    /// The two are of one key, as all are where there is none.
    fn of_one_key(&self, one: usize, other: usize) -> bool {
        let key = |event: usize| self.events[event].fields.get("k");
        !self.keyed || key(one) == key(other)
    }

    /// Whether `event` is what `filter` names, `took` the events that the steps before have.
    fn fits(&self, filter: &Filter, event: usize, took: &Took) -> bool {
        let of = |alias: &str, field| took.get(alias).map(|e| self.number(*e, field));
        let (x, w) = (self.number(event, "x"), self.number(event, "w"));
        self.events[event].ty == filter.ty
            && match filter.asks {
                Asks::Nothing => true,
                Asks::Above(n) | Asks::Stream(n) => x > n,
                Asks::From(alias) => of(alias, "x").is_some_and(|of| x >= of),
                Asks::Over(alias) => of(alias, "x").is_some_and(|of| x > of),
                Asks::Same(alias) => of(alias, "w").is_some_and(|of| w == of),
            }
    }

    /// An event of the first step, where that is a step.
    fn opens(&self, event: usize) -> bool {
        self.events[event].ty == "A" && (!self.marked || self.number(event, "o") == 1)
    }
}

/// The event of each alias; of a closure, the last.
type Took = BTreeMap<String, usize>;

/// A `within` that no log passes.
const HOUR: i64 = 3_600_000;

/// The names that `text` gives.
fn aliases(text: &str) -> impl Iterator<Item = &str> {
    let named = text.split(" as ").skip(1);
    named.map(|rest| {
        rest.split(|c: char| !c.is_ascii_alphanumeric())
            .next()
            .unwrap_or(rest)
    })
}

/// `None` when the program gives what the law says, at the event that completes it, one event at
/// a time and in the way of the case.
fn differs(case: &Case, seen: &mut Seen) -> Option<String> {
    let mut out = String::new();
    let of = |way| -> Result<(Given, Given, Law<'_>), String> {
        let played = given(case, way).map_err(|e| format!("the run failed: {e}"))?;
        let mut law = Law::of(case, way).map_err(|e| format!("the law does not load: {e}"))?;
        let want = law
            .says()
            .map_err(|e| format!("the run of the law failed: {e}"))?;
        Ok((played, want, law))
    };
    let mut tell = |way: Option<Way>, played: &Given, want: &Given, law: &Law<'_>| {
        let name = way.map_or("OneByOne".to_string(), |way| format!("{way:?}"));
        if played.losses > 0 && want.losses == 0 {
            let _ = writeln!(out, "{name}: {} losses", played.losses);
        }
        // Before an absence at the end, the `.not()` of the program without the word waits for the
        // type of the end as long as the match can come, where the run has done with it: the match
        // and its time are compared, and not the event that gives it.
        let at_an_absence = matches!(case.pieces.last(), Some(Piece::Not(_)));
        let whole = way == Some(Way::InBatches)
            || at_an_absence
            || case.at_the_deadline()
                && (!case.marked
                    || case
                        .closures()
                        .filter(|(_, all)| all.until.is_some())
                        .count()
                        > 1);
        let (got, want) = (lines(played, whole), lines(want, whole));
        if got != want {
            let told = law.told();
            let _ = writeln!(
                out,
                "{name}:\n  the law: {want:#?}\n  engine:  {got:#?}\n{told}"
            );
        }
    };
    let (played, want, mut law) = match of(None) {
        Ok(of) => of,
        Err(e) => return Some(e),
    };
    tell(None, &played, &want, &law);
    if let Err(e) = seen.add(case, &mut law, &played) {
        return Some(e);
    }
    if case.way == Way::InAnother {
        match of(Some(case.way)) {
            Ok((other, want, law)) => {
                seen.in_another += u64::from(lines(&played, true) != lines(&other, true));
                tell(Some(case.way), &other, &want, &law);
            }
            Err(e) => return Some(e),
        }
    } else {
        match given(case, Some(case.way)) {
            Ok(other) => tell(Some(case.way), &other, &want, &law),
            Err(e) => return Some(e),
        }
    }
    (!out.is_empty()).then_some(out)
}

/// In how many cases the word says something, and where.
#[derive(Default, Debug)]
struct Seen {
    cases: u64,
    matched: u64,
    /// Without the word, the matches are others.
    decides: u64,
    /// A C comes before the first B of a run, which would have a match without it.
    before_the_first: u64,
    /// A C comes while an event waits in the `and` after the closure.
    beside_an_and: u64,
    /// The program restarts between the first B of a run and its C.
    restarted_inside: u64,
    /// The other condition, between the restarts, changes the matches.
    in_another: u64,
}

impl Seen {
    fn add(&mut self, case: &Case, law: &mut Law<'_>, played: &Given) -> Result<(), String> {
        self.cases += 1;
        self.matched += u64::from(!played.found.is_empty());
        let decides = law.decides(played)?;
        self.decides += u64::from(decides);
        let has = |of: &dyn Fn(&Span) -> bool| u64::from(law.spans.iter().any(of));
        let later = |span: &Span, event: usize| {
            let Piece::All(all) = &case.pieces[span.piece] else {
                return false;
            };
            (event + 1..case.events.len()).any(|e| case.events[e].ty == all.takes.ty)
        };
        self.before_the_first +=
            has(&|span| span.began.is_none() && span.ended.is_some_and(|ended| later(span, ended)));
        self.beside_an_and += has(&|span| {
            let waits = match case.pieces.get(span.piece + 1) {
                Some(Piece::Steps(text)) => waits(text),
                _ => None,
            };
            let between = |ty: &str| match (span.began, span.ended) {
                (Some(began), Some(ended)) => {
                    later(span, ended) && case.events[began..ended].iter().any(|e| e.ty == ty)
                }
                _ => false,
            };
            decides && waits.is_some_and(between)
        });
        let restarts = case.way != Way::InBatches;
        self.restarted_inside += has(&|span| {
            let inside = |n: &i64| match (span.began, span.ended) {
                (Some(began), Some(ended)) => (began..ended).any(|e| case.number(e, "n") == *n),
                _ => false,
            };
            restarts && case.restarts.iter().any(inside)
        });
        Ok(())
    }
}

/// The type of the operand of an `and` that reads the other.
fn waits(steps: &str) -> Option<&str> {
    let (_, and) = steps.split_once(" and ")?;
    and.contains(" where w == ").then(|| &and[..1])
}

#[test]
fn a_closure_takes_nothing_from_the_first_event_that_ends_it() {
    // Each is played by several programs: fewer of them than of its neighbours.
    let total = crate::cases() * 2 / 5;
    let first = std::env::var("VARPULIS_SILENT_SEED").map_or(2_601_000, |_| crate::first_seed(0));
    let mut seen = Seen::default();
    let mut wrong = Vec::new();
    let mut differ = Vec::new();
    for seed in first..first + total {
        let case = draw::gen(&mut Rng::new(seed));
        let Some(why) = differs(&case, &mut seen) else {
            continue;
        };
        differ.push(seed);
        if wrong.len() < 3 {
            let with = |events: &[Ev]| Case {
                events: events.to_vec(),
                ..case.clone()
            };
            let differs = |case: &Case| differs(case, &mut Seen::default());
            let small = with(&reduce(&case.events, |evs| differs(&with(evs)).is_some()));
            let why = differs(&small).unwrap_or(why);
            let vpl = small.vpl(small.pieces.len(), false, true);
            let (events, restarts) = (evt_text(&small.events), small.restarts);
            wrong.push(format!(
                "--- seed {seed} ---\n{vpl}{events}{why}\n{restarts:?}"
            ));
        }
    }
    let count = differ.len();
    println!("{total} cases from seed {first}, {count} differ");
    println!("{:?}", &differ[..count.min(60)]);
    println!("{seen:?}");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // A draw that reaches nothing passes everything.
    let enough = [
        (seen.matched, 30),
        (seen.decides, 14),
        (seen.before_the_first, 12),
        (seen.beside_an_and, 1),
        (seen.restarted_inside, 14),
        (seen.in_another, 4),
    ];
    let reached = enough.iter().all(|(of, least)| of * 100 >= least * total);
    assert!(
        total < 100 || reached,
        "the generator has drifted: {seen:?}"
    );
}
