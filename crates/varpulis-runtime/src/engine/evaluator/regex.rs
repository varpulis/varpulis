//! `regex_match`: the search, what it pays, and where the compiled patterns
//! live.
//!
//! # The search
//!
//! A search walks the NFA of its pattern over the text, a byte at a time.
//! The bytes behind it put it in a *state*, the NFA states they lead to, and
//! the next byte takes it to another: a *step*. A [`Table`] keeps the steps
//! its searches took, so that the next ones do not walk them again.
//!
//! # What it pays
//!
//! In steps of the evaluation's budget:
//! - [`SEARCH`], whatever it reads, and one for [`LOOKED_UP`] bytes of the
//!   pattern;
//! - one for each byte it reads, and for the end of the text;
//! - for each step, the first time this search takes it, the work of the
//!   walk ([`POSITION`], and one for each NFA state and edge it looks at)
//!   and what the table holds of it ([`KEEP`], and one for [`KEPT`] bytes);
//! - [`SKIP`], and one for [`SKIPPED`] bytes and each [`LITERALS`] literals,
//!   each time a prefilter says where a match may start, whatever this
//!   processor finds it with.
//!
//! Where the table keeps no step, past [`OWN`] of those prices or beside a
//! character that is not ASCII when a word boundary looks at it, the search
//! walks, and pays the work of the walk at each byte. It comes back to the
//! table for what the table holds of the state it is in.
//!
//! A step the table has costs what finding it costs. So what a search pays,
//! and where it runs out, depend on the pattern, on whether the program
//! writes it, and on the text: the same for the first search and the
//! thousandth, on any thread and any processor, after a restore.
//!
//! # What is found ahead
//!
//! The table of a pattern that the program writes is never empty: its first
//! steps are taken once, before any search ([`Regex::fill`]), and cost none.
//! They follow from the pattern alone, so what a search pays still does from
//! the pattern and the text.
//!
//! # Where the patterns live
//!
//! A pattern the program writes is the program's ([`Written`]): it compiles
//! once, and no evaluation pays for it. Any other comes from an event, or is
//! built: the thread keeps it for a while ([`Built`]), and each evaluation
//! that takes it pays its compile once, whether the thread had it or not.

use std::cell::Cell;
use std::iter::once;
use std::mem::{size_of, size_of_val, swap, take};
use std::sync::{Arc, Mutex, OnceLock};

use hashlink::LruCache;
use indexmap::IndexSet;
use regex_automata::nfa::thompson::{State, NFA};
use regex_automata::util::look::LookSet;
use regex_automata::util::prefilter::Prefilter;
use regex_automata::util::primitives::StateID;
use regex_automata::{MatchKind, Span};
use regex_syntax::hir::literal::{Extractor, Literal};
use regex_syntax::hir::Hir;
use rustc_hash::FxHashMap;
use varpulis_core::ast::Program;
use varpulis_core::regexes::{self, Compiler, Literals, Refused};

use super::{budget, cut, Cut};

/// Steps of a search, whatever it reads.
const SEARCH: u64 = 8;
/// Steps of a position of the walk, beside its NFA states and edges.
const POSITION: u64 = 8;
/// Steps of keeping a step of the walk, beside its bytes.
const KEEP: u64 = 32;
/// Bytes the table keeps for a step.
const KEPT: usize = 16;
/// Bytes of a state in the table's index, beside its NFA states, about.
const INDEXED: usize = 48;
/// Steps of a call of the prefilter.
const SKIP: u64 = 4;
/// Bytes the prefilter skips for a step, when it looks for one literal or up
/// to [`LITERALS`].
const SKIPPED: usize = 16;
/// How many literals cost a prefilter as much again.
const LITERALS: usize = 8;
/// Bytes of a pattern looked up for a step.
const LOOKED_UP: usize = 16;

/// The most a search pays for steps the table keeps, about: past it, it
/// walks. It is about a megabyte of them.
const OWN: u64 = 1 << 16;
/// The most a table holds between two searches, in bytes.
const TABLE_BYTES: usize = 64 << 10;
/// The most it holds before any search, in bytes, about.
const AHEAD_BYTES: usize = 8 << 10;
/// The most a thread holds of patterns built from values, in bytes, beside
/// those the evaluation under way has paid for.
const BUILT_BYTES: usize = 4 << 20;
/// The longest pattern built from values, in bytes: one that the program does
/// not write.
const BUILT_PATTERN: usize = 64 << 10;

/// The steps ran out.
#[derive(Debug, PartialEq, Eq)]
struct Spent;

fn pay(left: &mut u64, steps: u64) -> Result<(), Spent> {
    *left = left.checked_sub(steps).ok_or(Spent)?;
    Ok(())
}

/// Whether `pattern` matches somewhere in `text`, as the `regex` crate's
/// `is_match` says. A pattern that does not compile, or is past a limit,
/// gives no value.
pub(super) fn is_match(text: &str, pattern: &str) -> Option<bool> {
    let all = budget::steps_left();
    let mut left = all;
    let found = look_up(text, pattern, &mut left);
    if found.is_err() {
        // All of them, wherever they ran out: the input event is charged
        // the same for a pattern the thread had and for one it compiled.
        left = 0;
    }
    budget::take_steps(all - left);
    found.unwrap_or_else(|Spent| {
        cut(Cut::Steps);
        None
    })
}

fn look_up(text: &str, pattern: &str, left: &mut u64) -> Result<Option<bool>, Spent> {
    pay(left, (pattern.len() / LOOKED_UP) as u64)?;
    let written = WRITTEN.take();
    let found = match written.as_ref().and_then(|written| written.get(pattern)) {
        Some(form) => form.search(text, left),
        None if pattern.len() > BUILT_PATTERN => Ok(None),
        None => {
            let mut built = BUILT.take().unwrap_or_default();
            let found = built.search(text, pattern, left);
            BUILT.set(Some(built));
            found
        }
    };
    WRITTEN.set(written);
    found
}

thread_local! {
    /// The patterns of the program whose evaluations run on this thread.
    static WRITTEN: Cell<Option<Arc<Written>>> = const { Cell::new(None) };
    /// Those the thread keeps of the ones built from values.
    static BUILT: Cell<Option<Box<Built>>> = const { Cell::new(None) };
    /// What a search walks with, for any pattern.
    static WALK: Cell<Option<Box<Walk>>> = const { Cell::new(None) };
}

/// Makes `written` the patterns of the evaluations on this thread, until the
/// guard is dropped, which puts back the ones before.
pub(in crate::engine) fn enter(written: &Arc<Written>) -> Entered {
    let written = (!written.0.is_empty()).then(|| Arc::clone(written));
    Entered {
        before: WRITTEN.replace(written),
    }
}

/// The patterns of an engine's entry point, in force on its thread while it
/// lives (see [`enter`]).
#[must_use]
pub(in crate::engine) struct Entered {
    before: Option<Arc<Written>>,
}

impl Drop for Entered {
    fn drop(&mut self) {
        WRITTEN.set(self.before.take());
    }
}

/// The patterns a program writes, by text: compiled by the load for those
/// that are an argument of `regex_match`, at its first use for any other
/// text.
#[derive(Debug, Default, Clone)]
pub(in crate::engine) struct Written(FxHashMap<Box<str>, OnceLock<Arc<Form>>>);

impl Written {
    /// Adds the patterns `program` writes, or says why one has no compiled
    /// form.
    pub(in crate::engine) fn add(&mut self, program: &Program) -> Result<(), String> {
        let compiler = Compiler::new(regexes::MAX_WRITTEN_BYTES);
        let written = Literals::of(program);
        for (pattern, _) in written.patterns {
            let form = self.0.entry(pattern.into()).or_default();
            let form = form.get_or_init(|| Form::new(&compiler, pattern).into());
            if let Err(why) = &form.regex {
                return Err(format!("regex_match pattern does not compile: {why}"));
            }
        }
        for text in written.texts {
            self.0.entry(text.into()).or_default();
        }
        Ok(())
    }

    /// What the program has of a text it writes, and `None` for any other.
    fn get(&self, pattern: &str) -> Option<&Form> {
        let first = || Form::new(&Compiler::new(regexes::MAX_WRITTEN_BYTES), pattern).into();
        Some(self.0.get(pattern)?.get_or_init(first))
    }
}

/// A pattern the program writes, compiled or refused, with the table of its
/// searches.
#[derive(Debug)]
struct Form {
    regex: Result<Regex, Refused>,
    table: Mutex<Table>,
}

impl Form {
    fn new(compiler: &Compiler, pattern: &str) -> Self {
        // No evaluation pays for it.
        let mut left = u64::MAX;
        let regex = Regex::new(compiler, pattern, true, &mut left);
        let table = regex.as_ref().map(|regex| regex.ahead.clone());
        Self {
            table: Mutex::new(table.unwrap_or_default()),
            regex,
        }
    }

    fn search(&self, text: &str, left: &mut u64) -> Result<Option<bool>, Spent> {
        let Ok(regex) = &self.regex else {
            return Ok(None);
        };
        let found = match self.table.try_lock() {
            Ok(mut table) => regex.search(&mut table, text, left, OWN),
            // Another search has it, or never gave it back: with a table of
            // its own a search gives and pays the same.
            Err(_) => regex.search(&mut regex.ahead.clone(), text, left, OWN),
        };
        found.map(Some)
    }
}

/// The patterns built from values that a thread keeps, the last used last.
#[derive(Debug)]
struct Built {
    compiler: Compiler,
    patterns: LruCache<Box<str>, BuiltPattern>,
    bytes: usize,
}

#[derive(Debug)]
struct BuiltPattern {
    /// `None` for a text that has no compiled form.
    regex: Option<Regex>,
    table: Table,
    /// What its compile costs, and the last evaluation that paid it.
    price: u64,
    paid_in: u64,
}

impl Default for Built {
    fn default() -> Self {
        Self {
            compiler: Compiler::new(regexes::MAX_BUILT_BYTES),
            patterns: LruCache::new_unbounded(),
            bytes: 0,
        }
    }
}

impl Built {
    fn search(&mut self, text: &str, pattern: &str, left: &mut u64) -> Result<Option<bool>, Spent> {
        let evaluation = budget::evaluation();
        if !self.patterns.contains_key(pattern) {
            let before = *left;
            let regex = match Regex::new(&self.compiler, pattern, false, left) {
                Err(Refused::Unpaid) => return Err(Spent),
                made => made.ok(),
            };
            let made = BuiltPattern {
                regex,
                table: Table::default(),
                price: before - *left,
                paid_in: evaluation,
            };
            self.bytes += made.bytes(pattern);
            self.patterns.insert(pattern.into(), made);
        }
        let Some(kept) = self.patterns.get_mut(pattern) else {
            return Ok(None);
        };
        if kept.paid_in != evaluation {
            pay(left, kept.price)?;
            kept.paid_in = evaluation;
        }
        let found = match &kept.regex {
            Some(regex) => {
                self.bytes -= kept.table.bytes();
                let found = regex.search(&mut kept.table, text, left, OWN);
                self.bytes += kept.table.bytes();
                found.map(Some)
            }
            None => Ok(None),
        };
        self.forget(evaluation);
        found
    }

    /// Forgets the patterns used longest ago, as many as are too many, but
    /// for those `evaluation` has paid for: it does not pay for them twice.
    fn forget(&mut self, evaluation: u64) {
        while self.bytes > BUILT_BYTES {
            let oldest = self.patterns.iter().next();
            if oldest.is_none_or(|(_, oldest)| oldest.paid_in == evaluation) {
                return;
            }
            if let Some((pattern, oldest)) = self.patterns.remove_lru() {
                self.bytes -= oldest.bytes(&pattern);
            }
        }
    }
}

impl BuiltPattern {
    fn bytes(&self, pattern: &str) -> usize {
        let compiled = self.regex.as_ref().map_or(0, |r| r.nfa.memory_usage());
        size_of::<(Box<str>, Self)>() + pattern.len() + compiled + self.table.bytes()
    }
}

/// A pattern, compiled.
#[derive(Debug)]
struct Regex {
    nfa: NFA,
    /// Says where a match may start, for a pattern whose start is easy to
    /// find, and how many bytes it skips for a step.
    prefix: Option<(Prefilter, usize)>,
    looks: LookSet,
    /// The state of a search that has read nothing.
    start: StateID,
    /// The shortest text it matches, in bytes.
    least: usize,
    /// The class of each byte, then that of the end of the text: from any
    /// state, the bytes of a class lead to the same place.
    classes: [u16; 257],
    /// How many classes there are.
    width: usize,
    /// What its table holds before any search.
    ahead: Table,
}

impl Regex {
    /// Compiles `pattern`. One that the program writes gets what no
    /// evaluation pays for: a prefilter, and the first steps of its table.
    fn new(
        compiler: &Compiler,
        pattern: &str,
        written: bool,
        left: &mut u64,
    ) -> Result<Self, Refused> {
        let before = *left;
        let (hir, nfa) = compiler.compile(pattern, left)?;
        let looks = nfa.look_set_any();
        let mut width = nfa.byte_classes().alphabet_len();
        let mut classes = [width as u16 - 1; 257];
        for byte in 0..=u8::MAX {
            classes[usize::from(byte)] = u16::from(nfa.byte_classes().get(byte));
        }
        if looks.contains_word_unicode() {
            // What they lead to depends on the characters around them: a
            // class of their own, whose steps the table does not keep.
            classes[0x80..0x100].fill(width as u16);
            width += 1;
        }
        let prefix = (written && !nfa.is_always_start_anchored())
            .then(|| prefix_of(&hir))
            .flatten();
        let mut regex = Self {
            prefix,
            looks,
            start: nfa.start_unanchored(),
            least: hir.properties().minimum_len().unwrap_or(0),
            classes,
            width,
            nfa,
            ahead: Table::default(),
        };
        if written {
            regex.ahead = regex.fill(before - *left);
        }
        Ok(regex)
    }

    /// The steps from the states nearest to the start, for the bytes of
    /// ASCII and the end of the text, in a fixed order: as many as
    /// [`AHEAD_BYTES`] hold and `most` steps pay for. A search finds them for
    /// nothing.
    fn fill(&self, most: u64) -> Table {
        // A byte of each kind behind a state, and none behind the first.
        const BEHIND: [u8; 5] = [0, b'\n', b'\r', b'a', b' '];
        let (mut table, mut walk) = (Table::default(), Walk::default());
        walk.fit(self.nfa.states().len());
        for text in [&b""[..], b"\n", b"\r", b"a", b" "] {
            self.start(&mut table, text, text.len());
        }
        let (mut row, mut spent) = (0, 0);
        'full: while row < table.steps.len() {
            let behind = table.states[row / self.width][0] as usize;
            let at = usize::from(behind > 0);
            // The last is the end of the text.
            for byte in 0..=0x80 {
                let text = [BEHIND[behind], byte];
                let text = &text[1 - at..2 - usize::from(byte == 0x80)];
                let slot = row + self.class(text, at);
                if table.steps[slot].to != UNKNOWN {
                    continue;
                }
                if spent >= most || table.held() > AHEAD_BYTES {
                    break 'full;
                }
                let mut search = Search {
                    regex: self,
                    table: &mut table,
                    walk: &mut walk,
                    text,
                    left: &mut 0,
                    own: 0,
                };
                search.take(row, slot, at);
                spent += u64::from(take(&mut table.steps[slot].price));
            }
            row += self.width;
        }
        table.steps.shrink_to_fit();
        table
    }

    /// Whether the pattern matches somewhere in `text`. The search pays at
    /// most `own` steps, about, for what `table` keeps of it.
    fn search(
        &self,
        table: &mut Table,
        text: &str,
        left: &mut u64,
        own: u64,
    ) -> Result<bool, Spent> {
        pay(left, SEARCH)?;
        if text.len() < self.least {
            return Ok(false);
        }
        table.search += 1;
        let mut walk = WALK.take().unwrap_or_default();
        walk.fit(self.nfa.states().len());
        let mut search = Search {
            regex: self,
            table,
            walk: &mut walk,
            text: text.as_bytes(),
            left,
            own,
        };
        let found = search.run(text);
        WALK.set(Some(walk));
        if table.bytes() > TABLE_BYTES || table.search == u32::MAX {
            *table = self.ahead.clone();
        }
        found
    }

    /// The row of the start state at `at`.
    fn start(&self, table: &mut Table, text: &[u8], at: usize) -> usize {
        let behind = self.behind(text, at);
        if let Some(row) = table.starts[behind as usize] {
            return row;
        }
        let row = table.row(behind, &[self.start], self.width);
        table.starts[behind as usize] = Some(row);
        row
    }

    /// The class of the byte at `at`, or of the end of the text.
    fn class(&self, text: &[u8], at: usize) -> usize {
        usize::from(self.classes[text.get(at).map_or(256, |&byte| usize::from(byte))])
    }

    /// What a look-around tells of the byte behind `at`: no more than the
    /// classes tell apart.
    fn behind(&self, text: &[u8], at: usize) -> u32 {
        match at.checked_sub(1).map(|behind| text[behind]) {
            None => 0,
            Some(b'\n') if self.looks.contains_anchor_line() => 1,
            Some(b'\r') if self.looks.contains_anchor_crlf() => 2,
            Some(b'_' | b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z') if self.looks.contains_word() => 3,
            Some(_) => 4,
        }
    }

    /// Whether a word boundary at `at` looks at a character that is not
    /// ASCII.
    fn beside(&self, text: &[u8], at: usize) -> bool {
        self.looks.contains_word_unicode()
            && !text[at.saturating_sub(1)..text.len().min(at + 1)].is_ascii()
    }

    /// The price of keeping a step to a state of `ids` NFA states.
    fn keep(&self, ids: &[StateID]) -> u64 {
        KEEP + ((self.width * size_of::<Step>() + size_of_val(ids)) / KEPT) as u64
    }
}

/// What says where a match may start, when every one starts with one of a few
/// literals that are easy to find. The literals decide, and not what this
/// processor finds them with: a search pays the same on any.
fn prefix_of(hir: &Hir) -> Option<(Prefilter, usize)> {
    let mut literals = Extractor::new().extract(hir);
    literals.optimize_for_prefix_by_preference();
    let literals = literals.literals()?;
    let least = literals.iter().map(Literal::len).min()?;
    let most = literals.iter().map(Literal::len).max()?;
    let easy = match literals.len() {
        1 => true,
        2 | 3 if most == 1 => true,
        many => many <= 2 * LITERALS && least >= 3,
    };
    if !easy {
        return None;
    }
    let prefilter = Prefilter::new(MatchKind::LeftmostFirst, literals)?;
    Some((prefilter, SKIPPED / literals.len().div_ceil(LITERALS)))
}

/// NFA states, each once, in the order they came.
#[derive(Debug, Default)]
struct Set {
    ids: Vec<StateID>,
    /// The place of each NFA state in `ids`, when it is there.
    places: Vec<u32>,
}

impl Set {
    fn insert(&mut self, id: StateID) {
        let place = &mut self.places[id.as_usize()];
        if self.ids.get(*place as usize) != Some(&id) {
            *place = self.ids.len() as u32;
            self.ids.push(id);
        }
    }
}

/// The NFA states a walk is in, and those the next byte leads to.
#[derive(Debug, Default)]
struct Walk {
    here: Set,
    next: Set,
}

impl Walk {
    /// Makes room for the states of an NFA.
    fn fit(&mut self, states: usize) {
        if self.here.places.len() < states {
            self.here.places.resize(states, 0);
            self.next.places.resize(states, 0);
        }
    }
}

/// Where a class of bytes leads from a state.
#[derive(Debug, Clone, Copy)]
struct Step {
    /// The row of the next state, or one of the values below.
    to: u32,
    /// The last search that paid for it.
    paid_in: u32,
    price: u32,
}

/// Not taken yet.
const UNKNOWN: u32 = u32::MAX;
/// To no state: nothing more can match.
const NOWHERE: u32 = u32::MAX - 1;
/// A match ends before the byte.
const MATCH: u32 = u32::MAX - 2;
/// Added to the row of the start state when the prefilter says where to go
/// on.
const START: u32 = 1 << 31;

/// The steps the searches of a pattern took.
#[derive(Debug, Default, Clone)]
struct Table {
    /// Each state: what a look-around tells of the byte behind it, then the
    /// NFA states.
    states: IndexSet<Box<[u32]>>,
    /// For each state a row, a step for each class of bytes.
    steps: Vec<Step>,
    /// The row of the start state for each kind of byte behind it.
    starts: [Option<usize>; 5],
    /// The bytes of `states`.
    keys: usize,
    /// The number of the last search.
    search: u32,
}

impl Table {
    /// The bytes it takes.
    fn bytes(&self) -> usize {
        self.steps.capacity() * size_of::<Step>() + self.keys
    }

    /// The bytes of what it holds, on any machine.
    fn held(&self) -> usize {
        size_of_val(&self.steps[..]) + self.keys
    }

    /// The row of the state `ids` make after a byte of the kind `behind`.
    fn row(&mut self, behind: u32, ids: &[StateID], width: usize) -> usize {
        let ids = ids.iter().map(|id| id.as_u32());
        let key: Box<[u32]> = once(behind).chain(ids).collect();
        let bytes = size_of_val(&*key) + INDEXED;
        let (index, new) = self.states.insert_full(key);
        if new {
            self.keys += bytes;
            let unknown = Step {
                to: UNKNOWN,
                paid_in: 0,
                price: 0,
            };
            self.steps.resize(self.steps.len() + width, unknown);
        }
        index * width
    }
}

struct Search<'a> {
    regex: &'a Regex,
    table: &'a mut Table,
    walk: &'a mut Walk,
    text: &'a [u8],
    /// The steps the evaluation has left.
    left: &'a mut u64,
    /// Those the search may still pay for steps the table keeps.
    own: u64,
}

impl Search<'_> {
    fn pay(&mut self, steps: u64) -> Result<(), Spent> {
        pay(self.left, steps)
    }

    /// Pays for what the table keeps.
    fn pay_kept(&mut self, price: u64) -> Result<(), Spent> {
        self.own = self.own.saturating_sub(price);
        self.pay(price)
    }

    fn run(&mut self, text: &str) -> Result<bool, Spent> {
        let mut start = 0;
        loop {
            match self.first_end(start)? {
                // Inside a character: the match is empty, and none.
                Some(end) if !text.is_char_boundary(end) => start = end + 1,
                end => return Ok(end.is_some()),
            }
        }
    }

    /// Where the first match that starts at `at` or further ends.
    fn first_end(&mut self, at: usize) -> Result<Option<usize>, Spent> {
        let (regex, text, search) = (self.regex, self.text, self.table.search);
        let Some(mut at) = self.skip(at)? else {
            return Ok(None);
        };
        let mut row = regex.start(self.table, text, at);
        loop {
            // The steps the table has, as far as they go, when a step is left
            // for every byte: `spare` is what is left beside.
            let bytes = (text.len() - at) as u64;
            if *self.left >= bytes && !regex.beside(text, at) {
                let steps = &mut self.table.steps[..];
                let (mut spare, mut own) = (*self.left - bytes, self.own);
                for &byte in &text[at..] {
                    let class = usize::from(regex.classes[usize::from(byte)]);
                    let step = &mut steps[row + class];
                    if step.paid_in != search {
                        let price = u64::from(step.price);
                        if step.to == UNKNOWN || price > spare || own == 0 {
                            break;
                        }
                        step.paid_in = search;
                        spare -= price;
                        own = own.saturating_sub(price);
                    }
                    if step.to >= START {
                        break;
                    }
                    row = step.to as usize;
                    at += 1;
                }
                *self.left = spare + (text.len() - at) as u64;
                self.own = own;
            }
            // Then one with care: it ends the search or the text, or it is
            // new to the table, or the table does not keep it.
            let slot = row + regex.class(text, at);
            let new = self.table.steps[slot].paid_in != search;
            if regex.beside(text, at) || new && self.own == 0 {
                self.enter(row);
                match self.walk(at)? {
                    Walked::To(end) => return Ok(end),
                    Walked::Back(back) => at = back,
                }
                self.pay_kept(regex.keep(&self.walk.here.ids))?;
                let behind = regex.behind(text, at);
                row = self.table.row(behind, &self.walk.here.ids, regex.width);
                continue;
            }
            if new {
                if self.table.steps[slot].to == UNKNOWN {
                    self.take(row, slot, at);
                }
                let step = &mut self.table.steps[slot];
                step.paid_in = search;
                let price = u64::from(step.price);
                self.pay_kept(price)?;
            }
            self.pay(1)?;
            match self.table.steps[slot].to {
                MATCH => return Ok(Some(at)),
                NOWHERE => return Ok(None),
                to @ START.. => {
                    at += 1;
                    let Some(next) = self.skip(at)? else {
                        return Ok(None);
                    };
                    row = if next == at {
                        (to - START) as usize
                    } else {
                        regex.start(self.table, text, next)
                    };
                    at = next;
                }
                to => {
                    at += 1;
                    row = to as usize;
                }
            }
        }
    }

    /// Where a match may start, from `at` on.
    fn skip(&mut self, at: usize) -> Result<Option<usize>, Spent> {
        let Some((prefix, skipped)) = &self.regex.prefix else {
            return Ok(Some(at));
        };
        let end = self.text.len();
        let next = prefix.find(self.text, Span { start: at, end });
        let next = next.map(|found| found.start);
        self.pay(SKIP + ((next.unwrap_or(end) - at) / skipped) as u64)?;
        Ok(next)
    }

    /// Takes the step `slot` of the state at `row`, new to the table, as the
    /// walk takes it at `at`: where it leads, and its price.
    fn take(&mut self, row: usize, slot: usize, at: usize) {
        self.enter(row);
        let (matched, work) = self.step(at);
        let (regex, next) = (self.regex, &self.walk.next.ids);
        let to = if matched {
            MATCH
        } else if next.is_empty() {
            NOWHERE
        } else {
            let behind = regex.behind(self.text, at + 1);
            let row = self.table.row(behind, next, regex.width) as u32;
            let skips = regex.prefix.is_some() && next[..] == [regex.start];
            row + if skips { START } else { 0 }
        };
        let step = &mut self.table.steps[slot];
        step.to = to;
        step.price = (POSITION + work + regex.keep(next)) as u32;
    }

    /// Puts the walk in the state at `row`.
    fn enter(&mut self, row: usize) {
        self.walk.here.ids.clear();
        for &id in &self.table.states[row / self.regex.width][1..] {
            self.walk.here.insert(StateID::new_unchecked(id as usize));
        }
    }

    /// Walks on from `at`, without the table for as long as it keeps no
    /// step.
    fn walk(&mut self, mut at: usize) -> Result<Walked, Spent> {
        while self.own == 0 || self.regex.beside(self.text, at) {
            let (matched, work) = self.step(at);
            self.pay(POSITION + work)?;
            if matched {
                return Ok(Walked::To(Some(at)));
            }
            if self.walk.next.ids.is_empty() {
                return Ok(Walked::To(None));
            }
            swap(&mut self.walk.here, &mut self.walk.next);
            at += 1;
        }
        Ok(Walked::Back(at))
    }

    /// Reads the byte at `at` from the NFA states the walk is in: whether a
    /// match ends before it, and how many states and edges that looks at.
    fn step(&mut self, at: usize) -> (bool, u64) {
        let Walk { here, next } = &mut *self.walk;
        let (nfa, text) = (&self.regex.nfa, self.text);
        let byte = text.get(at).copied();
        let looks = self.regex.looks.iter();
        let holds = looks
            .filter(|&look| nfa.look_matcher().matches(look, text, at))
            .fold(LookSet::empty(), LookSet::insert);
        next.ids.clear();
        let (mut matched, mut states, mut edges) = (false, 0, 0);
        // The states that lead to others without a byte add them to the end.
        while let Some(&id) = here.ids.get(states) {
            states += 1;
            match nfa.state(id) {
                State::ByteRange { trans } => {
                    if byte.is_some_and(|byte| trans.matches_byte(byte)) {
                        next.insert(trans.next);
                    }
                }
                State::Sparse(ranges) => {
                    let ranges = &ranges.transitions;
                    let found = byte.and_then(|byte| {
                        let place = ranges.partition_point(|range| range.end < byte);
                        ranges.get(place).filter(|range| range.start <= byte)
                    });
                    if let Some(range) = found {
                        next.insert(range.next);
                    }
                }
                State::Dense(table) => {
                    if let Some(to) = byte.and_then(|byte| table.matches_byte(byte)) {
                        next.insert(to);
                    }
                }
                State::Look { look, next } => {
                    if holds.contains(*look) {
                        here.insert(*next);
                    }
                }
                State::Union { alternates } => {
                    edges += alternates.len();
                    for &id in alternates {
                        here.insert(id);
                    }
                }
                State::BinaryUnion { alt1, alt2 } => {
                    here.insert(*alt1);
                    here.insert(*alt2);
                }
                State::Capture { next, .. } => here.insert(*next),
                State::Match { .. } => matched = true,
                State::Fail => {}
            }
        }
        (matched, (states + edges) as u64)
    }
}

/// How a walk without the table ends.
enum Walked {
    /// At the end of the first match, or of all that could match.
    To(Option<usize>),
    /// Where the table keeps the steps again.
    Back(usize),
}

#[cfg(test)]
mod tests;
