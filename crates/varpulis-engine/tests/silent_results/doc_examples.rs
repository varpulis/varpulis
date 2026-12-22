//! The documented programs, run on the results their pages state.
//!
//! `scripts/check-doc-vpl.py` checks that each program of the docs loads.
//! This checks what it gives. Every ```vpl block that script reads as a
//! program (it declares a `stream`, a `pattern` or an `event` at the start of
//! a line, and elides nothing with `...`) has an entry in `doc_examples/`,
//! one file per page:
//!
//! - a fixture: events, and the emits the page says they give;
//! - `states nothing:`, with the reason the page gives no result to check;
//! - `ambiguous:`, with the doubt that keeps the result from being checked
//!   (also under "Doc ambiguities" in the audit's findings).
//!
//! The fixtures are written from the pages, never from the engine. A fixture
//! that fails is a finding: `pinned: <id>` keeps it out of the default run,
//! and the ignored test of that id in `regressions` runs it until the fix. A
//! pinned fixture that passes fails the default run, so the fix takes the
//! mark off.
//!
//! An entry, in `doc_examples/<page>.txt`:
//!
//! ```text
//! page: docs/reference/windows-aggregations.md
//!
//! example: stream MinuteStats = SensorReading
//! says: "A window opens at the time of its earliest event and lasts
//!   `<duration>` of event time"
//! events:
//! @0s SensorReading { value: 10.0 }
//! @60s SensorReading { value: 5.0 }
//! expect:
//! MinuteStats { avg_value: 10.0, max_value: 10.0, min_value: 10.0, count: 1 }
//! MinuteStats { avg_value: 5.0, max_value: 5.0, min_value: 5.0, count: 1 }
//! ```
//!
//! - `example:` is text found in exactly one program of the page. Where the
//!   page states a result in prose, about a program it does not show,
//!   `statement: <what>` takes its place, with the program on the lines
//!   below `program:`; nothing requires these.
//! - `says:` quotes the page where it states the result; it may run on over
//!   the lines below it.
//! - `events:` holds the lines of a `.evt` file, as `varpulis simulate`
//!   reads it, each with its time (`@0s`, `@2500ms`, `@5m`). A line ending
//!   in ` x100` stands for 100 copies of its event.
//! - `expect:` holds what the whole run emits, in any order, written as
//!   events whose type is the stream's name, or `nothing`. A field written
//!   `?` must be there, with any value. Numbers compare by value, to nine
//!   significant digits. `expect in order:` also checks the order.
//! - When the page says when a result comes, `=> Stream { ... }` lines in
//!   `events:` say it instead: each after the event whose feed must give it,
//!   and after a line `end` for the end of the input. Every feed is then
//!   checked, and a feed with no `=>` line must give nothing.
//! - `losses: none`, or `losses: late_events 1, values_left_out 2`: at the
//!   end, every counter is 0, or the counters named hold these values.
//! - `pinned: <id>`: the finding this fixture shows.
//! - `engine: runtime`: a program with a join. `Program` refuses it at load
//!   (E105; the page marks the block `engine-refuses`), and the fixture runs
//!   on `varpulis-runtime`'s own `Engine`.
//!
//! The program runs as `varpulis simulate` runs it: compiled with timers on
//! the events' clock, fed one event at a time, then the end of the input.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use varpulis_engine::{CompileOptions, Emit, Event, LossCounters, Program, TimerClock, Value};
use varpulis_runtime::event_file::EventFileParser;
use varpulis_runtime::Engine;

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/silent_results/doc_examples")
}

/// A ```vpl block the doc checker reads as a program.
#[derive(Debug, Clone)]
pub struct Block {
    /// The page, from the workspace root: `docs/reference/joins.md`.
    pub page: String,
    /// The line of its opening fence.
    pub line: usize,
    pub body: String,
}

fn markdown_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n != "node_modules") {
                markdown_files(&path, out);
            }
        } else if path.extension().is_some_and(|e| e == "md") {
            out.push(path);
        }
    }
}

/// `check-doc-vpl.py`'s rule: a line that starts with `stream`, `pattern`
/// or `event`, blanks, then a word.
fn declares(line: &str) -> bool {
    ["stream", "pattern", "event"].iter().any(|kw| {
        line.strip_prefix(kw).is_some_and(|rest| {
            let word = rest.trim_start();
            word.len() < rest.len()
                && word
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_alphanumeric() || c == '_')
        })
    })
}

/// Every program of `docs/**/*.md` and `README.md`, as `check-doc-vpl.py`
/// finds them.
pub fn programs() -> Vec<Block> {
    let root = workspace();
    let mut files = Vec::new();
    markdown_files(&root.join("docs"), &mut files);
    files.sort();
    files.push(root.join("README.md"));
    let mut out = Vec::new();
    for file in files {
        let Ok(text) = std::fs::read_to_string(&file) else {
            continue;
        };
        let page = file
            .strip_prefix(&root)
            .unwrap_or(&file)
            .to_string_lossy()
            .replace('\\', "/");
        let lines: Vec<&str> = text.lines().collect();
        let mut i = 0;
        while i < lines.len() {
            if lines[i] == "```vpl" {
                let start = i;
                let mut body = String::new();
                i += 1;
                while i < lines.len() && !lines[i].starts_with("```") {
                    body.push_str(lines[i]);
                    body.push('\n');
                    i += 1;
                }
                if !body.contains("...") && body.lines().any(declares) {
                    out.push(Block {
                        page: page.clone(),
                        line: start + 1,
                        body,
                    });
                }
            }
            i += 1;
        }
    }
    out
}

/// What an entry says of its program.
#[derive(Debug, Clone)]
pub enum Kind {
    Fixture(Fixture),
    /// The page states no result to check, for this reason.
    StatesNothing(String),
    /// The page's statement can be read two ways: the reason.
    Ambiguous(String),
}

/// One line of a fixture's `events:`.
#[derive(Debug, Clone)]
enum Line {
    Event(String),
    Emit(String),
    End,
}

#[derive(Debug, Clone, Default)]
pub struct Fixture {
    says: String,
    lines: Vec<Line>,
    expect: Option<Vec<String>>,
    in_order: bool,
    /// `None`: not checked. Empty: every counter 0.
    losses: Option<Vec<(String, u64)>>,
    pub pinned: Option<String>,
    /// Run on the runtime's `Engine`, `Program` refusing it.
    pub on_runtime: bool,
}

#[derive(Debug, Clone)]
pub struct Entry {
    /// `windows-aggregations.txt:12`, for messages.
    pub at: String,
    pub page: String,
    /// The text found in its block, or what a `statement:` is about.
    pub anchor: String,
    /// The program of a `statement:`.
    pub program: Option<String>,
    pub kind: Kind,
}

/// Every entry of `doc_examples/`.
pub fn entries() -> Vec<Entry> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(fixtures())
        .map(|d| d.flatten().map(|e| e.path()).collect())
        .unwrap_or_default();
    files.retain(|p| p.extension().is_some_and(|e| e == "txt"));
    files.sort();
    let mut out = Vec::new();
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap();
        let name = file.file_name().unwrap().to_string_lossy().to_string();
        out.extend(parse(&name, &text).unwrap_or_else(|e| panic!("{name}: {e}")));
    }
    out
}

const KEYS: [&str; 13] = [
    "page:",
    "example:",
    "statement:",
    "program:",
    "says:",
    "events:",
    "expect:",
    "expect in order:",
    "losses:",
    "pinned:",
    "engine:",
    "states nothing:",
    "ambiguous:",
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Section {
    None,
    Program,
    Reason,
    Says,
    Events,
    Expect,
}

fn fixture_of<'a>(entry: &'a mut Entry, at: &str, line: &str) -> Result<&'a mut Fixture, String> {
    match &mut entry.kind {
        Kind::Fixture(f) => Ok(f),
        _ => Err(format!("{at}: `{line}` in an entry with no fixture")),
    }
}

fn parse(name: &str, text: &str) -> Result<Vec<Entry>, String> {
    let mut page: Option<String> = None;
    let mut out: Vec<Entry> = Vec::new();
    let mut section = Section::None;
    for (n, raw) in text.lines().enumerate() {
        let line = raw.trim();
        let at = format!("{name}:{}", n + 1);
        let key = |k: &str| raw.strip_prefix(k).map(str::trim);
        if section == Section::Program && !KEYS.iter().any(|k| raw.starts_with(k)) {
            if let Some(Entry {
                program: Some(p), ..
            }) = out.last_mut()
            {
                p.push_str(raw);
                p.push('\n');
            }
            continue;
        }
        if line.starts_with('#') || (line.is_empty() && section != Section::Says) {
            continue;
        }
        if let Some(p) = key("page:") {
            page = Some(p.to_string());
            section = Section::None;
            continue;
        }
        let example = key("example:");
        let statement = key("statement:");
        if let Some(anchor) = example.or(statement) {
            let page = page
                .clone()
                .ok_or(format!("{at}: an entry before `page:`"))?;
            out.push(Entry {
                at,
                page,
                anchor: anchor.to_string(),
                program: statement.map(|_| String::new()),
                kind: Kind::Fixture(Fixture::default()),
            });
            section = Section::None;
            continue;
        }
        let entry = out
            .last_mut()
            .ok_or(format!("{at}: `{line}` before any `example:`"))?;
        if key("program:").is_some_and(str::is_empty) {
            if entry.program.is_none() {
                return Err(format!("{at}: `program:` belongs to a `statement:`"));
            }
            section = Section::Program;
        } else if let Some(reason) = key("states nothing:") {
            entry.kind = Kind::StatesNothing(reason.to_string());
            section = Section::Reason;
        } else if let Some(reason) = key("ambiguous:") {
            entry.kind = Kind::Ambiguous(reason.to_string());
            section = Section::Reason;
        } else if let Some(says) = key("says:") {
            fixture_of(entry, &at, line)?.says = says.to_string();
            section = Section::Says;
        } else if key("events:").is_some_and(str::is_empty) {
            section = Section::Events;
        } else if let Some(rest) = key("expect:").or(key("expect in order:")) {
            let f = fixture_of(entry, &at, line)?;
            f.expect = Some(Vec::new());
            f.in_order = raw.starts_with("expect in order:");
            section = Section::Expect;
            if rest == "nothing" {
                section = Section::None;
            } else if !rest.is_empty() {
                return Err(format!("{at}: put the emits on the lines below `expect:`"));
            }
        } else if let Some(rest) = key("losses:") {
            let mut want = Vec::new();
            if rest != "none" {
                for item in rest.split(',') {
                    let mut words = item.split_whitespace();
                    let (Some(kind), Some(n), None) = (words.next(), words.next(), words.next())
                    else {
                        return Err(format!("{at}: `losses:` takes `none` or `kind n, ...`"));
                    };
                    let n = n
                        .parse()
                        .map_err(|_| format!("{at}: `{n}` is not a count"))?;
                    want.push((kind.to_string(), n));
                }
            }
            fixture_of(entry, &at, line)?.losses = Some(want);
            section = Section::None;
        } else if let Some(id) = key("pinned:") {
            fixture_of(entry, &at, line)?.pinned = Some(id.to_string());
            section = Section::None;
        } else if let Some(engine) = key("engine:") {
            if engine != "runtime" {
                return Err(format!("{at}: `engine:` takes `runtime`"));
            }
            fixture_of(entry, &at, line)?.on_runtime = true;
            section = Section::None;
        } else {
            match section {
                Section::Reason => {
                    if let Kind::StatesNothing(r) | Kind::Ambiguous(r) = &mut entry.kind {
                        r.push(' ');
                        r.push_str(line);
                    }
                }
                Section::Says => {
                    let f = fixture_of(entry, &at, line)?;
                    if !line.is_empty() {
                        f.says.push(' ');
                        f.says.push_str(line);
                    }
                }
                Section::Events => {
                    let f = fixture_of(entry, &at, line)?;
                    if line == "end" {
                        f.lines.push(Line::End);
                    } else if let Some(emit) = line.strip_prefix("=>") {
                        f.lines.push(Line::Emit(emit.trim().to_string()));
                    } else if line.starts_with('@') {
                        let (event, copies) = match line.rsplit_once(" x") {
                            Some((event, n)) if n.parse::<usize>().is_ok() => {
                                (event, n.parse::<usize>().unwrap_or(1))
                            }
                            _ => (line, 1),
                        };
                        for _ in 0..copies {
                            f.lines.push(Line::Event(event.to_string()));
                        }
                    } else {
                        return Err(format!("{at}: an event needs its time: `@0s {line}`"));
                    }
                }
                Section::Expect => {
                    fixture_of(entry, &at, line)?
                        .expect
                        .get_or_insert_with(Vec::new)
                        .push(line.to_string());
                }
                Section::None | Section::Program => {
                    return Err(format!("{at}: `{line}` is not a key"));
                }
            }
        }
    }
    for entry in &out {
        if entry.program.as_ref().is_some_and(|p| p.trim().is_empty()) {
            return Err(format!("{}: a `statement:` needs its `program:`", entry.at));
        }
        if let Kind::Fixture(f) = &entry.kind {
            let timed = f.lines.iter().any(|l| matches!(l, Line::Emit(_)));
            let at = &entry.at;
            if f.says.is_empty() {
                return Err(format!("{at}: a fixture quotes the page with `says:`"));
            }
            if !f.lines.iter().any(|l| matches!(l, Line::Event(_))) {
                return Err(format!("{at}: a fixture needs `events:`"));
            }
            match (timed, &f.expect) {
                (true, Some(_)) => {
                    return Err(format!("{at}: `=>` lines and `expect:` both"));
                }
                (false, None) => return Err(format!("{at}: no `expect:` and no `=>` line")),
                _ => {}
            }
        }
    }
    Ok(out)
}

/// One emit, as a fixture writes it: the stream and its fields.
#[derive(Debug, Clone)]
struct Rec {
    stream: String,
    fields: BTreeMap<String, Value>,
}

fn written(line: &str) -> Result<Rec, String> {
    // At an `@` time, no field of the emit is read for one.
    let events =
        EventFileParser::parse(&format!("@0s {line}")).map_err(|e| format!("`{line}`: {e}"))?;
    let [timed] = events.as_slice() else {
        return Err(format!("`{line}` is not one emit"));
    };
    Ok(Rec {
        stream: timed.event.event_type.to_string(),
        fields: timed
            .event
            .data
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    })
}

fn rec(stream: &str, event: &Event) -> Rec {
    Rec {
        stream: stream.to_string(),
        fields: event
            .data
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    }
}

/// What runs a fixture's program.
enum Runner {
    Program(Box<Program>),
    /// `varpulis-runtime`'s `Engine`, for a program with a join.
    Runtime(Box<Engine>),
}

impl Runner {
    fn load(source: &str, on_runtime: bool) -> Result<Self, String> {
        let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
        let program = Program::compile_with(source, &options);
        if !on_runtime {
            return match program {
                Ok(program) => Ok(Self::Program(Box::new(program))),
                Err(e) => Err(format!("the program does not load: {e}")),
            };
        }
        match program {
            Ok(_) => return Err("`Program` runs it: take `engine: runtime` off".to_string()),
            Err(e) if !e.to_string().contains("E105") => {
                return Err(format!("not refused for its join: {e}"));
            }
            Err(_) => {}
        }
        let parsed = varpulis_parser::parse(source).map_err(|e| e.to_string())?;
        let mut engine = Engine::new_sync();
        engine
            .load_with_source(source, &parsed)
            .map_err(|e| format!("the runtime does not load it: {e}"))?;
        Ok(Self::Runtime(Box::new(engine)))
    }

    fn feed(&mut self, event: Event) -> Result<Vec<Rec>, String> {
        match self {
            Self::Program(program) => program
                .feed(event)
                .map(|emits| emits.iter().map(emitted).collect())
                .map_err(|e| e.to_string()),
            Self::Runtime(engine) => engine
                .process_batch_sync_collect(vec![event])
                .map(|events| events.iter().map(|e| rec(&e.event_type, e)).collect())
                .map_err(|e| e.to_string()),
        }
    }

    fn end_of_input(&mut self) -> Result<Vec<Rec>, String> {
        match self {
            Self::Program(program) => program
                .end_of_input()
                .map(|emits| emits.iter().map(emitted).collect())
                .map_err(|e| e.to_string()),
            Self::Runtime(engine) => {
                engine
                    .flush_end_of_input_sync()
                    .map_err(|e| e.to_string())?;
                let events = engine.take_collected_outputs();
                Ok(events.iter().map(|e| rec(&e.event_type, e)).collect())
            }
        }
    }

    fn losses(&self) -> LossCounters {
        match self {
            Self::Program(program) => program.losses(),
            Self::Runtime(engine) => engine.loss_counters(),
        }
    }
}

fn emitted(emit: &Emit) -> Rec {
    rec(&emit.stream, &emit.event)
}

fn number(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    }
}

fn same(want: &Value, got: &Value) -> bool {
    if matches!(want, Value::Str(s) if &**s == "?") {
        return true;
    }
    match (number(want), number(got)) {
        (Some(a), Some(b)) => {
            a == b || (a.is_nan() && b.is_nan()) || format!("{a:.8e}") == format!("{b:.8e}")
        }
        _ => match (want, got) {
            (Value::Array(a), Value::Array(b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| same(x, y))
            }
            _ => want == got,
        },
    }
}

fn matches(want: &Rec, got: &Rec) -> bool {
    want.stream == got.stream
        && want.fields.len() == got.fields.len()
        && want
            .fields
            .iter()
            .all(|(k, v)| got.fields.get(k).is_some_and(|g| same(v, g)))
}

/// Whether `got` is `want` in some order: a matching of the two lists.
fn same_bag(want: &[Rec], got: &[Rec]) -> bool {
    fn place(
        w: usize,
        want: &[Rec],
        got: &[Rec],
        taken: &mut [Option<usize>],
        seen: &mut [bool],
    ) -> bool {
        for g in 0..got.len() {
            if !seen[g] && matches(&want[w], &got[g]) {
                seen[g] = true;
                if taken[g].is_none_or(|other| place(other, want, got, taken, seen)) {
                    taken[g] = Some(w);
                    return true;
                }
            }
        }
        false
    }
    if want.len() != got.len() {
        return false;
    }
    let mut taken = vec![None; got.len()];
    (0..want.len()).all(|w| place(w, want, got, &mut taken, &mut vec![false; got.len()]))
}

fn show_value(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => format!("{f:?}"),
        Value::Str(s) => format!("{s:?}"),
        Value::Array(a) => format!(
            "[{}]",
            a.iter().map(show_value).collect::<Vec<_>>().join(", ")
        ),
        other => format!("{other:?}"),
    }
}

fn show(recs: &[Rec]) -> String {
    if recs.is_empty() {
        return "nothing".to_string();
    }
    recs.iter()
        .map(|r| {
            let fields: Vec<String> = r
                .fields
                .iter()
                .map(|(k, v)| format!("{k}: {}", show_value(v)))
                .collect();
            format!("{} {{ {} }}", r.stream, fields.join(", "))
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// Run one fixture on the program of its block. `Err` says how the run
/// differs from the page.
pub fn run(block: &Block, f: &Fixture) -> Result<(), String> {
    let mut program = Runner::load(&block.body, f.on_runtime)?;
    // The wanted emits after each event, then at the end of the input.
    let mut steps: Vec<Vec<Rec>> = Vec::new();
    let mut evt = String::new();
    let mut at_end = false;
    for line in &f.lines {
        match line {
            Line::Event(e) => {
                if at_end {
                    return Err("an event after `end`".to_string());
                }
                evt.push_str(e);
                evt.push('\n');
                steps.push(Vec::new());
            }
            Line::Emit(e) => {
                let rec = written(e)?;
                if at_end {
                    steps.last_mut().unwrap().push(rec);
                } else {
                    steps
                        .last_mut()
                        .ok_or("a `=>` line before any event")?
                        .push(rec);
                }
            }
            Line::End => {
                at_end = true;
                steps.push(Vec::new());
            }
        }
    }
    if !at_end {
        steps.push(Vec::new());
    }
    let events = EventFileParser::parse(&evt).map_err(|e| format!("events: {e}"))?;
    let mut got: Vec<Vec<Rec>> = Vec::new();
    for timed in events {
        let emits = program
            .feed(timed.event)
            .map_err(|e| format!("a feed failed: {e}"))?;
        got.push(emits);
    }
    let end = program
        .end_of_input()
        .map_err(|e| format!("the end of the input failed: {e}"))?;
    got.push(end);

    let mut problems = String::new();
    if let Some(expect) = &f.expect {
        let want = expect
            .iter()
            .map(|l| written(l))
            .collect::<Result<Vec<_>, _>>()?;
        let all: Vec<Rec> = got.iter().flatten().cloned().collect();
        let same = if f.in_order {
            want.len() == all.len() && want.iter().zip(&all).all(|(w, g)| matches(w, g))
        } else {
            same_bag(&want, &all)
        };
        if !same {
            let _ = writeln!(
                problems,
                "    expected: {}\n    got:      {}",
                show(&want),
                show(&all)
            );
        }
    } else {
        for (i, (want, got)) in steps.iter().zip(&got).enumerate() {
            if !same_bag(want, got) {
                let when = if i + 1 == steps.len() {
                    "at the end of the input".to_string()
                } else {
                    format!("at event {}", i + 1)
                };
                let _ = writeln!(
                    problems,
                    "    {when}, expected: {}\n    {when}, got:      {}",
                    show(want),
                    show(got)
                );
            }
        }
    }
    let losses = program.losses();
    let losses: Vec<(&str, u64)> = losses.iter().filter(|(_, n)| *n > 0).collect();
    if let Some(want) = &f.losses {
        let held = |kind: &str| {
            losses
                .iter()
                .find(|(k, _)| *k == kind)
                .map_or(0, |(_, n)| *n)
        };
        let wrong = if want.is_empty() {
            !losses.is_empty()
        } else {
            want.iter().any(|(k, n)| held(k) != *n)
        };
        if wrong {
            let _ = writeln!(problems, "    losses expected: {want:?}");
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        let _ = write!(problems, "    losses: {losses:?}");
        Err(problems)
    }
}

/// The program of `entry`, or why there is none.
fn block_of(entry: &Entry, blocks: &[Block]) -> Result<Block, String> {
    if let Some(program) = &entry.program {
        return Ok(Block {
            page: entry.page.clone(),
            line: 0,
            body: program.clone(),
        });
    }
    let found: Vec<&Block> = blocks
        .iter()
        .filter(|b| b.page == entry.page && b.body.contains(&entry.anchor))
        .collect();
    match found.as_slice() {
        [one] => Ok((*one).clone()),
        [] => Err(format!(
            "{}: no program of {} holds `{}`",
            entry.at, entry.page, entry.anchor
        )),
        many => Err(format!(
            "{}: {} programs of {} hold `{}` (lines {:?})",
            entry.at,
            many.len(),
            entry.page,
            entry.anchor,
            many.iter().map(|b| b.line).collect::<Vec<_>>()
        )),
    }
}

/// What one fixture gave: the page, the program and the difference.
fn report(entry: &Entry, block: &Block, f: &Fixture, why: &str) -> String {
    format!(
        "{} ({}:{}){}\n  says: {}\n{why}\n",
        entry.at,
        block.page,
        block.line,
        f.pinned
            .as_ref()
            .map_or(String::new(), |id| format!(", pinned {id}")),
        f.says
    )
}

/// Every program of the docs has an entry, and every entry names one
/// program.
#[test]
fn every_documented_program_has_an_entry() {
    let blocks = programs();
    let entries = entries();
    let mut problems = Vec::new();
    let mut covered = vec![false; blocks.len()];
    for entry in entries.iter().filter(|e| e.program.is_none()) {
        match block_of(entry, &blocks) {
            Ok(block) => {
                let i = blocks
                    .iter()
                    .position(|b| b.page == block.page && b.line == block.line)
                    .unwrap();
                covered[i] = true;
            }
            Err(e) => problems.push(e),
        }
    }
    for (block, done) in blocks.iter().zip(&covered) {
        if !*done {
            let first = block.body.lines().find(|l| declares(l)).unwrap_or("");
            problems.push(format!(
                "{}:{} has no entry in doc_examples/ (`{first}`)",
                block.page, block.line
            ));
        }
    }
    let count = |want: fn(&Kind) -> bool| entries.iter().filter(|e| want(&e.kind)).count();
    println!(
        "{} documented programs; entries: {} fixtures, {} state nothing, {} ambiguous",
        blocks.len(),
        count(|k| matches!(k, Kind::Fixture(_))),
        count(|k| matches!(k, Kind::StatesNothing(_))),
        count(|k| matches!(k, Kind::Ambiguous(_))),
    );
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// Every fixture not pinned gives what its page says; every pinned one
/// still does not.
#[test]
fn documented_programs_give_what_their_pages_say() {
    let blocks = programs();
    let (mut ran, mut pinned) = (0, 0);
    let mut wrong = Vec::new();
    let mut fixed = Vec::new();
    for entry in entries() {
        let Kind::Fixture(f) = &entry.kind else {
            continue;
        };
        let Ok(block) = block_of(&entry, &blocks) else {
            continue; // every_documented_program_has_an_entry says why
        };
        let outcome = run(&block, f);
        match (&f.pinned, outcome) {
            (None, Ok(())) => ran += 1,
            (None, Err(why)) => wrong.push(report(&entry, &block, f, &why)),
            (Some(_), Err(_)) => pinned += 1,
            (Some(id), Ok(())) => fixed.push(format!(
                "{}: gives what the page says; take `pinned: {id}` off, and un-ignore its test",
                entry.at
            )),
        }
    }
    println!("doc examples: {ran} fixtures give what the page says, {pinned} pinned still differ");
    assert!(
        wrong.is_empty() && fixed.is_empty(),
        "{}{}",
        wrong.join("\n"),
        fixed.join("\n")
    );
}

/// The fixtures pinned with `id` give what their pages say: the test of a
/// finding, ignored until its fix.
#[allow(
    dead_code,
    reason = "the ignored test of a finding a fixture pins calls it; no fixture is pinned today"
)]
pub fn assert_pinned(id: &str) {
    let blocks = programs();
    let mut wrong = Vec::new();
    let mut found = 0;
    for entry in entries() {
        let Kind::Fixture(f) = &entry.kind else {
            continue;
        };
        if f.pinned.as_deref() != Some(id) {
            continue;
        }
        found += 1;
        let block = block_of(&entry, &blocks).unwrap_or_else(|e| panic!("{e}"));
        if let Err(why) = run(&block, f) {
            wrong.push(report(&entry, &block, f, &why));
        }
    }
    assert!(found > 0, "no fixture is pinned {id}");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
