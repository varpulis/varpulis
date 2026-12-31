//! `varpulis run`: a program over the events that come on the standard input,
//! as they come.
//!
//! The command is a host of one input and one output, and does what the engine
//! asks of a host: each event is fed with its arrival, the timers go by the
//! clock of the machine, the program is told the time while nothing comes, and
//! its state is kept in a file where one is named. It knows no bus and opens no
//! connection (ADR-008).

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, ErrorKind, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, sync_channel, Receiver, RecvTimeoutError, Sender, SyncSender};
use std::sync::Arc;
use std::time::{Duration, Instant};

use signal_hook::consts::{SIGINT, SIGTERM};
use varpulis_engine::{CompileOptions, DateTime, Emit, Error, Program, TimerClock, Utc};

use super::types;

/// How much is read of the input at once.
const BLOCK: usize = 64 << 10;
/// The longest line that is read as an event: the size of a payload is for the
/// host to bound.
const LINE_MAX: usize = 8 << 20;
/// The blocks read ahead of the program.
const AHEAD: usize = 16;
/// How long nothing comes before the program is told the time.
const LOOK: Duration = Duration::from_millis(200);
/// How often what was lost is said while the command runs.
const SAY: Duration = Duration::from_mins(1);
/// How long the reader of the results has, in all, once somebody has asked the
/// command to stop.
const LEAVE: Duration = Duration::from_secs(5);
/// How long a reader that is on time is given once [`LEAVE`] is over.
const LAST: Duration = Duration::from_millis(50);
/// The results held before they are handed to be printed, within a turn.
const HELD: usize = 1 << 20;

/// Say `line` on stderr. Whether anybody reads it changes nothing of the run.
macro_rules! say {
    ($($line:tt)*) => {{
        let _ = writeln!(io::stderr(), $($line)*);
    }};
}

#[derive(clap::Args)]
pub struct Args {
    /// Path to the VPL program (.vpl)
    #[arg(short, long)]
    program: PathBuf,
    /// The event type of a line that names none
    #[arg(short = 't', long, value_name = "TYPE")]
    event_type: Option<String>,
    /// Keep the program's state in this file, and start from what it holds
    #[arg(short, long, value_name = "FILE")]
    state: Option<PathBuf>,
    /// How long the state may go unwritten while events come
    #[arg(long, value_name = "SECONDS", default_value_t = 5)]
    save_every: u64,
    /// How long an event type sends nothing before its clock goes on without
    /// it, for what waits on it; 0 waits for its next event
    #[arg(long, value_name = "SECONDS", default_value_t = 10)]
    idle: u64,
}

/// Why the command stops.
enum Ended {
    /// The input is over.
    Input,
    /// Someone asked, with Ctrl-C or a SIGTERM, or nobody reads the results.
    Asked,
}

pub fn run(args: &Args) -> Result<(), String> {
    let source = super::read(&args.program)?;
    let options = CompileOptions::new().timer_clock(TimerClock::Host);
    let mut program = Program::compile_with(&source, &options).map_err(|e| e.to_string())?;
    for warning in program.warnings() {
        say!("{warning}");
    }
    program.set_idle_grace((args.idle > 0).then(|| Duration::from_secs(args.idle)));
    let mut kept = match &args.state {
        Some(path) => Some(Kept::open(path, args.save_every, &mut program)?),
        None => None,
    };

    let asked = asked_to_stop().map_err(|e| format!("signals: {e}"))?;
    if io::stdin().is_terminal() {
        say!("reading events from the terminal, one JSON object per line");
    }
    let (sender, input) = sync_channel(AHEAD);
    // Set where the command stops by itself, nobody reading its results. The
    // signals have a flag of their own, whose second one ends it at once.
    let left = Arc::new(AtomicBool::new(false));
    let stops = [asked.clone(), left.clone()];
    let over = move || stops.iter().any(|stop| stop.load(Ordering::Relaxed));
    std::thread::spawn(move || read_blocks(io::stdin().lock(), &sender, over));

    let mut live = Live::new(program, args.event_type.as_deref(), asked.clone());
    live.fire(Utc::now())?;
    live.flush();
    let mut said = Instant::now();
    let ended = loop {
        live.look();
        if asked.load(Ordering::Relaxed) || live.unread.is_some() {
            break Ended::Asked;
        }
        match input.recv_timeout(live.wait()) {
            Ok(came) => {
                if let Some(e) = live.take(came)? {
                    live.keep(kept.as_mut())?;
                    return Err(format!("standard input: {e}"));
                }
                live.tell()?;
            }
            Err(RecvTimeoutError::Timeout) => live.tick()?,
            Err(RecvTimeoutError::Disconnected) if asked.load(Ordering::Relaxed) => {
                break Ended::Asked;
            }
            Err(RecvTimeoutError::Disconnected) => break Ended::Input,
        }
        live.flush();
        if let Some(kept) = kept.as_mut().filter(|kept| kept.is_due()) {
            // The next write may do what this one could not: a full disk that
            // somebody makes room on.
            if let Err(e) = live.keep(Some(kept)) {
                say!("the state is not written: {e}");
            }
        }
        if said.elapsed() >= SAY {
            live.say_what_is_lost();
            said = Instant::now();
        }
    };

    if matches!(ended, Ended::Asked) {
        // What was read of the input is taken: nothing more is read, and what
        // is on its way comes first. A reader that has gone stops the input as
        // a signal does.
        left.store(true, Ordering::Relaxed);
        while let Ok(came) = input.recv_timeout(LOOK) {
            if let Some(e) = live.take(came)? {
                say!("standard input: {e}");
            }
            live.flush();
        }
    }
    match (ended, &mut kept) {
        // What is open waits in the file for the next run.
        (_, Some(kept)) => live.keep(Some(kept))?,
        // Nothing comes after: what is open closes, as at the end of a file.
        (Ended::Input, None) => live.close()?,
        (Ended::Asked, None) => {}
    }
    live.flush();
    live.settle();
    live.say_the_end();
    match &live.unread {
        Some(e) => Err(format!("standard output: {e}")),
        None => Ok(()),
    }
}

/// Set once somebody asks the command to stop. Asked twice, it ends at once.
fn asked_to_stop() -> io::Result<Arc<AtomicBool>> {
    let asked = Arc::new(AtomicBool::new(false));
    for signal in [SIGINT, SIGTERM] {
        signal_hook::flag::register_conditional_default(signal, asked.clone())?;
        signal_hook::flag::register(signal, asked.clone())?;
    }
    Ok(asked)
}

/// What came on the input.
enum Came {
    /// Whole lines, and the last of the input where it does not end one.
    Lines(Vec<u8>),
    /// A line longer than [`LINE_MAX`], which is not kept.
    TooLong,
    Failed(io::Error),
}

/// Read `input` to its end by blocks of whole lines: all that has come, so
/// that a line waits for no other. Once it is `over`, no more is read: what
/// was read is handed over, and a line whose end was not read is not taken.
fn read_blocks(mut input: impl Read, to: &SyncSender<Came>, over: impl Fn() -> bool) {
    let mut block = Vec::new();
    // Whether the line being read is too long: it is passed over to its end.
    let mut passing = false;
    loop {
        let held = block.len();
        block.resize(held + BLOCK, 0);
        let read = input.read(&mut block[held..]);
        block.truncate(held + *read.as_ref().unwrap_or(&0));
        let ended = match read {
            Ok(read) => read == 0,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => {
                let _ = to.send(Came::Failed(e));
                return;
            }
        };
        // Where what has just come begins.
        let fresh = if passing {
            let Some(end) = block.iter().position(|&byte| byte == b'\n') else {
                block.clear();
                if ended {
                    return;
                }
                continue;
            };
            block.drain(..=end);
            passing = false;
            0
        } else {
            held
        };
        let came = if ended {
            Some(std::mem::take(&mut block))
        } else if let Some(end) = block[fresh..].iter().rposition(|&byte| byte == b'\n') {
            let begun = block.split_off(fresh + end + 1);
            Some(std::mem::replace(&mut block, begun))
        } else {
            None
        };
        let came = match came {
            Some(lines) if lines.is_empty() => None,
            Some(lines) => Some(Came::Lines(lines)),
            None if block.len() > LINE_MAX => {
                block.clear();
                passing = true;
                Some(Came::TooLong)
            }
            None => None,
        };
        let handed = came.is_some();
        if came.is_some_and(|came| to.send(came).is_err()) || ended {
            return;
        }
        if handed && over() {
            return;
        }
    }
}

/// The program at work, and what is said of it.
struct Live<'a> {
    program: Program,
    /// The type of a line that names none.
    event_type: Option<&'a str>,
    /// The results not yet handed to be printed.
    out: Vec<u8>,
    /// Where they go, to a thread that prints them, so that a reader that is
    /// slow to take them holds no signal; and what became of the last handed.
    to_print: SyncSender<Vec<u8>>,
    printed: Receiver<io::Result<()>>,
    /// Whether results have been handed over and not answered for.
    printing: bool,
    /// Why the results can no longer be read.
    unread: Option<io::Error>,
    /// Set once somebody asks the command to stop, and until when the reader
    /// of the results is then waited for.
    asked: Arc<AtomicBool>,
    leave: Option<Instant>,
    /// When the program was last told the time, by an event or without one.
    told: Instant,
    /// The lines of the input, those that held an event, and those left out.
    lines: u64,
    events: u64,
    /// The types of the events read.
    came: types::Came,
    left_out: u64,
    emitted: u64,
    /// Whether the program has read or given something since its state was
    /// last written.
    moved: bool,
    /// What was lost when it was last said.
    said: Vec<u64>,
}

impl Drop for Live<'_> {
    /// What was given before an error ends the command is printed all the same.
    fn drop(&mut self) {
        self.flush();
        self.settle();
    }
}

/// Print each of the results that come on `from`, and say what became of it.
fn print_results(from: &Receiver<Vec<u8>>, to: &Sender<io::Result<()>>) {
    for results in from {
        let mut out = io::stdout().lock();
        let done = out.write_all(&results).and_then(|()| out.flush());
        if to.send(done).is_err() {
            return;
        }
    }
}

impl<'a> Live<'a> {
    fn new(program: Program, event_type: Option<&'a str>, asked: Arc<AtomicBool>) -> Self {
        let (to_print, results) = sync_channel(1);
        let (done, printed) = channel();
        std::thread::spawn(move || print_results(&results, &done));
        Self {
            program,
            event_type,
            out: Vec::new(),
            to_print,
            printed,
            printing: false,
            unread: None,
            asked,
            leave: None,
            told: Instant::now(),
            lines: 0,
            events: 0,
            came: types::Came::default(),
            left_out: 0,
            emitted: 0,
            moved: false,
            said: Vec::new(),
        }
    }

    /// Read what came on the input. Gives the error that ends it, if one did.
    fn take(&mut self, came: Came) -> Result<Option<io::Error>, String> {
        match came {
            Came::Lines(block) => {
                for line in block.split_inclusive(|&byte| byte == b'\n') {
                    self.line(line)?;
                }
            }
            Came::TooLong => self.too_long(),
            Came::Failed(e) => return Ok(Some(e)),
        }
        Ok(None)
    }

    /// Tell the program the time, if what came has not told it for a while:
    /// lines that hold no event say nothing of it.
    fn tell(&mut self) -> Result<(), String> {
        if self.told.elapsed() >= LOOK {
            self.tick()?;
        }
        Ok(())
    }

    /// How long to wait for a line: until a timer is due, and never so long
    /// that the time goes untold.
    fn wait(&self) -> Duration {
        let timer = self.program.next_deadline();
        timer.map_or(LOOK, |due| {
            (due - Utc::now()).to_std().unwrap_or_default().min(LOOK)
        })
    }

    /// Read a line of the input, which came now. One that holds no event is
    /// left out, and the next is read: the input does not end there.
    fn line(&mut self, line: &[u8]) -> Result<(), String> {
        self.lines += 1;
        if line.strip_suffix(b"\n").unwrap_or(line).len() > LINE_MAX {
            self.leave_out_long();
            return Ok(());
        }
        let line = match line.strip_prefix(b"\xef\xbb\xbf") {
            Some(rest) if self.lines == 1 => rest,
            _ => line,
        };
        if line.trim_ascii().is_empty() {
            return Ok(());
        }
        let now = Utc::now();
        self.fire(now)?;
        let emits = match self.program.read_json_at(self.event_type, line, now) {
            Ok(event) => {
                self.came.count(&self.program, &event.event_type);
                self.program.feed_at(event, now)
            }
            Err(e) => Err(e),
        };
        match emits {
            Ok(emits) => {
                self.events += 1;
                self.moved = true;
                self.told = Instant::now();
                self.print(&emits);
                Ok(())
            }
            Err(Error::Event(why)) => {
                self.leave_out(&why);
                Ok(())
            }
            Err(e) => Err(e.to_string()),
        }
    }

    /// A line that was not kept, being too long.
    fn too_long(&mut self) {
        self.lines += 1;
        self.leave_out_long();
    }

    fn leave_out_long(&mut self) {
        self.leave_out(&format!("it is longer than {} MiB", LINE_MAX >> 20));
    }

    /// Say that the line just read is left out: the first, the second, the
    /// fourth, and so on.
    fn leave_out(&mut self, why: &str) {
        self.left_out += 1;
        if self.left_out.is_power_of_two() {
            say!("line {} is left out: {why}", self.lines);
        }
    }

    /// Nothing came: tell the program what time it is.
    fn tick(&mut self) -> Result<(), String> {
        let now = Utc::now();
        self.fire(now)?;
        let emits = self.program.tick_at(now).map_err(|e| e.to_string())?;
        self.told = Instant::now();
        self.print(&emits);
        Ok(())
    }

    /// Fire the timers that are due. The first call starts them.
    fn fire(&mut self, now: DateTime<Utc>) -> Result<(), String> {
        if !self.program.has_timers() || self.program.next_deadline().is_some_and(|due| due > now) {
            return Ok(());
        }
        let emits = self.program.fire_due(now).map_err(|e| e.to_string())?;
        self.moved = true;
        self.print(&emits);
        Ok(())
    }

    /// Close what is open: nothing comes after.
    fn close(&mut self) -> Result<(), String> {
        let emits = self.program.end_of_input().map_err(|e| e.to_string())?;
        self.print(&emits);
        Ok(())
    }

    /// Hold what the program emits, to be printed at the end of the turn, or
    /// at once when there is much of it.
    fn print(&mut self, emits: &[Emit]) {
        if emits.is_empty() {
            return;
        }
        self.moved = true;
        self.emitted += emits.len() as u64;
        for emit in emits {
            // Writing into a `Vec` does not fail.
            let _ = writeln!(self.out, "{}", emit.to_json());
        }
        if self.out.len() >= HELD {
            self.flush();
        }
    }

    /// Hand what is held to be printed, once what was handed before has been.
    fn flush(&mut self) {
        if self.out.is_empty() {
            return;
        }
        self.settle();
        let results = std::mem::take(&mut self.out);
        // Nothing takes results that nobody reads.
        if self.unread.is_none() {
            self.printing = self.to_print.send(results).is_ok();
        }
    }

    /// See whether what was handed to be printed has been.
    fn look(&mut self) {
        if !self.printing {
            return;
        }
        if let Ok(done) = self.printed.try_recv() {
            self.printing = false;
            self.unread = done.err();
        }
    }

    /// Wait until what was handed to be printed has been: a slow reader holds
    /// the command, and no longer than [`LEAVE`] in all once somebody has
    /// asked it to stop.
    fn settle(&mut self) {
        while self.printing && self.unread.is_none() {
            // One deadline for the whole of the stop, however many results
            // are still to be taken.
            let by = self
                .asked
                .load(Ordering::Relaxed)
                .then(|| *self.leave.get_or_insert_with(|| Instant::now() + LEAVE));
            let wait = by.map_or(LOOK, |by| {
                by.saturating_duration_since(Instant::now())
                    .clamp(LAST, LOOK)
            });
            match self.printed.recv_timeout(wait) {
                Ok(done) => {
                    self.printing = false;
                    self.unread = done.err();
                }
                Err(RecvTimeoutError::Timeout) => {
                    if by.is_some_and(|by| Instant::now() >= by) {
                        let why = "nobody read the last results";
                        self.unread = Some(io::Error::new(ErrorKind::TimedOut, why));
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    self.unread = Some(ErrorKind::BrokenPipe.into());
                }
            }
        }
    }

    /// Write the program's state, if it has moved since it was last written.
    /// What it has emitted is printed first: no state is written that has
    /// forgotten a result still to be printed.
    fn keep(&mut self, kept: Option<&mut Kept>) -> Result<(), String> {
        let Some(kept) = kept else { return Ok(()) };
        self.flush();
        self.settle();
        if self.moved {
            kept.write(&self.program)?;
            self.moved = false;
        }
        Ok(())
    }

    /// Say what was lost, if there is more to say than the last time.
    fn say_what_is_lost(&mut self) {
        let losses = self.program.losses();
        let mut now: Vec<u64> = losses.iter().map(|(_, n)| n).collect();
        now.push(self.left_out);
        if now.iter().any(|n| *n > 0) && now != self.said {
            super::say_losses(&losses);
            self.say_left_out();
        }
        self.said = now;
    }

    fn say_left_out(&self) {
        if self.left_out > 0 {
            let n = self.left_out;
            say!("lines_left_out: {n} (lines of the input that hold no event)");
        }
    }

    fn say_the_end(&self) {
        super::say_losses(&self.program.losses());
        self.say_left_out();
        self.came.say(&self.program, "input");
        say!("{} events in, {} emitted", self.events, self.emitted);
    }
}

/// The file that keeps a program's state from one run to the next.
struct Kept {
    /// The path as it was given, which the messages name.
    path: PathBuf,
    /// The file it leads to, which is read and written.
    file: PathBuf,
    every: Duration,
    /// When the state was last written, or tried.
    last: Instant,
    /// Held locked for as long as the command runs: of two that keep their
    /// state in one file, each would undo what the other wrote.
    _lock: File,
}

impl Kept {
    /// Put the state that `path` holds back in `program`, and see that it can
    /// be written, before an event is read.
    fn open(path: &Path, every: u64, program: &mut Program) -> Result<Self, String> {
        let at = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
        // A link stays one, and the lock is that of the file.
        let file = leads_to(path).map_err(|e| at(&e))?;
        let lock = private(&beside(&file, "lock")).map_err(|e| at(&e))?;
        if matches!(lock.try_lock(), Err(TryLockError::WouldBlock)) {
            return Err(at(&"another `varpulis run` keeps its state there"));
        }
        match std::fs::read(&file) {
            Ok(state) => program.restore(&state).map_err(|e| {
                at(&format!(
                    "{e}\nThe program does not go on from this state. Without the file it starts \
                     from nothing: what was open is lost."
                ))
            })?,
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(at(&e)),
        }
        let mut kept = Self {
            path: path.to_path_buf(),
            file,
            every: Duration::from_secs(every),
            last: Instant::now(),
            _lock: lock,
        };
        kept.write(program)?;
        Ok(kept)
    }

    fn is_due(&self) -> bool {
        self.last.elapsed() >= self.every
    }

    /// Write the state of `program` beside the file, then in its place: the
    /// file holds the one or the other, whole.
    fn write(&mut self, program: &Program) -> Result<(), String> {
        self.last = Instant::now();
        let state = program.snapshot().map_err(|e| e.to_string())?;
        let new = beside(&self.file, "new");
        let put = || {
            let mut file = private(&new)?;
            file.write_all(&state)?;
            file.sync_all()?;
            std::fs::rename(&new, &self.file)
        };
        put().map_err(|e: io::Error| format!("{}: {e}", self.path.display()))
    }
}

/// The file that `path` leads to through its links, there or not yet.
fn leads_to(path: &Path) -> io::Result<PathBuf> {
    match std::fs::canonicalize(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        found => return found,
    }
    let mut file = path.to_path_buf();
    while let Ok(to) = std::fs::read_link(&file) {
        file.pop();
        file.push(to);
    }
    Ok(file)
}

/// `path` with `.<end>` after its name.
fn beside(path: &Path, end: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".");
    name.push(end);
    name.into()
}

/// An empty file that its owner alone can read: a state holds events.
fn private(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A command that somebody has asked to stop, waiting since `leave` for the
    /// results it handed over; and what says that they are printed.
    fn stopping(leave: Instant) -> (Live<'static>, Sender<io::Result<()>>) {
        let program = Program::compile("stream S = A\n    .emit(x: x)\n").unwrap();
        let mut live = Live::new(program, None, Arc::new(AtomicBool::new(true)));
        let (done, printed) = channel();
        live.printed = printed;
        live.printing = true;
        live.leave = Some(leave);
        (live, done)
    }

    /// The time a reader has is one for the whole of the stop, not one for each
    /// of the results.
    #[test]
    fn a_reader_has_its_time_once() {
        let began = Instant::now();
        let (mut live, _done) = stopping(began + Duration::from_millis(100));
        live.settle();
        let waited = began.elapsed();
        assert!(waited >= Duration::from_millis(100), "{waited:?}");
        assert!(waited < LEAVE, "{waited:?}");
        assert_eq!(live.unread.as_ref().unwrap().kind(), ErrorKind::TimedOut);
    }

    /// Once that time is over, a reader that takes its results as they come is
    /// not one that has left.
    #[test]
    fn a_reader_on_time_is_waited_for_when_its_time_is_over() {
        let (mut live, done) = stopping(Instant::now());
        let reader = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(5));
            done.send(Ok(()))
        });
        live.settle();
        assert!(live.unread.is_none() && !live.printing);
        assert!(reader.join().unwrap().is_ok());
    }
}
