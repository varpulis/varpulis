//! `varpulis run`: a program over the events that come on the standard input,
//! as they come.
//!
//! The command is a host of one input and one output, and does what the engine
//! asks of a host: each event is fed with its arrival, the timers go by the
//! clock of the machine, the program is told the time while nothing comes, and
//! its state is kept in a file where one is named. It knows no bus and opens no
//! connection (ADR-008).

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, BufWriter, ErrorKind, IsTerminal, Read, StdoutLock, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, RecvTimeoutError, SyncSender};
use std::sync::Arc;
use std::time::{Duration, Instant};

use signal_hook::consts::{SIGINT, SIGTERM};
use varpulis_engine::{CompileOptions, DateTime, Emit, Error, Program, TimeHint, TimerClock, Utc};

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
    /// Someone asked, with Ctrl-C or a SIGTERM.
    Asked,
}

pub fn run(args: &Args) -> Result<(), String> {
    let source = super::read(&args.program)?;
    let options = CompileOptions::new().timer_clock(TimerClock::Host);
    let mut program = Program::compile_with(&source, &options).map_err(|e| e.to_string())?;
    for warning in program.warnings() {
        eprintln!("{warning}");
    }
    program.set_idle_grace((args.idle > 0).then(|| Duration::from_secs(args.idle)));
    let mut kept = match &args.state {
        Some(path) => Some(Kept::open(path, args.save_every, &mut program)?),
        None => None,
    };

    let asked = asked_to_stop().map_err(|e| format!("signals: {e}"))?;
    if io::stdin().is_terminal() {
        eprintln!("reading events from the terminal, one JSON object per line");
    }
    let (sender, input) = sync_channel(AHEAD);
    std::thread::spawn(move || read_blocks(io::stdin().lock(), &sender));

    let mut live = Live::new(program, args.event_type.as_deref());
    live.fire(Utc::now())?;
    let mut said = Instant::now();
    let ended = loop {
        if asked.load(Ordering::Relaxed) {
            break Ended::Asked;
        }
        match input.recv_timeout(live.wait()) {
            Ok(Came::Lines(block)) => {
                for line in block.split_inclusive(|&byte| byte == b'\n') {
                    live.line(line)?;
                }
            }
            Ok(Came::TooLong) => live.too_long(),
            Ok(Came::Failed(e)) => {
                live.keep(kept.as_mut())?;
                return Err(format!("standard input: {e}"));
            }
            Err(RecvTimeoutError::Timeout) => live.tick()?,
            Err(RecvTimeoutError::Disconnected) if asked.load(Ordering::Relaxed) => {
                break Ended::Asked;
            }
            Err(RecvTimeoutError::Disconnected) => break Ended::Input,
        }
        if let Some(kept) = kept.as_mut().filter(|kept| kept.is_due()) {
            // The next write may do what this one could not: a full disk that
            // somebody makes room on.
            if let Err(e) = live.keep(Some(kept)) {
                eprintln!("the state is not written: {e}");
            }
        }
        if said.elapsed() >= SAY {
            live.say_what_is_lost();
            said = Instant::now();
        }
    };

    match (ended, &mut kept) {
        // What is open waits in the file for the next run.
        (_, Some(kept)) => live.keep(Some(kept))?,
        // Nothing comes after: what is open closes, as at the end of a file.
        (Ended::Input, None) => live.close()?,
        (Ended::Asked, None) => {}
    }
    live.say_the_end();
    Ok(())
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
/// that a line waits for no other.
fn read_blocks(mut input: impl Read, to: &SyncSender<Came>) {
    let mut block = Vec::new();
    // Whether the line being read is too long: it is passed over to its end.
    let mut passing = false;
    loop {
        let held = block.len();
        block.resize(held + BLOCK, 0);
        let read = input.read(&mut block[held..]);
        block.truncate(held + *read.as_ref().unwrap_or(&0));
        let over = match read {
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
                if over {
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
        let came = if over {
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
        if came.is_some_and(|came| to.send(came).is_err()) || over {
            return;
        }
    }
}

/// The program at work, and what is said of it.
struct Live<'a> {
    program: Program,
    /// The type of a line that names none.
    event_type: Option<&'a str>,
    out: BufWriter<StdoutLock<'static>>,
    /// The lines of the input, those that held an event, and those left out.
    lines: u64,
    events: u64,
    left_out: u64,
    emitted: u64,
    /// Whether the program has read or given something since its state was
    /// last written.
    moved: bool,
    /// What was lost when it was last said.
    said: Vec<u64>,
}

impl<'a> Live<'a> {
    fn new(program: Program, event_type: Option<&'a str>) -> Self {
        Self {
            program,
            event_type,
            out: BufWriter::new(io::stdout().lock()),
            lines: 0,
            events: 0,
            left_out: 0,
            emitted: 0,
            moved: false,
            said: Vec::new(),
        }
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
        let line = match line.strip_prefix(b"\xef\xbb\xbf") {
            Some(rest) if self.lines == 1 => rest,
            _ => line,
        };
        if line.trim_ascii().is_empty() {
            return Ok(());
        }
        let now = Utc::now();
        self.fire(now)?;
        let emits = match self.event_type {
            Some(named) => self.program.feed_json_at(named, line, TimeHint::None, now),
            None => match self.program.read_json_at(line, now) {
                Ok(event) => self.program.feed_at(event, now),
                Err(e) => Err(e),
            },
        };
        match emits {
            Ok(emits) => {
                self.events += 1;
                self.moved = true;
                self.print(&emits)
            }
            Err(Error::Event(why)) => {
                self.leave_out(&why);
                Ok(())
            }
            Err(e) => Err(e.to_string()),
        }
    }

    fn too_long(&mut self) {
        self.lines += 1;
        self.leave_out(&format!("it is longer than {} MiB", LINE_MAX >> 20));
    }

    /// Say that the line just read is left out: the first, the second, the
    /// fourth, and so on.
    fn leave_out(&mut self, why: &str) {
        self.left_out += 1;
        if self.left_out.is_power_of_two() {
            eprintln!("line {} is left out: {why}", self.lines);
        }
    }

    /// Nothing came: tell the program what time it is.
    fn tick(&mut self) -> Result<(), String> {
        let now = Utc::now();
        self.fire(now)?;
        let emits = self.program.tick_at(now).map_err(|e| e.to_string())?;
        self.print(&emits)
    }

    /// Fire the timers that are due. The first call starts them.
    fn fire(&mut self, now: DateTime<Utc>) -> Result<(), String> {
        if !self.program.has_timers() || self.program.next_deadline().is_some_and(|due| due > now) {
            return Ok(());
        }
        let emits = self.program.fire_due(now).map_err(|e| e.to_string())?;
        self.moved = true;
        self.print(&emits)
    }

    /// Close what is open: nothing comes after.
    fn close(&mut self) -> Result<(), String> {
        let emits = self.program.end_of_input().map_err(|e| e.to_string())?;
        self.print(&emits)
    }

    /// Print what the program emits, and see it out: whoever reads the alerts
    /// has each one as it comes.
    fn print(&mut self, emits: &[Emit]) -> Result<(), String> {
        if emits.is_empty() {
            return Ok(());
        }
        self.moved = true;
        self.emitted += emits.len() as u64;
        emits
            .iter()
            .try_for_each(|emit| writeln!(self.out, "{}", emit.to_json()))
            .and_then(|()| self.out.flush())
            .map_err(|e| format!("standard output: {e}"))
    }

    /// Write the program's state, if it has moved since it was last written.
    fn keep(&mut self, kept: Option<&mut Kept>) -> Result<(), String> {
        let Some(kept) = kept else { return Ok(()) };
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
            eprintln!("lines_left_out: {n} (lines of the input that hold no event)");
        }
    }

    fn say_the_end(&self) {
        super::say_losses(&self.program.losses());
        self.say_left_out();
        eprintln!("{} events in, {} emitted", self.events, self.emitted);
    }
}

/// The file that keeps a program's state from one run to the next.
struct Kept {
    path: PathBuf,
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
        let lock = private(&beside(path, "lock")).map_err(|e| at(&e))?;
        if matches!(lock.try_lock(), Err(TryLockError::WouldBlock)) {
            return Err(at(&"another `varpulis run` keeps its state there"));
        }
        match std::fs::read(path) {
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
        let new = beside(&self.path, "new");
        let put = || {
            let mut file = private(&new)?;
            file.write_all(&state)?;
            file.sync_all()?;
            std::fs::rename(&new, &self.path)
        };
        put().map_err(|e: io::Error| format!("{}: {e}", self.path.display()))
    }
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
