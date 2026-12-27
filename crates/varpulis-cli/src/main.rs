//! `varpulis` — the engine's command line.
//!
//! Check a program, print its syntax tree, run it over an event file or over
//! the events that come on the standard input, and print what it emits.
//! Running a program on a bus is a host's job; the reference host is Vejas,
//! where a program is a `detect` unit.
//!
//! Stdout holds the results and nothing else. What there is to say of them
//! goes to stderr: diagnostics, what the program itself prints and logs, what
//! the run lost.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::prelude::*;
use varpulis_engine::{CompileOptions, Program, TimerClock};
use varpulis_runtime::engine::{PROGRAM_LOG_TARGET, VALIDATOR_LOG_TARGET};
use varpulis_runtime::{Event, LossCounters, StreamingEventReader};

mod run;

#[derive(Parser)]
#[command(
    name = "varpulis",
    version,
    about = "The Varpulis CEP engine: check, simulate and run VPL programs"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Check a VPL program: parse it, validate it, load it into the engine
    Check {
        /// Path to the .vpl file
        file: PathBuf,
    },
    /// Print a VPL program's syntax tree
    Parse {
        /// Path to the .vpl file
        file: PathBuf,
    },
    /// Run a VPL program over an event file and print what it emits, one
    /// JSON object per line
    Simulate {
        /// Path to the VPL program (.vpl)
        #[arg(short, long)]
        program: PathBuf,
        /// Path to the event file: `Type { field: value }` or JSON lines
        #[arg(short, long)]
        events: PathBuf,
        /// Print every input event on stderr as it is fed
        #[arg(short, long)]
        verbose: bool,
        /// Accepted for older command lines; the engine runs on one thread
        #[arg(short = 'w', long, hide = true)]
        workers: Option<usize>,
    },
    /// Run a VPL program over the events that come on the standard input, one
    /// JSON object per line, and print what it emits as it comes
    Run(run::Args),
}

fn main() -> ExitCode {
    match command() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// What the CLI compiles with: `simulate` is a replay, so its timers fire on
/// the events' own time, and `check` gives the verdict `simulate` would.
fn replay_options() -> CompileOptions {
    CompileOptions::new().timer_clock(TimerClock::EventTime)
}

fn read(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))
}

/// The events of an event file, and how many of them were cut to the limits
/// of an input. All are read before the first is fed: a line that cannot be
/// read stops the run before it prints a result.
fn read_events(path: &Path) -> Result<(Vec<Event>, u64), String> {
    let in_file = |e: String| format!("{}: {e}", path.display());
    let mut reader = StreamingEventReader::from_file(path).map_err(in_file)?;
    let events = reader.by_ref().collect::<Result<_, _>>().map_err(in_file)?;
    Ok((events, reader.inputs_cut()))
}

/// Print on stderr what the engine logs: its warnings, and every line the
/// program writes with `.log()` or `.alert()`. The commands print the
/// validator's warnings themselves, with their place.
fn log_to_stderr() {
    let levels = Targets::new()
        .with_default(LevelFilter::WARN)
        .with_target(PROGRAM_LOG_TARGET, LevelFilter::TRACE)
        .with_target(VALIDATOR_LOG_TARGET, LevelFilter::OFF);
    let lines = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_target(false)
        .without_time();
    tracing_subscriber::registry()
        .with(lines)
        .with(levels)
        .init();
}

/// What a counter of [`varpulis_runtime::LossCounters`] counts, in few
/// words.
fn meaning(counter: &str) -> &'static str {
    match counter {
        "runs_dropped" => "pattern runs not opened, or given up: the pattern held all it can",
        "runs_evicted" => "pattern runs closed early to make room",
        "join_events_evicted" => "events a join let go of while a match could take them",
        "and_events_evicted" => "events an `and` let go of while a match could take them",
        "filters_without_value" => "events dropped because a condition had no value",
        "timer_periods_skipped" => "timer periods that passed without firing",
        "calls_cut" => "evaluations and matches cut: calls too deep, or a budget spent",
        "values_left_out" => "fields and aggregated values left out, having no value",
        "outputs_without_topic" => "outputs not given: the topic of their `.to()` had no value",
        "statements_without_value" => "statements of a function that had no value to decide on",
        "times_unreadable" => "events with no usable time",
        "times_unreadable_replaced" => "events that took their host's time, having none usable",
        "times_ahead" => "events stamped after they came, by more than a minute",
        "late_events" => "events dropped for coming too late",
        "streams_reset" => "streams started over: nothing counts one",
        "sequence_steps_out_of_order" => {
            "events a sequence did not take: stamped before the last one it took"
        }
        "events_read_early" => "events a stream read before what was due before them",
        "inputs_cut" => "events cut to the limits of an input",
        "closure_events_unasked" => {
            "events past the twenty that a closure lists: they wait for nothing"
        }
        "late_runs_cut" => {
            "pattern runs so late that some of what the pattern read after them is gone"
        }
        _ => "see the documentation of the engine's loss counters",
    }
}

/// Say on stderr what was lost: a line for each counter that is not zero.
fn say_losses(losses: &LossCounters) {
    for (counter, n) in losses.iter().filter(|(_, n)| *n > 0) {
        eprintln!("{counter}: {n} ({})", meaning(counter));
    }
}

fn command() -> Result<(), String> {
    log_to_stderr();
    match Cli::parse().command {
        Command::Check { file } => {
            let src = read(&file)?;
            match Program::check_with(&src, &replay_options()) {
                Ok(warnings) => {
                    for warning in warnings {
                        eprintln!("{warning}");
                    }
                    println!("ok");
                    Ok(())
                }
                Err(varpulis_engine::Error::Invalid(diagnostics)) => {
                    eprintln!("{diagnostics}");
                    Err(format!("{} does not check", file.display()))
                }
                Err(e) => Err(e.to_string()),
            }
        }
        Command::Parse { file } => {
            let src = read(&file)?;
            let ast = varpulis_parser::parse(&src).map_err(|e| e.to_string())?;
            println!("{ast:#?}");
            Ok(())
        }
        Command::Simulate {
            program,
            events,
            verbose,
            workers: _,
        } => {
            let src = read(&program)?;
            let mut program =
                Program::compile_with(&src, &replay_options()).map_err(|e| e.to_string())?;
            // What `check` warns about, the run says too, before its results.
            for warning in program.warnings() {
                eprintln!("{warning}");
            }
            let (events, inputs_cut) = read_events(&events)?;
            let stdout = std::io::stdout();
            let mut out = stdout.lock();
            let (fed, mut emitted) = (events.len(), 0usize);
            for event in events {
                if verbose {
                    eprintln!("-> {}", String::from_utf8_lossy(&event.to_sink_payload()));
                }
                for emit in program.feed(event).map_err(|e| e.to_string())? {
                    emitted += 1;
                    writeln!(out, "{}", emit.to_json()).map_err(|e| e.to_string())?;
                }
            }
            for emit in program.end_of_input().map_err(|e| e.to_string())? {
                emitted += 1;
                writeln!(out, "{}", emit.to_json()).map_err(|e| e.to_string())?;
            }
            let mut losses = program.losses();
            losses.inputs_cut += inputs_cut;
            say_losses(&losses);
            eprintln!("{fed} events in, {emitted} emitted");
            Ok(())
        }
        Command::Run(args) => run::run(&args),
    }
}

#[cfg(test)]
mod tests {
    use varpulis_runtime::LossCounters;

    use super::meaning;

    /// A counter added to the engine gets its words here too.
    #[test]
    fn every_loss_counter_has_its_words() {
        for (counter, _) in LossCounters::default().iter() {
            assert_ne!(meaning(counter), meaning("no such counter"), "{counter}");
        }
    }
}
