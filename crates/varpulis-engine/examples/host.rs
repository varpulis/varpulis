//! A host of the engine, driven from outside: what a process that embeds
//! `varpulis-engine` does with a program, one step a line.
//!
//! ```text
//! cargo run -p varpulis-engine --example host < steps.jsonl
//! ```
//!
//! ```text
//! {"do": "load", "vpl": "connector Bus = nats(url: \"nats://localhost:4222\")\n\nstream Hot = Reading\n    .where(celsius > 80)\n    .to(Bus, topic: \"hot\")\n"}
//! {"do": "feed", "payload": {"event_type": "Reading", "timestamp": 1764583200000, "celsius": 92}}
//! ```
//!
//! Each step ([`Step`]) is answered by one line of JSON, in order. One that
//! fails answers `{"error": "..."}`, and the next one is read: the program is
//! as it was. A service has the same calls in its own loop, with its bus in
//! the place of the two pipes.

use std::io::{BufRead, Write};
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Map, Value};
use varpulis_engine::{
    event_from_json, CompileOptions, DateTime, Emit, EvalBudget, Program, TimeHint, TimerClock, Utc,
};

/// A step, its name under `do`.
#[derive(Deserialize)]
#[serde(tag = "do", rename_all = "snake_case", deny_unknown_fields)]
enum Step {
    /// Compile a program, in the place of the one before it. Answers its
    /// warnings and what it declares.
    Load {
        vpl: String,
        /// What moves its timers. A program with a `timer()` needs it.
        timers: Option<Clock>,
        /// The steps and the bytes of one evaluation.
        eval_budget: Option<(u64, u64)>,
        /// The steps and the bytes of what one input event causes.
        event_budget: Option<(u64, u64)>,
        max_runs: Option<usize>,
        /// In milliseconds: how long a silent type holds the others back.
        idle_grace: Option<u64>,
        /// How many events at most wait for a stream to read them.
        max_waiting: Option<usize>,
    },
    /// Give it a payload. Answers what that emits, as each step below down
    /// to `end`.
    Feed {
        payload: Payload,
        /// The type of a payload that names none.
        #[serde(default = "event")]
        event_type: String,
        /// The time of a payload that has none.
        fallback: Option<DateTime<Utc>>,
        /// The time of the payload, whatever it says.
        #[serde(rename = "override")]
        over: Option<DateTime<Utc>>,
        /// When the bus stored it.
        arrival: Option<DateTime<Utc>>,
    },
    /// Give it payloads at once.
    Batch {
        payloads: Vec<Payload>,
        #[serde(default = "event")]
        event_type: String,
    },
    /// Fire the timers due at a time.
    Fire { at: DateTime<Utc> },
    /// Close what time has closed by `now`, on the clock of the arrivals, or so
    /// many milliseconds after the load.
    Tick {
        now: Option<DateTime<Utc>>,
        ms: Option<u64>,
    },
    /// Close what is open: no event follows.
    End,
    /// Answers its state, as a text.
    Snapshot,
    /// Put a state back, in a program just loaded as after a restart, or in
    /// one that has gone on.
    Restore { snapshot: String },
    /// Answers how far back, in milliseconds, the events go that a program
    /// loaded anew has to be fed to go on as this one; `null` when that is all
    /// of them.
    Reach,
    /// Answers what it let go of, by kind.
    Losses,
    /// Answers how many events wait for a stream to read them, for each
    /// stream, since what time and for which type.
    Waiting,
}

/// `timers` of a `load`.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Clock {
    /// `fire` alone.
    Host,
    /// The events, and `fire`.
    Events,
}

/// An object, or a text that holds one and is given as it is: a JSON object
/// read here has lost the order of its keys.
#[derive(Deserialize)]
#[serde(untagged)]
enum Payload {
    Text(String),
    Object(Map<String, Value>),
}

impl Payload {
    fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::Text(text) => text.into_bytes(),
            Self::Object(fields) => Value::Object(fields).to_string().into_bytes(),
        }
    }
}

fn event() -> String {
    "Event".to_string()
}

type Answer = Result<String, Box<dyn std::error::Error>>;

/// The program loaded last, with when it was.
#[derive(Default)]
struct Host(Option<(Program, DateTime<Utc>)>);

impl Host {
    /// Do the step of a line.
    fn answer(&mut self, line: &str) -> Answer {
        let step = serde_json::from_str(line)?;
        if let Step::Load {
            vpl,
            timers,
            eval_budget,
            event_budget,
            max_runs,
            idle_grace,
            max_waiting,
        } = step
        {
            let mut options = CompileOptions::new();
            if let Some(clock) = timers {
                options = options.timer_clock(match clock {
                    Clock::Host => TimerClock::Host,
                    Clock::Events => TimerClock::EventTime,
                });
            }
            if let Some((steps, bytes)) = eval_budget {
                options = options.eval_budget(EvalBudget::new(steps, bytes));
            }
            if let Some((steps, bytes)) = event_budget {
                options = options.event_budget(EvalBudget::new(steps, bytes));
            }
            let mut program = Program::compile_with(&vpl, &options)?;
            if let Some(max) = max_runs {
                program.set_max_runs(max);
            }
            program.set_idle_grace(idle_grace.map(Duration::from_millis));
            if let Some(max) = max_waiting {
                program.set_max_waiting(max);
            }
            let answer = declared(&program);
            self.0 = Some((program, Utc::now()));
            return Ok(answer);
        }

        let (program, loaded) = self.0.as_mut().ok_or("no program is loaded")?;
        let emits = match step {
            Step::Load { .. } => unreachable!("done above"),
            Step::Feed {
                payload,
                event_type,
                fallback,
                over,
                arrival,
            } => {
                let hint = match (fallback, over) {
                    (_, Some(time)) => TimeHint::Override(time),
                    (Some(time), None) => TimeHint::Fallback(time),
                    (None, None) => TimeHint::None,
                };
                let payload = payload.into_bytes();
                match arrival {
                    Some(at) => program.feed_json_at(&event_type, &payload, hint, at)?,
                    None => program.feed_json_with_time(&event_type, &payload, hint)?,
                }
            }
            Step::Batch {
                payloads,
                event_type,
            } => {
                let events: Result<Vec<_>, _> = payloads
                    .into_iter()
                    .map(|payload| event_from_json(&event_type, &payload.into_bytes()))
                    .collect();
                program.feed_batch(events?)?
            }
            Step::Fire { at } => program.fire_due(at)?,
            Step::Tick { now, ms } => {
                let after = ms.map(|ms| *loaded + Duration::from_millis(ms));
                program.tick_at(now.or(after).ok_or("a tick has a `now`, or an `ms`")?)?
            }
            Step::End => program.end_of_input()?,
            Step::Snapshot => {
                let state = String::from_utf8(program.snapshot()?)?;
                return Ok(json!({ "snapshot": state }).to_string());
            }
            Step::Restore { snapshot } => {
                program.restore(snapshot.as_bytes())?;
                return Ok(json!({ "restored": true }).to_string());
            }
            Step::Reach => {
                let reach = program.reach().map(|reach| reach.as_secs_f64() * 1e3);
                return Ok(json!({ "reach": reach }).to_string());
            }
            Step::Losses => {
                let losses = program.losses();
                let counts = losses.iter().filter(|(_, count)| *count > 0);
                let counts: Map<_, _> = counts
                    .map(|(kind, count)| (kind.to_string(), count.into()))
                    .collect();
                return Ok(json!({ "losses": counts }).to_string());
            }
            Step::Waiting => {
                let waiting: Vec<Value> = program
                    .waiting()
                    .iter()
                    .map(|of| json!({ "stream": of.stream, "events": of.events, "since": of.since, "awaits": of.awaits }))
                    .collect();
                return Ok(json!({ "waiting": waiting }).to_string());
            }
        };
        Ok(given(&emits))
    }
}

/// What a program says as it loads.
fn declared(program: &Program) -> String {
    let sources: Vec<Value> = program
        .sources()
        .iter()
        .map(|from| json!({ "connector": from.connector_name, "topic": from.topic_override, "event_type": from.event_type }))
        .collect();
    let sinks: Vec<Value> = program
        .sinks()
        .iter()
        .map(|to| {
            // A topic computed for each event is `null` here, and told with
            // the event.
            json!({ "stream": to.stream, "connector": to.connector_name, "topic": to.topic, "dynamic_topic": to.dynamic_topic })
        })
        .collect();
    json!({ "warnings": program.warnings(), "sources": sources, "sinks": sinks }).to_string()
}

/// What a step emits: each output with the connector and the topic it goes to,
/// or with `null` when it goes by no `.to()`, and its payload as the bytes a
/// service publishes.
fn given(emits: &[Emit]) -> String {
    let emits: Vec<String> = emits
        .iter()
        .map(|emit| {
            let sink = emit
                .sink
                .as_ref()
                .map(|to| json!({ "connector": to.connector_name, "topic": to.topic }));
            format!(
                r#"{{"stream":{},"sink":{},"time":"{}","payload":{}}}"#,
                json!(emit.stream),
                json!(sink),
                emit.event.timestamp.to_rfc3339(),
                String::from_utf8_lossy(&emit.to_payload())
            )
        })
        .collect();
    format!(r#"{{"emits":[{}]}}"#, emits.join(","))
}

/// Answer each line of `steps` in `answers`.
fn serve(steps: impl BufRead, mut answers: impl Write) -> std::io::Result<()> {
    let mut host = Host::default();
    for line in steps.lines() {
        let answer = host
            .answer(&line?)
            .unwrap_or_else(|error| json!({ "error": error.to_string() }).to_string());
        writeln!(answers, "{answer}")?;
    }
    Ok(())
}

fn main() -> std::io::Result<()> {
    serve(std::io::stdin().lock(), std::io::stdout().lock())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answers(steps: &[Value]) -> Vec<Value> {
        let steps: Vec<String> = steps.iter().map(Value::to_string).collect();
        let mut answers = Vec::new();
        serve(steps.join("\n").as_bytes(), &mut answers).unwrap();
        let lines = std::str::from_utf8(&answers).unwrap().lines();
        lines
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    const PAID: &str = "\
connector Bus = nats(url: \"nats://localhost:4222\")

stream Paid = Order as o
    -> Payment where order == o.id as p
    .within(5m)
    .emit(order: o.id, amount: p.amount)
    .to(Bus, topic: \"paid\")
";

    /// A sequence opened before a snapshot closes on the event that comes
    /// after the restart.
    #[test]
    fn a_program_goes_on_after_a_restart() {
        let load = json!({ "do": "load", "vpl": PAID });
        let order = json!({ "event_type": "Order", "timestamp": 1_000, "id": 7 });
        let payment =
            json!({ "event_type": "Payment", "timestamp": 2_000, "order": 7, "amount": 12.5 });
        let before = answers(&[
            load.clone(),
            json!({ "do": "feed", "payload": order }),
            json!({ "do": "snapshot" }),
        ]);
        assert_eq!(before[0]["sinks"][0]["topic"], "paid");
        assert_eq!(before[1], json!({ "emits": [] }));

        let after = answers(&[
            load,
            json!({ "do": "restore", "snapshot": before[2]["snapshot"] }),
            json!({ "do": "batch", "payloads": [payment.to_string()] }),
            json!({ "do": "losses" }),
        ]);
        assert_eq!(after[1], json!({ "restored": true }));
        assert_eq!(
            after[2],
            json!({ "emits": [{
                "stream": "Paid",
                "sink": { "connector": "Bus", "topic": "paid" },
                "time": "1970-01-01T00:00:02+00:00",
                "payload": { "event_type": "Paid", "timestamp": "1970-01-01T00:00:02Z", "order": 7, "amount": 12.5 },
            }] })
        );
        assert_eq!(after[3], json!({ "losses": {} }));
    }

    /// A snapshot is refused in a program that has no place for it. The host
    /// feeds that program what it kept of its reach, drops what comes out of
    /// it, and goes on.
    #[test]
    fn a_host_whose_snapshot_is_refused_feeds_again_what_it_kept() {
        let load = |vpl: &str| json!({ "do": "load", "vpl": vpl });
        let order = json!({ "do": "feed", "payload": { "event_type": "Order", "timestamp": 1_000, "id": 7 } });
        let payment = json!({ "do": "feed", "payload": { "event_type": "Payment", "timestamp": 2_000, "order": 7, "amount": 12.5 } });
        let before = answers(&[load(PAID), order.clone(), json!({ "do": "snapshot" })]);
        let renamed = PAID.replace("as p\n", "as paid\n");
        let after = answers(&[
            load(&renamed.replace("p.amount", "paid.amount")),
            json!({ "do": "restore", "snapshot": before[2]["snapshot"] }),
            json!({ "do": "reach" }),
            order,
            payment,
        ]);
        let refused = after[1]["error"].as_str().unwrap();
        assert!(refused.starts_with("snapshot: the pattern of `Paid` is built another way"));
        assert_eq!(after[2], json!({ "reach": 300_000.0 }));
        assert_eq!(after[3], json!({ "emits": [] }));
        assert_eq!(after[4]["emits"][0]["payload"]["amount"], 12.5);
    }

    /// An event that two `.to()`s take is two outputs, each as it is where
    /// its `.to()` stands, with the topic it goes to.
    #[test]
    fn each_to_gives_its_own_output() {
        let vpl = "connector Bus = nats(url: \"nats://localhost:4222\", topic: \"rooms\")\n\n\
                   stream Rooms = Reading\n    .to(Bus)\n    .where(celsius > 80)\n    \
                   .select(room, celsius)\n    .to(Bus, topic: \"hot.\" + room)\n";
        let reading = |celsius: i64| json!({ "event_type": "Reading", "timestamp": 1_000, "room": "attic", "celsius": celsius, "battery": 9 });
        let answers = answers(&[
            json!({ "do": "load", "vpl": vpl }),
            json!({ "do": "feed", "payload": reading(20) }),
            json!({ "do": "feed", "payload": reading(92) }),
        ]);
        assert_eq!(
            answers[0]["sinks"],
            json!([
                { "stream": "Rooms", "connector": "Bus", "topic": "rooms", "dynamic_topic": false },
                { "stream": "Rooms", "connector": "Bus", "topic": null, "dynamic_topic": true },
            ])
        );
        let sent = |answer: &Value| -> Vec<(Value, Value)> {
            let emits = answer["emits"].as_array().unwrap();
            let sent = emits.iter().map(|emit| {
                (
                    emit["sink"]["topic"].clone(),
                    emit["payload"]["battery"].clone(),
                )
            });
            sent.collect()
        };
        assert_eq!(sent(&answers[1]), [(json!("rooms"), json!(9))]);
        assert_eq!(
            sent(&answers[2]),
            [
                (json!("rooms"), json!(9)),
                (json!("hot.attic"), Value::Null)
            ]
        );
    }

    /// The clocks a host has: the timers', and the one that closes what a
    /// silent type holds.
    #[test]
    fn the_hosts_clocks_make_a_program_speak() {
        let beats = answers(&[
            json!({ "do": "load", "vpl": "stream Beat = timer(5s)\n    .emit(ok: true)\n", "timers": "host" }),
            json!({ "do": "fire", "at": "2026-01-01T00:00:00Z" }),
            json!({ "do": "fire", "at": "2026-01-01T00:00:05Z" }),
        ]);
        assert_eq!(beats[1], json!({ "emits": [] }));
        assert_eq!(beats[2]["emits"][0]["time"], "2026-01-01T00:00:05+00:00");

        let counts = answers(&[
            json!({ "do": "load", "vpl": "stream PerMinute = Hit\n    .window(1m)\n    .aggregate(hits: count())\n    .emit(hits: hits)\n", "idle_grace": 1_000 }),
            json!({ "do": "feed", "event_type": "Hit", "payload": {}, "override": "2026-01-01T00:00:00Z" }),
            json!({ "do": "tick", "ms": 120_000 }),
            json!({ "do": "end" }),
        ]);
        assert_eq!(counts[2]["emits"][0]["payload"]["hits"], 1);
        assert_eq!(counts[3], json!({ "emits": [] }));
    }

    /// An event given with its arrival is read no later than that, and what a
    /// silent type holds closes as the arrivals say: after a restart too, a
    /// grace past the end of the window.
    #[test]
    fn the_arrivals_say_how_long_a_type_has_been_silent() {
        let load = json!({ "do": "load", "vpl": "stream PerMinute = Hit\n    .window(1m)\n    .aggregate(hits: count())\n    .emit(hits: hits)\n", "idle_grace": 10_000 });
        let before = answers(&[
            load.clone(),
            json!({ "do": "feed", "event_type": "Hit", "payload": { "timestamp": "2026-01-02T00:00:00Z" }, "arrival": "2026-01-01T00:00:00Z" }),
            json!({ "do": "losses" }),
            json!({ "do": "snapshot" }),
        ]);
        assert_eq!(before[2], json!({ "losses": { "times_ahead": 1 } }));
        let after = answers(&[
            load,
            json!({ "do": "restore", "snapshot": before[3]["snapshot"] }),
            json!({ "do": "tick", "now": "2026-01-01T00:01:09Z" }),
            json!({ "do": "tick", "now": "2026-01-01T00:01:10Z" }),
            json!({ "do": "tick" }),
        ]);
        assert_eq!(after[2], json!({ "emits": [] }));
        assert_eq!(after[3]["emits"][0]["payload"]["hits"], 1);
        assert!(after[4]["error"].is_string());
    }

    /// What waits, and for which type; past the number that may wait, it is
    /// read and counted.
    #[test]
    fn a_host_tells_what_waits() {
        let vpl = "stream Failures = Failure\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
                   stream Breach = Failures as f\n    -> Success as s\n    .within(5m)\n    .emit(n: f.n)\n";
        let at = |ty: &str, ms: i64| json!({ "do": "feed", "payload": { "event_type": ty, "timestamp": ms } });
        let answers = answers(&[
            json!({ "do": "load", "vpl": vpl, "max_waiting": 1 }),
            at("Failure", 1_000),
            at("Success", 65_000),
            json!({ "do": "waiting" }),
            at("Success", 66_000),
            json!({ "do": "waiting" }),
            json!({ "do": "losses" }),
        ]);
        assert_eq!(
            answers[3],
            json!({ "waiting": [{ "stream": "Breach", "events": 1, "since": "1970-01-01T00:01:05Z", "awaits": "Failure" }] })
        );
        assert_eq!(answers[5], json!({ "waiting": [] }));
        assert_eq!(answers[6], json!({ "losses": { "events_read_early": 2 } }));
    }

    /// A step that fails says why, and the next one finds the program as it
    /// was.
    #[test]
    fn a_step_that_fails_is_answered_and_the_next_one_read() {
        let answers = answers(&[
            json!({ "do": "end" }),
            json!({ "do": "load", "vpl": "stream S = E\n    .emit(n: 1)\n" }),
            json!({ "do": "load", "vpl": "stream S = \n" }),
            json!({ "do": "feed", "payload": "{" }),
            json!({ "do": "feed", "payload": {}, "at": "now" }),
            json!({ "do": "feed", "event_type": "E", "payload": { "timestamp": 0 } }),
        ]);
        assert_eq!(answers[0], json!({ "error": "no program is loaded" }));
        for refused in &answers[2..5] {
            assert!(refused["error"].is_string(), "{refused}");
        }
        assert_eq!(answers[5]["emits"][0]["stream"], "S");
    }
}
