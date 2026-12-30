<div align="center">

# Varpulis

**A complex-event-processing engine that says "this, then that, within two minutes" — and means it.**

[![CI](https://github.com/varpulis/varpulis/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/varpulis/varpulis/actions/workflows/ci.yml)
[![docs.rs](https://docs.rs/varpulis-core/badge.svg)](https://docs.rs/varpulis-core)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue)](LICENSE-MIT)

[Language](docs/language/overview.md) · [Semantics](docs/adr/004-sase-plus-semantics.md) · [Scenarios](docs/scenarios/) · [Benchmarks](docs/spec/benchmarks.md)

</div>

## Try it in your browser

Open the [playground](https://www.varpulis-cep.com/playground/), pick
*Intrusion kill chain* and press Run. Three hosts send large uploads, and one
alert comes out, for ws-17: a Word document started PowerShell, which dumped
credentials and ran discovery, in either order, and nothing blocked it before
180 MB left the host. On ws-22 the endpoint agent killed the chain, and
srv-backup's nightly uploads never followed a shell. Move ws-17's upload to
`@1900s` and the alert goes: the 30 minutes are judged in the events' own time.
The engine runs in the page, so nothing you type leaves your browser.

![The kill-chain example in the playground: one alert for ws-17, then none once its upload is late](docs/assets/playground.gif)

## Your Sigma rules come with you

```bash
pip install sigma-cli pysigma-backend-varpulis
sigma convert -t varpulis rules/     # a VPL program on stdout
```

Correlation rules convert too: a `temporal_ordered` correlation becomes a
sequence matched as the events arrive. We converted the Windows rules of the
SigmaHQ repository, 2,398 of 2,410, and ran them as one program over the
196,081 events of MITRE's APT29 evaluation. They raised 2,834 alerts from 82
rules, on exactly the events an independent Sigma engine flags, in 26 seconds
on one laptop core. [How it was checked, and how to run it yourself](https://github.com/varpulis/pySigma-backend-varpulis/tree/main/bench).

## Ten lines

```vpl
event SmbConnect:
    host: str
    target: str

event ServiceStart:
    host: str
    image: str

stream LateralMovement = SmbConnect as smb
    -> ServiceStart where host == smb.target as svc
    .within(2m)
    .emit(rule: "lateral_movement", from: smb.host, to: svc.host, image: svc.image)
```

```rust
use varpulis_engine::Program;

let mut program = Program::compile(include_str!("lateral.vpl"))?;
program.feed_json("SmbConnect", br#"{"@timestamp":"2026-09-21T10:00:00Z","host":"ws-1","target":"srv-9"}"#)?;
let emits = program.feed_json("ServiceStart", br#"{"@timestamp":"2026-09-21T10:01:00Z","host":"srv-9","image":"psexesvc.exe"}"#)?;
assert_eq!(emits[0].to_json()["rule"], "lateral_movement");
```

Time is the events' own: the same two payloads three minutes apart in
`@timestamp` match nothing, however fast they arrive. A `Program` can
`snapshot()` its state and `restore()` it into a fresh one; where to keep
the bytes and which position in the input they stand for is the host's
contract.

## What it is

Varpulis is the engine: a SASE+ pattern matcher with Kleene closures,
negation, `.within()` judged in **event time**, windows, joins, and trend
aggregation (refused at load for now), driven by VPL, a small language for
saying what a sequence of events means. It is a library. It opens no socket,
spawns no thread and carries no async runtime: `cargo tree -p varpulis-engine`
names no tokio, no broker client, no HTTP server, and a CI gate keeps it so.

It runs inside a host that owns the bus. The reference host is
[Vejas](https://github.com/cpoder/vejas), where a `.vpl` file under
`detects/` is a unit with a durable JetStream consumer, emit-before-ack,
snapshots and resume by sequence ([ADR-008](docs/adr/008-engine-only-platform-retired.md)).

Working on detection for a SOC? [www.varpulis-cep.com](https://www.varpulis-cep.com)
has a fixed-price proof of concept, and a free first step: send three of your
correlation rules and get them back ported.

## The command line

```bash
cargo install varpulis-cli
varpulis check examples/security-demo/detect_lateral_movement.vpl
varpulis simulate -p examples/playground/kill-chain.vpl -e examples/playground/kill-chain.evt
```

The [releases](https://github.com/varpulis/varpulis/releases) have a binary for
Linux, macOS and Windows. The two files are in this repository, and
`cargo install --path crates/varpulis-cli` builds the command from it.

`check` loads the program into the engine and says `ok` or why not;
`simulate` runs it over an `.evt` file and prints every emit as a JSON line.
`run` does so over the events that come on its standard input, as they come:

```bash
tail -n 0 -F app.jsonl | varpulis run -p rule.vpl
```

On a bus, a program runs as a Vejas detect unit.

## Crates

| Crate | What it is |
|---|---|
| `varpulis-engine` | the engine as a library: `Program::compile / feed / feed_json / snapshot / restore` |
| `varpulis-core`, `varpulis-parser` | the language: AST, values, events, the parser, the payload decoder |
| `varpulis-runtime` | execution: SASE+, windows, joins, snapshots |
| `varpulis-sase`, `varpulis-hamlet`, `varpulis-zdd`, `varpulis-simd` | pattern matching and Kleene closures, trend aggregation and its decision diagrams (not reachable from VPL until rewritten), SIMD kernels |
| `varpulis-lsp`, `varpulis-wasm`, `varpulis-engine-wasm` | the language server, the parser and the engine for WebAssembly |
| [`varpulis-python`](crates/varpulis-python/README.md) | the engine as a Python package, built with `maturin` |
| `varpulis-cli` | `varpulis check`, `parse`, `simulate`, `run` |

## Performance

Same machine, same events, the same detection program on the bus: the engine
inside a Vejas detect unit runs at 18 600 events/s at 16 publishers against
a per-event flow at 16 200 (`bench/README.md` in Vejas). In isolation the
engine's share is under 10 µs an event. Measured engine figures are in
[docs/spec/benchmarks.md](docs/spec/benchmarks.md).

## Build & test

```bash
cargo build
cargo test --workspace
make verify        # fmt + clippy + audit + deny + doc, the CI gates
```

Rust 1.93 or newer. The engine's dependency gate:
`python3 scripts/check-engine-deps.py`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Decisions are recorded in
[docs/adr/](docs/adr/).

## License

MIT or Apache-2.0, at your option.
