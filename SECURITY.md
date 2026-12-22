# Security Policy

Varpulis is a library and a command. A host gives the library a program and
its events, and takes what comes out. The command reads the files it is given
and prints. Neither opens a connection or writes a file. Who may connect, the
credentials, and where events and snapshots are kept are for the host to
decide.

## Reporting Vulnerabilities

If you discover a security vulnerability in Varpulis, please report it responsibly.

**Email:** security@varpulis-cep.com

Please include:
- A description of the vulnerability and its potential impact
- Steps to reproduce the issue
- Any proof-of-concept code, if applicable
- Your name and contact information (for credit in the Hall of Fame)

Do NOT open a public GitHub issue for security vulnerabilities.

## Scope

In scope, in the crates, the command, the browser build and the editor
extension of this repository:

- **A program**: VPL source that crashes the parser or the load, or makes
  either take time or memory without bound.
- **What a program reads**: an event, a payload, a line of an event file or a
  snapshot that crashes the engine or gets past a bound listed below, and any
  read or write of memory outside its own.
- **The browser build and the [playground](https://www.varpulis-cep.com/playground/)**:
  a program, an event or a link that runs script in the page.
- **The editor extension and the language server**: a file that runs code
  when it is opened.

## Out of Scope

- What a host does around the engine: its connections, its credentials and its storage (please report these to that host's project)
- Social engineering attacks against maintainers or users
- Denial-of-service attacks against live demo or production services
- Vulnerabilities in third-party dependencies (please report these upstream and notify us so we can update)
- Issues requiring physical access to the host machine
- Bugs in development tooling (benchmarks, test harnesses)

## Response Timeline

| Stage | Timeline |
|-------|----------|
| Acknowledgment of report | Within 48 hours |
| Initial assessment and severity rating | Within 7 days |
| Fix timeline communicated to reporter | Within 14 days |
| Patch released (critical/high) | Best effort within 30 days |
| Patch released (medium/low) | Best effort within 90 days |

## Disclosure Policy

We follow a 90-day coordinated disclosure policy:

1. Reporter submits the vulnerability privately via email.
2. We acknowledge receipt and begin assessment.
3. We work with the reporter to understand and validate the issue.
4. We develop and test a fix.
5. We release the fix and publish a security advisory.
6. The reporter may publish their findings 90 days after the initial report, or after the fix is released, whichever comes first.

We ask that reporters refrain from public disclosure until the coordinated timeline expires or we have released a patch.

## Security Measures in Place

- **No connection**: the engine's dependencies hold no async runtime, broker
  client or HTTP stack, and CI fails when one appears
  (`scripts/check-engine-deps.py`).
- **Bounds on a program**: the parser refuses one whose brackets or
  expressions nest too deep, or whose constants are too large
  (`crates/varpulis-parser/src/pest_parser.rs` and `constants.rs`).
- **Bounds on the work**: each evaluation and each input event has a budget of
  steps and of bytes, a function's calls nest 256 deep at most (64 in
  WebAssembly), and the lists and maps it builds 64 levels. What goes past is
  cut, and counted ([ADR-009](docs/adr/009-evaluation-budget.md)).
- **Bounds on an event**: the JSON decoder keeps 1,024 fields, 256 KiB of a
  string, 10,000 elements of a list and 32 levels, and counts each event it
  cuts (`crates/varpulis-core/src/limits.rs`). The size of a payload is for
  the host to bound.
- **Bounds on a pattern**: 10,000 open runs, for each partition when it has
  some, unless the host sets another cap (`Program::set_max_runs`). A run
  past it is not opened, and is counted.
- **Snapshots**: a restore refuses one nested deeper than the engine writes,
  and leaves the program as it was (`crates/varpulis-runtime/src/codec.rs`).
- **`unsafe` code**: the workspace's lints refuse it in every crate but
  `varpulis-simd`, whose vector kernels need it (`Cargo.toml`).
- **Dependencies**: `cargo audit` and `cargo deny` run on each pull request,
  on `main` and every night (`.github/workflows/ci.yml`). `deny.toml` gives the
  reason for each advisory it sets aside.
- **Fuzzing**: targets for the parser and for the reader of events
  (`crates/varpulis-parser/fuzz`, `crates/varpulis-runtime/fuzz`).

## Supported Versions

| Version | Supported |
|---------|-----------|
| 0.11.x | Yes |
| < 0.11.0 | No |

## Hall of Fame

We gratefully acknowledge security researchers who have responsibly disclosed vulnerabilities:

*No reports yet -- be the first!*
