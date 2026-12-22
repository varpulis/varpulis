# MSRV Policy and Feature Flag Matrix

## Minimum Supported Rust Version (MSRV)

**Current MSRV: Rust 1.93**

Defined in `Cargo.toml` under `[workspace.package]`:

```toml
rust-version = "1.93"
```

All workspace members inherit this version. CI runs `cargo test --workspace` on the
MSRV toolchain to ensure tests (not just compilation) pass.

### MSRV Update Policy

- MSRV increases are treated as **minor** version bumps (SemVer).
- MSRV is only raised when a dependency update or language feature provides
  meaningful value (performance, safety, ergonomics).
- CI enforces MSRV on every push to `main` and on all pull requests.

## Workspace Crates

| Crate | Description |
|-------|-------------|
| `varpulis-core` | AST, values, events, validation, the payload decoder |
| `varpulis-parser` | VPL language parser |
| `varpulis-runtime` | Execution: patterns, windows, joins, snapshots |
| `varpulis-engine` | The engine as a library to embed: `Program` |
| `varpulis-sase` | SASE+ pattern matching |
| `varpulis-zdd` | Zero-suppressed decision diagrams |
| `varpulis-pst` | Prediction suffix trees |
| `varpulis-hamlet` | Trend aggregation |
| `varpulis-simd` | SIMD kernels |
| `varpulis-cli` | The `varpulis` command: `check`, `parse`, `simulate` |
| `varpulis-lsp` | Language Server Protocol |
| `varpulis-wasm` | The parser for WebAssembly, and the WASM functions a program imports |
| `varpulis-engine-wasm` | The engine for WebAssembly |

## Feature Flags

`arrow` is on by default. The others are off: enable one with
`-p <crate> --features <flag>`.

| Crate | Feature | Description | Key Dependency |
|-------|---------|-------------|----------------|
| `varpulis-runtime` | `arrow` | Columnar aggregation; the command, `varpulis-engine` and the browser build turn it off | `arrow-array 58` |
| `varpulis-runtime` | `binary-codec` | Snapshots in MessagePack | `rmp-serde 1.3` |
| `varpulis-runtime` | `onnx` | ONNX models in `.score()` | `ort 2.0.0-rc.12` |
| `varpulis-runtime` | `gpu` | ONNX models on a GPU (implies `onnx`) | `ort` |
| `varpulis-runtime` | `wasm-udf` | Functions of a program in WASM | `varpulis-wasm` |
| `varpulis-runtime` | `wasm` | The browser build (`wasm32-unknown-unknown`) | |
| `varpulis-wasm` | `smartmodule` | The host of WASM functions | `wasmtime 48` |

> **MSRV exception:** `wasmtime 48` declares `rust-version = 1.95`, and no
> release that fixes RUSTSEC-2026-0222 / RUSTSEC-2026-0269 builds on 1.93.
> The default workspace build stays on the 1.93 MSRV; enabling `smartmodule`
> (or `varpulis-runtime/wasm-udf`) requires rustc 1.95+, which is what the
> pinned `rust-toolchain.toml` and the CI feature-flag matrix already use.

## CI Feature Testing

`scripts/feature-matrix.py` reads the features from the manifests, and CI
checks each one, and each combination the code gates on, with `cargo check`
and `cargo clippy --all-targets -- -D warnings`. See
`.github/workflows/ci.yml`.
