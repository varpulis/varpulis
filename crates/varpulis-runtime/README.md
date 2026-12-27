# varpulis-runtime

The engine that runs a VPL program: it takes events on the thread that calls it
and gives what the program outputs. Its interface can change from one version
to the next: a host uses `varpulis-engine`.

Part of [Varpulis](https://github.com/varpulis/varpulis), an event correlation
engine. To run programs from Rust, use
[`varpulis-engine`](https://crates.io/crates/varpulis-engine). For the command
line, install [`varpulis-cli`](https://crates.io/crates/varpulis-cli).
