#!/usr/bin/env python3
"""varpulis-engine and varpulis-runtime stay free of any async runtime, broker client or server stack.

`varpulis-engine` exists so a host with its own threads and its own bus can
embed the engine (Vejas ADR-0031), and `varpulis-runtime` is what it runs. A
transitive dependency on tokio, a NATS or Kafka client, or an HTTP stack would
compile without a word and make the crate unusable for that host, so this fails
the build the moment one appears in `cargo tree`.

    python3 scripts/check-engine-deps.py               # gate both
    python3 scripts/check-engine-deps.py --package X   # gate another package
                                                       # (demonstration: X=varpulis-lsp fails)
"""
from __future__ import annotations

import argparse
import subprocess
import sys

FORBIDDEN = {
    # async runtimes and their reactor
    "tokio", "tokio-util", "mio", "async-std", "smol",
    # broker clients
    "async-nats", "nats", "rdkafka", "rdkafka-sys", "rumqttc", "pulsar", "redis",
    # HTTP / server stacks
    "reqwest", "hyper", "axum", "warp", "tower", "h2",
    # columnar aggregation, a feature of varpulis-runtime that the engine
    # turns off
    "arrow", "arrow-array", "parquet",
}

# What is gated: a package, the dependencies looked at, and the names of the
# list above it may have. varpulis-runtime is looked at whole, with every
# feature and what its own tests and benches take.
GATES = [
    ("varpulis-engine", ["-e", "normal"], set()),
    ("varpulis-runtime", ["-e", "normal,dev", "--all-features"], {"arrow-array"}),
]


def tree(package: str, edges: list[str], *more: str) -> str:
    return subprocess.run(
        ["cargo", "tree", "-p", package, *edges, *more],
        check=True, capture_output=True, text=True,
    ).stdout


def gate(package: str, edges: list[str], allowed: set[str]) -> bool:
    lines = tree(package, edges, "--prefix", "none").splitlines()
    names = {line.split(" ", 1)[0] for line in map(str.strip, lines) if line}
    hits = sorted(names & FORBIDDEN - allowed)
    print(f"{package}: {len(names)} packages (cargo tree {' '.join(edges)})")
    if not hits:
        print("no async runtime, broker client or server stack: ok")
        return True
    print(f"\nFORBIDDEN in {package}'s dependency tree: {', '.join(hits)}", file=sys.stderr)
    for hit in hits[:3]:
        chain = tree(package, edges, "-i", hit)
        print(f"\nwho pulls {hit} in:\n{chain.strip()}", file=sys.stderr)
    return False


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--package")
    args = ap.parse_args()
    gates = [(args.package, ["-e", "normal"], set())] if args.package else GATES
    return 0 if all([gate(*g) for g in gates]) else 1


if __name__ == "__main__":
    sys.exit(main())
