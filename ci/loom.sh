#!/usr/bin/env bash
# Explore the worker/handle handoff, without starting a native I/O engine.
set -euo pipefail

cd "$(dirname "$0")/.."

RUSTFLAGS='--cfg ruio_loom --cfg ruio_engine="park"' \
    cargo test --locked -p ruio-executor --lib blocking::loom_tests::
