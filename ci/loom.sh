#!/usr/bin/env bash
# Explore cross-thread handoffs without starting a native I/O engine.
set -euo pipefail

cd "$(dirname "$0")/.."
. ci/engines.sh

# The park engine, the executor and the sync primitives, whose models run on the
# park engine.
RUSTFLAGS="--cfg ruio_loom $park_cfg" \
    cargo test --locked -p ruio-engine -p ruio-executor -p ruio-sync --lib loom_tests::

# The io_uring driver and ruio, whose models are of the engine they run on. The
# cfg changes every unit's flags, so it builds in a target directory of its own.
RUSTFLAGS="--cfg ruio_loom" CARGO_TARGET_DIR=target/loom \
    cargo test --locked -p ruio-uring -p ruio --lib loom_tests::
