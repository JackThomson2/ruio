#!/usr/bin/env bash
# Explore cross-thread handoffs without starting a native I/O engine.
set -euo pipefail

cd "$(dirname "$0")/.."
. ci/engines.sh

RUSTFLAGS="--cfg ruio_loom $park_cfg" \
    cargo test --locked -p ruio-engine -p ruio-executor -p ruio-sync --lib loom_tests::
