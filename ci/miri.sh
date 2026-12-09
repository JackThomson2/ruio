#!/usr/bin/env bash
# The portable engine needs no kernel I/O. Keep Miri's isolation, borrow
# and leak checks on; include the local buffer pool used by the I/O engines.
set -euo pipefail

cd "$(dirname "$0")/.."

export RUSTFLAGS='--cfg ruio_engine="park"'
export MIRIFLAGS="${MIRIFLAGS:+$MIRIFLAGS }-Zmiri-strict-provenance"
test=(cargo "+${RUIO_NIGHTLY:-nightly}" miri test --locked)

"${test[@]}" -p ruio-executor --features futures --test runtime --test handle --test abort \
    --test local --test coop --test stream
"${test[@]}" -p ruio-executor --test unbounded local
"${test[@]}" -p ruio-buf --features local-pool --lib

# Check ownership of the payload and registered wakers, including unwinding
# and cross-thread handoff. Leave the high-volume stress tests to native CI.
"${test[@]}" -p ruio-sync --lib -- oneshot::tests:: \
    --skip concurrent_race_stress_never_drops_or_leaks \
    --skip pool_handles_burst_overflow_and_thread_exit
