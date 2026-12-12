#!/usr/bin/env bash
# The portable engine needs no kernel I/O. Keep Miri's isolation, borrow
# and leak checks on; include the local buffer pool used by the I/O engines.
set -euo pipefail

cd "$(dirname "$0")/.."
. ci/engines.sh

export RUSTFLAGS=$park_cfg
export MIRIFLAGS="${MIRIFLAGS:+$MIRIFLAGS }-Zmiri-strict-provenance"
test=(cargo "+${RUIO_NIGHTLY:-nightly}" miri test --locked)

"${test[@]}" -p ruio-executor --features futures --test runtime --test handle --test abort \
    --test local --test coop --test stream --test join_set --test time --test remote_time --test interval \
    --test clock --test select --test join --test task_local --test pin
"${test[@]}" -p ruio-executor --test unbounded local
"${test[@]}" -p ruio-executor --lib wheel::tests::
"${test[@]}" -p ruio-buf --features local-pool --lib

# Include every primitive and its threaded tests, including those that
# participate in Tokio's cooperative budget. Only repetition counts shrink.
"${test[@]}" -p ruio-sync --all-features --lib
