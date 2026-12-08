#!/usr/bin/env bash
# Cross-link macOS tests on Linux and run the Mach-O binaries under Darling.
set -euo pipefail

cd "$(dirname "$0")/.."
if [[ $(uname -sm) != "Linux x86_64" ]]; then
    echo "The Darling tests need an x86_64 Linux host." >&2
    exit 1
fi

if (( $# == 0 )); then
    # A panic under Darling can terminate libtest before it prints captured output.
    set -- -p ruio-kqueue --test engine --test readiness \
        -p ruio --test fs_kqueue --test network_streams_kqueue -- --nocapture
fi

# On first launch darlingserver inherits its client's file descriptors.
# Start it off Cargo's pipes so readers see EOF when the tests finish.
log=$(mktemp)
trap 'rm -f "$log"' EXIT
if ! timeout -k 5s 30s darling shell true </dev/null >"$log" 2>&1; then
    cat "$log" >&2
    echo "Could not start the Darling shell; check 'darling shell uname -sm'." >&2
    exit 1
fi

export MACOSX_DEPLOYMENT_TARGET=10.15
cargo-zigbuild test --config ci/darling.toml --target x86_64-apple-darwin \
    --locked --all-features "$@"
