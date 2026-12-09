#!/usr/bin/env bash
# Runs the kqueue engine's tests on iOS, on a Mac with Xcode: built for
# the iOS simulator and run on a device of it, the first booted or else
# the first there is, which this boots. With no arguments it runs what the
# macos job of CI runs; Cargo arguments select other tests instead, as in
#
#   ci/ios-simulator.sh -p ruio --test kqueue -- --nocapture
#
# simctl passes a test only the environment variables named with the
# prefix SIMCTL_CHILD_, without it: SIMCTL_CHILD_RUST_BACKTRACE=1.
set -euo pipefail

cd "$(dirname "$0")/.."
if [[ $(uname -s) != Darwin ]] || ! xcrun --find simctl >/dev/null 2>&1; then
    echo "The iOS simulator needs a Mac with Xcode." >&2
    exit 1
fi
case $(uname -m) in
    arm64) target=aarch64-apple-ios-sim ;;
    *) target=x86_64-apple-ios ;;
esac

# The UDID of the device, which ci/ios-simulator.toml spawns the tests on.
# A booted device of another platform, a watch say, is passed over.
RUIO_SIMULATOR=$(xcrun simctl list devices available | awk -v os=iOS '
    /^-- / { ours = $2 == os; next }
    ours && (n = split($0, field, /[()]/)) >= 5 {
        if (!first) first = field[n - 3]
        if (!booted && field[n - 1] == "Booted") booted = field[n - 3]
    }
    END { print booted ? booted : first }')
if [[ -z $RUIO_SIMULATOR ]]; then
    echo "Xcode has no iOS simulator; add one in Devices and Simulators." >&2
    exit 1
fi
xcrun simctl bootstatus "$RUIO_SIMULATOR" -b >/dev/null
export RUIO_SIMULATOR

test=(cargo test --config ci/ios-simulator.toml --target "$target" --locked --all-features)
if (( $# > 0 )); then
    exec "${test[@]}" "$@"
fi
# Of ruio-compat, as in the macos job, the library and its tests: its
# examples are written for the adapters of io_uring and the completion port.
status=0
"${test[@]}" --no-fail-fast -p ruio-engine -p ruio-buf -p ruio-kqueue -p ruio-executor -p ruio ||
    status=$?
"${test[@]}" --no-fail-fast -p ruio-compat --lib --tests || status=$?
exit "$status"
