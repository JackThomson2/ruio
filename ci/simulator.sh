#!/usr/bin/env bash
# Runs the kqueue engine's tests on iOS or watchOS, on a Mac with Xcode:
# built for the simulator of the platform the first argument names, and
# run on a device of it, the first booted or else the first there is,
# which this boots. With no more arguments it runs what the macos job of
# CI runs; Cargo arguments after the platform select other tests instead,
# as in
#
#   ci/simulator.sh watchos -p ruio --test kqueue -- --nocapture
#
# simctl passes a test only the environment variables named with the
# prefix SIMCTL_CHILD_, without it: SIMCTL_CHILD_RUST_BACKTRACE=1.
set -euo pipefail

cd "$(dirname "$0")/.."
. ci/engines.sh
case ${1-}-$(uname -m) in
    ios-arm64) os=iOS target=aarch64-apple-ios-sim ;;
    ios-*) os=iOS target=x86_64-apple-ios ;;
    watchos-arm64) os=watchOS target=aarch64-apple-watchos-sim ;;
    watchos-*) os=watchOS target=x86_64-apple-watchos-sim ;;
    *)
        echo "usage: ci/simulator.sh ios|watchos [cargo test arguments]" >&2
        exit 2
        ;;
esac
shift
if [[ $(uname -s) != Darwin ]] || ! xcrun --find simctl >/dev/null 2>&1; then
    echo "The $os simulator needs a Mac with Xcode." >&2
    exit 1
fi

# The UDID of the device, which ci/simulator.toml spawns the tests on. A
# booted device of another platform is passed over.
RUIO_SIMULATOR=$(xcrun simctl list devices available | awk -v os="$os" '
    /^-- / { ours = $2 == os; next }
    ours && (n = split($0, field, /[()]/)) >= 5 {
        if (!first) first = field[n - 3]
        if (!booted && field[n - 1] == "Booted") booted = field[n - 3]
    }
    END { print booted ? booted : first }')
if [[ -z $RUIO_SIMULATOR ]]; then
    echo "Xcode has no $os simulator; add one in Devices and Simulators." >&2
    exit 1
fi
xcrun simctl bootstatus "$RUIO_SIMULATOR" -b >/dev/null
export RUIO_SIMULATOR

test=(cargo test --config ci/simulator.toml --target "$target" --locked --all-features)
if (( $# > 0 )); then
    exec "${test[@]}" "$@"
fi
# Of ruio-compat, as in the macos job, the library and its tests: its
# examples are written for the adapters of io_uring and the completion port.
status=0
"${test[@]}" --no-fail-fast -p ruio-engine -p ruio-buf -p "$(engine_crate "$target")" -p ruio-executor -p ruio ||
    status=$?
"${test[@]}" --no-fail-fast -p ruio-compat --lib --tests || status=$?
"${test[@]}" -p ruio-watch --lib --tests || status=$?
if [[ $os == watchOS ]]; then
    bash ci/watch-refresh.sh "$target" "$RUIO_SIMULATOR" || status=$?
fi
exit "$status"
