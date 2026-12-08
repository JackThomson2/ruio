#!/usr/bin/env bash
# Runs the kqueue engine's tests on iOS, on a Mac with Xcode: built for
# the iOS simulator and run on the booted simulator, an iPhone this boots
# if none is. With no arguments it runs what the macos job of CI runs;
# Cargo arguments select other tests instead, as in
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

if ! xcrun simctl list devices booted | grep -q '(Booted)'; then
    devices=$(xcrun simctl list devices available |
        sed -nE 's/^ *iPhone.*\(([0-9A-F-]{36})\).*/\1/p')
    if [[ -z $devices ]]; then
        echo "Xcode has no iPhone simulator; add one in Devices and Simulators." >&2
        exit 1
    fi
    xcrun simctl bootstatus "${devices%%$'\n'*}" -b >/dev/null
fi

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
