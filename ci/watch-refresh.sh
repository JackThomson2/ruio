#!/usr/bin/env bash
# Link the Swift app adapter to a real Rust static library and exercise the
# completion and cancellation boundary, without needing a signed widget.
set -euo pipefail
cd "$(dirname "$0")/.."
target=$1 device=$2
case $target in
    aarch64-apple-watchos-sim) arch=arm64 ;;
    x86_64-apple-watchos-sim) arch=x86_64 ;;
    *) echo "not a watchOS simulator target: $target" >&2; exit 1 ;;
esac
export WATCHOS_DEPLOYMENT_TARGET=9.0
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
apple=crates/ruio-watch/apple
example=$apple/Departures
cargo build --locked -p ruio-watch --features refresh --example departures --target "$target"
xcrun --sdk watchsimulator swiftc -swift-version 5 -parse-as-library \
    -sdk "$(xcrun --sdk watchsimulator --show-sdk-path)" \
    -target "$arch-apple-watchos$WATCHOS_DEPLOYMENT_TARGET-simulator" \
    -import-objc-header "$example/Departures.h" \
    "$apple/ComplicationRefresh.swift" "$example"/{Timetable,WatchApp,Smoke}.swift \
    "${CARGO_TARGET_DIR:-target}/$target/debug/examples/libdepartures.a" \
    -framework Foundation -o "$out/refresh"
xcrun simctl spawn "$device" "$out/refresh"
