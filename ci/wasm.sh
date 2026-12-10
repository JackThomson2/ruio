#!/usr/bin/env bash
# Lints and runs ruio's WebAssembly engines and tests across WASI Preview 1,
# WASI Preview 1 threads, WASI Preview 2, and browser/JS wasm32-unknown-unknown.
set -euo pipefail

cd "$(dirname "$0")/.."
. ci/engines.sh

# 1. Clippy across all four Wasm targets (including zero-dep and JS modes on
# wasm32-unknown-unknown).
CARGO_TARGET_DIR=target/wasm cargo clippy \
    -p ruio-buf -p ruio-udp -p ruio-engine -p ruio-sync -p ruio-executor -p ruio -p ruio-compat \
    --lib --locked --target wasm32-unknown-unknown -- -D warnings

RUSTFLAGS="$js_cfg" CARGO_TARGET_DIR=target/wasm-js cargo clippy \
    -p ruio-wasm-js -p ruio-executor -p ruio -p ruio-compat \
    --lib --locked --target wasm32-unknown-unknown -- -D warnings

for target in wasm32-wasip1 wasm32-wasip1-threads wasm32-wasip2; do
    engine=$(engine_crate "$target")
    CARGO_TARGET_DIR=target/wasm cargo clippy \
        -p ruio-buf -p ruio-udp -p ruio-engine -p ruio-sync -p "$engine" \
        -p ruio-executor -p ruio -p ruio-compat \
        --lib --locked --target "$target" -- -D warnings
done

# 2. Run WASI Preview 1 & Preview 2 tests under wasmtime if available.
if command -v wasmtime >/dev/null 2>&1; then
    CARGO_TARGET_DIR=target/wasm CARGO_TARGET_WASM32_WASIP1_RUNNER="wasmtime" \
        cargo test -p ruio-buf --lib --all-features --locked --target wasm32-wasip1
    CARGO_TARGET_DIR=target/wasm CARGO_TARGET_WASM32_WASIP1_RUNNER="wasmtime" \
        cargo test -p ruio-engine -p ruio-wasip1 -p ruio-executor --lib --locked --target wasm32-wasip1
    CARGO_TARGET_DIR=target/wasm CARGO_TARGET_WASM32_WASIP1_RUNNER="wasmtime --dir /tmp" \
        cargo test -p ruio --test wasip1 --locked --target wasm32-wasip1

    CARGO_TARGET_DIR=target/wasm CARGO_TARGET_WASM32_WASIP2_RUNNER="wasmtime" \
        cargo test -p ruio-engine -p ruio-wasip2 -p ruio-executor --lib --locked --target wasm32-wasip2
    CARGO_TARGET_DIR=target/wasm CARGO_TARGET_WASM32_WASIP2_RUNNER="wasmtime -S inherit-network -S allow-ip-name-lookup --dir /tmp" \
        cargo test -p ruio --test wasip2 --locked --target wasm32-wasip2
    CARGO_TARGET_DIR=target/wasm CARGO_TARGET_WASM32_WASIP2_RUNNER="wasmtime -S inherit-network" \
        cargo test -p ruio-compat --test wasip2 --locked --target wasm32-wasip2
else
    echo "skipped: wasmtime not installed" >&2
fi

# 3. Run browser/JS event-loop tests under Node.js via wasm-bindgen-test-runner.
if command -v wasm-bindgen-test-runner >/dev/null 2>&1 && command -v node >/dev/null 2>&1; then
    RUSTFLAGS="$js_cfg" CARGO_TARGET_DIR=target/wasm-js \
        CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER="wasm-bindgen-test-runner" \
        cargo test -p ruio --test wasm_js --locked --target wasm32-unknown-unknown
else
    echo "skipped: wasm-bindgen-test-runner or node not installed" >&2
fi
