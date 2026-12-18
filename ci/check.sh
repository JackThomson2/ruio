#!/usr/bin/env bash
# Runs the checks CI runs: formatting, lints, tests and documentation, on the
# io_uring engine and on the park and epoll engines, ruio-compat with the
# readiness engines' adapter on epoll and with the one Windows has on
# io_uring, the benchmarks on epoll, and cross-target library builds.
set -euo pipefail

cd "$(dirname "$0")/.."
. ci/engines.sh

# ruio-compat with the adapter of the build it is called for, which the
# caller chooses with RUSTFLAGS and gives a target directory: clippy and the
# tests of the Cargo targets named, then its doctests and its documentation.
check_compat() {
    cargo clippy -p ruio-compat "$@" --all-features --locked -- -D warnings
    cargo test -p ruio-compat "$@" --all-features --locked
    cargo test -p ruio-compat --doc --all-features --locked
    RUSTDOCFLAGS="-D warnings" cargo doc -p ruio-compat --all-features --no-deps --locked
}

cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked

# The executor and ruio on Linux with another engine instead of io_uring:
# park, which shows that the executor needs nothing of an engine but the
# contract, and that ruio offers its runtime without io_uring; and epoll,
# which a build asks for where io_uring cannot run. A cfg changes every
# unit's flags, so each builds in a target directory of its own.
for engine in park epoll; do
    cfg="${engine}_cfg"
    other=(env RUSTFLAGS="${!cfg}" CARGO_TARGET_DIR="target/$engine")
    "${other[@]}" cargo clippy -p ruio-sync -p ruio-executor -p ruio --all-targets --all-features --locked -- -D warnings
    "${other[@]}" cargo test -p ruio-sync -p ruio-executor -p ruio --all-features --locked
    "${other[@]}" RUSTDOCFLAGS="-D warnings" cargo doc -p ruio-sync -p ruio-executor -p ruio --all-features --no-deps --locked
done

# A build for io_uring has nothing of epoll's among its dependencies, nor one
# for epoll anything of io_uring's: neither compiles the other's engine.
uring_deps=$(cargo tree -p ruio -e normal --prefix none --locked)
epoll_deps=$(RUSTFLAGS="$epoll_cfg" cargo tree -p ruio -e normal --prefix none --locked)
if grep -q '^ruio-epoll ' <<<"$uring_deps" || grep -Eq '^ruio-(uring|sys) ' <<<"$epoll_deps"; then
    echo "error: a build for io_uring or for epoll depends on the other's engine" >&2
    exit 1
fi

# ruio-compat on epoll, which has the adapter of the readiness engines, as
# kqueue has: the library and its tests, as the macOS job runs them, and not
# its examples, which receive into a pool, as that adapter does not.
RUSTFLAGS="$epoll_cfg" CARGO_TARGET_DIR=target/epoll check_compat --lib --tests

# ruio-bench on epoll, which it measures against tokio as it does io_uring,
# less what only a ring runs: linted and its tests run, so that it goes on
# building there.
RUSTFLAGS="$epoll_cfg" CARGO_TARGET_DIR=target/epoll cargo clippy -p ruio-bench --all-targets --all-features --locked -- -D warnings
RUSTFLAGS="$epoll_cfg" CARGO_TARGET_DIR=target/epoll cargo test -p ruio-bench --all-features --locked

# ruio-compat's adapter for the engines whose streams lend themselves to
# their own operations, which is the adapter on Windows, built for io_uring,
# where it can be run. The cfg changes every unit's flags, so it builds in
# a target directory of its own.
RUSTFLAGS="$generic_cfg" CARGO_TARGET_DIR=target/generic check_compat --all-targets

# The executor, ruio and ruio-compat off Linux: kqueue on macOS, iOS and
# watchOS, the I/O completion port engine of ruio-iocp on Windows and
# epoll on Android, built, not run, for want of the systems. Of
# ruio-compat it is the library that is built: its tests need a C compiler
# for the target, for the cryptography TLS is tested with. ci/engines.sh has
# the targets and the engine crate of each. A target that is not installed
# is skipped, or fails with RUIO_REQUIRE_CROSS_CHECK=1, as CI sets; `rustup
# target add` installs one. A target no engine crate builds for, which is
# wasm32 so far, has only ruio-sync's dependency-free library build checked,
# not an executor or I/O engine.
installed="$(rustup target list --installed 2>/dev/null || true)"
for target in "${cross_targets[@]}"; do
    if ! grep -qx "$target" <<<"$installed"; then
        if [[ "${RUIO_REQUIRE_CROSS_CHECK:-}" == 1 ]]; then
            echo "error: the $target target is not installed" >&2
            exit 1
        fi
        echo "skipped: the $target target is not installed" >&2
        continue
    fi
    engine=$(engine_crate "$target")
    if [[ "$target" == wasm32-unknown-unknown ]]; then
        CARGO_TARGET_DIR=target/cross cargo clippy -p ruio-buf -p ruio-udp -p ruio-engine \
            -p ruio-sync -p ruio-executor -p ruio -p ruio-compat --lib --locked \
            --target "$target" -- -D warnings
        RUSTFLAGS="$js_cfg" CARGO_TARGET_DIR=target/cross-js cargo clippy -p ruio-wasm-js \
            -p ruio-executor -p ruio -p ruio-compat --lib --locked \
            --target "$target" -- -D warnings
        continue
    fi
    if [[ "$target" == wasm32-wasi* ]]; then
        CARGO_TARGET_DIR=target/cross cargo clippy -p ruio-buf -p ruio-udp -p ruio-engine \
            -p ruio-sync -p "$engine" -p ruio-executor -p ruio -p ruio-compat --lib --locked \
            --target "$target" -- -D warnings
        continue
    fi
    if [[ -z $engine ]]; then
        CARGO_TARGET_DIR=target/cross cargo check -p ruio-sync --lib --no-default-features --locked --target "$target"
        continue
    fi
    # Android's thread-locals are emulated, and there the pinned clippy
    # reports initializers already written `const { ... }` as ones that could
    # be, a false positive (rust-lang/rust-clippy#18099).
    lints=(-D warnings)
    if [[ "$target" == *-android ]]; then
        lints+=(-A clippy::missing_const_for_thread_local)
    fi
    CARGO_TARGET_DIR=target/cross cargo clippy -p ruio-sync -p ruio-executor -p ruio -p "$engine" --all-targets \
        --all-features --locked --target "$target" -- "${lints[@]}"
    CARGO_TARGET_DIR=target/cross cargo clippy -p ruio-compat --lib --all-features --locked \
        --target "$target" -- "${lints[@]}"
done
