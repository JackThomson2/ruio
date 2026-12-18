#!/usr/bin/env bash
# What CI knows of the engines, in one place: the targets it cross-checks,
# the crate of the engine each system builds, and the cfgs that choose
# another engine, or ruio-compat's generic adapter, instead. The scripts
# source it, and the workflow runs it:
#
#   ci/engines.sh cross-targets     the targets ci/check.sh lints unrun
#   ci/engines.sh crate [TARGET]    the engine crate of TARGET, or the host's
#
# An engine or a target that CI is to build is added here.

# The targets of the systems the Linux job has no machine for, which
# ci/check.sh builds and lints without running.
cross_targets=(
    wasm32-unknown-unknown
    wasm32-wasip1
    wasm32-wasip1-threads
    wasm32-wasip2
    aarch64-apple-darwin
    aarch64-apple-ios
    aarch64-apple-watchos
    x86_64-pc-windows-msvc
    aarch64-linux-android
    x86_64-linux-android
)

# The crate of the engine ruio runs on for a target, by the target's system
# as ruio-build selects it; nothing for a target no engine crate builds for.
engine_crate() {
    local cfg os env
    cfg=$(rustc --print cfg --target "$1")
    os=$(sed -n 's/^target_os="\(.*\)"$/\1/p' <<<"$cfg")
    env=$(sed -n 's/^target_env="\(.*\)"$/\1/p' <<<"$cfg")
    case "$os:$env" in
        linux:*) echo ruio-uring ;;
        android:*) echo ruio-epoll ;;
        windows:*) echo ruio-iocp ;;
        macos:* | ios:* | watchos:*) echo ruio-kqueue ;;
        wasi:p1) echo ruio-wasip1 ;;
        wasi:p2) echo ruio-wasip2 ;;
    esac
}

# For RUSTFLAGS: the park engine in place of the target's own, the epoll
# engine in place of io_uring on Linux, the JS host engine on
# wasm32-unknown-unknown, and ruio-compat's generic adapter in place of the
# ring's.
park_cfg='--cfg ruio_engine="park"'
epoll_cfg='--cfg ruio_engine="epoll"'
js_cfg='--cfg ruio_engine="js"'
generic_cfg='--cfg ruio_compat="generic"'

# Run, not sourced: print what was asked for.
if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    set -euo pipefail
    case ${1-} in
        cross-targets) printf '%s\n' "${cross_targets[@]}" ;;
        crate) engine_crate "${2:-$(rustc -vV | sed -n 's/^host: //p')}" ;;
        *)
            echo "usage: $0 cross-targets | crate [TARGET]" >&2
            exit 2
            ;;
    esac
fi
