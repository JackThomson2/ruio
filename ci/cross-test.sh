#!/usr/bin/env bash
# Cross-link the tests on Linux and let Cargo run each binary in the guest.
set -euo pipefail

cd "$(dirname "$0")/.."
if [[ $(uname -sm) != "Linux x86_64" ]]; then
    echo "These cross-tests need an x86_64 Linux host." >&2
    exit 1
fi

runtime=${1:-}
test_args=(--nocapture)
case $runtime in
    darling)
        target=x86_64-apple-darwin
        export MACOSX_DEPLOYMENT_TARGET=10.15
        # Darling can fail to start an unstripped Mach-O test binary, even
        # for --list. Omit DWARF by default; keep debug assertions enabled.
        export CARGO_PROFILE_TEST_DEBUG="${CARGO_PROFILE_TEST_DEBUG:-0}"
        warmup=(darling shell true)
        # Concurrent test cases that spawn children can miss a pipe EOF
        # under Darling. Each case still runs its own concurrent I/O.
        # Explicit selectors keep the caller's harness settings.
        test_args+=(--test-threads=1)
        suite=(-p ruio-kqueue --test engine --test readiness --test shared_udp
               -p ruio-executor --test macos_affinity --test remote_time
               -p ruio --test fs_kqueue --test network_streams_kqueue
               --test tcp_handoff --test udp --test portable_udp --test udp_shared_kqueue
               --test udp_messages_kqueue --test udp_admission
               --test async_fd_readiness --test async_fd_portable --test fifo_kqueue --test foreign_kqueue
               --test process --test signal
               -p ruio-compat --test pipes --test tokio_reactor)
        ;;
    wine)
        target=x86_64-pc-windows-gnu
        export WINEPREFIX="${WINEPREFIX:-${XDG_CACHE_HOME:-$HOME/.cache}/ruio-wine}"
        # Keep Wine errors, without Noble's hint to install a 32-bit loader.
        export WINEDEBUG="${WINEDEBUG:--all,err+all}"
        mkdir -p -m 700 -- "$WINEPREFIX"
        warmup=(wine cmd /d /c exit 0)
        suite=(-p ruio-iocp --test ready --test pipe --test wait --test foreign_handle_port
               -p ruio-executor --test remote_time
               -p ruio --test iocp --test fs_portable --test process_iocp --test portable_udp
               --test udp --test udp_messages_iocp --test udp_admission
               -p ruio-compat --test pipes --test portable_file --test tokio_reactor)
        ;;
    *)
        echo "Usage: $0 {darling|wine} [--setup] [cargo test arguments...]" >&2
        exit 2
        ;;
esac
shift
venv="$HOME/.venvs/ruio-cross"
if [[ ${1:-} == --setup ]]; then
    shift
    bash ci/install-cross-packages.sh "$runtime"
    # A rustup proxy reads rust-toolchain.toml even with Noble's older rustup.
    rustc --version
    rustup target add "$target"
    python3 -m venv "$venv"
    "$venv/bin/python" -m pip install cargo-zigbuild==0.24.1 ziglang==0.14.1
fi
export PATH="$venv/bin:$PATH"
for tool in "$runtime" cargo-zigbuild; do
    if ! command -v "$tool" >/dev/null; then
        echo "Missing $tool. On x86_64 Ubuntu 24.04, run: bash ci/$runtime.sh --setup" >&2
        exit 1
    fi
done
if (( $# == 0 )); then
    set -- "${suite[@]}" -- "${test_args[@]}"
fi

# Initialize the guest before Cargo opens its pipes: on first launch
# darlingserver inherits its client's descriptors, keeping readers from EOF.
log=$(mktemp)
trap 'rm -f "$log"' EXIT
if ! timeout -k 5s 1m "${warmup[@]}" </dev/null >"$log" 2>&1; then
    cat "$log" >&2
    echo "Could not start ${warmup[0]} for $target." >&2
    exit 1
fi

if [[ $runtime == wine ]]; then
    # Wine 9's findstr does not echo "^" matches, and its pager inserts
    # prompts even with stdout redirected. Preserve exact byte assertions.
    fixture_dir="$PWD/target/cross-fixtures"
    cargo-zigbuild build --locked --target "$target" --target-dir "$fixture_dir" \
        --manifest-path ci/fixtures/windows-echo/Cargo.toml
    RUIO_TEST_ECHO=$(winepath -w "$fixture_dir/$target/debug/ruio-test-echo.exe")
    export RUIO_TEST_ECHO
fi

cargo-zigbuild test --config ci/cross-test.toml --target "$target" \
    --locked --all-features "$@"
