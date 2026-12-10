#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
if [[ $(uname -s) != Linux ]]; then
    echo 'The io_uring operation table is compiled only on Linux.' >&2
    exit 1
fi

for crate in ruio-buf ruio-uring ruio-executor; do
    cargo kani -p "$crate" --lib
done
