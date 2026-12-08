#!/usr/bin/env bash
# Run the current checkout in a dedicated Ubuntu VM from the Linux host.
set -euo pipefail

case ${1:-} in
    darling|wine) runtime=$1 ;;
    *)
        echo "Usage: $0 {darling|wine} [--setup] [cargo test arguments...]" >&2
        exit 2
        ;;
esac
shift

cd "$(dirname "$0")/.."
if [[ $(uname -s) != Linux ]] || ! command -v limactl >/dev/null; then
    echo "This launcher needs Linux with Lima (limactl) and QEMU installed." >&2
    exit 1
fi

vm="ruio-$runtime"
instances=$(limactl list --quiet)
if ! grep -Fxq "$vm" <<<"$instances"; then
    limactl create --tty=false --name="$vm" --vm-type=qemu --arch=x86_64 \
        --plain template:ubuntu-24.04
    if [[ ${1:-} != --setup ]]; then
        set -- --setup "$@"
    fi
fi

# A fresh guest directory includes local edits but no stale build products.
# Nothing in the guest needs a mount of the host checkout or home directory.
tar --exclude=.git --exclude=./target -cf - . |
    limactl shell --tty=false --start --workdir=/ "$vm" bash -c '
        set -eu
        checkout=$(mktemp -d)
        cleanup() { rm -rf -- "$checkout"; }
        trap cleanup EXIT
        cd "$checkout"
        tar -xf -
        bash ci/cross-test.sh "$@"
    ' bash "$runtime" "$@"
