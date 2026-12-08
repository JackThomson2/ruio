#!/usr/bin/env bash
# Install the Ubuntu packages needed by ci/cross-test.sh.
set -euo pipefail

case ${1:-} in
    darling) packages=(curl unzip) ;;
    wine)    packages=(wine wine64) ;;
    *)       echo "Usage: $0 {darling|wine}" >&2; exit 2 ;;
esac

if [[ ! -r /etc/os-release ]] || ! . /etc/os-release ||
    [[ $(uname -sm) != "Linux x86_64" || ${ID:-} != ubuntu || ${VERSION_ID:-} != 24.04 ]]; then
    echo "Cross-test setup requires x86_64 Ubuntu 24.04." >&2
    exit 1
fi
if (( EUID == 0 )); then
    echo "Run setup as your normal user; only apt-get needs sudo." >&2
    exit 1
fi

if ! command -v rustup >/dev/null; then
    packages+=(rustup)
fi
sudo apt-get update
sudo apt-get install -y --no-install-recommends --no-remove \
    build-essential ca-certificates python3-venv "${packages[@]}"

if [[ $1 == darling ]]; then
    tmp=$(mktemp -d)
    trap 'rm -rf -- "$tmp"' EXIT
    (
        cd "$tmp"
        curl -fsSL --retry 3 -o darling.zip \
            https://github.com/darlinghq/darling/releases/download/v0.1.20260608/debs_20260608.zip
        echo '27469ef3932da2e91dd7fb34b70e3628a3e54b7af9fb5480051f44af35eca1fd  darling.zip' | sha256sum -c -
        unzip -q darling.zip
        cd debs_20260609
        sudo apt-get install -y --no-install-recommends --no-remove \
            ./darling-{core,system,cli,cli-gui-common,cli-python2-common}_*.deb
    )
fi
