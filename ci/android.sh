#!/usr/bin/env bash
# Runs the epoll engine's tests on Android: built for x86_64-linux-android,
# linked against the libraries of the oldest Android that ruio runs on, and
# run in an emulator of an x86_64 Android 16 device on an x86_64 Linux host
# with KVM. With --setup it first fetches what that takes into the cache,
# with neither Java nor sdkmanager. With no more arguments it runs what
# ci/simulator.sh runs on iOS but for ruio-watch, which is Apple's; Cargo
# arguments select other tests instead, as in
#
#   ci/android.sh --setup
#   ci/android.sh -p ruio --test epoll -- --nocapture
#
# A device that adb reaches, ANDROID_SERIAL's if it is set, takes the
# tests, and must be x86_64; with none, the script boots the emulator, and
# shuts it down after.
# ci/android.toml has each test pushed to the device and run by its shell.
set -euo pipefail

cd "$(dirname "$0")/.."
. ci/engines.sh
if [[ $(uname -sm) != "Linux x86_64" ]]; then
    echo "The Android emulator needs an x86_64 Linux host." >&2
    exit 1
fi

target=x86_64-linux-android
# The oldest Android ruio runs on, Android 11: Android 10's apps may not
# make pidfd_open.
api=30
# The Android the emulator boots, its system image, and the NDK that links
# the tests.
platform=android-36
image=system-images/$platform/default
ndk=android-ndk-r30
sdk=${XDG_CACHE_HOME:-$HOME/.cache}/ruio-android
repo=https://dl.google.com/android/repository
# What --setup fetches: the directory of the SDK each archive unpacks in,
# the archive, and its SHA-256.
packages=(
    ". $repo/emulator-linux_x64-16970787.zip a4405349d8a9c52136ab7861e5331dc40e85574bd91cb8889a298a2ff4c52e26"
    ". $repo/platform-tools_r37.0.3-linux.zip 214548146cadb2ca3508143d8a1d4be4c59de5bb837253e3ede89ed74cf450d1"
    "ndk $repo/$ndk-linux.zip 753611f410d002cfcd3f3dc2ef49aad532089d3180b436c060a90bf0fcb64df2"
    "$image $repo/sys-img/android/x86_64-36_r02.zip e1b9d9fb665001ef27b16e57d8762a2d54aec6bff617e17506edb8676667b9da"
)

export ANDROID_HOME=$sdk ANDROID_SDK_ROOT=$sdk ANDROID_AVD_HOME=$sdk/avd
export ANDROID_USER_HOME=$sdk/home ANDROID_EMULATOR_HOME=$sdk/home
export PATH=$sdk/platform-tools:$sdk/emulator:$PATH

if [[ ${1-} == --setup ]]; then
    shift
    rustup target add "$target"
    mkdir -p "$sdk/avd/ruio.avd" "$sdk/home"
    archive=$sdk/archive.zip
    for package in "${packages[@]}"; do
        read -r dir url sum <<<"$package"
        curl -fsSL --retry 3 -o "$archive" "$url"
        echo "$sum  $archive" | sha256sum -c --quiet -
        mkdir -p "$sdk/$dir"
        unzip -qo "$archive" -d "$sdk/$dir"
    done
    rm -f -- "$archive"
    # What avdmanager would write, which needs Java.
    cat >"$sdk/avd/ruio.ini" <<EOF
avd.ini.encoding=UTF-8
path=$sdk/avd/ruio.avd
target=$platform
EOF
    cat >"$sdk/avd/ruio.avd/config.ini" <<EOF
AvdId=ruio
abi.type=x86_64
hw.cpu.arch=x86_64
hw.cpu.ncore=4
hw.ramSize=4096
disk.dataPartition.size=8G
image.sysdir.1=$image/x86_64/
tag.id=default
EOF
fi
bin=$sdk/ndk/$ndk/toolchains/llvm/prebuilt/linux-x86_64/bin
export CARGO_TARGET_X86_64_LINUX_ANDROID_LINKER=$bin/$target$api-clang
export CC_x86_64_linux_android=$bin/$target$api-clang AR_x86_64_linux_android=$bin/llvm-ar
if [[ ! -x $bin/$target$api-clang ]]; then
    echo "Missing the NDK. Run: ci/android.sh --setup" >&2
    exit 1
fi

# A property of the device. An adb without the shell protocol ends what
# adb shell prints with a carriage return.
prop() {
    adb shell getprop "$1" 2>/dev/null | tr -d '\r'
}

if [[ $(adb get-state 2>/dev/null) != device ]]; then
    if [[ ! -e $sdk/avd/ruio.ini ]]; then
        echo "Missing the emulator. Run: ci/android.sh --setup" >&2
        exit 1
    fi
    if [[ ! -w /dev/kvm ]]; then
        echo "The emulator needs /dev/kvm; join the kvm group to use it." >&2
        exit 1
    fi
    # Rendered in software, which a host without a display has.
    emulator -avd ruio -no-window -gpu swiftshader_indirect -no-audio -no-boot-anim \
        -no-snapshot -no-metrics >"$sdk/emulator.log" 2>&1 &
    trap 'adb emu kill >/dev/null 2>&1 || kill %1 2>/dev/null || true' EXIT
    # Five minutes for the device to appear and boot, which take about one.
    deadline=$((SECONDS + 300))
    until timeout 10 adb wait-for-device && [[ $(prop sys.boot_completed) == 1 ]]; do
        if ((SECONDS > deadline)); then
            tail "$sdk/emulator.log" >&2
            echo "The emulator did not boot." >&2
            exit 1
        fi
        sleep 2
    done
fi
abi=$(prop ro.product.cpu.abi)
if [[ $abi != x86_64 ]]; then
    echo "The tests are built for x86_64, and the device is $abi." >&2
    exit 1
fi

test=(cargo test --config ci/android.toml --target "$target" --locked --all-features)
# Not exec, as ci/simulator.sh has it: the EXIT trap shuts the emulator down.
if (($# > 0)); then
    "${test[@]}" "$@"
    exit
fi
# The shell's SELinux domain may not make socket files or hard links in
# /data/local/tmp, the one directory it may write to, and these tests fail
# there with EACCES.
skips=(
    --skip names_are_made_changed_and_removed
    --skip pathname_and_unnamed_senders_report_their_addresses
    --skip unix_listener_accepts_after_cancellation
    --skip unix_streams_connect_by_path
)
# Of ruio-compat, as on the simulators, the library and its tests: its
# examples are written for the adapters of io_uring and the completion port.
status=0
"${test[@]}" --no-fail-fast -p ruio-engine -p ruio-buf -p "$(engine_crate "$target")" \
    -p ruio-executor -p ruio -- "${skips[@]}" || status=$?
"${test[@]}" --no-fail-fast -p ruio-compat --lib --tests || status=$?
exit "$status"
