//! Tells the code the engine ruio's I/O runs on, by the rule of ruio's
//! build.rs, and with it which adapter the crate builds for the engine's
//! streams and files. The engine is io_uring on Linux, as `cfg(ruio_uring)`,
//! an I/O completion port on Windows, as `cfg(ruio_iocp)`, and kqueue on
//! macOS, iOS and watchOS, as `cfg(ruio_kqueue)`, unless the build asks for
//! the park engine with `--cfg ruio_engine="park"`, which runs no I/O.
//!
//! The adapter is the ring's, as `cfg(ruio_compat_ring)`, where the engine
//! is io_uring, and the one built on the traits of `ruio::io`, as
//! `cfg(ruio_compat_generic)`, on the completion port. The kqueue adapter
//! polls nonblocking sockets with the caller's waker. A build for
//! io_uring uses the generic adapter when it asks for it with
//! `--cfg ruio_compat="generic"`, so that Linux can test it.

use std::env;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!(
        "cargo::rustc-check-cfg=cfg(ruio_uring, ruio_iocp, ruio_kqueue, ruio_compat_ring, ruio_compat_generic)"
    );
    let os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let asked = |name: &str, value: &str| {
        env::var(name).is_ok_and(|values| values.split(',').any(|given| given == value))
    };
    if asked("CARGO_CFG_RUIO_ENGINE", "park") {
        return;
    }
    let generic = asked("CARGO_CFG_RUIO_COMPAT", "generic");
    match os.as_str() {
        "linux" => {
            println!("cargo::rustc-cfg=ruio_uring");
            if generic {
                println!("cargo::rustc-cfg=ruio_compat_generic");
            } else {
                println!("cargo::rustc-cfg=ruio_compat_ring");
            }
        }
        "windows" => {
            println!("cargo::rustc-cfg=ruio_iocp");
            println!("cargo::rustc-cfg=ruio_compat_generic");
        }
        "macos" | "ios" | "watchos" => println!("cargo::rustc-cfg=ruio_kqueue"),
        _ => {}
    }
}
