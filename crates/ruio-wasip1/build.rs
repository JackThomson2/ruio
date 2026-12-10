//! Emits target capability cfgs (`ruio_wasm_threads`, `ruio_single_threaded`).

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    ruio_build::configure_target();
}
