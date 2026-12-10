//! Emits target capability cfgs (`ruio_single_threaded`, `ruio_wasm_threads`).

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    ruio_build::configure_target();
}
