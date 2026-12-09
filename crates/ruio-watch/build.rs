//! Compile the native session adapters against the app's iOS or watchOS SDK.

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    #[cfg(any(feature = "companion", feature = "motion"))]
    let os = std::env::var("CARGO_CFG_TARGET_OS");
    #[cfg(feature = "companion")]
    if matches!(os.as_deref(), Ok("ios" | "watchos")) {
        compile("companion", "native/companion.m");
    }
    #[cfg(feature = "motion")]
    if matches!(os.as_deref(), Ok("watchos")) {
        compile("motion", "native/motion.m");
    }
}

#[cfg(any(feature = "companion", feature = "motion"))]
fn compile(adapter: &str, source: &str) {
    println!("cargo::rerun-if-changed={source}");
    cc::Build::new()
        .file(source)
        .flag("-fobjc-arc")
        .flag("-fblocks")
        .compile(&format!("ruio_watch_{adapter}"));
}
