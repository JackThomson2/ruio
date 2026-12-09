//! Selects the executor's engine. Cargo.toml chooses the matching dependency.

fn main() {
    ruio_build::configure_engine();
}
