//! Prints what the running kernel's io_uring supports, and exits with an
//! error if it is below ruio's baseline, as a system other than Linux is.

use std::process::ExitCode;

#[cfg(target_os = "linux")]
fn main() -> ExitCode {
    match ruio_uring::Probe::detect() {
        Ok(probe) => {
            print!("{probe}");
            if probe.check_baseline().is_ok() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(err) => {
            eprintln!("cannot create an io_uring instance: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> ExitCode {
    eprintln!("io_uring is Linux's: this system has none to probe");
    ExitCode::FAILURE
}
