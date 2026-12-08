//! Only anonymous pipes have the EOF semantics promised by portable AsyncFd.
#![cfg(ruio_kqueue)]

use std::ffi::CString;
use std::fs::OpenOptions;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;

#[test]
fn an_unlinked_filesystem_fifo_is_not_an_anonymous_pipe() -> io::Result<()> {
    use ruio::io::portable::{AsyncFd, Interest};

    let path = std::env::temp_dir().join(format!("ruio-fifo-{}", std::process::id()));
    let name = CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: name is a live NUL-terminated path. Never replace an existing entry.
    if unsafe { libc::mkfifo(name.as_ptr(), 0o600) } == -1 {
        return Err(io::Error::last_os_error());
    }
    let fd = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&path);
    std::fs::remove_file(path)?;
    assert_eq!(
        AsyncFd::with_interest(fd?, Interest::READABLE)
            .unwrap_err()
            .kind(),
        io::ErrorKind::Unsupported
    );
    Ok(())
}
