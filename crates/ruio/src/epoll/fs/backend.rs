//! Linux's half of the pool's file: the calls on an open file that take a
//! 64-bit offset on every architecture, each run on the blocking pool.

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;

use libc::off64_t;

// The positioned read whose offset is 64 bits wide on every architecture.
// Linux's `pread` takes an `off_t`, which is as wide as a pointer, and
// reaches the first 2 GiB of a file on a 32-bit system.
pub(super) use libc::pread64 as pread;

/// Reserves space for `len` bytes of `file` from `offset`, growing it if
/// they reach past its end, as `fallocate(2)` does with no mode: the holes
/// of the range are filled, and what the file holds stays.
pub(super) fn allocate(file: &File, offset: u64, len: u64) -> io::Result<()> {
    // The kernel takes both as signed, and refuses a negative one as it
    // refuses a range of no bytes.
    let (Ok(offset), Ok(len)) = (off64_t::try_from(offset), off64_t::try_from(len)) else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    loop {
        // SAFETY: the descriptor is open for the call, which takes no
        // pointer.
        if unsafe { libc::fallocate64(file.as_raw_fd(), 0, offset, len) } == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}
