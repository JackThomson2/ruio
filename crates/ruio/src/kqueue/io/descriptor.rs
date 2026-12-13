use std::ffi::CStr;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::sync::OnceLock;

use super::{flags, stat};

fn pipe_device() -> io::Result<libc::dev_t> {
    static DEVICE: OnceLock<libc::dev_t> = OnceLock::new();
    if let Some(device) = DEVICE.get() {
        return Ok(*device);
    }
    // Anonymous pipes do not belong to any mounted filesystem. Query the
    // kernel rather than assuming a particular anonymous device number.
    let (pipe, _) = io::pipe()?;
    let device = stat(pipe.as_fd())?.st_dev;
    Ok(*DEVICE.get_or_init(|| device))
}

// An epoll-backed kqueue under Darling has no file type bits. Other anonymous
// inodes have the same stat data; only the kernel's eventpoll name identifies
// this readiness source. Never probe the caller's queue with kevent: even a
// zero-event call can select the ABI for the lifetime of a native kqueue.
fn epoll_backed_queue(fd: BorrowedFd<'_>) -> bool {
    let mut path = [0u8; libc::PATH_MAX as usize];
    // SAFETY: F_GETPATH writes at most MAXPATHLEN bytes to the supplied array.
    let rc = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETPATH, path.as_mut_ptr()) };
    rc == 0
        && CStr::from_bytes_until_nul(&path)
            .is_ok_and(|path| path.to_bytes().ends_with(b"anon_inode:[eventpoll]"))
}

pub(super) fn is_kqueue(fd: BorrowedFd<'_>, info: &libc::stat) -> io::Result<bool> {
    match info.st_mode & libc::S_IFMT {
        // A filesystem FIFO, even after unlink, lacks pipe EOF semantics.
        libc::S_IFIFO if info.st_dev != pipe_device()? => {
            Err(io::Error::new(io::ErrorKind::Unsupported, "named FIFO"))
        }
        // XNU reports just S_IFIFO for a kqueue on the anonymous device.
        // Unlike either end of pipe(2), the queue is open for O_RDWR.
        libc::S_IFIFO => {
            Ok(info.st_mode == libc::S_IFIFO && flags(fd)? & libc::O_ACCMODE == libc::O_RDWR)
        }
        0 => Ok(epoll_backed_queue(fd)),
        _ => Ok(false),
    }
}
