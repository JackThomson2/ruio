use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::sync::OnceLock;

pub(in crate::io) fn nonblocking(fd: BorrowedFd<'_>) -> io::Result<()> {
    // SAFETY: F_GETFL only reads the flags of the borrowed descriptor.
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags == -1 {
        Err(io::Error::last_os_error())
    } else if flags & libc::O_NONBLOCK == 0 {
        Err(io::Error::new(io::ErrorKind::InvalidInput, "blocking fd"))
    } else {
        Ok(())
    }
}

fn stat(fd: BorrowedFd<'_>) -> io::Result<libc::stat> {
    let mut stat = MaybeUninit::uninit();
    // SAFETY: fstat initializes the supplied stat on success.
    if unsafe { libc::fstat(fd.as_raw_fd(), stat.as_mut_ptr()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fstat succeeded.
    Ok(unsafe { stat.assume_init() })
}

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

/// Return S_IFIFO only for an anonymous pipe. A FIFO on a filesystem
/// (even one unlinked after opening) lacks the pipe filter's EOF semantics.
pub(in crate::io) fn kind(fd: BorrowedFd<'_>) -> io::Result<libc::mode_t> {
    let stat = stat(fd)?;
    let mode = stat.st_mode & libc::S_IFMT;
    if mode == libc::S_IFIFO && stat.st_dev != pipe_device()? {
        return Err(io::Error::new(io::ErrorKind::Unsupported, "named FIFO"));
    }
    Ok(mode)
}
