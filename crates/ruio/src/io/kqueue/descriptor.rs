use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, BorrowedFd};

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

pub(in crate::io) fn kind(fd: BorrowedFd<'_>) -> io::Result<libc::mode_t> {
    let mut stat = MaybeUninit::uninit();
    // SAFETY: fstat initializes the supplied stat on success.
    if unsafe { libc::fstat(fd.as_raw_fd(), stat.as_mut_ptr()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fstat succeeded.
    Ok(unsafe { stat.assume_init() }.st_mode & libc::S_IFMT)
}

/// A Darwin pipe and a filesystem FIFO both stat as S_IFIFO, but a FIFO's
/// vnode read filter reports a byte count, not the last writer's close.
/// Only an anonymous pipe implements the directional EOF contract.
pub(in crate::io) fn is_pipe(fd: BorrowedFd<'_>) -> io::Result<bool> {
    const PROC_PIDFDPIPEINFO: libc::c_int = 6; // <sys/proc_info.h>
    // Enough for pipe_fdinfo. No field of the returned record is needed.
    let mut info = MaybeUninit::<[u8; 256]>::uninit();
    // SAFETY: the fd is live and the buffer is writable for its given size.
    let n = unsafe {
        libc::proc_pidfdinfo(
            std::process::id() as libc::pid_t,
            fd.as_raw_fd(),
            PROC_PIDFDPIPEINFO,
            info.as_mut_ptr().cast(),
            size_of_val(&info) as libc::c_int,
        )
    };
    if n > 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    match err.raw_os_error() {
        // A live fd of a different file type.
        Some(libc::EBADF) => Ok(false),
        _ => Err(err),
    }
}
