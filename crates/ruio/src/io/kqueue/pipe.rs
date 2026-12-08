use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, BorrowedFd};

/// Suppress SIGPIPE on the pipe itself when possible, never by changing a
/// process-wide signal disposition. If the flag is unavailable the caller
/// must already ignore SIGPIPE (as Rust programs normally do).
#[derive(Debug)]
pub(crate) struct PipeWrites {
    protected: bool,
}

impl PipeWrites {
    pub(crate) fn new(fd: BorrowedFd<'_>) -> io::Result<Self> {
        const F_SETNOSIGPIPE: libc::c_int = 73; // Darwin <sys/fcntl.h>.
        // SAFETY: set the open file's no-SIGPIPE flag with an integer argument.
        if unsafe { libc::fcntl(fd.as_raw_fd(), F_SETNOSIGPIPE, 1) } != -1 {
            return Ok(Self { protected: true });
        }
        let err = io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINVAL | libc::ENOTTY | libc::ENOSYS | libc::ENOTSUP) => {
                Ok(Self { protected: false })
            }
            _ => Err(err),
        }
    }

    pub(crate) fn run(&self, write: impl FnOnce() -> io::Result<usize>) -> io::Result<usize> {
        if !self.protected {
            let mut action = MaybeUninit::uninit();
            // SAFETY: a null action queries the disposition without changing it.
            if unsafe { libc::sigaction(libc::SIGPIPE, std::ptr::null(), action.as_mut_ptr()) }
                == -1
            {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: sigaction filled the record.
            if unsafe { action.assume_init() }.sa_sigaction != libc::SIG_IGN {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "pipe writes require F_SETNOSIGPIPE or an ignored SIGPIPE",
                ));
            }
        }
        write()
    }
}
