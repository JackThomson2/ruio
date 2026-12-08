use std::ffi::CStr;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::sync::OnceLock;

fn flags(fd: BorrowedFd<'_>) -> io::Result<libc::c_int> {
    // SAFETY: F_GETFL only reads the flags of the borrowed descriptor.
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(flags)
    }
}

pub(in crate::io) fn nonblocking(fd: BorrowedFd<'_>) -> io::Result<()> {
    if flags(fd)? & libc::O_NONBLOCK == 0 {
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

pub(in crate::io) enum DescriptorKind {
    Socket,
    CharacterDevice,
    Pipe,
    Kqueue,
    Other,
}

impl DescriptorKind {
    pub(in crate::io) fn of(fd: BorrowedFd<'_>) -> io::Result<Self> {
        let stat = stat(fd)?;
        Ok(match stat.st_mode & libc::S_IFMT {
            libc::S_IFSOCK => Self::Socket,
            libc::S_IFCHR => Self::CharacterDevice,
            // A filesystem FIFO, even after unlink, lacks pipe EOF semantics.
            libc::S_IFIFO if stat.st_dev != pipe_device()? => {
                return Err(io::Error::new(io::ErrorKind::Unsupported, "named FIFO"));
            }
            // XNU reports just S_IFIFO for a kqueue on the anonymous device.
            // Unlike either end of pipe(2), the queue is open for O_RDWR.
            libc::S_IFIFO
                if stat.st_mode == libc::S_IFIFO
                    && flags(fd)? & libc::O_ACCMODE == libc::O_RDWR =>
            {
                Self::Kqueue
            }
            libc::S_IFIFO => Self::Pipe,
            0 if epoll_backed_queue(fd) => Self::Kqueue,
            _ => Self::Other,
        })
    }
}
