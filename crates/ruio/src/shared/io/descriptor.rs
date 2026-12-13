use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, BorrowedFd};

#[cfg(ruio_kqueue)]
#[path = "../../kqueue/io/descriptor.rs"]
mod darwin;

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

pub(in crate::io) enum DescriptorKind {
    Socket,
    CharacterDevice,
    Pipe,
    #[cfg(ruio_kqueue)]
    Kqueue,
    #[cfg(ruio_epoll)]
    Anonymous,
    Other,
}

impl DescriptorKind {
    pub(in crate::io) fn of(fd: BorrowedFd<'_>) -> io::Result<Self> {
        let stat = stat(fd)?;
        #[cfg(ruio_kqueue)]
        if darwin::is_kqueue(fd, &stat)? {
            return Ok(Self::Kqueue);
        }
        Ok(match stat.st_mode & libc::S_IFMT {
            libc::S_IFSOCK => Self::Socket,
            libc::S_IFCHR => Self::CharacterDevice,
            libc::S_IFIFO => Self::Pipe,
            // eventfd, timerfd and other anonymous inodes have no file type.
            // They can be watched, but the caller must supply the right I/O.
            #[cfg(ruio_epoll)]
            0 => Self::Anonymous,
            _ => Self::Other,
        })
    }
}
