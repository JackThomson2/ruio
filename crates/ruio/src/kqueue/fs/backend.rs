//! Darwin's half of the pool's file: the calls on an open file that the
//! system has controls of its own for, each run on the blocking pool. A
//! flush that orders writes without waiting for them, and preallocation,
//! with the extent queries that say what is backed.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::mem::MaybeUninit;
use std::num::NonZeroUsize;
use std::os::fd::{AsRawFd, RawFd};
use std::task::{Context, Poll};

use libc::off_t;

// The positioned read, whose offset Darwin has 64 bits wide on every
// architecture.
pub(super) use libc::pread;

/// Whether the kernel is asked to make a file's reads without waiting:
/// never, as Darwin has no read that says it would wait rather than wait.
/// Every read is left to a job of the pool, and the task's budget is not
/// asked for one.
#[derive(Debug)]
pub(super) struct Nowait;

impl Nowait {
    /// What `file` is asked.
    #[inline]
    pub(super) fn of(_file: &File) -> Self {
        Self
    }

    /// Makes no read, and asks for no buffer to make one into.
    #[inline]
    pub(super) fn poll_read<'a>(
        &self,
        _file: &File,
        _cx: &mut Context<'_>,
        _bufs: impl IntoIterator<Item = &'a mut [MaybeUninit<u8>]>,
        _offset: Option<u64>,
    ) -> Poll<Option<NonZeroUsize>> {
        Poll::Ready(None)
    }
}

/// Flushes `file`'s writes to its device and has the device keep them ahead
/// of every write that follows, as `fcntl(F_BARRIERFSYNC)` does.
pub(super) fn barrier(file: &File) -> io::Result<()> {
    loop {
        // SAFETY: the descriptor is open for the call, and F_BARRIERFSYNC
        // takes no argument.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_BARRIERFSYNC) } != -1 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

pub(super) fn allocate(file: &File, offset: u64, len: u64) -> io::Result<()> {
    if len == 0 {
        return Err(ErrorKind::InvalidInput.into());
    }
    let end = offset
        .checked_add(len)
        .and_then(|end| off_t::try_from(end).ok())
        .ok_or(ErrorKind::FileTooLarge)?;
    // `offset < end`, and `end` fits in off_t.
    let offset = offset as off_t;

    let fd = file.as_raw_fd();
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(ErrorKind::Unsupported.into());
    }
    // SAFETY: the open file keeps fd live and F_GETFL takes no third argument.
    let flags = cvt(unsafe { libc::fcntl(fd, libc::F_GETFL) })?;
    if flags & libc::O_EVTONLY != 0
        || !matches!(flags & libc::O_ACCMODE, libc::O_WRONLY | libc::O_RDWR)
    {
        return Err(io::Error::from_raw_os_error(libc::EBADF));
    }
    let eof = off_t::try_from(metadata.len()).map_err(|_| ErrorKind::FileTooLarge)?;

    // F_PREALLOCATE cannot fill a hole at a logical offset. Check the
    // existing portion before changing anything.
    verify_backed(fd, offset, end.min(eof))?;
    if end <= eof {
        return Ok(());
    }

    reserve_tail(fd, end - eof)?;
    // Never truncate below a size we have observed. This is not atomic
    // with set_len; callers must serialize changes to the file.
    if file.metadata()?.len() < end as u64 {
        file.set_len(end as u64)?;
    }
    // A reservation at physical EOF and a successful set_len are not
    // enough to prove that every byte of the newly exposed tail is backed.
    verify_backed(fd, eof, end)
}

fn reserve_tail(fd: RawFd, len: off_t) -> io::Result<()> {
    // F_PEOFPOSMODE appends `len` additional bytes after physical EOF;
    // F_VOLPOSMODE takes a volume address, not a logical file offset.
    let mut store = libc::fstore_t {
        fst_flags: libc::F_ALLOCATEALL,
        fst_posmode: libc::F_PEOFPOSMODE,
        fst_offset: 0,
        fst_length: len,
        fst_bytesalloc: 0,
    };
    // SAFETY: fd is kept live by the caller and F_PREALLOCATE reads and
    // writes the initialized fstore_t through this pointer.
    cvt(unsafe { libc::fcntl(fd, libc::F_PREALLOCATE, &raw mut store) })
        .map_err(unsupported_fcntl)?;
    if store.fst_bytesalloc < len {
        // Some filesystems may count only newly allocated blocks. A
        // short report does not establish success or imply ENOSPC.
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            "F_PREALLOCATE did not report a full reservation",
        ));
    }
    Ok(())
}

fn verify_backed(fd: RawFd, mut offset: off_t, end: off_t) -> io::Result<()> {
    while offset < end {
        // XNU (bsd/kern/kern_descrip.c) rounds the input file offset down
        // to a logical block, then subtracts that displacement from the
        // mapped run. Give short queries room for that subtraction and
        // bound large ones, including the sum of their offset and length.
        let query = (end - offset)
            .clamp(64 * 1024, 1024 * 1024 * 1024)
            .min(off_t::MAX - offset);
        let mut mapping = libc::log2phys {
            l2p_flags: 0,
            l2p_contigbytes: query,
            l2p_devoffset: offset,
        };
        // SAFETY: fd is kept live by the caller and F_LOG2PHYS_EXT uses
        // libc's packed log2phys as an in/out record. Read fields by value.
        cvt(unsafe { libc::fcntl(fd, libc::F_LOG2PHYS_EXT, &raw mut mapping) }).map_err(|err| {
            match err.raw_os_error() {
                // A valid logical offset need not have a device mapping.
                Some(libc::ERANGE) => io::Error::new(ErrorKind::Unsupported, err),
                _ => unsupported_fcntl(err),
            }
        })?;
        let run = mapping.l2p_contigbytes;
        if mapping.l2p_devoffset < 0 || run <= 0 {
            return Err(ErrorKind::Unsupported.into());
        }
        offset += run.min(end - offset);
    }
    Ok(())
}

fn cvt(ret: libc::c_int) -> io::Result<libc::c_int> {
    if ret == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(ret)
    }
}

fn unsupported_fcntl(err: io::Error) -> io::Error {
    match err.raw_os_error() {
        // Both requests use validated ranges and a writable regular file.
        // Some implementations reject an unknown command with EINVAL.
        Some(libc::EINVAL | libc::ENOTTY | libc::ENOSYS) => {
            io::Error::new(ErrorKind::Unsupported, err)
        }
        _ => err,
    }
}
