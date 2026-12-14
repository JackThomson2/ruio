//! Linux's half of the pool's file: the positioned read and the allocation
//! that take a 64-bit offset on every architecture, each run on the
//! blocking pool, and the read that the kernel makes only if it need not
//! wait, on the thread that asks.

use std::fs::File;
use std::io;
use std::mem::MaybeUninit;
use std::num::NonZeroUsize;
use std::os::fd::AsRawFd;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};

use libc::{c_long, off64_t};

use crate::io::readiness_portable::interrupted;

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

/// Whether the kernel is still asked to make a file's reads without
/// waiting, which each open file keeps for itself. It is asked from the
/// first read on, unless the file is open for direct I/O, whose read waits
/// for its device whatever it is asked, and until it refuses: a file that
/// cannot say whether a read would wait, as one on tmpfs or on a file
/// server cannot, or a kernel older than the call, pays for one refusal in
/// the file's life, and not for one at every read.
///
/// The direct flag is looked at as the file is opened or adopted, and not
/// again: set afterwards through the descriptor, it is not seen.
#[derive(Debug)]
pub(super) struct Nowait(AtomicBool);

/// The most buffers a read made without waiting fills: as many as the
/// kernel takes without an allocation of its own, its `UIO_FASTIOV`. A
/// read given more fills these and is short of the rest.
const FAST_BUFS: usize = 8;

impl Nowait {
    /// What `file` is asked, as it is opened or adopted.
    pub(super) fn of(file: &File) -> Self {
        // SAFETY: the descriptor is open for the call, which takes no
        // argument.
        let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
        Self(AtomicBool::new(flags >= 0 && flags & libc::O_DIRECT == 0))
    }

    /// Makes a read of `file` into `bufs`, in their order, at `offset` or
    /// at the file's position, if the kernel can make it without waiting,
    /// and returns how many bytes it took, having spent a step of the
    /// task's budget for them: what the page cache holds of a file on a
    /// disk, or what a pipe has to give. `None` leaves the read to a job
    /// of the pool: it would wait, or the file is asked no longer, or it
    /// failed, which the job's read then reports. A read that took
    /// nothing is left to a job as well, so the count is never zero:
    /// Linux 5.9 and 5.10 can return no bytes from such a read short of
    /// the end of the file, so only a read that waits says where a file
    /// ends.
    ///
    /// The buffers are asked for only if the read is to be tried, and no
    /// more of them than it fills.
    ///
    /// `Pending` once the task's budget is spent, with the task woken, as
    /// for any call that can be made again and again without a wait.
    pub(super) fn poll_read<'a>(
        &self,
        file: &File,
        cx: &mut Context<'_>,
        bufs: impl IntoIterator<Item = &'a mut [MaybeUninit<u8>]>,
        offset: Option<u64>,
    ) -> Poll<Option<NonZeroUsize>> {
        if !self.0.load(Ordering::Relaxed) {
            return Poll::Ready(None);
        }
        // The kernel reads at the position where it is given -1 for an
        // offset, which no offset of the caller's comes to. One too large
        // for the call is the job's to refuse.
        let Ok(at) = offset.map_or(Ok(-1), off64_t::try_from) else {
            return Poll::Ready(None);
        };
        let mut iov = [libc::iovec {
            iov_base: ptr::null_mut(),
            iov_len: 0,
        }; FAST_BUFS];
        let (mut count, mut room) = (0, 0usize);
        for (slot, buf) in iov.iter_mut().zip(bufs) {
            *slot = libc::iovec {
                iov_base: buf.as_mut_ptr().cast(),
                iov_len: buf.len(),
            };
            count += 1;
            room = room.saturating_add(buf.len());
        }
        // No room is no bytes, which is the job's to report, with any
        // error.
        if room == 0 {
            return Poll::Ready(None);
        }
        let budget = ready!(crate::coop::poll_proceed(cx));
        // SAFETY: each of the vectors names a buffer that its borrow keeps
        // writable for `'a`, which outlasts the call.
        match interrupted(|| unsafe { preadv2_nowait(file, &iov[..count], at) }) {
            Ok(read) => {
                let read = NonZeroUsize::new(read);
                if read.is_some() {
                    budget.made_progress();
                }
                Poll::Ready(read)
            }
            Err(err) => {
                // Only a read that would wait is worth asking for again.
                if err.raw_os_error() != Some(libc::EAGAIN) {
                    self.0.store(false, Ordering::Relaxed);
                }
                Poll::Ready(None)
            }
        }
    }
}

/// Reads from `file` into the memory `iov` names, in order, at the offset
/// `at`, or at the file's position if that is -1, what the kernel has to
/// give without waiting, and returns how many bytes that was.
///
/// # Errors
///
/// With `EAGAIN` if the read would wait, and with what the kernel makes of
/// a file that cannot say whether it would, `EOPNOTSUPP`, or of a call it
/// does not know.
///
/// # Safety
///
/// Each vector must name memory that is writable, and written by nothing
/// else, for the call.
unsafe fn preadv2_nowait(file: &File, iov: &[libc::iovec], at: off64_t) -> io::Result<usize> {
    // The call is made by its number, as each C library names it for an
    // offset of another width. It takes the offset as two longs, the low
    // half first, and looks at the second only where a long has 32 bits.
    // SAFETY: the kernel writes at most its length to the memory each
    // vector names, which the caller keeps writable for the call.
    let read = unsafe {
        libc::syscall(
            libc::SYS_preadv2,
            c_long::from(file.as_raw_fd()),
            iov.as_ptr(),
            iov.len() as c_long,
            at as c_long,
            (at >> 32) as c_long,
            c_long::from(libc::RWF_NOWAIT),
        )
    };
    usize::try_from(read).map_err(|_| io::Error::last_os_error())
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::os::fd::OwnedFd;
    use std::os::unix::fs::OpenOptionsExt;
    use std::task::Waker;

    use super::*;
    use crate::buf::AlignedBuf;
    use crate::io::readiness_portable::writable;

    /// A file open for direct I/O is never asked, though a read of it, into
    /// a buffer aligned as this one is, would be made: by waiting for the
    /// device, on the thread that asked.
    #[test]
    fn a_direct_file_is_not_asked() {
        const BLOCK: usize = 4096;
        let name = format!("ruio-nowait-direct-{}", std::process::id());
        let path = std::env::temp_dir().join(name);
        std::fs::write(&path, [7; BLOCK]).unwrap();
        // On the device, for a direct read to find there.
        File::open(&path).unwrap().sync_all().unwrap();
        let mut options = OpenOptions::new();
        options.read(true).custom_flags(libc::O_DIRECT);
        let direct = options.open(&path);
        std::fs::remove_file(&path).unwrap();
        let Ok(direct) = direct else {
            assert!(
                std::env::var_os("RUIO_REQUIRE_EPOLL_CHECKS").is_none(),
                "RUIO_REQUIRE_EPOLL_CHECKS is set, but the file system has no direct I/O"
            );
            return eprintln!("skipped: the file system has no direct I/O");
        };
        let nowait = Nowait::of(&direct);
        let mut cx = Context::from_waker(Waker::noop());
        let mut buf = AlignedBuf::with_capacity(BLOCK, BLOCK);
        let read = nowait.poll_read(&direct, &mut cx, [writable(&mut buf)], Some(0));
        assert_eq!(read, Poll::Ready(None));
    }

    /// A file that refuses the read is asked once: a pipe refuses one at
    /// an offset, on any kernel, as a file that cannot say whether a read
    /// would wait refuses every one.
    #[test]
    fn a_refusal_stops_the_asking() {
        let (read, _write) = io::pipe().unwrap();
        let file = File::from(OwnedFd::from(read));
        let nowait = Nowait::of(&file);
        assert!(nowait.0.load(Ordering::Relaxed), "a pipe is not direct");
        let mut cx = Context::from_waker(Waker::noop());
        let mut room = [MaybeUninit::<u8>::uninit(); 8];
        let read = nowait.poll_read(&file, &mut cx, [&mut room[..]], Some(0));
        assert_eq!(read, Poll::Ready(None));
        assert!(!nowait.0.load(Ordering::Relaxed), "asked again");
    }
}
