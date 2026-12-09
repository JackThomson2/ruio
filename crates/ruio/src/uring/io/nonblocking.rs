//! Descriptors read and written with system calls made at once, which wait
//! on the ring only when there is nothing to take or no room: the parent's
//! ends of a child's pipes, and the portable sockets.
//!
//! A read or a write is a system call, made on whichever thread polls it,
//! which takes what has arrived, or gives what there is room for, with no
//! turn of the ring's loop. Only one that finds the descriptor empty, or
//! full, waits, with a poll on the ring of the thread that polls it
//! ([`PortableFd::poll_ready`]), and is made again once the descriptor is
//! ready. Through the ring instead, each read and write would take a turn of
//! the loop, and a read that finds nothing would fail in the kernel first,
//! which then arms a poll of its own and tries again. A wait whose poll is
//! still in flight, polled again, polls its poll before anything else: the
//! task was woken for something else, and the system call would find what
//! the poll says it would.
//!
//! A short pipe read or a short write predicts that the next transfer needs
//! to wait: it arms its poll first. A socket read only makes that
//! prediction after finding the socket empty. Even then it tries the read
//! again after a few short transfers: once the peer starts sending chunks
//! faster than the caller asks for them, subsequent reads need neither a
//! turn of the local ring nor a round trip to a foreign one.
//!
//! A descriptor that is ready again and again, as one a peer keeps full, is
//! read with no wait at all, so each read and write spends a step of the
//! task's budget ([`coop`](crate::coop)), and once the budget is spent the
//! task yields.
//!
//! Polled where no runtime runs, by another executor's task say, a read or
//! a write is the same system call. A wait goes to the foreign reactor
//! ([`set_foreign_reactor`](super::set_foreign_reactor)) where the thread
//! is one of its: the descriptor is registered with it as it first waits
//! there, and a call that finds the descriptor not ready is made again
//! under the reactor's readiness, which then says when it is worth making,
//! with no other thread in between, as that executor's own sockets wait.
//! A pending transfer consults the registration again when polled. Reads
//! that probe the socket can take data without consulting the reactor.
//! Elsewhere a wait goes to the foreign ring the embedder set
//! ([`set_foreign_ring`](ruio_uring::set_foreign_ring)), as any portable
//! operation first polled there does; with neither, it fails with `ENOSYS`,
//! whose kind is [`io::ErrorKind::Unsupported`].

use std::fmt;
use std::future::Future;
use std::io::{self, IoSlice};
use std::mem::{self, MaybeUninit};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use ruio_uring::buf::{BufResult, IoBufs};
use ruio_uring::{PortableFd, ReadyWait};

use super::foreign::{Foreign, Registered, Subscription};
use super::portable::Interest;

#[path = "../../shared/io/portable_calls.rs"]
mod calls;
#[path = "../../shared/io/portable_scalar.rs"]
mod scalar;

use calls::Hint;
pub use scalar::{PortableRead, PortableReadExact, PortableWrite, PortableWriteAll};

type Wait = ReadyWait;

/// The events a read waits for.
pub(crate) const READABLE: u32 = libc::POLLIN as u32;

/// The events a write waits for.
pub(crate) const WRITABLE: u32 = libc::POLLOUT as u32;

/// The interest the foreign reactor is asked for, for a wait for `events`.
fn interest(events: u32) -> Interest {
    if events & WRITABLE != 0 {
        Interest::WRITABLE
    } else {
        Interest::READABLE
    }
}

/// The most buffers one vectored write takes, as Linux's `IOV_MAX`; a write
/// given more writes what the first of them hold.
const MAX_IOVECS: usize = 1024;

/// The most buffers of an owned vector one write of
/// [`PortableWriteAllVectored`] takes, from the stack: a vector of more is
/// written with as many writes as it takes.
const OWNED_IOVECS: usize = 64;

/// What a nonblocking descriptor is, which says how it is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A pipe, a FIFO or a character device, written with `write(2)` and
    /// `writev(2)`.
    Pipe,
    /// A socket, written with `send(2)` and `sendmsg(2)` with
    /// `MSG_NOSIGNAL`, so that one whose peer has gone fails with `EPIPE`
    /// rather than raising `SIGPIPE`, whatever the process does with it.
    Socket,
}

/// A descriptor made nonblocking, read and written with system calls made
/// at once, which waits with polls on the ring of the thread that polls each
/// wait, or on the foreign reactor where that thread is one of its.
pub(crate) struct Nonblocking {
    /// The descriptor's registration with the foreign reactor, if it has
    /// waited on one of its threads: first, so that it leaves the reactor
    /// before the descriptor closes.
    foreign: Foreign,
    fd: PortableFd,
    kind: Kind,
    /// What the last reads found.
    read: Hint,
    /// What the last writes found.
    write: Hint,
}

impl Nonblocking {
    /// Takes over `fd`, made nonblocking with one `ioctl(2)`, which changes
    /// the open file, and so every descriptor of it.
    pub(crate) fn new(fd: OwnedFd, kind: Kind) -> io::Result<Self> {
        set_nonblocking(&fd, true)?;
        Ok(Self::from_nonblocking(fd, kind))
    }

    /// Takes over `fd`, nonblocking already, as a socket made or accepted
    /// with `SOCK_NONBLOCK` is.
    pub(crate) fn from_nonblocking(fd: OwnedFd, kind: Kind) -> Self {
        Self {
            foreign: Foreign::new(),
            fd: PortableFd::new(fd),
            kind,
            read: match kind {
                Kind::Socket => Hint::after_would_block(),
                Kind::Pipe => Hint::default(),
            },
            write: Hint::default(),
        }
    }

    /// The descriptor, which closes in order after the waits queued for it.
    #[inline]
    pub(crate) fn fd(&self) -> &PortableFd {
        &self.fd
    }

    /// The descriptor, blocking again, as the standard library's types are.
    pub(crate) fn into_owned_fd(self) -> OwnedFd {
        let Self { foreign, fd, .. } = self;
        // Out of the reactor while the descriptor is still this one's.
        drop(foreign);
        let fd = fd.into_owned_fd();
        // A descriptor that stays nonblocking reads and writes all the same.
        let _ = set_nonblocking(&fd, false);
        fd
    }

    /// Reads into `buf` with one `read(2)`, made at once: what has arrived,
    /// 0 at the end, or `WouldBlock` if nothing has.
    pub(crate) fn try_read(&self, buf: &mut [MaybeUninit<u8>]) -> io::Result<usize> {
        loop {
            // SAFETY: read(2) writes at most `buf.len()` bytes into `buf`,
            // which has room for them.
            let read =
                unsafe { libc::read(self.fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
            match transferred(read) {
                Some(result) => return result,
                // Interrupted by a signal before it read anything.
                None => continue,
            }
        }
    }

    /// Writes `buf` with one system call, made at once: as much as there is
    /// room for, or `WouldBlock` if there is none.
    pub(crate) fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        let fd = self.fd.as_raw_fd();
        loop {
            let written = match self.kind {
                // SAFETY: write(2) reads the `buf.len()` bytes of `buf`.
                Kind::Pipe => unsafe { libc::write(fd, buf.as_ptr().cast(), buf.len()) },
                // SAFETY: send(2) reads the `buf.len()` bytes of `buf`.
                Kind::Socket => unsafe {
                    libc::send(fd, buf.as_ptr().cast(), buf.len(), libc::MSG_NOSIGNAL)
                },
            };
            match transferred(written) {
                Some(result) => return result,
                // Interrupted by a signal before it wrote anything.
                None => continue,
            }
        }
    }

    /// Writes `bufs`, the first [`MAX_IOVECS`] of them, one after the other,
    /// with one system call, made at once: as much as there is room for, or
    /// `WouldBlock` if there is none.
    pub(crate) fn try_write_vectored(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let bufs = &bufs[..bufs.len().min(MAX_IOVECS)];
        // An `IoSlice` has the layout of an `iovec`, which it is documented
        // to be on Unix, and borrows the bytes it names.
        self.write_iovecs(bufs.as_ptr().cast(), bufs.len())
    }

    /// Writes the `count` `iovec`s at `iovecs`, one after the other, with
    /// one `writev(2)` or `sendmsg(2)`, made at once. Each must name bytes
    /// that stay readable for the call.
    fn write_iovecs(&self, iovecs: *const libc::iovec, count: usize) -> io::Result<usize> {
        let fd = self.fd.as_raw_fd();
        loop {
            let written = match self.kind {
                Kind::Pipe => {
                    // At most `MAX_IOVECS`, which an `int` holds.
                    let count = count as libc::c_int;
                    // SAFETY: writev(2) reads the `count` `iovec`s and the
                    // bytes each names, which the caller keeps readable.
                    unsafe { libc::writev(fd, iovecs, count) }
                }
                Kind::Socket => {
                    // SAFETY: all zeroes is a valid `msghdr`, with null
                    // pointers.
                    let mut header: libc::msghdr = unsafe { mem::zeroed() };
                    header.msg_iov = iovecs.cast_mut();
                    header.msg_iovlen = count;
                    // SAFETY: sendmsg(2) reads the header, the `count`
                    // `iovec`s it names and the bytes each names, which the
                    // caller keeps readable, and writes none of them.
                    unsafe { libc::sendmsg(fd, &raw const header, libc::MSG_NOSIGNAL) }
                }
            };
            match transferred(written) {
                Some(result) => return result,
                // Interrupted by a signal before it wrote anything.
                None => continue,
            }
        }
    }

    /// Writes as much of `bufs`, one after the other, as there is room for,
    /// waiting with `wait` for room if there is none.
    pub(crate) fn poll_write_vectored(
        &self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
        wait: &mut ReadyWait,
    ) -> Poll<io::Result<usize>> {
        let len = bufs.iter().take(MAX_IOVECS).map(|buf| buf.len()).sum();
        self.poll_transfer(cx, WRITABLE, wait, len, |io| io.try_write_vectored(bufs))
    }

    /// Waits with `wait` for the descriptor to have any of `events`, as
    /// [`PortableFd::poll_ready`] does; or, where the descriptor waits on the
    /// foreign reactor, until the reactor says it may, and one `poll(2)` that
    /// does not wait finds it does.
    #[inline]
    pub(crate) fn poll_ready(
        &self,
        cx: &mut Context<'_>,
        events: u32,
        wait: &mut ReadyWait,
        foreign: &mut Subscription,
    ) -> Poll<io::Result<u32>> {
        if !wait.is_waiting()
            && let Some(polled) =
                self.foreign
                    .poll_level(self.fd.as_fd(), cx, foreign, interest(events), events)
        {
            return polled;
        }
        foreign.clear();
        self.poll_engine(cx, events, wait)
    }

    /// Waits with `wait` for the descriptor to have any of `events`, with a
    /// poll on the ring of the thread that polls it, as
    /// [`PortableFd::poll_ready`] does.
    #[inline]
    fn poll_engine(
        &self,
        cx: &mut Context<'_>,
        events: u32,
        wait: &mut Wait,
    ) -> Poll<io::Result<u32>> {
        self.fd.poll_ready(cx, events, wait)
    }

    /// The descriptor's registration with the foreign reactor to wait with
    /// on this thread, made now if it has none: on a thread of the
    /// reactor's, where no runtime of ruio's runs.
    #[inline]
    fn registered(&self) -> Option<&Registered> {
        self.foreign.here(self.fd.as_fd())
    }

    /// Writes every initialized byte of `bufs`, one after the other, with as
    /// many writes as it takes, waiting for room whenever there is none.
    #[inline]
    pub(crate) fn write_all_vectored<V: IoBufs>(&self, bufs: V) -> PortableWriteAllVectored<'_, V> {
        PortableWriteAllVectored {
            io: self,
            bufs: Some(bufs),
            cursor: WriteCursor::default(),
            wait: ReadyWait::new(),
        }
    }
}

impl fmt::Debug for Nonblocking {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Nonblocking")
            .field("fd", &self.fd.as_raw_fd())
            .field("kind", &self.kind)
            .field("foreign", &self.foreign)
            .finish()
    }
}

/// Makes `fd` nonblocking, or blocking again, with one `ioctl(2)`.
fn set_nonblocking(fd: &OwnedFd, nonblocking: bool) -> io::Result<()> {
    let on = libc::c_int::from(nonblocking);
    // SAFETY: FIONBIO reads the one `c_int` it is given.
    if unsafe { libc::ioctl(fd.as_raw_fd(), libc::FIONBIO, &raw const on) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The next fragment to write (possibly empty), or one past the last.
/// A nonzero offset is inside that fragment, never at its end.
#[derive(Clone, Copy, Debug, Default)]
struct WriteCursor {
    index: usize,
    offset: usize,
}

struct WriteBatch {
    count: usize,
    len: usize,
    end: WriteCursor,
}

impl WriteCursor {
    /// Initializes the iovecs for one write and counts the bytes they offer.
    fn gather(
        self,
        bufs: &impl IoBufs,
        iovecs: &mut [MaybeUninit<libc::iovec>; OWNED_IOVECS],
    ) -> WriteBatch {
        let mut end = self;
        let mut count = 0;
        let mut len = 0usize;
        let limit = bufs.buf_count();
        while end.index < limit && count < iovecs.len() {
            let (start, size) = bufs.buf(end.index);
            if size != 0 {
                let remaining = size - end.offset;
                iovecs[count].write(libc::iovec {
                    // SAFETY: the cursor's offset is inside the initialized
                    // bytes of this nonempty fragment.
                    iov_base: unsafe { start.add(end.offset) }.cast_mut().cast(),
                    iov_len: remaining,
                });
                end.offset = 0;
                count += 1;
                // Any successful write of an overflowing sum is short.
                len = len.saturating_add(remaining);
            }
            end.index += 1;
        }
        WriteBatch { count, len, end }
    }

    /// Advances by the bytes accepted by a short write of this batch.
    fn advance(&mut self, bufs: &impl IoBufs, mut written: usize) {
        while written != 0 {
            let remaining = bufs.buf(self.index).1 - self.offset;
            if written < remaining {
                self.offset += written;
                break;
            }
            written -= remaining;
            self.index += 1;
            self.offset = 0;
        }
    }
}

/// What a system call that moved bytes returned: how many, or the error it
/// set, `EAGAIN` as `WouldBlock`; or none if a signal interrupted it before
/// it moved anything, for the caller to make it again.
#[inline]
fn transferred(result: isize) -> Option<io::Result<usize>> {
    if let Ok(done) = usize::try_from(result) {
        return Some(Ok(done));
    }
    let err = io::Error::last_os_error();
    (err.kind() != io::ErrorKind::Interrupted).then_some(Err(err))
}

/// A write of every initialized byte of several buffers, one after the
/// other, to a descriptor with system calls made at once, as many as it
/// takes, each of up to 64 of the buffers, which wait on the ring of the
/// thread that polls them only while there is no room: made by the
/// `write_all_vectored` of the portable sockets. The output is the buffers,
/// with how the writes went: a write that writes nothing fails with
/// `WriteZero`.
///
/// It spends a step of the task's budget ([`coop`](crate::coop)) with each
/// write that moves data. Dropped part way, it has written what it has, and
/// no more.
/// Its waits run as [`PortableRead`]'s do.
///
/// # Panics
///
/// If polled after it completed.
#[must_use = "a write does nothing until polled"]
pub struct PortableWriteAllVectored<'a, V> {
    io: &'a Nonblocking,
    /// Taken as the write completes.
    bufs: Option<V>,
    cursor: WriteCursor,
    /// The wait for the descriptor to be writable, once it was found full.
    wait: ReadyWait,
}

impl<V: IoBufs> Future for PortableWriteAllVectored<'_, V> {
    type Output = BufResult<(), V>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let bufs = this
            .bufs
            .as_ref()
            .expect("`PortableWriteAllVectored` polled after it completed");
        let mut iovecs = [MaybeUninit::uninit(); OWNED_IOVECS];
        let result = loop {
            let batch = this.cursor.gather(bufs, &mut iovecs);
            if batch.count == 0 {
                break Ok(());
            }
            let transfer = this
                .io
                .poll_transfer(cx, WRITABLE, &mut this.wait, batch.len, |io| {
                    // The first `batch.count` entries are initialized.
                    // Their buffers stay in place for the call.
                    io.write_iovecs(iovecs.as_ptr().cast(), batch.count)
                });
            match ready!(transfer) {
                Ok(0) => break Err(io::ErrorKind::WriteZero.into()),
                Ok(written) if written == batch.len => this.cursor = batch.end,
                Ok(written) => this.cursor.advance(bufs, written),
                Err(err) => break Err(err),
            }
        };
        let bufs = this
            .bufs
            .take()
            .expect("taken once, as the write completes");
        Poll::Ready((result, bufs))
    }
}

// Nothing is pinned: the buffers are only ever moved.
impl<V> Unpin for PortableWriteAllVectored<'_, V> {}

impl<V> fmt::Debug for PortableWriteAllVectored<'_, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PortableWriteAllVectored")
            .field("io", &self.io)
            .field("cursor", &self.cursor)
            .field("wait", &self.wait)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future::poll_fn;
    use std::io::{Read as _, Write as _};
    use std::rc::Rc;
    use std::time::Duration;

    use super::*;
    use crate::Runtime;

    fn run<F: Future>(future: F) -> F::Output {
        Runtime::new()
            .unwrap()
            .block_on(crate::time::timeout(Duration::from_secs(20), future))
            .expect("finished in time")
    }

    fn assert_send_sync<T: Send + Sync>(_: &T) {}

    /// A pipe whose reading end is nonblocking.
    fn reading() -> (Nonblocking, std::io::PipeWriter) {
        let (reader, writer) = std::io::pipe().unwrap();
        (Nonblocking::new(reader.into(), Kind::Pipe).unwrap(), writer)
    }

    /// A pipe whose writing end is nonblocking.
    fn writing() -> (std::io::PipeReader, Nonblocking) {
        let (reader, writer) = std::io::pipe().unwrap();
        (reader, Nonblocking::new(writer.into(), Kind::Pipe).unwrap())
    }

    fn is_nonblocking(fd: &impl AsRawFd) -> bool {
        // SAFETY: F_GETFL reads the descriptor's flags and touches no memory.
        let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
        assert!(flags >= 0);
        flags & libc::O_NONBLOCK != 0
    }

    /// A read waits for something to arrive, reads it, and reads 0 at the
    /// end; the futures are `Send` and `Sync`.
    #[test]
    fn a_read_waits_for_data_and_reads_what_has_arrived() {
        run(async {
            let (reader, mut writer) = reading();
            let read = reader.read(Vec::with_capacity(16));
            assert_send_sync(&read);
            let later = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(20));
                writer.write_all(b"later").unwrap();
                writer
            });
            let (read, buf) = read.await;
            assert_eq!((read.unwrap(), &buf[..]), (5, &b"later"[..]));
            drop(later.join().unwrap());
            let (read, _) = reader.read(Vec::with_capacity(16)).await;
            assert_eq!(read.unwrap(), 0, "the end");
        });
    }

    /// A write that finds the pipe full waits for room, and goes on as the
    /// other end reads; one whose reader has gone fails with `EPIPE`.
    #[test]
    fn a_write_waits_for_room_and_reports_a_reader_gone() {
        run(async {
            let (mut reader, writer) = writing();
            let chunk = vec![7u8; 64 << 10];
            loop {
                match writer.try_write(&chunk) {
                    Ok(_) => {}
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                    Err(err) => panic!("{err}"),
                }
            }
            let draining = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(20));
                let mut sink = vec![0; 1 << 20];
                assert!(reader.read(&mut sink).unwrap() > 0);
                reader
            });
            let write = writer.write(chunk);
            assert_send_sync(&write);
            let (written, chunk) = write.await;
            assert!(written.unwrap() > 0);
            drop(draining.join().unwrap());
            let (written, _) = writer.write(chunk).await;
            assert_eq!(written.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        });
    }

    /// A read with no wait in flight makes its system call at once; one whose
    /// poll is still in flight asks the poll first, and so finds nothing
    /// arrived without a system call while the poll says nothing has.
    #[test]
    fn a_wait_in_flight_is_asked_before_the_system_call() {
        run(async {
            let (reader, mut writer) = reading();
            let mut wait = ReadyWait::new();
            let mut buf = [MaybeUninit::uninit(); 8];
            let polled = std::future::poll_fn(|cx| {
                Poll::Ready(reader.poll_read(cx, &mut buf, &mut wait).is_pending())
            })
            .await;
            assert!(polled, "nothing has arrived");
            assert!(wait.is_waiting());
            writer.write_all(b"x").unwrap();
            let read = std::future::poll_fn(|cx| reader.poll_read(cx, &mut buf, &mut wait)).await;
            assert_eq!(read.unwrap(), 1);
            assert!(!wait.is_waiting());
        });
    }

    /// Whether a read polled once completes on that poll, and with what.
    async fn read_at_once(
        reader: &Nonblocking,
        buf: &mut [MaybeUninit<u8>],
        wait: &mut ReadyWait,
    ) -> Option<usize> {
        std::future::poll_fn(|cx| {
            Poll::Ready(match reader.poll_read(cx, buf, wait) {
                Poll::Ready(read) => Some(read.unwrap()),
                Poll::Pending => None,
            })
        })
        .await
    }

    /// A read that took less than its buffer drained the pipe, so the next
    /// waits for the ring before it reads, even with data waiting, and then
    /// reads it.
    #[test]
    fn a_read_after_a_short_one_waits_for_the_ring_first() {
        run(async {
            let (reader, mut writer) = reading();
            let mut wait = ReadyWait::new();
            let mut buf = [MaybeUninit::uninit(); 16];
            writer.write_all(b"one").unwrap();
            assert_eq!(read_at_once(&reader, &mut buf, &mut wait).await, Some(3));
            writer.write_all(b"two").unwrap();
            assert_eq!(read_at_once(&reader, &mut buf, &mut wait).await, None);
            assert!(wait.is_waiting(), "the poll is armed, with no read made");
            let read = std::future::poll_fn(|cx| reader.poll_read(cx, &mut buf, &mut wait)).await;
            assert_eq!(read.unwrap(), 3);
        });
    }

    /// Already queued chunks need no wait target, even when each is much
    /// smaller than the read buffer.
    #[test]
    fn successive_short_socket_reads_need_no_runtime() -> io::Result<()> {
        let (ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
        let reader = Nonblocking::new(ours.into(), Kind::Socket)?;
        // Start with a real wait, then leave its runtime. A prediction
        // carried to this thread must not turn a ready read into ENOSYS.
        run(async {
            let mut wait = ReadyWait::new();
            let mut buf = [MaybeUninit::uninit(); 16];
            assert_eq!(read_at_once(&reader, &mut buf, &mut wait).await, None);
            peer.write_all(b"x")?;
            assert_eq!(
                poll_fn(|cx| reader.poll_read(cx, &mut buf, &mut wait)).await?,
                1
            );
            io::Result::Ok(())
        })?;
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut buf = Vec::with_capacity(8192);
        for chunk in [b"one", b"two"] {
            peer.write_all(chunk)?;
            let mut read = reader.read(buf);
            let Poll::Ready((n, back)) = Pin::new(&mut read).poll(&mut cx) else {
                panic!("a queued chunk must not park");
            };
            assert_eq!(&back[..n?], chunk);
            buf = back;
        }
        Ok(())
    }

    /// A read that filled its buffer may have left more, so the next reads at
    /// once.
    #[test]
    fn a_read_after_a_full_one_reads_at_once() {
        run(async {
            let (reader, mut writer) = reading();
            let mut wait = ReadyWait::new();
            let mut buf = [MaybeUninit::uninit(); 4];
            writer.write_all(b"12345678").unwrap();
            assert_eq!(read_at_once(&reader, &mut buf, &mut wait).await, Some(4));
            assert_eq!(read_at_once(&reader, &mut buf, &mut wait).await, Some(4));
            assert!(!wait.is_waiting());
            // Short at last, by the end of the data.
            writer.write_all(b"9").unwrap();
            assert_eq!(read_at_once(&reader, &mut buf, &mut wait).await, Some(1));
            assert_eq!(read_at_once(&reader, &mut buf, &mut wait).await, None);
        });
    }

    /// A write that gave less than it was given filled the socket, so the
    /// next waits for room first; written on as the peer drains it slowly,
    /// eight megabytes go through whole.
    #[test]
    fn writes_after_short_ones_wait_for_room_and_go_through() {
        use std::os::unix::net::UnixStream;

        run(async {
            let (ours, mut theirs) = UnixStream::pair().unwrap();
            let ours = Nonblocking::new(ours.into(), Kind::Socket).unwrap();
            let data: Vec<u8> = (0..8u32 << 20).map(|index| (index % 253) as u8).collect();
            let expected = data.clone();
            let draining = std::thread::spawn(move || {
                let mut got = Vec::with_capacity(expected.len());
                let mut chunk = vec![0; 64 << 10];
                while got.len() < expected.len() {
                    let read = theirs.read(&mut chunk).unwrap();
                    assert!(read > 0);
                    got.extend_from_slice(&chunk[..read]);
                    std::thread::sleep(Duration::from_micros(50));
                }
                got == expected
            });
            let (written, _) = ours.write_all(data).await;
            written.unwrap();
            assert!(draining.join().unwrap());
        });
    }

    /// A descriptor that always has something to read spends the task's
    /// budget, and the task yields, so the others run.
    #[test]
    fn a_descriptor_always_ready_does_not_starve_the_other_tasks() {
        const READS: usize = 4096;
        run(async {
            let (reader, mut writer) = reading();
            writer.write_all(&[1; READS]).unwrap();
            let done = Rc::new(Cell::new(0));
            let reads = crate::spawn({
                let done = done.clone();
                async move {
                    for _ in 0..READS {
                        let (read, _) = reader.read(Vec::with_capacity(1)).await;
                        assert_eq!(read.unwrap(), 1);
                        done.set(done.get() + 1);
                    }
                }
            });
            let seen = crate::spawn(async move { done.get() }).await.unwrap();
            assert!(0 < seen && seen < READS / 4, "{seen} reads");
            reads.await.unwrap();
            drop(writer);
        });
    }

    /// A socket's writes go with `send`, and fail with `EPIPE` once the peer
    /// has gone; its vectored writes write every buffer in order, borrowed
    /// or owned.
    #[test]
    fn a_socket_is_written_whole_and_reports_a_peer_gone() {
        use std::os::unix::net::UnixStream;

        run(async {
            let (ours, theirs) = UnixStream::pair().unwrap();
            let ours = Nonblocking::new(ours.into(), Kind::Socket).unwrap();
            let theirs = Nonblocking::new(theirs.into(), Kind::Socket).unwrap();
            let mut wait = ReadyWait::new();
            let bufs = [IoSlice::new(b"one "), IoSlice::new(b"two")];
            let written =
                std::future::poll_fn(|cx| ours.poll_write_vectored(cx, &bufs, &mut wait)).await;
            assert_eq!(written.unwrap(), 7);
            let owned = vec![" three", " four"];
            let write = ours.write_all_vectored(owned);
            assert_send_sync(&write);
            let (written, _) = write.await;
            written.unwrap();
            let (read, buf) = theirs.read(Vec::with_capacity(64)).await;
            assert_eq!(&buf[..read.unwrap()], b"one two three four");
            drop(theirs);
            let (written, _) = ours.write("gone").await;
            assert_eq!(written.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        });
    }

    /// A short write through a pipe stops inside a fragment. Resuming
    /// writes the rest across batches without looking at the written prefix.
    #[test]
    fn an_owned_vector_resumes_inside_a_fragment() {
        struct Counted {
            bufs: Vec<Vec<u8>>,
            first: Cell<usize>,
        }

        // SAFETY: the vector keeps the buffers in place just as before;
        // the counter is independent of their contents.
        unsafe impl IoBufs for Counted {
            fn buf_count(&self) -> usize {
                self.bufs.buf_count()
            }

            fn buf(&self, index: usize) -> (*const u8, usize) {
                if index == 1 {
                    self.first.set(self.first.get() + 1);
                }
                self.bufs.buf(index)
            }
        }

        run(async {
            let (mut reader, writer) = writing();
            // SAFETY: F_GETPIPE_SZ reads the pipe capacity and touches no memory.
            let capacity = unsafe { libc::fcntl(writer.fd().as_raw_fd(), libc::F_GETPIPE_SZ) };
            assert!(capacity > 0);
            // The first write fills the pipe partway through fragment 3:
            // nothing can drain it until after the first poll.
            let large = (0..capacity).map(|byte| (byte % 251) as u8).collect();
            let mut bufs = vec![Vec::new(), vec![7], Vec::new(), large];
            bufs.extend((0..200u8).flat_map(|index| [vec![index; 32], Vec::new()]));
            let expected: Vec<u8> = bufs.concat();
            let total = expected.len();

            let mut write = writer.write_all_vectored(Counted {
                bufs: bufs.clone(),
                first: Cell::new(0),
            });
            let pending =
                poll_fn(|cx| Poll::Ready(Pin::new(&mut write).poll(cx).is_pending())).await;
            assert!(pending);
            assert!(write.wait.is_waiting(), "the pipe has filled");
            assert_eq!(write.cursor.index, 3);
            assert_ne!(write.cursor.offset, 0);
            let before = write.bufs.as_ref().unwrap().first.get();

            let reading = std::thread::spawn(move || {
                let mut got = vec![0; total];
                reader.read_exact(&mut got).unwrap();
                got
            });
            let (written, returned) = write.await;
            written.unwrap();
            assert!(reading.join().unwrap() == expected);
            assert_eq!(returned.first.get(), before, "the first fragment was sent");
            assert!(returned.bufs == bufs);
        });
    }

    /// The descriptor taken out is blocking again.
    #[test]
    fn the_descriptor_taken_out_is_blocking_again() {
        let (reader, _writer) = reading();
        assert!(is_nonblocking(reader.fd()));
        let fd = reader.into_owned_fd();
        assert!(!is_nonblocking(&fd));
    }
}
