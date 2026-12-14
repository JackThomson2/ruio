//! Portable syscall-and-readiness I/O on nonblocking descriptors.

use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::ops::Deref;
use std::os::fd::{AsFd, BorrowedFd};
use std::slice;
use std::task::{Context, Poll, ready};

// The direction of a wait, as the engine names it: what `poll_readiness`
// and the calls take, for those outside `io` that make them.
pub(crate) use super::engine::Interest;
use super::engine::{Handle, PortableSource, PortableWait};

use crate::buf::{IoBuf, IoBufMut};
use crate::io::foreign::{Foreign, Subscription};
use crate::io::portable::Interest as ForeignInterest;

fn foreign_interest(interest: Interest) -> (ForeignInterest, u32) {
    match interest {
        Interest::Readable => (ForeignInterest::READABLE, libc::POLLIN as u32),
        Interest::Writable => (ForeignInterest::WRITABLE, libc::POLLOUT as u32),
    }
}

#[derive(Debug, Default)]
pub(crate) struct Wait {
    native: PortableWait,
    foreign: Subscription,
}

impl Wait {
    // A new off-runtime wait tries the socket reactor first. One already
    // accepted by a foreign engine keeps that ticket across spurious polls.
    fn use_native(&self) -> bool {
        self.native.is_foreign() || Handle::has_current()
    }

    pub(crate) fn resume_native(
        &mut self,
        cx: &mut Context<'_>,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> Poll<io::Result<()>> {
        if self.native.is_waiting() {
            if self.use_native() {
                return self.native.resume(cx, fd, interest);
            }
            // Disarm the old engine even if its runtime is not turning.
            self.native = PortableWait::new();
        }
        Poll::Ready(Ok(()))
    }
}

#[derive(Debug)]
pub(crate) struct Portable<T> {
    // Deregister while the descriptor is still open and nonblocking.
    native: PortableSource,
    foreign: Foreign,
    inner: T,
}

impl<T: AsFd> Portable<T> {
    pub(crate) fn new(inner: T) -> Self {
        Self {
            native: PortableSource::new(),
            foreign: Foreign::new(),
            inner,
        }
    }

    pub(crate) fn into_inner(self) -> T {
        let Self {
            native,
            foreign,
            inner,
        } = self;
        drop(native);
        drop(foreign);
        inner
    }

    pub(crate) fn poll_call<R>(
        &self,
        cx: &mut Context<'_>,
        wait: &mut Wait,
        interest: Interest,
        len: impl Fn() -> usize,
        syscall: impl FnMut() -> io::Result<R>,
        moved: impl Fn(&R) -> usize,
    ) -> Poll<io::Result<R>> {
        self.poll_call_inner::<R, false>(cx, wait, interest, len, syscall, moved)
    }

    pub(crate) fn poll_stream_read(
        &self,
        cx: &mut Context<'_>,
        wait: &mut Wait,
        requested: usize,
        syscall: impl FnMut() -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        self.poll_call_inner::<usize, true>(
            cx,
            wait,
            Interest::Readable,
            || requested,
            syscall,
            |n| *n,
        )
    }

    fn poll_call_inner<R, const STREAM_READ: bool>(
        &self,
        cx: &mut Context<'_>,
        wait: &mut Wait,
        interest: Interest,
        len: impl Fn() -> usize,
        mut syscall: impl FnMut() -> io::Result<R>,
        moved: impl Fn(&R) -> usize,
    ) -> Poll<io::Result<R>> {
        let fd = self.as_fd();
        ready!(wait.resume_native(cx, fd, interest))?;
        let has_native = Handle::has_current();
        if wait.foreign.is_pending() && has_native {
            wait.foreign.clear();
        }
        let budget = ready!(crate::coop::poll_proceed(cx));
        let mut retry = wait.foreign.is_pending();
        loop {
            let snapshot = self.native.snapshot(interest);
            let skip = STREAM_READ && has_native && PortableSource::is_read_drained(snapshot);
            if !retry && !skip {
                match interrupted(&mut syscall) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    result => {
                        if STREAM_READ && let Ok(value) = &result {
                            self.native.stream_read(snapshot, moved(value), len());
                        }
                        budget.made_progress();
                        return Poll::Ready(result);
                    }
                }
            }
            if let Some(registered) = self.foreign.here(fd)
                && let Some(result) = registered.poll_call(
                    || wait.foreign.subscribe(cx.waker()),
                    foreign_interest(interest).0,
                    len(),
                    || interrupted(&mut syscall),
                    &moved,
                )
            {
                if result.is_ready() {
                    wait.foreign.clear();
                    budget.made_progress();
                }
                return result;
            }
            if retry {
                // The foreign wait cannot follow this poll. Try the syscall
                // before arming a native wait or returning Unsupported.
                wait.foreign.clear();
                retry = false;
                continue;
            }
            ready!(
                wait.native
                    .poll_after_would_block(cx, &self.native, fd, interest, snapshot)
            )?;
        }
    }

    pub(crate) fn poll_transfer(
        &self,
        cx: &mut Context<'_>,
        wait: &mut Wait,
        interest: Interest,
        len: impl Fn() -> usize,
        syscall: impl FnMut() -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        self.poll_call(cx, wait, interest, len, syscall, |n| *n)
    }

    pub(crate) async fn readiness(&self, interest: Interest) -> io::Result<()> {
        let mut wait = Wait::default();
        poll_fn(|cx| self.poll_readiness(cx, &mut wait, interest)).await
    }

    pub(crate) fn poll_readiness(
        &self,
        cx: &mut Context<'_>,
        wait: &mut Wait,
        interest: Interest,
    ) -> Poll<io::Result<()>> {
        let fd = self.as_fd();
        if wait.use_native() {
            wait.foreign.clear();
            return wait.native.poll_level(cx, fd, interest);
        }
        wait.native = PortableWait::new();
        let (requested, events) = foreign_interest(interest);
        if let Some(result) = self
            .foreign
            .poll_level(fd, cx, &mut wait.foreign, requested, events)
        {
            return result.map_ok(|_| ());
        }
        wait.native.poll_level(cx, fd, interest)
    }
}

impl<T> Deref for Portable<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.inner
    }
}

impl<T: AsFd> AsFd for Portable<T> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.inner.as_fd()
    }
}

pub(crate) fn interrupted<T>(mut syscall: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match syscall() {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

pub(crate) fn initialized<B: IoBuf>(buf: &B) -> &[u8] {
    match buf.bytes_init() {
        0 => &[],
        // SAFETY: IoBuf provides len initialized bytes for the borrow.
        len => unsafe { slice::from_raw_parts(buf.stable_ptr(), len) },
    }
}

pub(crate) fn writable<B: IoBufMut>(buf: &mut B) -> &mut [MaybeUninit<u8>] {
    match buf.bytes_total() {
        0 => &mut [],
        // SAFETY: IoBufMut provides len writable bytes for the exclusive borrow.
        len => unsafe { slice::from_raw_parts_mut(buf.stable_mut_ptr().cast(), len) },
    }
}

// Skip leading empty slices before applying IOV_MAX so a nonempty write
// never reports zero solely because of that limit.
pub(crate) fn iov_batch<'a, 'b>(bufs: &'a [IoSlice<'b>]) -> &'a [IoSlice<'b>] {
    let first = bufs
        .iter()
        .position(|buf| !buf.is_empty())
        .unwrap_or(bufs.len());
    #[cfg(ruio_epoll)]
    const MAX: usize = libc::UIO_MAXIOV as usize;
    #[cfg(ruio_kqueue)]
    const MAX: usize = libc::IOV_MAX as usize;
    &bufs[first..][..(bufs.len() - first).min(MAX)]
}
