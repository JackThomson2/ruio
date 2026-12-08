//! Portable syscall-and-readiness I/O on nonblocking descriptors.

use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::ops::Deref;
use std::os::fd::{AsFd, BorrowedFd};
use std::slice;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker, ready};

use ruio_kqueue::{Handle, Interest, PortableReadiness};

use crate::buf::{IoBuf, IoBufMut};
use crate::io::foreign::{Foreign, level};
use crate::io::portable::Interest as ForeignInterest;

fn foreign_interest(interest: Interest) -> (ForeignInterest, u32) {
    match interest {
        Interest::Readable => (ForeignInterest::READABLE, libc::POLLIN as u32),
        Interest::Writable => (ForeignInterest::WRITABLE, libc::POLLOUT as u32),
    }
}

#[derive(Debug, Default)]
pub(crate) struct Wait {
    native: PortableReadiness,
    foreign: Option<Arc<Waker>>,
}

impl Wait {
    pub(crate) fn resume_native(
        &mut self,
        cx: &mut Context<'_>,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> Poll<io::Result<()>> {
        if self.native.is_waiting() {
            if Handle::current().is_some() {
                return self.native.poll_ready(cx, fd, interest);
            }
            // Disarm the old kqueue even if its runtime is not turning.
            self.native = PortableReadiness::new();
        }
        Poll::Ready(Ok(()))
    }

    // One independent subscription per pending operation, even when two
    // are polled by the same task. Only the operation keeps the task alive.
    fn subscribe(&mut self, waker: &Waker) -> Weak<Waker> {
        let owner = match &mut self.foreign {
            Some(old) if old.will_wake(waker) => old,
            slot => slot.insert(Arc::new(waker.clone())),
        };
        Arc::downgrade(owner)
    }
}

#[derive(Debug)]
pub(crate) struct Portable<T> {
    // Deregister while the descriptor is still open and nonblocking.
    foreign: Foreign,
    inner: T,
}

impl<T: AsFd> Portable<T> {
    pub(crate) fn new(inner: T) -> Self {
        Self {
            foreign: Foreign::new(),
            inner,
        }
    }

    pub(crate) fn into_inner(self) -> T {
        let Self { foreign, inner } = self;
        drop(foreign);
        inner
    }

    pub(crate) fn poll_call<R>(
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
        if wait.foreign.is_some() && Handle::current().is_some() {
            wait.foreign = None;
        }
        let budget = ready!(crate::coop::poll_proceed(cx));
        let mut retry = wait.foreign.is_some();
        loop {
            if !retry {
                match interrupted(&mut syscall) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    result => {
                        budget.made_progress();
                        return Poll::Ready(result);
                    }
                }
            }
            if let Some(registered) = self.foreign.here(fd)
                && let Some(result) = registered.poll_call(
                    || wait.subscribe(cx.waker()),
                    foreign_interest(interest).0,
                    len(),
                    || interrupted(&mut syscall),
                    &moved,
                )
            {
                if result.is_ready() {
                    wait.foreign = None;
                    budget.made_progress();
                }
                return result;
            }
            if retry {
                // The foreign wait cannot follow this poll. Try the syscall
                // before arming a native wait or returning Unsupported.
                wait.foreign = None;
                retry = false;
                continue;
            }
            ready!(wait.native.poll_ready(cx, fd, interest))?;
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
        poll_fn(|cx| {
            let fd = self.as_fd();
            if Handle::current().is_some() {
                wait.foreign = None;
                return wait.native.poll_ready(cx, fd, interest);
            }
            wait.native = PortableReadiness::new();
            let (interest, events) = foreign_interest(interest);
            if let Some(registered) = self.foreign.here(fd)
                && let Some(result) = registered.poll_call(
                    || wait.subscribe(cx.waker()),
                    interest,
                    0,
                    || level(&fd, events),
                    |_| 0,
                )
            {
                return result.map_ok(|_| ());
            }
            Poll::Ready(Err(io::ErrorKind::Unsupported.into()))
        })
        .await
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
    &bufs[first..][..(bufs.len() - first).min(libc::IOV_MAX as usize)]
}
