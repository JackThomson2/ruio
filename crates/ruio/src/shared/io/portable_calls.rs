//! When a nonblocking call is made at once and when it waits first, built
//! as a child of each backend's `nonblocking` module, which says where a
//! wait goes: `Nonblocking::poll_engine` waits on the engine of the thread
//! that polls it, and `Nonblocking::registered` is the registration to wait
//! with on a thread of the foreign reactor's. See that module's
//! documentation for the policy.

use std::future::poll_fn;
use std::io;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};

use super::{Nonblocking, READABLE, WRITABLE, Wait, interest};
use crate::coop;
use crate::io::foreign::{Subscription, Task};

/// What the last transfers one way found, which says whether the next makes
/// its call at once, or waits for the socket or pipe to be ready first.
#[derive(Debug, Default)]
pub(super) struct Hint {
    /// Whether the next transfer this way waits first: the last moved less
    /// than it was to, and so drained the socket or pipe or filled it; or,
    /// on the foreign reactor, it had to wait, or was made as the task woke
    /// from such a wait, so that the next is likely to wait too.
    first: AtomicBool,
    /// Whether the last transfer this way waited on the foreign reactor, so
    /// that the one made as the task wakes keeps `first` set.
    waited: AtomicBool,
}

impl Nonblocking {
    /// Reads into `buf` what has arrived, 0 at the end, waiting with `wait`
    /// for something to arrive if nothing has.
    pub(crate) fn poll_read(
        &self,
        cx: &mut Context<'_>,
        buf: &mut [MaybeUninit<u8>],
        wait: &mut Wait,
    ) -> Poll<io::Result<usize>> {
        let len = buf.len();
        self.poll_transfer(cx, READABLE, wait, len, |io| io.try_read(buf))
    }

    /// Writes as much of `buf` as there is room for, waiting with `wait` for
    /// room if there is none.
    pub(crate) fn poll_write(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        wait: &mut Wait,
    ) -> Poll<io::Result<usize>> {
        self.poll_transfer(cx, WRITABLE, wait, buf.len(), |io| io.try_write(buf))
    }

    /// Waits for any of `events`, as [`poll_ready`](Nonblocking::poll_ready)
    /// does, with a wait of its own.
    pub(crate) async fn ready(&self, events: u32) -> io::Result<u32> {
        let mut wait = Wait::new();
        let mut foreign = Subscription::default();
        poll_fn(|cx| self.poll_ready(cx, events, &mut wait, &mut foreign)).await
    }

    /// Runs `transfer`, a call made at once that is to move `len` bytes,
    /// once the task's budget allows, waiting with `wait` for `events` while
    /// it finds the socket or pipe not ready; after a transfer this way that
    /// moved less than it was to, it waits first.
    #[inline]
    pub(super) fn poll_transfer(
        &self,
        cx: &mut Context<'_>,
        events: u32,
        wait: &mut Wait,
        len: usize,
        transfer: impl FnMut(&Self) -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        let hint = if events == READABLE {
            &self.read
        } else {
            &self.write
        };
        self.poll_call(cx, events, wait, Some(hint), len, transfer, |done| *done)
    }

    /// Runs `call`, a call made at once that takes something, as accepting
    /// a connection does, once the task's budget allows, waiting with `wait`
    /// for `events` while it finds nothing to take.
    #[inline]
    pub(crate) fn poll_take<T>(
        &self,
        cx: &mut Context<'_>,
        events: u32,
        wait: &mut Wait,
        call: impl FnMut(&Self) -> io::Result<T>,
    ) -> Poll<io::Result<T>> {
        self.poll_call(cx, events, wait, None, 0, call, |_| 0)
    }

    /// Runs `call`, a call made at once that is to move `len` bytes, and
    /// that moved as many as `moved` says of its output, waiting with `wait`
    /// for `events` while it finds the socket or pipe not ready; where
    /// `hint` says it is likely not ready, it waits first. On a thread of
    /// the foreign reactor's, a call that finds it not ready, or one that
    /// would wait first, is made under the reactor's readiness instead, and
    /// waits on the reactor. Each call that succeeds spends a step of the
    /// task's budget.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn poll_call<T>(
        &self,
        cx: &mut Context<'_>,
        events: u32,
        wait: &mut Wait,
        hint: Option<&Hint>,
        len: usize,
        mut call: impl FnMut(&Self) -> io::Result<T>,
        moved: impl Fn(&T) -> usize,
    ) -> Poll<io::Result<T>> {
        let proceed = ready!(coop::poll_proceed(cx));
        // Relaxed: a hint, which says only whether the call or the wait
        // comes first.
        if !wait.is_waiting() && hint.is_some_and(|hint| hint.first.swap(false, Ordering::Relaxed))
        {
            if let Some(polled) = self.poll_registered(cx, events, hint, len, &mut call, &moved) {
                return progressed(polled, proceed);
            }
            ready!(self.poll_engine(cx, events, wait))?;
        }
        loop {
            if wait.is_waiting() {
                // Woken for something else, or by the wait: the wait knows
                // which, and costs no call to ask.
                ready!(self.poll_engine(cx, events, wait))?;
            }
            match call(self) {
                Ok(made) => {
                    proceed.made_progress();
                    if let Some(hint) = hint
                        && short(moved(&made), len)
                    {
                        hint.first.store(true, Ordering::Relaxed);
                    }
                    return Poll::Ready(Ok(made));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    if let Some(polled) =
                        self.poll_registered(cx, events, hint, len, &mut call, &moved)
                    {
                        return progressed(polled, proceed);
                    }
                    ready!(self.poll_engine(cx, events, wait))?;
                }
                Err(err) => return Poll::Ready(Err(err)),
            }
        }
    }

    /// Makes `call` once the foreign reactor says `events` may have come,
    /// as [`Registration::poll_io`](crate::io::Registration::poll_io) does,
    /// where the thread has a registration to wait with
    /// (`Nonblocking::registered`); `None` elsewhere, for the wait to go to
    /// the engine. A call that has to wait leaves `hint` so that the next
    /// this way waits first, as does the call made as the task wakes from
    /// that wait, and one that moved less than it was to, whose readiness
    /// the reactor has cleared.
    fn poll_registered<T>(
        &self,
        cx: &mut Context<'_>,
        events: u32,
        hint: Option<&Hint>,
        len: usize,
        call: &mut impl FnMut(&Self) -> io::Result<T>,
        moved: &impl Fn(&T) -> usize,
    ) -> Option<Poll<io::Result<T>>> {
        let registered = self.registered()?;
        let polled = registered.poll_call(
            || Task::Transfer(cx.waker().clone()),
            interest(events),
            len,
            || call(self),
            moved,
        )?;
        Some(match polled {
            Poll::Ready(Ok(output)) => {
                if let Some(hint) = hint {
                    let woke = hint.waited.swap(false, Ordering::Relaxed);
                    if woke || short(moved(&output), len) {
                        hint.first.store(true, Ordering::Relaxed);
                    }
                }
                Poll::Ready(Ok(output))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => {
                if let Some(hint) = hint {
                    hint.first.store(true, Ordering::Relaxed);
                    hint.waited.store(true, Ordering::Relaxed);
                }
                Poll::Pending
            }
        })
    }
}

/// Whether a call that was to move `len` bytes and moved `done` stopped
/// short of them, having drained the socket or pipe, or filled it.
#[inline]
fn short(done: usize, len: usize) -> bool {
    0 < done && done < len
}

/// `polled`, having spent `proceed` if it made something.
#[inline]
fn progressed<T>(polled: Poll<io::Result<T>>, proceed: coop::Proceed) -> Poll<io::Result<T>> {
    if let Poll::Ready(Ok(_)) = polled {
        proceed.made_progress();
    }
    polled
}
