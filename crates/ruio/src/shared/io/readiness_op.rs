use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use super::engine::{Interest, Readiness, Registration};
use crate::buf::BufResult;
use crate::time::{Sleep, sleep};

/// Darwin rejects socket syscall lengths of INT_MAX or greater. Linux
/// limits a transfer further itself, returning a short count.
pub(crate) const MAX_BYTES: usize = libc::c_int::MAX as usize - 1;

/// Makes `op`, a nonblocking syscall in `interest`, until it does not
/// block. The syscall is not made while the registration knows it would
/// block; one that does records it and waits for readiness.
pub(crate) fn poll_retry<T>(
    cx: &mut Context<'_>,
    wait: &mut Option<Readiness>,
    registration: &Registration,
    interest: Interest,
    mut op: impl FnMut() -> io::Result<T>,
) -> Poll<io::Result<T>> {
    loop {
        if let Some(pending) = wait {
            let result = ready!(Pin::new(pending).poll(cx));
            *wait = None;
            result?;
        } else if !registration.is_ready(interest) {
            *wait = Some(registration.ready(interest));
            continue;
        }
        let budget = ready!(crate::coop::poll_proceed(cx));
        match op() {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                registration.clear_ready(interest);
                *wait = Some(registration.ready(interest));
            }
            result => {
                budget.made_progress();
                return Poll::Ready(result);
            }
        }
    }
}

/// A single deadline from the first poll, not a fresh timer at each retry.
#[derive(Debug)]
pub(crate) enum Deadline {
    BeforePoll(Option<Duration>),
    Started(Option<Sleep>),
}

impl Default for Deadline {
    fn default() -> Self {
        Self::BeforePoll(None)
    }
}

impl Deadline {
    pub(crate) fn set(&mut self, duration: Duration) {
        if let Self::BeforePoll(limit) = self {
            *limit = Some(duration);
        }
    }

    pub(crate) fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        op: impl FnOnce(&mut Context<'_>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if let Self::BeforePoll(limit) = *self {
            *self = Self::Started(limit.map(sleep));
        }
        let result = match op(cx) {
            Poll::Ready(result) => result,
            Poll::Pending => {
                let Self::Started(Some(timer)) = self else {
                    return Poll::Pending;
                };
                ready!(Pin::new(timer).poll(cx));
                Err(io::ErrorKind::TimedOut.into())
            }
        };
        *self = Self::Started(None);
        Poll::Ready(result)
    }
}

/// The kernel holds only a readiness wait. Completion, including timeout,
/// disarms it before handing the caller back the original buffer.
#[derive(Debug)]
pub(crate) struct Operation<'a, B> {
    registration: &'a Registration,
    wait: Option<Readiness>,
    deadline: Deadline,
    // Cancel the wait and timer before running any caller-owned destructor.
    buf: Option<B>,
}

// The buffer is not pinned. The syscall only borrows it during the poll.
impl<B> Unpin for Operation<'_, B> {}

impl<'a, B> Operation<'a, B> {
    pub(crate) fn new(registration: &'a Registration, buf: B) -> Self {
        Self {
            registration,
            wait: None,
            deadline: Deadline::default(),
            buf: Some(buf),
        }
    }

    pub(crate) fn timeout(&mut self, duration: Duration) {
        self.deadline.set(duration);
    }

    pub(crate) fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        op: impl FnOnce(
            &mut Context<'_>,
            &Registration,
            &mut Option<Readiness>,
            &mut B,
        ) -> Poll<io::Result<T>>,
    ) -> Poll<BufResult<T, B>> {
        let buf = self.buf.as_mut().expect("polled after completion");
        let result = self
            .deadline
            .poll(cx, |cx| op(cx, self.registration, &mut self.wait, buf));
        self.complete(ready!(result))
    }

    pub(crate) fn complete<T>(&mut self, result: io::Result<T>) -> Poll<BufResult<T, B>> {
        self.wait = None;
        Poll::Ready((result, self.buf.take().expect("polled after completion")))
    }
}
