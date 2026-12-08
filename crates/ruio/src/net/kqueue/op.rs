use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ruio_kqueue::{Readiness, Registration};
use socket2::SockRef;

use super::{Flush, behind::Behind, poll_retry};
use crate::buf::BufResult;
use crate::time::{Sleep, sleep};

/// A single deadline from the first poll, not a fresh timer at each retry.
#[derive(Debug)]
pub(super) enum Deadline {
    BeforePoll(Option<Duration>),
    Started(Option<Sleep>),
}

impl Default for Deadline {
    fn default() -> Self {
        Self::BeforePoll(None)
    }
}

impl Deadline {
    pub(super) fn set(&mut self, duration: Duration) {
        if let Self::BeforePoll(limit) = self {
            *limit = Some(duration);
        }
    }

    pub(super) fn poll<T>(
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
pub(super) struct Operation<'a, B> {
    registration: &'a Registration,
    buf: Option<B>,
    wait: Option<Readiness>,
    deadline: Deadline,
    gate: Option<Flush<'a>>,
}

// The buffer is not pinned. The syscall only borrows it during the poll.
impl<B> Unpin for Operation<'_, B> {}

impl<'a, B> Operation<'a, B> {
    pub(super) fn new(registration: &'a Registration, buf: B) -> Self {
        Self {
            registration,
            buf: Some(buf),
            wait: None,
            deadline: Deadline::default(),
            gate: None,
        }
    }

    pub(super) fn after(mut self, behind: &'a Behind) -> Self {
        self.gate = Some(Flush::new(behind));
        self
    }

    pub(super) fn timeout(&mut self, duration: Duration) {
        self.deadline.set(duration);
    }

    pub(super) fn poll<T>(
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
        let result = ready!(self.deadline.poll(cx, |cx| {
            if let Some(gate) = &mut self.gate {
                ready!(Pin::new(gate).poll(cx))?;
                self.gate = None;
            }
            op(cx, self.registration, &mut self.wait, buf)
        }));
        self.complete(result)
    }

    pub(super) fn poll_with<T>(
        &mut self,
        cx: &mut Context<'_>,
        ready: fn(&Registration) -> Readiness,
        mut syscall: impl FnMut(&SockRef<'_>, &mut B) -> io::Result<T>,
    ) -> Poll<BufResult<T, B>> {
        self.poll(cx, |cx, reg, wait, buf| {
            let socket = SockRef::from(reg);
            poll_retry(cx, wait, reg, ready, || syscall(&socket, buf))
        })
    }

    pub(super) fn complete<T>(&mut self, result: io::Result<T>) -> Poll<BufResult<T, B>> {
        self.wait = None;
        self.gate = None;
        Poll::Ready((result, self.buf.take().expect("polled after completion")))
    }
}
