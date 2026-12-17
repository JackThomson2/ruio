use std::io;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use super::engine::{Interest, Readiness, Registration};
use socket2::SockRef;

use super::behind::{Behind, Turn};
use super::poll_retry;
use crate::buf::BufResult;
use crate::io::readiness_op;

pub(super) use readiness_op::Deadline;

/// A socket operation that can also wait for a preceding detached write.
#[derive(Debug)]
pub(super) struct Operation<'a, B> {
    op: readiness_op::Operation<'a, B>,
    turn: Option<Turn<'a>>,
}

impl<'a, B> Operation<'a, B> {
    pub(super) fn new(registration: &'a Registration, buf: B) -> Self {
        Self {
            op: readiness_op::Operation::new(registration, buf),
            turn: None,
        }
    }

    pub(super) fn after(mut self, behind: &'a Behind) -> Self {
        self.turn = Some(Turn::new(behind));
        self
    }

    pub(super) fn timeout(&mut self, duration: Duration) {
        self.op.timeout(duration);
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
        let Self { op: inner, turn } = self;
        let result = ready!(inner.poll(cx, |cx, reg, wait, buf| {
            if let Some(turn) = turn {
                ready!(turn.poll(cx))?;
            }
            op(cx, reg, wait, buf)
        }));
        *turn = None;
        Poll::Ready(result)
    }

    pub(super) fn poll_with<T>(
        &mut self,
        cx: &mut Context<'_>,
        interest: Interest,
        mut syscall: impl FnMut(&SockRef<'_>, &mut B) -> io::Result<T>,
    ) -> Poll<BufResult<T, B>> {
        self.poll(cx, |cx, reg, wait, buf| {
            let socket = SockRef::from(reg);
            poll_retry(cx, wait, reg, interest, || syscall(&socket, buf))
        })
    }

    pub(super) fn complete<T>(&mut self, result: io::Result<T>) -> Poll<BufResult<T, B>> {
        self.turn = None;
        self.op.complete(result)
    }
}
