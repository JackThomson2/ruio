//! Inline storage for operations whose resources must be gone before `Ready`.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Hold the operation in one pinned slot. Drop it in place on completion or
/// unwind, even if the caller keeps the enclosing future.
#[inline]
pub(crate) fn complete<F: Future>(future: F) -> impl Future<Output = F::Output> {
    Complete::new(future, std::convert::identity)
}

/// Transform the output only after dropping the operation that produced it.
pub(crate) struct Complete<F, M> {
    slot: Option<F>,
    finish: M,
}

impl<F, M> Complete<F, M> {
    #[inline]
    pub(crate) fn new(future: F, finish: M) -> Self {
        Self {
            slot: Some(future),
            finish,
        }
    }
}

struct Polling<'a, F> {
    slot: Pin<&'a mut Option<F>>,
    pending: bool,
}

impl<F> Drop for Polling<'_, F> {
    #[inline]
    fn drop(&mut self) {
        if !self.pending {
            self.slot.set(None);
        }
    }
}

impl<F: Future, M: Fn(F::Output) -> T, T> Future for Complete<F, M> {
    type Output = T;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        // SAFETY: the slot is structurally pinned and only cleared by Pin::set.
        let slot = unsafe { self.as_mut().map_unchecked_mut(|this| &mut this.slot) };
        let mut polling = Polling {
            slot,
            pending: false,
        };
        let future = polling
            .slot
            .as_mut()
            .as_pin_mut()
            .expect("polled after completion");
        match future.poll(cx) {
            Poll::Pending => {
                polling.pending = true;
                Poll::Pending
            }
            Poll::Ready(output) => {
                drop(polling);
                Poll::Ready((self.finish)(output))
            }
        }
    }
}
