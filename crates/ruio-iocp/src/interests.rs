//! The logical waits served by one native socket poll. A key belongs to a
//! wait until it leaves, including while its result is waiting to be taken.

use std::task::Waker;

/// AFD reports a closed socket to every waiter, regardless of its mask.
pub(crate) const LOCAL_CLOSE: u32 = 0x0020;

/// Number of concurrent waiters stored inline per socket without allocating.
const INLINE_WAITS: usize = 2;

#[derive(Default)]
pub(crate) struct Interests {
    inline: [Option<Wait>; INLINE_WAITS],
    overflow: Vec<Option<Wait>>,
    poll: Phase,
}

struct Wait {
    events: u32,
    state: State,
}

enum State {
    Waiting(Option<Waker>),
    Ready(Result<u32, i32>),
    Restart,
}

#[derive(Default, PartialEq)]
enum Phase {
    #[default]
    Idle,
    Armed(u32),
    Cancelling,
}

#[derive(Debug, PartialEq)]
pub(crate) enum Update {
    None,
    Arm(u32),
    Cancel,
}

#[derive(Debug, PartialEq)]
pub(crate) enum Progress {
    Pending,
    Ready(Result<u32, i32>),
    /// The native poll completed without this wait's events. Its port
    /// still owns the registration.
    Rearm,
    /// The port shut down. A new registration needs a live dispatcher.
    Restart,
}

impl Interests {
    #[inline]
    fn slot(&self, key: usize) -> &Option<Wait> {
        if key < INLINE_WAITS {
            &self.inline[key]
        } else {
            &self.overflow[key - INLINE_WAITS]
        }
    }

    #[inline]
    fn slot_mut(&mut self, key: usize) -> &mut Option<Wait> {
        if key < INLINE_WAITS {
            &mut self.inline[key]
        } else {
            &mut self.overflow[key - INLINE_WAITS]
        }
    }

    pub(crate) fn add(&mut self, events: u32, waker: Waker) -> usize {
        let wait = Some(Wait {
            events,
            state: State::Waiting(Some(waker)),
        });
        if let Some(key) = self.inline.iter().position(Option::is_none) {
            self.inline[key] = wait;
            return key;
        }
        if let Some(key) = self.overflow.iter().position(Option::is_none) {
            self.overflow[key] = wait;
            return INLINE_WAITS + key;
        }
        self.overflow.push(wait);
        INLINE_WAITS + self.overflow.len() - 1
    }

    /// Return the waker so its destructor runs outside the slot lock.
    pub(crate) fn remove(&mut self, key: usize) -> Option<Waker> {
        self.slot_mut(key).take().and_then(|wait| match wait.state {
            State::Waiting(saved) => saved,
            _ => None,
        })
    }

    pub(crate) fn withdraw(&mut self, key: usize) -> (Option<Waker>, bool) {
        let saved = self.remove(key);
        // Drop may run on any thread. It can cancel an active request,
        // but must never start a new one.
        let cancel = matches!(self.poll, Phase::Armed(_)) && self.update() == Update::Cancel;
        (saved, cancel)
    }

    pub(crate) fn is_waiting(&self, key: usize) -> bool {
        self.slot(key)
            .as_ref()
            .is_some_and(|w| !matches!(w.state, State::Restart))
    }

    /// Inspects `key` and refreshes its stored waker only when still waiting
    /// and the waker changed, returning any replaced waker to drop outside
    /// the slot lock.
    pub(crate) fn progress(&mut self, key: usize, waker: &Waker) -> (Progress, Option<Waker>) {
        let idle = self.poll == Phase::Idle;
        let wait = self.slot_mut(key).as_mut().expect("registered wait");
        match &mut wait.state {
            State::Ready(result) => (Progress::Ready(*result), None),
            State::Restart => (Progress::Restart, None),
            State::Waiting(saved) => {
                let replaced = if saved.as_ref().is_some_and(|old| old.will_wake(waker)) {
                    None
                } else {
                    saved.replace(waker.clone())
                };
                let status = if idle {
                    Progress::Rearm
                } else {
                    Progress::Pending
                };
                (status, replaced)
            }
        }
    }

    /// A superset can remain armed when a waiter leaves. To widen the
    /// mask, retire the old poll, then wait for its completion before
    /// submitting another. Cancellation alone does not release its slot.
    pub(crate) fn update(&mut self) -> Update {
        let mut bits = 0u32;
        let mut any = false;
        for slot in &self.inline {
            if let Some(wait) = slot
                && matches!(wait.state, State::Waiting(_))
            {
                bits |= wait.events;
                any = true;
            }
        }
        if !self.overflow.is_empty() {
            for wait in self.overflow.iter().flatten() {
                if matches!(wait.state, State::Waiting(_)) {
                    bits |= wait.events;
                    any = true;
                }
            }
        }
        let mask = any.then_some(bits);
        match (&self.poll, mask) {
            (Phase::Idle, Some(mask)) => {
                self.poll = Phase::Armed(mask);
                Update::Arm(mask)
            }
            (Phase::Armed(armed), mask) if mask.is_none_or(|mask| mask & !armed != 0) => {
                self.poll = Phase::Cancelling;
                Update::Cancel
            }
            _ => Update::None,
        }
    }

    pub(crate) fn refused(&mut self) {
        self.poll = Phase::Idle;
    }

    /// Only matching waits receive readiness. Others need a poll for the
    /// remaining mask and are notified to rearm. Never call a waker while
    /// the caller holds the slot lock, or allocate for a single wake.
    pub(crate) fn complete(
        &mut self,
        result: Option<Result<u32, i32>>,
        closing: bool,
    ) -> impl Iterator<Item = Waker> + use<> {
        let retired = self.poll == Phase::Cancelling;
        self.poll = Phase::Idle;
        let mut first = None;
        let mut rest = Vec::new();
        let mut finish = |wait: &mut Wait| {
            let State::Waiting(waker) = &mut wait.state else {
                return;
            };
            if let Some(waker) = waker.take()
                && let Some(another) = first.replace(waker)
            {
                rest.push(another);
            }
            // A cancelled poll can race a successful completion. Ignore
            // that generation: a later waiter may already have joined.
            if !retired && let Some(result) = result {
                match result {
                    Ok(events) if events != 0 && events & (wait.events | LOCAL_CLOSE) == 0 => {}
                    other => {
                        wait.state =
                            State::Ready(other.map(|bits| bits & (wait.events | LOCAL_CLOSE)));
                        return;
                    }
                }
            }
            if closing {
                wait.state = State::Restart;
            }
        };
        for wait in self.inline.iter_mut().flatten() {
            finish(wait);
        }
        if !self.overflow.is_empty() {
            for wait in self.overflow.iter_mut().flatten() {
                finish(wait);
            }
        }
        first.into_iter().chain(rest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn progress(waits: &mut Interests, key: usize) -> Progress {
        waits.progress(key, Waker::noop()).0
    }

    #[test]
    fn growing_the_mask_retires_one_poll_before_rearming_both_directions() {
        let mut waits = Interests::default();
        let read = waits.add(1, Waker::noop().clone());
        assert_eq!(waits.update(), Update::Arm(1));
        let write = waits.add(2, Waker::noop().clone());
        assert_eq!(waits.update(), Update::Cancel);
        assert_eq!(waits.update(), Update::None);
        assert_eq!(waits.complete(None, false).count(), 2);
        assert_eq!(progress(&mut waits, write), Progress::Rearm);
        // Rearming installs the current waker as well as keeping the
        // other wait's interest, even before that other task repolls.
        assert_eq!(waits.update(), Update::Arm(3));
        // The reader is already scheduled by the cancellation wake. It
        // must see its result even if it has not installed a waker since.
        assert_eq!(waits.complete(Some(Ok(1)), false).count(), 1);
        assert_eq!(progress(&mut waits, read), Progress::Ready(Ok(1)));
        waits.remove(read);
        assert_eq!(progress(&mut waits, write), Progress::Rearm);
        assert_eq!(waits.update(), Update::Arm(2));
        assert_eq!(waits.complete(None, true).count(), 1);
        assert!(!waits.is_waiting(write));
        assert_eq!(progress(&mut waits, write), Progress::Restart);
    }

    #[test]
    fn only_the_last_withdrawal_cancels_and_a_new_wait_ignores_the_old_result() {
        let mut waits = Interests::default();
        let first = waits.add(1, Waker::noop().clone());
        assert_eq!(waits.update(), Update::Arm(1));
        let second = waits.add(1, Waker::noop().clone());
        assert_eq!(waits.update(), Update::None);
        assert!(!waits.withdraw(first).1);
        assert!(waits.withdraw(second).1);
        let next = waits.add(1, Waker::noop().clone());
        assert_eq!(waits.update(), Update::None);
        assert_eq!(waits.complete(Some(Ok(1)), false).count(), 1);
        assert_eq!(progress(&mut waits, next), Progress::Rearm);
        assert_eq!(waits.update(), Update::Arm(1));
        waits.refused();
        assert!(
            !waits.withdraw(next).1,
            "a refused poll was never in flight"
        );
    }
}
