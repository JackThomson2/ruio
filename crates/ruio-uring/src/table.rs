//! The operation table: a slot for every operation the kernel may still own.
//!
//! An operation's `user_data` is its slot index in the low 32 bits and the
//! slot's generation in the high 32. A slot's generation changes every time it
//! is freed, so a completion for an earlier occupant of the slot is recognised
//! as stale.

use std::collections::VecDeque;
use std::mem;
use std::ptr;
use std::task::Waker;

use ruio_engine::LocalWaker;
use ruio_sys as sys;

use crate::op::Completion;

/// The `user_data` of internal requests, such as cancellations, whose
/// completions are ignored.
pub(crate) const IGNORED: u64 = u64::MAX;

/// Marks the end of the free list.
const NONE: u32 = u32::MAX;

/// The operations the kernel has been given, keyed by `user_data`.
///
/// `P` is the payload of an operation whose future was dropped before it
/// completed: the memory the kernel may still use, kept until the completion
/// arrives.
pub(crate) struct Table<P> {
    slots: Vec<Slot<P>>,
    /// Head of the list of free slots, threaded through `State::Free`.
    free: u32,
    /// Slots whose request the kernel has not finished.
    in_flight: usize,
    /// The wakers of the executor on this thread, held without cloning; see
    /// [`LocalWaker`].
    local: Option<LocalWaker>,
}

struct Slot<P> {
    generation: u32,
    state: State<P>,
}

enum State<P> {
    Free {
        next: u32,
    },
    /// Submitted and not yet completed; completion wakes the waker.
    Waiting(Wake),
    /// Completed; the result waits for its future to collect it.
    Completed(Completion),
    /// Submitted, and its future dropped; the payload waits for completion.
    Orphaned(P),
    /// A multishot request; its completions queue until its stream takes
    /// them.
    Streaming(Stream),
    /// A detached multishot request, or one whose stream was dropped: its
    /// payload handles the completions still to come. Boxed so the queue
    /// does not enlarge every operation's slot.
    OrphanedStream(Box<OrphanStream<P>>),
}

/// How a slot wakes the task waiting on it.
///
/// A local wake is only ever let go of through [`Table::release`] or
/// [`Table::wake_release`], which hand its reference back to the executor;
/// dropping it would leak that.
pub(crate) enum Wake {
    /// Nobody waits.
    None,
    /// A waker of the executor on this thread, held by the `data` of the
    /// waker, which the executor counts; see [`LocalWaker`].
    Local(*const ()),
    /// Any other waker, cloned.
    Foreign(Waker),
}

struct Stream {
    completions: StreamQueue,
    waker: Wake,
    /// Whether the last completion, without `IORING_CQE_F_MORE`, arrived.
    ended: bool,
}

/// The first unread completion fits inline. A second spills both to a
/// deque, which the live stream keeps even when drained for the next burst.
#[derive(Default)]
pub(crate) enum StreamQueue {
    #[default]
    Empty,
    One(Completion),
    Spilled(VecDeque<Completion>),
}

impl StreamQueue {
    /// Queues `completion` and returns whether the queue was empty.
    #[inline]
    fn push_back(&mut self, completion: Completion) -> bool {
        match self {
            Self::Empty => {
                *self = Self::One(completion);
                true
            }
            Self::One(first) => {
                *self = Self::spill(*first, completion);
                false
            }
            Self::Spilled(queue) => {
                let was_empty = queue.is_empty();
                queue.push_back(completion);
                was_empty
            }
        }
    }

    #[cold]
    fn spill(first: Completion, second: Completion) -> Self {
        // Leave room for a small burst without growing again.
        let mut queue = VecDeque::with_capacity(4);
        queue.push_back(first);
        queue.push_back(second);
        Self::Spilled(queue)
    }

    #[inline]
    pub(crate) fn pop_front(&mut self) -> Option<Completion> {
        match self {
            Self::Empty => None,
            Self::One(completion) => {
                let completion = *completion;
                *self = Self::Empty;
                Some(completion)
            }
            Self::Spilled(queue) => queue.pop_front(),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::One(_) => false,
            Self::Spilled(queue) => queue.is_empty(),
        }
    }
}

struct OrphanStream<P> {
    /// Absent while the driver hands it completions.
    payload: Option<P>,
    completions: StreamQueue,
    ended: bool,
}

impl<P> OrphanStream<P> {
    fn new(payload: Option<P>) -> Box<Self> {
        Box::new(Self {
            payload,
            completions: StreamQueue::Empty,
            ended: false,
        })
    }
}

/// Whether `completion` is the last of its request.
fn is_last(completion: &Completion) -> bool {
    completion.flags() & sys::IORING_CQE_F_MORE == 0
}

/// What a completion means for the table.
pub(crate) enum Outcome<P> {
    /// An operation completed; wake its task, unless the table has, with a
    /// local waker.
    Wake(Option<Waker>),
    /// An orphaned operation completed; its payload can be released.
    Release(P),
    /// An orphaned stream has completions for its payload.
    Deliver(u64),
    /// The completion belongs to no current operation.
    Ignore,
}

/// What orphaning a stream found.
pub(crate) struct Abandoned {
    /// The stream's waker, for the caller to drop after releasing the table.
    pub(crate) waker: Option<Waker>,
    /// Completions the stream had not taken, for its payload.
    pub(crate) completions: StreamQueue,
    /// Whether the request had ended; if so the slot is freed.
    pub(crate) ended: bool,
}

impl<P> Table<P> {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            slots: Vec::with_capacity(capacity),
            free: NONE,
            in_flight: 0,
            local: None,
        }
    }

    /// Holds the wakers `local` describes by reference from now on.
    pub(crate) fn set_local(&mut self, local: LocalWaker) {
        self.local = Some(local);
    }

    /// Operations the kernel may still own: waiting or orphaned.
    #[inline]
    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// How a slot is to wake `waker`: by a counted reference if it is one of
    /// the executor's that it may count on this thread, and otherwise by a
    /// clone.
    #[inline]
    pub(crate) fn wake_of(&self, waker: &Waker) -> Wake {
        if let Some(local) = self.local
            && ptr::eq(waker.vtable(), local.vtable)
            // SAFETY: the waker's vtable is the executor's, so its data names
            // a live task, which the executor keeps alive while the reference
            // is counted, if it counts one; see `LocalWaker`.
            && unsafe { (local.retain)(waker.data()) }
        {
            return Wake::Local(waker.data());
        }
        Wake::Foreign(waker.clone())
    }

    /// Whether `wake` wakes the task `waker` does.
    #[inline]
    fn will_wake(&self, wake: &Wake, waker: &Waker) -> bool {
        match wake {
            Wake::None => false,
            Wake::Local(data) => {
                ptr::eq(*data, waker.data())
                    && self
                        .local
                        .is_some_and(|local| ptr::eq(waker.vtable(), local.vtable))
            }
            Wake::Foreign(current) => current.will_wake(waker),
        }
    }

    /// Lets go of `wake`: a local one is handed back to the executor, and a
    /// foreign one returned, for the caller to drop after releasing the
    /// table, since dropping a waker can run arbitrary code.
    #[inline]
    fn release(&self, wake: Wake) -> Option<Waker> {
        match wake {
            Wake::None => None,
            Wake::Local(data) => {
                let local = self.local.expect("a local wake comes from a local waker");
                // SAFETY: `data` was retained through this table's local
                // waker, and is released once.
                unsafe { (local.release)(data) };
                None
            }
            Wake::Foreign(waker) => Some(waker),
        }
    }

    /// Wakes `wake`: a local one here, as the executor is on this thread,
    /// and a foreign one by returning it, for the caller to wake after
    /// releasing the table. `wake` stays as it is.
    #[inline]
    fn wake(&self, wake: &mut Wake) -> Option<Waker> {
        match wake {
            Wake::None => None,
            Wake::Local(data) => {
                let local = self.local.expect("a local wake comes from a local waker");
                // SAFETY: `data` is retained through this table's local
                // waker, so the task it names is alive.
                unsafe { (local.wake)(*data) };
                None
            }
            Wake::Foreign(_) => match mem::replace(wake, Wake::None) {
                Wake::Foreign(waker) => Some(waker),
                _ => unreachable!(),
            },
        }
    }

    /// Wakes `wake` and lets go of it: a local one here, handing its
    /// reference to the executor, which queues the task by it, and a
    /// foreign one by returning it, for the caller to wake after releasing
    /// the table.
    #[inline]
    fn wake_release(&self, wake: Wake) -> Option<Waker> {
        match wake {
            Wake::None => None,
            Wake::Local(data) => {
                let local = self.local.expect("a local wake comes from a local waker");
                // SAFETY: `data` was retained through this table's local
                // waker, and is let go of once, by this.
                unsafe { (local.wake_release)(data) };
                None
            }
            Wake::Foreign(waker) => Some(waker),
        }
    }

    /// Adds a submitted operation and returns its `user_data`.
    #[inline]
    pub(crate) fn insert(&mut self, waker: Option<&Waker>) -> u64 {
        let wake = waker.map_or(Wake::None, |waker| self.wake_of(waker));
        self.insert_wake(wake)
    }

    /// Adds a submitted operation to be woken by `wake`, and returns its
    /// `user_data`.
    #[inline]
    pub(crate) fn insert_wake(&mut self, wake: Wake) -> u64 {
        let index = self.occupy();
        let slot = &mut self.slots[index as usize];
        // Written into the slot where it is, rather than built elsewhere
        // and copied: this is the table's hottest path. The slot was free,
        // and so owned nothing.
        forget_trivial(mem::replace(&mut slot.state, State::Waiting(wake)));
        user_data(index, slot.generation)
    }

    /// Adds a submitted operation that nobody waits for, which `payload`
    /// finishes when it completes, and returns its `user_data`.
    #[inline]
    pub(crate) fn insert_orphan(&mut self, payload: P) -> u64 {
        let index = self.occupy();
        let slot = &mut self.slots[index as usize];
        forget_trivial(mem::replace(&mut slot.state, State::Orphaned(payload)));
        user_data(index, slot.generation)
    }

    /// Adds a multishot request detached from the start. Its payload gets
    /// every completion and is released only after the last one.
    pub(crate) fn insert_orphan_stream(&mut self, payload: P) -> u64 {
        let stream = OrphanStream::new(Some(payload));
        let index = self.occupy();
        let slot = &mut self.slots[index as usize];
        slot.state = State::OrphanedStream(stream);
        user_data(index, slot.generation)
    }

    /// Adds a submitted multishot request and returns its `user_data`.
    #[inline]
    pub(crate) fn insert_stream(&mut self, waker: Option<&Waker>) -> u64 {
        let waker = waker.map_or(Wake::None, |waker| self.wake_of(waker));
        let index = self.occupy();
        let slot = &mut self.slots[index as usize];
        let stream = State::Streaming(Stream {
            completions: StreamQueue::Empty,
            waker,
            ended: false,
        });
        forget_trivial(mem::replace(&mut slot.state, stream));
        user_data(index, slot.generation)
    }

    /// Takes a free slot, which stays in its free state for the caller to
    /// write, counting it in flight, and returns its index.
    #[inline]
    fn occupy(&mut self) -> u32 {
        let index = if self.free == NONE {
            let index = u32::try_from(self.slots.len())
                .ok()
                .filter(|&index| index != NONE)
                .expect("operation table is full");
            self.slots.push(Slot {
                generation: 1,
                state: State::Free { next: NONE },
            });
            index
        } else {
            let index = self.free;
            let State::Free { next } = self.slots[index as usize].state else {
                unreachable!("free list points at a slot in use");
            };
            self.free = next;
            index
        };
        self.in_flight += 1;
        index
    }

    /// Takes the operation's completion, freeing its slot, or, if it has not
    /// completed, arranges for `waker` to be woken when it does.
    ///
    /// A waker that `waker` replaces is returned rather than dropped, so the
    /// caller can drop it after releasing the table: dropping a waker can run
    /// arbitrary code.
    #[inline]
    pub(crate) fn poll(
        &mut self,
        user_data: u64,
        waker: &Waker,
    ) -> Result<Completion, Option<Waker>> {
        let Some(index) = self.index(user_data) else {
            debug_assert!(false, "polled an operation that is not in the table");
            return Err(None);
        };
        match &self.slots[index as usize].state {
            State::Completed(completion) => {
                let completion = *completion;
                forget_trivial(self.free(index));
                Ok(completion)
            }
            State::Waiting(current) => {
                if self.will_wake(current, waker) {
                    return Err(None);
                }
                let wake = self.wake_of(waker);
                let State::Waiting(current) = &mut self.slots[index as usize].state else {
                    unreachable!();
                };
                let replaced = mem::replace(current, wake);
                Err(self.release(replaced))
            }
            State::Orphaned(_)
            | State::Streaming(_)
            | State::OrphanedStream(_)
            | State::Free { .. } => {
                debug_assert!(false, "polled an operation that has no future");
                Err(None)
            }
        }
    }

    /// Takes the stream's next completion, freeing the slot after the last,
    /// or, if none is queued, arranges for `waker` to be woken when one
    /// arrives. A replaced waker is returned, as by [`Table::poll`], and so
    /// is the stream's own after the last completion.
    #[inline]
    pub(crate) fn poll_stream(
        &mut self,
        user_data: u64,
        waker: &Waker,
    ) -> Result<Completion, Option<Waker>> {
        let Some(index) = self.index(user_data) else {
            debug_assert!(false, "polled a stream that is not in the table");
            return Err(None);
        };
        let State::Streaming(stream) = &mut self.slots[index as usize].state else {
            debug_assert!(false, "polled a stream that is not streaming");
            return Err(None);
        };
        if let Some(completion) = stream.completions.pop_front() {
            if is_last(&completion) {
                drop(self.free_stream(index));
            }
            return Ok(completion);
        }
        let State::Streaming(stream) = &self.slots[index as usize].state else {
            unreachable!();
        };
        if self.will_wake(&stream.waker, waker) {
            return Err(None);
        }
        let wake = self.wake_of(waker);
        let State::Streaming(stream) = &mut self.slots[index as usize].state else {
            unreachable!();
        };
        let replaced = mem::replace(&mut stream.waker, wake);
        Err(self.release(replaced))
    }

    /// Takes the stream's next completion if one is queued, freeing the slot
    /// after the last, and leaves its waker alone.
    #[inline]
    pub(crate) fn take_stream(&mut self, user_data: u64) -> Option<Completion> {
        let index = self.index(user_data)?;
        let State::Streaming(stream) = &mut self.slots[index as usize].state else {
            debug_assert!(false, "took from a stream that is not streaming");
            return None;
        };
        let completion = stream.completions.pop_front()?;
        if is_last(&completion) {
            drop(self.free_stream(index));
        }
        Some(completion)
    }

    /// Detaches a stream that is being dropped, handing back what it had not
    /// taken. Unless the request had ended, the slot waits for the payload,
    /// which [`Table::adopt`] gives it.
    pub(crate) fn abandon(&mut self, user_data: u64) -> Option<Abandoned> {
        let index = self.index(user_data)?;
        let State::Streaming(stream) = &mut self.slots[index as usize].state else {
            debug_assert!(false, "abandoned a stream that is not streaming");
            return None;
        };
        let (wake, completions, ended) = (
            mem::replace(&mut stream.waker, Wake::None),
            mem::take(&mut stream.completions),
            stream.ended,
        );
        let waker = self.release(wake);
        if ended {
            drop(self.free_stream(index));
        } else {
            self.slots[index as usize].state = State::OrphanedStream(OrphanStream::new(None));
        }
        Some(Abandoned {
            waker,
            completions,
            ended,
        })
    }

    /// Gives an abandoned stream's slot its payload, or hands the payload back
    /// if the slot is gone. Returns whether completions arrived meanwhile.
    pub(crate) fn adopt(&mut self, user_data: u64, payload: P) -> Result<bool, P> {
        match self.orphan_stream(user_data) {
            Some(orphan) if orphan.payload.is_none() => {
                orphan.payload = Some(payload);
                Ok(!orphan.completions.is_empty())
            }
            _ => Err(payload),
        }
    }

    /// Takes an orphaned stream's payload and the completions queued for it,
    /// freeing the slot if the last has arrived. The payload goes back with
    /// [`Table::adopt`] unless the request has ended.
    pub(crate) fn take_deliveries(&mut self, user_data: u64) -> Option<(P, StreamQueue, bool)> {
        let index = self.index(user_data)?;
        let orphan = self.orphan_stream(user_data)?;
        if orphan.completions.is_empty() {
            return None;
        }
        let payload = orphan.payload.take()?;
        let completions = mem::take(&mut orphan.completions);
        let ended = orphan.ended;
        if ended {
            self.free(index);
        }
        Some((payload, completions, ended))
    }

    fn orphan_stream(&mut self, user_data: u64) -> Option<&mut OrphanStream<P>> {
        let index = self.index(user_data)?;
        match &mut self.slots[index as usize].state {
            State::OrphanedStream(orphan) => Some(orphan),
            _ => None,
        }
    }

    /// Takes the operation's completion and frees its slot, if it has
    /// completed.
    #[inline]
    pub(crate) fn take_completed(&mut self, user_data: u64) -> Option<Completion> {
        let index = self.index(user_data)?;
        let State::Completed(completion) = self.slots[index as usize].state else {
            return None;
        };
        forget_trivial(self.free(index));
        Some(completion)
    }

    /// Keeps the payload of a waiting operation whose future was dropped until
    /// the operation completes. Returns the operation's waker, for the caller
    /// to drop after releasing the table.
    pub(crate) fn orphan(&mut self, user_data: u64, payload: P) -> Option<Waker> {
        match self.index(user_data) {
            Some(index) if matches!(self.slots[index as usize].state, State::Waiting(_)) => {
                let state = &mut self.slots[index as usize].state;
                let State::Waiting(wake) = mem::replace(state, State::Orphaned(payload)) else {
                    unreachable!();
                };
                self.release(wake)
            }
            _ => {
                // Unreachable. Leaking is the safe response: the kernel may
                // still be using the payload.
                debug_assert!(false, "orphaned an operation that is not waiting");
                mem::forget(payload);
                None
            }
        }
    }

    /// Records the kernel's completion for `user_data`.
    #[inline]
    pub(crate) fn complete(&mut self, user_data: u64, completion: Completion) -> Outcome<P> {
        let Some(index) = self.index(user_data) else {
            return Outcome::Ignore;
        };
        let state = &mut self.slots[index as usize].state;
        match state {
            State::Waiting(wake) => {
                let wake = mem::replace(wake, Wake::None);
                let waker = self.wake_release(wake);
                // Its wake taken, the state owns nothing.
                let state = &mut self.slots[index as usize].state;
                forget_trivial(mem::replace(state, State::Completed(completion)));
                self.in_flight -= 1;
                Outcome::Wake(waker)
            }
            State::Orphaned(_) => {
                let State::Orphaned(payload) = self.free(index) else {
                    unreachable!();
                };
                self.in_flight -= 1;
                Outcome::Release(payload)
            }
            State::Streaming(stream) => {
                if is_last(&completion) {
                    stream.ended = true;
                    self.in_flight -= 1;
                }
                let was_empty = stream.completions.push_back(completion);
                // The retained local waker was already notified if the
                // queue was nonempty. A poll only registers a waker when
                // there is nothing to take, and either way of draining the
                // queue makes the next completion notify it again.
                if !was_empty && matches!(stream.waker, Wake::Local(_)) {
                    return Outcome::Wake(None);
                }
                // A local waker stays, so the stream's next poll finds it
                // and clones nothing; a foreign one is taken to be woken.
                let mut wake = mem::replace(&mut stream.waker, Wake::None);
                let waker = self.wake(&mut wake);
                let State::Streaming(stream) = &mut self.slots[index as usize].state else {
                    unreachable!();
                };
                stream.waker = wake;
                Outcome::Wake(waker)
            }
            State::OrphanedStream(orphan) => {
                if is_last(&completion) {
                    orphan.ended = true;
                    self.in_flight -= 1;
                }
                orphan.completions.push_back(completion);
                Outcome::Deliver(user_data)
            }
            State::Completed(_) | State::Free { .. } => {
                debug_assert!(false, "second completion for {user_data:#x}");
                Outcome::Ignore
            }
        }
    }

    /// Removes the payloads of all orphaned operations, for when the kernel
    /// will never complete them.
    pub(crate) fn take_orphans(&mut self) -> Vec<P> {
        let mut orphans = Vec::new();
        for index in 0..self.slots.len() {
            match &mut self.slots[index].state {
                State::Orphaned(_) => {
                    let State::Orphaned(payload) = self.free(index as u32) else {
                        unreachable!();
                    };
                    self.in_flight -= 1;
                    orphans.push(payload);
                }
                State::OrphanedStream(orphan) => {
                    let (payload, ended) = (orphan.payload.take(), orphan.ended);
                    self.free(index as u32);
                    if !ended {
                        self.in_flight -= 1;
                    }
                    orphans.extend(payload);
                }
                _ => {}
            }
        }
        orphans
    }

    /// Whether `user_data` names an operation in flight that its future
    /// waits for.
    #[inline]
    pub(crate) fn is_waiting(&self, user_data: u64) -> bool {
        self.index(user_data)
            .is_some_and(|index| matches!(self.slots[index as usize].state, State::Waiting(_)))
    }

    /// Whether `user_data` names an orphaned operation still in flight.
    #[inline]
    pub(crate) fn is_orphaned(&self, user_data: u64) -> bool {
        self.index(user_data)
            .is_some_and(|index| matches!(self.slots[index as usize].state, State::Orphaned(_)))
    }

    /// Lets go of the wakes of the operations still waiting for their
    /// futures, as the driver is dropped: those of portable operations,
    /// whose futures are on other threads, or gone, and whom no completion
    /// is to wake. The foreign wakers come back, for the caller to drop
    /// after releasing the table.
    pub(crate) fn clear_wakes(&mut self) -> Vec<Waker> {
        let mut wakers = Vec::new();
        for index in 0..self.slots.len() {
            if let State::Waiting(wake) = &mut self.slots[index].state {
                let wake = mem::replace(wake, Wake::None);
                wakers.extend(self.release(wake));
            }
        }
        wakers
    }

    /// Takes the operations whose futures never collected them, as the
    /// driver is dropped, after [`clear_wakes`](Table::clear_wakes): the
    /// `user_data` of each, with its completion, or none if the kernel has
    /// not finished it. Their slots are freed.
    pub(crate) fn strand(&mut self) -> Vec<(u64, Option<Completion>)> {
        let mut stranded = Vec::new();
        for index in 0..self.slots.len() {
            let slot = &self.slots[index];
            let completion = match &slot.state {
                State::Completed(completion) => Some(*completion),
                State::Waiting(_) => None,
                _ => continue,
            };
            stranded.push((user_data(index as u32, slot.generation), completion));
            if completion.is_none() {
                self.in_flight -= 1;
            }
            // Completed, or waiting with its wake let go of: either owns
            // nothing.
            forget_trivial(self.free(index as u32));
        }
        stranded
    }

    /// The slot index `user_data` names, if its generation is current and the
    /// slot is in use.
    #[inline]
    fn index(&self, user_data: u64) -> Option<u32> {
        if user_data == IGNORED {
            return None;
        }
        let index = user_data as u32;
        let slot = self.slots.get(index as usize)?;
        let current = slot.generation == (user_data >> 32) as u32;
        (current && !matches!(slot.state, State::Free { .. })).then_some(index)
    }

    /// Frees a slot, returning its previous state, which owns no wake: a
    /// slot that waits is freed through [`Table::free_stream`] or has had
    /// its wake taken.
    #[inline]
    fn free(&mut self, index: u32) -> State<P> {
        let slot = &mut self.slots[index as usize];
        // Generation 0 is never used, so a zeroed `user_data` never matches.
        slot.generation = slot.generation.wrapping_add(1).max(1);
        let state = mem::replace(&mut slot.state, State::Free { next: self.free });
        self.free = index;
        debug_assert!(
            !matches!(
                &state,
                State::Waiting(Wake::Local(_))
                    | State::Streaming(Stream {
                        waker: Wake::Local(_),
                        ..
                    })
            ),
            "a slot is freed with its local wake released"
        );
        state
    }

    /// Frees a streaming slot, letting go of its wake, and returns the
    /// stream's foreign waker if it had one, for the caller to drop.
    #[inline]
    fn free_stream(&mut self, index: u32) -> Option<Waker> {
        let State::Streaming(stream) = &mut self.slots[index as usize].state else {
            unreachable!("only a streaming slot is freed as a stream");
        };
        let wake = mem::replace(&mut stream.waker, Wake::None);
        let waker = self.release(wake);
        drop(self.free(index));
        waker
    }
}

impl<P> Drop for Table<P> {
    fn drop(&mut self) {
        // The wakes of slots still waiting go back to the executor.
        for index in 0..self.slots.len() {
            let wake = match &mut self.slots[index].state {
                State::Waiting(wake) => mem::replace(wake, Wake::None),
                State::Streaming(stream) => mem::replace(&mut stream.waker, Wake::None),
                _ => continue,
            };
            drop(self.release(wake));
        }
    }
}

#[inline]
fn user_data(index: u32, generation: u32) -> u64 {
    u64::from(generation) << 32 | u64::from(index)
}

/// Lets go of a state that owns nothing: free, completed, or waiting with
/// its wake taken. Dropping it would run the state's drop glue for nothing,
/// on the hottest path of the table, so it is forgotten instead, which leaks
/// nothing of such a state.
#[inline]
fn forget_trivial<P>(state: State<P>) {
    debug_assert!(
        matches!(
            state,
            State::Free { .. } | State::Completed(_) | State::Waiting(Wake::None)
        ),
        "a state that owns something is dropped, not forgotten"
    );
    mem::forget(state);
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{RawWaker, RawWakerVTable, Wake};

    use super::*;
    use crate::orphan::Payload;

    #[derive(Default)]
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn waker() -> (Arc<Count>, Waker) {
        let count = Arc::new(Count::default());
        (count.clone(), Waker::from(count))
    }

    static LOCAL_WAKER: LocalWaker = LocalWaker {
        vtable: &RawWakerVTable::new(clone_local, wake_release_local, wake_local, release_local),
        retain: retain_local,
        release: release_local,
        wake: wake_local,
        wake_release: wake_release_local,
    };

    fn local_waker() -> (Arc<Count>, Waker) {
        let count = Arc::new(Count::default());
        let data = Arc::into_raw(count.clone()).cast();
        // SAFETY: the waker owns this Arc reference, and the callbacks
        // below preserve that ownership across clones, wakes and drops.
        (count, unsafe { Waker::new(data, LOCAL_WAKER.vtable) })
    }

    unsafe fn clone_local(data: *const ()) -> RawWaker {
        // SAFETY: the waker being cloned holds an Arc reference.
        unsafe { retain_local(data) };
        RawWaker::new(data, LOCAL_WAKER.vtable)
    }

    unsafe fn retain_local(data: *const ()) -> bool {
        // SAFETY: data points to a Count kept alive by a waker.
        unsafe { Arc::increment_strong_count(data.cast::<Count>()) };
        true
    }

    unsafe fn release_local(data: *const ()) {
        // SAFETY: the caller gives back an Arc reference.
        unsafe { Arc::decrement_strong_count(data.cast::<Count>()) };
    }

    unsafe fn wake_local(data: *const ()) {
        // SAFETY: the caller holds an Arc reference for this wake.
        let count = unsafe { &*data.cast::<Count>() };
        count.0.fetch_add(1, Ordering::Relaxed);
    }

    unsafe fn wake_release_local(data: *const ()) {
        // SAFETY: the caller hands over its Arc reference.
        unsafe { Arc::from_raw(data.cast::<Count>()) }.wake();
    }

    fn wake(outcome: Outcome<()>) {
        match outcome {
            Outcome::Wake(waker) => waker.expect("a waker").wake(),
            _ => panic!("expected a wake"),
        }
    }

    const DONE: Completion = Completion::new(5, 0);

    #[test]
    fn a_slot_is_sized_by_its_inline_payload() {
        // Only the state tag and generation (with padding) should add to
        // the payload's size.
        assert!(size_of::<Slot<Payload>>() <= size_of::<Payload>() + 2 * align_of::<Payload>());
    }

    #[test]
    fn a_local_stream_wakes_on_the_first_completion_until_drained() {
        let mut table = Table::<()>::with_capacity(4);
        table.set_local(LOCAL_WAKER);
        let (count, waker) = local_waker();
        let wakes = || count.0.load(Ordering::Relaxed);
        let stream = table.insert_stream(Some(&waker));
        let first = Completion::new(1, sys::IORING_CQE_F_MORE);
        let second = Completion::new(2, sys::IORING_CQE_F_MORE);
        let third = Completion::new(3, sys::IORING_CQE_F_MORE);

        table.complete(stream, first);
        assert_eq!(wakes(), 1, "a lone completion wakes immediately");
        assert_eq!(table.poll_stream(stream, &waker).unwrap(), first);

        table.complete(stream, first);
        table.complete(stream, second);
        assert_eq!(wakes(), 2, "a burst wakes once");
        assert_eq!(table.take_stream(stream), Some(first));
        table.complete(stream, third);
        assert_eq!(wakes(), 2, "a partial drain leaves a completion queued");
        assert_eq!(table.take_stream(stream), Some(second));
        assert_eq!(table.take_stream(stream), Some(third));

        table.complete(stream, DONE);
        assert_eq!(wakes(), 3, "a full drain rearms even without a poll");
        assert_eq!(table.take_stream(stream), Some(DONE));
        assert_eq!(table.in_flight(), 0);
    }

    #[test]
    fn a_drained_stream_wakes_its_new_local_waiter() {
        let mut table = Table::<()>::with_capacity(4);
        table.set_local(LOCAL_WAKER);
        let (first, first_waker) = local_waker();
        let (second, second_waker) = local_waker();
        let stream = table.insert_stream(Some(&first_waker));
        let more = Completion::new(1, sys::IORING_CQE_F_MORE);

        table.complete(stream, more);
        assert_eq!(table.poll_stream(stream, &second_waker).unwrap(), more);
        assert!(matches!(
            table.poll_stream(stream, &second_waker),
            Err(None)
        ));
        assert_eq!(Arc::strong_count(&first), 2, "old waiter was released");

        table.complete(stream, more);
        assert_eq!(second.0.load(Ordering::Relaxed), 1);
        table.complete(stream, DONE);
        assert_eq!(first.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            second.0.load(Ordering::Relaxed),
            1,
            "the terminal completion adds no wake"
        );
        assert_eq!(table.poll_stream(stream, &second_waker).unwrap(), more);
        assert_eq!(table.take_stream(stream), Some(DONE));
        assert_eq!(Arc::strong_count(&second), 2, "final waiter was released");
    }

    #[test]
    fn completion_wakes_and_is_collected_once() {
        let mut table = Table::<()>::with_capacity(4);
        let (count, waker) = waker();
        let op = table.insert(Some(&waker));
        assert_eq!(table.in_flight(), 1);
        assert!(matches!(table.poll(op, &waker), Err(None)));

        wake(table.complete(op, DONE));
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert_eq!(table.in_flight(), 0);

        assert!(matches!(table.poll(op, &waker), Ok(DONE)));
        assert!(matches!(table.complete(op, DONE), Outcome::Ignore));
    }

    #[test]
    fn the_latest_waker_is_woken() {
        let mut table = Table::<()>::with_capacity(4);
        let (first, first_waker) = waker();
        let (second, second_waker) = waker();
        let op = table.insert(Some(&first_waker));
        let replaced = table.poll(op, &second_waker).unwrap_err();
        assert!(replaced.is_some(), "the first waker is handed back");

        wake(table.complete(op, DONE));
        assert_eq!(first.0.load(Ordering::Relaxed), 0);
        assert_eq!(second.0.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn freed_slots_are_reused_with_a_new_generation() {
        let mut table = Table::<()>::with_capacity(4);
        let (_, waker) = waker();
        let first = table.insert(None);
        let _ = table.complete(first, DONE);
        assert_eq!(table.take_completed(first), Some(DONE));

        let second = table.insert(None);
        assert_eq!(second as u32, first as u32, "same slot");
        assert_ne!(second, first, "new generation");
        assert_eq!(table.slots.len(), 1);

        // A late completion for the first occupant must not touch the second.
        assert!(matches!(table.complete(first, DONE), Outcome::Ignore));
        assert!(matches!(table.poll(second, &waker), Err(None)));
        assert_eq!(table.in_flight(), 1);
    }

    #[test]
    fn orphans_are_released_by_their_completion() {
        let mut table = Table::<&str>::with_capacity(4);
        let op = table.insert(None);
        assert_eq!(table.take_completed(op), None);
        assert!(table.orphan(op, "payload").is_none());
        assert_eq!(table.in_flight(), 1);

        assert!(matches!(
            table.complete(op, DONE),
            Outcome::Release("payload")
        ));
        assert_eq!(table.in_flight(), 0);
        assert!(matches!(table.complete(op, DONE), Outcome::Ignore));
    }

    #[test]
    fn detached_operations_are_orphans_from_the_start() {
        let mut table = Table::<&str>::with_capacity(4);
        let op = table.insert_orphan("payload");
        assert_eq!(table.in_flight(), 1);
        assert_eq!(table.take_completed(op), None);
        assert!(matches!(
            table.complete(op, DONE),
            Outcome::Release("payload")
        ));
        assert_eq!(table.in_flight(), 0);
        assert!(matches!(table.complete(op, DONE), Outcome::Ignore));
    }

    #[test]
    fn a_detached_stream_delivers_a_failed_send_before_its_release() {
        let mut table = Table::with_capacity(1);
        let op = table.insert_orphan_stream("buffers");
        let sent = Completion::new(-libc::ECANCELED, sys::IORING_CQE_F_MORE);
        let release = Completion::new(0, sys::IORING_CQE_F_NOTIF);

        assert!(matches!(table.complete(op, sent), Outcome::Deliver(id) if id == op));
        let (buffers, mut queue, ended) = table.take_deliveries(op).unwrap();
        assert_eq!(queue.pop_front(), Some(sent));
        assert!(!ended);
        assert_eq!(table.adopt(op, buffers), Ok(false));
        assert_eq!(table.in_flight(), 1);

        assert!(matches!(table.complete(op, release), Outcome::Deliver(id) if id == op));
        let (buffers, mut queue, ended) = table.take_deliveries(op).unwrap();
        assert_eq!(queue.pop_front(), Some(release));
        assert!(ended);
        assert_eq!(buffers, "buffers");
        assert_eq!(table.in_flight(), 0);
    }

    #[test]
    fn completed_operations_can_be_taken_instead_of_orphaned() {
        let mut table = Table::<()>::with_capacity(4);
        let op = table.insert(None);
        let _ = table.complete(op, DONE);
        assert_eq!(table.take_completed(op), Some(DONE));
        assert_eq!(table.in_flight(), 0);
    }

    #[test]
    fn orphans_can_be_taken_back() {
        let mut table = Table::<u32>::with_capacity(4);
        let waiting = table.insert(None);
        let orphaned = table.insert(None);
        let _ = table.orphan(orphaned, 7);

        assert_eq!(table.take_orphans(), [7]);
        assert_eq!(table.in_flight(), 1);
        assert!(matches!(table.complete(orphaned, DONE), Outcome::Ignore));
        assert!(matches!(table.complete(waiting, DONE), Outcome::Wake(None)));
    }

    #[test]
    fn internal_completions_are_ignored() {
        let mut table = Table::<()>::with_capacity(4);
        assert!(matches!(table.complete(IGNORED, DONE), Outcome::Ignore));
        assert!(matches!(table.complete(0, DONE), Outcome::Ignore));
    }
}
