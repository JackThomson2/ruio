//! A single ticket orders sends across striped FIFOs.

use std::collections::VecDeque;
use std::sync::Arc;
use std::task::{Poll, Waker, ready};

use crate::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use crate::sync::lock::WaitMutex as Mutex;

use super::{Waiter, wake};

// A power of two keeps the lane mapping intact across ticket wraparound.
const LANES: usize = 8;
// The low two bits carry the phase and graceful close flags. A full cycle
// (2^62 simultaneous reservations) cannot fit in memory.
const ACTIVE: u64 = 1;
const CLOSED: u64 = 2;
const STEP: u64 = 4;
const POSITION: u64 = !(ACTIVE | CLOSED);

// 128-byte cache lines on Apple Silicon / aarch64 avoid false sharing across
// adjacent stripes and the shared ticket counter.
#[cfg_attr(target_arch = "aarch64", repr(align(128)))]
#[cfg_attr(not(target_arch = "aarch64"), repr(align(64)))]
struct Aligned<T>(T);

struct Lane<T> {
    first: u64,
    queue: VecDeque<Option<T>>,
    reader: Option<Waker>,
}

struct Shared<T> {
    tail: Aligned<AtomicU64>,
    closed: AtomicBool,
    lanes: [Aligned<Mutex<Lane<T>>>; LANES],
}

impl<T> Shared<T> {
    fn lane(&self, ticket: u64) -> &Mutex<Lane<T>> {
        &self.lanes[(ticket / STEP) as usize % LANES].0
    }
}

pub(super) struct Sender<T>(Arc<Shared<T>>);
pub(super) struct Receiver<T> {
    shared: Arc<Shared<T>>,
    head: u64,
    end: u64,
}

pub(super) fn channel<T>(active: bool) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        tail: Aligned(AtomicU64::new(u64::from(active))),
        closed: AtomicBool::new(false),
        lanes: std::array::from_fn(|first| {
            Aligned(Mutex::new(Lane {
                first: STEP * first as u64,
                queue: VecDeque::new(),
                reader: None,
            }))
        }),
    });
    (
        Sender(shared.clone()),
        Receiver {
            shared,
            head: 0,
            end: 0,
        },
    )
}

impl<T> Sender<T> {
    // Only a writer holding the prefix lock may activate an idle tail. The
    // same atomic operation claims its first ticket. Lane locks publish data;
    // this word orders reservations, not payload accesses.
    pub(super) fn reserve(&self, activate: bool) -> Option<u64> {
        self.0
            .tail
            .0
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |tail| {
                (tail & CLOSED == 0 && (activate || tail & ACTIVE != 0))
                    .then(|| (tail | ACTIVE).wrapping_add(STEP))
            })
            .ok()
            .map(|tail| tail & POSITION)
    }

    pub(super) fn publish(&self, ticket: u64, item: T) -> Result<(), T> {
        let reader = {
            let mut lane = self.0.lane(ticket).lock();
            if self.0.closed.load(Ordering::Acquire) {
                return Err(item);
            }
            // A sender can be descheduled after reserving a ticket. Leave a
            // hole rather than delivering a later ticket ahead of that one.
            let offset = (ticket.wrapping_sub(lane.first) / (STEP * LANES as u64)) as usize;
            if offset == lane.queue.len() {
                lane.queue.push_back(Some(item));
            } else {
                if offset >= lane.queue.len() {
                    lane.queue.resize_with(offset + 1, || None);
                }
                lane.queue[offset] = Some(item);
            }
            if offset == 0 {
                lane.reader.take()
            } else {
                None
            }
        };
        wake(reader);
        Ok(())
    }
}

impl<T> Receiver<T> {
    pub(super) fn close(&self) {
        self.shared.tail.0.fetch_or(CLOSED, Ordering::Relaxed);
    }

    pub(super) fn len(&self) -> usize {
        ((self.shared.tail.0.load(Ordering::Relaxed) & POSITION).wrapping_sub(self.head) / STEP)
            as usize
    }

    // Only the reader can retire a phase, and only with no ticket outstanding.
    // A racing reservation either keeps this phase alive or retries the prefix.
    pub(super) fn more(&mut self) -> bool {
        if self.head != self.end {
            return true;
        }
        let tail = &self.shared.tail.0;
        let mut observed = tail.load(Ordering::Relaxed);
        loop {
            if observed & ACTIVE == 0 {
                return false;
            }
            self.end = observed & POSITION;
            if self.end != self.head {
                return true;
            }
            match tail.compare_exchange(
                observed,
                observed & !ACTIVE,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return false,
                Err(actual) => observed = actual,
            }
        }
    }

    // `more` witnessed a reservation: even if the lane is empty, its writer
    // is still alive and will wake us. Idle and EOF are handled at the prefix.
    pub(super) fn pop(&mut self, waiter: Option<&mut Waiter<'_>>) -> Poll<T> {
        let mut lane = self.shared.lane(self.head).lock();
        if let Some(item) = lane.queue.pop_front_if(|slot| slot.is_some()).flatten() {
            lane.first = lane.first.wrapping_add(STEP * LANES as u64);
            self.head = self.head.wrapping_add(STEP);
            return Poll::Ready(item);
        }
        if let Some(waiter) = waiter {
            waiter.register(&mut lane.reader);
        }
        Poll::Pending
    }

    pub(super) fn pop_many(
        &mut self,
        waiter: &mut Waiter<'_>,
        buffer: &mut Vec<T>,
        limit: usize,
    ) -> Poll<usize> {
        let batch = (limit as u64).min(self.end.wrapping_sub(self.head) / STEP) as usize;
        buffer.push(ready!(self.pop(Some(waiter))));
        for count in 1..batch {
            let Poll::Ready(item) = self.pop(None) else {
                return Poll::Ready(count);
            };
            buffer.push(item);
        }
        Poll::Ready(batch)
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        // Detach every lane before running even the first destructor.
        let abandoned = self.shared.lanes.each_ref().map(|lane| {
            let mut lane = lane.0.lock();
            (std::mem::take(&mut lane.queue), lane.reader.take())
        });
        drop(abandoned);
    }
}

#[cfg(all(test, not(ruio_loom)))]
#[test]
fn a_hole_pins_the_phase_across_ticket_wraparound() {
    use std::sync::atomic::Ordering::Relaxed;
    use std::task::{Context, Wake};

    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Relaxed);
        }
    }
    let (tx, mut rx) = channel(false);
    assert_eq!(tx.reserve(false), None);
    let start = 0_u64.wrapping_sub(STEP * LANES as u64);
    tx.0.tail.0.store(start | ACTIVE, Relaxed);
    rx.head = start;
    rx.end = start;
    for (i, lane) in tx.0.lanes.iter().enumerate() {
        lane.0.lock().first = start + i as u64 * STEP;
    }

    let delayed = tx.reserve(false).unwrap();
    for i in 1..=2 * LANES {
        tx.publish(tx.reserve(false).unwrap(), i).unwrap();
    }
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let waker = Waker::from(flag.clone());
    let cx = Context::from_waker(&waker);
    assert!(rx.more());
    assert_eq!(Waiter::poll(&cx, false, |w| rx.pop(Some(w))), Poll::Pending);
    tx.publish(delayed, 0).unwrap();
    assert!(flag.0.load(Relaxed));
    let mut items = Vec::new();
    while rx.more() {
        assert!(matches!(
            Waiter::poll(&cx, false, |w| rx.pop_many(w, &mut items, 3)),
            Poll::Ready(1..=3)
        ));
    }
    assert_eq!(items, (0..=2 * LANES).collect::<Vec<_>>());
    assert_eq!(tx.reserve(false), None);
}
