//! A hierarchical timing wheel.
//!
//! Time is counted in ticks since the wheel was created; the runtime's are
//! sixteenths of a millisecond. There are six levels of 64 slots, and a slot
//! on level `n` spans `64^n` ticks: level 0 holds the timers due in the
//! current 64-tick window, level 1 those due in the current 4096-tick window,
//! and so on, to 2^36 ticks (49 days at the runtime's). A timer sits on the
//! level of the highest six-bit digit in which its deadline differs from the
//! current time. When the wheel reaches a slot above level 0, the timers in
//! it move down to the levels their deadlines now call for, until they reach
//! level 0 and fire.
//!
//! Inserting and removing a timer take constant time, and finding the next
//! deadline takes one bit scan per level, and a look through the timers of
//! one slot, up to [`SCAN_LIMIT`] of them, when that slot is above level 0.
//!
//! A timer may have a slack: how many ticks after its deadline it may fire.
//! While one does, finding the next deadline also looks through the slot
//! that holds it at level 0, and through the slots that follow while they
//! begin before the wake for it must come, up to [`SCAN_LIMIT`] more
//! timers, to tell how long that wake may be put off without any timer
//! firing later than its slack lets it ([`Expiration`]).

use std::mem;

use crate::task::HeldWaker;

const LEVELS: usize = 6;
const SLOT_BITS: u32 = 6;
const SLOTS: usize = 1 << SLOT_BITS;

/// How far ahead of the current time a timer can be. The top level wraps
/// around, like a ring, to reach this far.
const MAX_DISTANCE: u64 = 1 << (SLOT_BITS * LEVELS as u32);

/// Marks the end of a list.
const NONE: u32 = u32::MAX;

/// How many timers of a slot the wheel looks through for the earliest
/// deadline among them. A mixed slot with more reports its start, where its
/// timers move down a level, as the earliest bound the wheel knows in
/// constant time, and no slack. The wheel looks through as many more, in
/// the slots that follow, for their slack.
const SCAN_LIMIT: usize = 64;

/// Names a timer in a [`Wheel`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Key {
    index: u32,
    generation: u32,
}

/// When the wheel next has timers due: at `earliest`, the earliest deadline
/// among them or a bound below it, and by `latest`, the latest tick to which
/// the wake for them may be put off without any timer firing later than its
/// slack lets it. `latest` is not before `earliest`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Expiration {
    pub(crate) earliest: u64,
    pub(crate) latest: u64,
}

impl Expiration {
    /// A wake at `tick` that cannot be put off.
    fn at(tick: u64) -> Self {
        Self {
            earliest: tick,
            latest: tick,
        }
    }
}

/// Timers with wakers, ordered by deadline.
pub(crate) struct Wheel {
    /// The current tick. Every queued timer is due after it.
    elapsed: u64,
    levels: [Level; LEVELS],
    entries: Vec<Entry>,
    /// Head of the list of free entries.
    free: u32,
    /// The timers of a slot being processed, kept to reuse the allocation.
    scratch: Vec<u32>,
    /// How many queued timers have a slack.
    tolerant: usize,
    /// Number of timers currently queued in the wheel.
    queued: usize,
}

struct Level {
    /// Bit `n` is set when slot `n` holds a timer.
    occupied: u64,
    /// A set bit means all timers in the slot have the head's deadline
    /// and slack. A removal need not rediscover uniformity.
    uniform: u64,
    /// The first timer of each slot's list.
    heads: [u32; SLOTS],
}

struct Entry {
    generation: u32,
    /// How many ticks after its deadline the timer may fire.
    slack: u32,
    deadline: u64,
    /// The task waiting for the timer, held as the thread holds wakers: a
    /// task of its runtime by a local reference, which costs no atomic
    /// operation to take, wake or drop.
    waker: Option<Alarm>,
    state: State,
}

pub(crate) enum Alarm {
    Task(HeldWaker),
    Remote(usize),
}

enum State {
    Free {
        next: u32,
    },
    /// In the list of a slot, linked by entry index.
    Queued {
        level: u8,
        slot: u8,
        prev: u32,
        next: u32,
    },
    /// Due, and its waker taken to be woken.
    Fired,
}

impl Wheel {
    pub(crate) fn new() -> Self {
        Self {
            elapsed: 0,
            levels: [(); LEVELS].map(|()| Level {
                occupied: 0,
                uniform: 0,
                heads: [NONE; SLOTS],
            }),
            entries: Vec::new(),
            free: NONE,
            scratch: Vec::new(),
            tolerant: 0,
            queued: 0,
        }
    }

    /// Whether no timers are currently queued in the wheel.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.queued == 0
    }

    /// The current tick.
    pub(crate) fn elapsed(&self) -> u64 {
        self.elapsed
    }

    /// Adds a timer due at `deadline`, which should be after the current
    /// tick, and allowed to fire `slack` ticks after it, to wake `waker`. A
    /// deadline beyond the wheel's reach is brought in to its edge, so the
    /// timer fires early there and its owner has to check the time.
    pub(crate) fn insert(&mut self, deadline: u64, slack: u32, waker: Alarm) -> Key {
        debug_assert!(
            deadline > self.elapsed,
            "{deadline} is not after {}",
            self.elapsed
        );
        let deadline = self.within_reach(deadline);
        let index = self.allocate();
        let entry = &mut self.entries[index as usize];
        entry.deadline = deadline;
        entry.slack = slack;
        entry.waker = Some(waker);
        let key = Key {
            index,
            generation: entry.generation,
        };
        self.tolerant += usize::from(slack != 0);
        self.queued += 1;
        self.link(index);
        key
    }

    /// Moves a pending timer without changing its waker, slack or key.
    /// Returns whether its tick changed, or `None` if it is no longer queued.
    #[inline]
    pub(crate) fn retime(&mut self, key: Key, deadline: u64) -> Option<bool> {
        let deadline = self.within_reach(deadline);
        let entry = self.entry_mut(key)?;
        let State::Queued { level, slot, .. } = entry.state else {
            return None;
        };
        let old = entry.deadline;
        if old == deadline {
            return Some(false);
        }
        entry.deadline = deadline;
        // Deadlines in the same absolute slot have the same level, even
        // when the slot index wraps at the top of the wheel.
        let shift = u32::from(level) * SLOT_BITS;
        if old >> shift != deadline >> shift {
            self.unlink(key.index);
            self.link(key.index);
        } else {
            self.levels[level as usize].uniform &= !(1 << slot);
        }
        Some(true)
    }

    #[inline]
    fn within_reach(&self, deadline: u64) -> u64 {
        deadline.clamp(self.elapsed + 1, self.elapsed + MAX_DISTANCE - 1)
    }

    /// Whether the timer has fired, or is no longer in the wheel.
    #[cfg(test)]
    pub(crate) fn fired(&self, key: Key) -> bool {
        self.entry(key)
            .is_none_or(|entry| matches!(entry.state, State::Fired))
    }

    /// Only a pending ordinary sleep has a task waker to replace.
    pub(crate) fn task_waker(&mut self, key: Key) -> Option<&mut HeldWaker> {
        match self.entry_mut(key)?.waker.as_mut()? {
            Alarm::Task(saved) => Some(saved),
            Alarm::Remote(_) => None,
        }
    }

    /// Removes a timer, fired or not. Returns its waker, if it still had one,
    /// for the caller to drop after releasing the wheel.
    pub(crate) fn remove(&mut self, key: Key) -> Option<Alarm> {
        let entry = self.entry(key)?;
        let queued = matches!(entry.state, State::Queued { .. });
        let tolerant = entry.slack != 0 && queued;
        self.tolerant -= usize::from(tolerant);
        self.queued -= usize::from(queued);
        self.unlink(key.index);
        let entry = &mut self.entries[key.index as usize];
        entry.generation = entry.generation.wrapping_add(1);
        entry.state = State::Free { next: self.free };
        self.free = key.index;
        entry.waker.take()
    }

    /// When the wheel next has timers due, if it has any. They are due at
    /// the earliest deadline of the first slot's timers. If inspecting
    /// [`SCAN_LIMIT`] entries does not establish that deadline, use the
    /// start of the slot, when its timers move down or fire. Waking at a
    /// timer's deadline rather than at each slot it moves down through
    /// spares a sleeper a wake-up per level: [`advance`](Self::advance)
    /// moves the timers down as it goes.
    ///
    /// The wake may be put off until the earliest of the timers' deadlines
    /// with their slack added. A slot's timers are due no earlier than it
    /// begins, so the wheel looks through the slots that begin before that,
    /// up to [`SCAN_LIMIT`] timers of theirs, and puts the wake off no later
    /// than the start of a slot it does not look through.
    pub(crate) fn next_expiration(&self) -> Option<Expiration> {
        let (mut level, mut slot, start) = self.next_slot()?;
        if level == 0 && self.tolerant == 0 {
            return Some(Expiration::at(start));
        }
        let mut left = SCAN_LIMIT;
        let Some(mut due) = self.scan(level, slot, &mut left) else {
            return Some(Expiration::at(start));
        };
        left = SCAN_LIMIT;
        while due.latest > due.earliest
            && let Some((later_level, later_slot, begins)) = self.slot_after(level, slot)
            && begins < due.latest
        {
            match self.scan(later_level, later_slot, &mut left) {
                Some(later) => due.latest = due.latest.min(later.latest),
                None => due.latest = begins,
            }
            (level, slot) = (later_level, later_slot);
        }
        Some(due)
    }

    /// When the timers of a slot are due, inspecting at most `left`
    /// entries. In a uniform slot the head represents the whole list.
    fn scan(&self, level: usize, slot: usize, left: &mut usize) -> Option<Expiration> {
        let level = &self.levels[level];
        let uniform = level.uniform & (1 << slot) != 0;
        let mut index = level.heads[slot];
        let mut due = Expiration::at(u64::MAX);
        while *left != 0 {
            *left -= 1;
            let entry = self.entries.get(index as usize)?;
            let State::Queued { next, .. } = entry.state else {
                return None;
            };
            due.earliest = due.earliest.min(entry.deadline);
            let latest = entry.deadline.saturating_add(entry.slack.into());
            due.latest = due.latest.min(latest);
            index = next;
            if uniform || index == NONE {
                return Some(due);
            }
        }
        None
    }

    /// Moves time forward to `now`, collecting the wakers of the timers that
    /// are due by then.
    pub(crate) fn advance(&mut self, now: u64, wakers: &mut Vec<Alarm>) {
        while let Some((level, slot, tick)) = self.next_slot() {
            if tick > now {
                break;
            }
            // Take the whole slot before relinking any of it: a timer brought
            // in from the top level can land back in the same slot.
            let mut taken = mem::take(&mut self.scratch);
            let mut index = mem::replace(&mut self.levels[level].heads[slot], NONE);
            self.levels[level].occupied &= !(1 << slot);
            while index != NONE {
                taken.push(index);
                let State::Queued { next, .. } = self.entries[index as usize].state else {
                    unreachable!("a slot lists a timer that is not queued");
                };
                index = next;
            }
            self.elapsed = tick;
            for &index in &taken {
                let entry = &mut self.entries[index as usize];
                if entry.deadline <= tick {
                    self.tolerant -= usize::from(entry.slack != 0);
                    self.queued -= 1;
                    entry.state = State::Fired;
                    wakers.extend(entry.waker.take());
                } else {
                    self.link(index);
                }
            }
            taken.clear();
            self.scratch = taken;
        }
        self.elapsed = self.elapsed.max(now);
    }

    fn entry(&self, key: Key) -> Option<&Entry> {
        let entry = self.entries.get(key.index as usize)?;
        let live = entry.generation == key.generation && !matches!(entry.state, State::Free { .. });
        live.then_some(entry)
    }

    fn entry_mut(&mut self, key: Key) -> Option<&mut Entry> {
        let entry = self.entries.get_mut(key.index as usize)?;
        let live = entry.generation == key.generation && !matches!(entry.state, State::Free { .. });
        live.then_some(entry)
    }

    fn allocate(&mut self) -> u32 {
        if self.free == NONE {
            let index = u32::try_from(self.entries.len())
                .ok()
                .filter(|&index| index != NONE)
                .expect("too many timers");
            self.entries.push(Entry {
                generation: 0,
                slack: 0,
                deadline: 0,
                waker: None,
                state: State::Fired,
            });
            index
        } else {
            let index = self.free;
            let State::Free { next } = self.entries[index as usize].state else {
                unreachable!("the free list holds a timer in use");
            };
            self.free = next;
            index
        }
    }

    /// Puts a timer at the head of the slot its deadline calls for.
    fn link(&mut self, index: u32) {
        let deadline = self.entries[index as usize].deadline;
        let level = level_for(self.elapsed, deadline);
        let slot = slot_for(deadline, level);
        let head = self.levels[level].heads[slot];
        if head == NONE {
            self.levels[level].uniform |= 1 << slot;
        } else if self.levels[level].uniform & (1 << slot) != 0 {
            let first = &self.entries[head as usize];
            if first.deadline != deadline || first.slack != self.entries[index as usize].slack {
                self.levels[level].uniform &= !(1 << slot);
            }
        }
        if let Some(State::Queued { prev, .. }) = self
            .entries
            .get_mut(head as usize)
            .map(|entry| &mut entry.state)
        {
            *prev = index;
        }
        self.entries[index as usize].state = State::Queued {
            level: level as u8,
            slot: slot as u8,
            prev: NONE,
            next: head,
        };
        self.levels[level].heads[slot] = index;
        self.levels[level].occupied |= 1 << slot;
    }

    /// Takes a timer out of its slot's list, if it is in one.
    fn unlink(&mut self, index: u32) {
        let State::Queued {
            level,
            slot,
            prev,
            next,
        } = self.entries[index as usize].state
        else {
            return;
        };
        let (level, slot) = (level as usize, slot as usize);
        match self
            .entries
            .get_mut(prev as usize)
            .map(|entry| &mut entry.state)
        {
            Some(State::Queued { next: link, .. }) => *link = next,
            _ => self.levels[level].heads[slot] = next,
        }
        if let Some(State::Queued { prev: link, .. }) = self
            .entries
            .get_mut(next as usize)
            .map(|entry| &mut entry.state)
        {
            *link = prev;
        }
        if self.levels[level].heads[slot] == NONE {
            self.levels[level].occupied &= !(1 << slot);
        }
        self.entries[index as usize].state = State::Fired;
    }

    /// The first slot with timers, on the lowest level that has any, and the
    /// tick it comes due. Timers on a lower level are always due before any
    /// on a higher one.
    fn next_slot(&self) -> Option<(usize, usize, u64)> {
        self.first_slot_from(0)
    }

    /// The first slot with timers after `slot` of `level`, and the tick it
    /// comes due.
    fn slot_after(&self, level: usize, slot: usize) -> Option<(usize, usize, u64)> {
        match self.levels[level].slot_after(self.elapsed, level, slot) {
            Some((slot, tick)) => Some((level, slot, tick)),
            None => self.first_slot_from(level + 1),
        }
    }

    /// The first slot with timers on the lowest level from `level` up that
    /// has any, and the tick it comes due.
    fn first_slot_from(&self, level: usize) -> Option<(usize, usize, u64)> {
        (level..LEVELS).find_map(|level| {
            let (slot, tick) = self.levels[level].next_slot(self.elapsed, level)?;
            Some((level, slot, tick))
        })
    }
}

impl Level {
    /// The first occupied slot at or after the one `elapsed` falls in, and
    /// the tick that slot begins.
    fn next_slot(&self, elapsed: u64, level: usize) -> Option<(usize, u64)> {
        self.slot_from(elapsed, level, 0)
    }

    /// The first occupied slot after `slot`, and the tick that slot begins.
    fn slot_after(&self, elapsed: u64, level: usize, slot: usize) -> Option<(usize, u64)> {
        let current = slot_for(elapsed, level) as u32;
        let ahead = (slot as u32 + SLOTS as u32 - current) % SLOTS as u32;
        self.slot_from(elapsed, level, ahead + 1)
    }

    /// The first occupied slot `skip` or more slots on from the one `elapsed`
    /// falls in, and the tick that slot begins.
    fn slot_from(&self, elapsed: u64, level: usize, skip: u32) -> Option<(usize, u64)> {
        let current = slot_for(elapsed, level) as u32;
        let rotated = self.occupied.rotate_right(current).checked_shr(skip)?;
        if rotated == 0 {
            return None;
        }
        let ahead = skip + rotated.trailing_zeros();
        let slot = ((current + ahead) % SLOTS as u32) as usize;

        let slot_span = 1u64 << (level as u32 * SLOT_BITS);
        let level_span = slot_span << SLOT_BITS;
        let level_start = elapsed & !(level_span - 1);
        let mut tick = level_start + slot as u64 * slot_span;
        if tick <= elapsed {
            // Only the top level wraps: the slot is in its next rotation.
            debug_assert_eq!(level, LEVELS - 1);
            tick += level_span;
        }
        Some((slot, tick))
    }
}

/// The level for a timer due at `deadline`: that of the highest six-bit digit
/// in which it differs from `elapsed`. Setting the low digit puts timers due
/// in the current window on level 0.
fn level_for(elapsed: u64, deadline: u64) -> usize {
    let masked = ((elapsed ^ deadline) | (SLOTS as u64 - 1)).min(MAX_DISTANCE - 1);
    let significant = 63 - masked.leading_zeros();
    (significant / SLOT_BITS) as usize
}

fn slot_for(deadline: u64, level: usize) -> usize {
    ((deadline >> (level as u32 * SLOT_BITS)) % SLOTS as u64) as usize
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Wake, Waker};

    use super::*;

    /// A waker that records being woken.
    #[derive(Default)]
    struct Flag(AtomicBool);

    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn flag() -> (Arc<Flag>, Waker) {
        let flag = Arc::new(Flag::default());
        (flag.clone(), Waker::from(flag))
    }

    /// A waker as the wheel holds it: outside a runtime, by a clone.
    fn held(waker: &Waker) -> Alarm {
        Alarm::Task(HeldWaker::of(waker))
    }

    fn advance(wheel: &mut Wheel, now: u64) -> usize {
        let mut wakers = Vec::new();
        wheel.advance(now, &mut wakers);
        let fired = wakers.len();
        for alarm in wakers {
            let Alarm::Task(waker) = alarm else {
                unreachable!()
            };
            waker.wake();
        }
        fired
    }

    #[test]
    fn timers_fire_at_their_deadline_on_every_level() {
        let mut wheel = Wheel::new();
        for deadline in [1, 63, 64, 65, 4095, 4096, 300_000, 1 << 30, (1 << 36) - 2] {
            let (fired, waker) = flag();
            let key = wheel.insert(wheel.elapsed() + deadline, 0, held(&waker));
            let deadline = wheel.elapsed() + deadline;
            // The wheel reports the deadline itself, whatever the level, and
            // moves the timer down the levels as it advances to it.
            assert_eq!(wheel.next_expiration(), Some(Expiration::at(deadline)));
            advance(&mut wheel, deadline - 1);
            assert!(!fired.0.load(Ordering::SeqCst));
            advance(&mut wheel, deadline);
            assert!(
                fired.0.load(Ordering::SeqCst),
                "timer at {deadline} never fired"
            );
            assert_eq!(wheel.elapsed(), deadline);
            assert!(wheel.remove(key).is_none());
        }
    }

    #[test]
    fn a_crowded_slot_reports_where_its_timers_move_down() {
        let mut wheel = Wheel::new();
        let (_, waker) = flag();
        // Ticks 4100 to 4164 share the second slot of level 2, which begins
        // at 4096.
        let keys: Vec<_> = (0..=SCAN_LIMIT as u64)
            .map(|i| wheel.insert(4164 - i, 0, held(&waker)))
            .collect();
        assert_eq!(wheel.next_expiration(), Some(Expiration::at(4096)));
        wheel.remove(keys[0]);
        assert_eq!(wheel.next_expiration(), Some(Expiration::at(4100)));
    }

    #[test]
    fn a_crowded_uniform_slot_needs_no_wake_to_move_its_timers_down() {
        let mut wheel = Wheel::new();
        let (_, waker) = flag();
        let due = 4164;
        let keys: Vec<_> = (0..=SCAN_LIMIT)
            .map(|_| wheel.insert(due, 5, held(&waker)))
            .collect();
        assert_eq!(
            wheel.next_expiration(),
            Some(Expiration {
                earliest: due,
                latest: due + 5
            })
        );
        // Reset the tail, not the head that represented the whole slot.
        wheel.retime(keys[0], due - 1).unwrap();
        assert_eq!(wheel.next_expiration(), Some(Expiration::at(4096)));
        assert_eq!(advance(&mut wheel, due - 1), 1);
        assert_eq!(advance(&mut wheel, due), SCAN_LIMIT);
    }

    #[test]
    fn slack_puts_off_a_wake_until_the_earliest_deadline_with_slack() {
        let mut wheel = Wheel::new();
        let (_, waker) = flag();
        let window = |earliest, latest| Some(Expiration { earliest, latest });
        // Level 1's second slot holds ticks 64 to 127, its third 128 to 191.
        wheel.insert(100, 50, held(&waker));
        assert_eq!(wheel.next_expiration(), window(100, 150));
        let same_slot = wheel.insert(120, 0, held(&waker));
        assert_eq!(wheel.next_expiration(), window(100, 120));
        wheel.remove(same_slot);
        let next_slot = wheel.insert(130, 10, held(&waker));
        assert_eq!(wheel.next_expiration(), window(100, 140));
        wheel.remove(next_slot);
        let next_slot = wheel.insert(130, 40, held(&waker));
        assert_eq!(wheel.next_expiration(), window(100, 150));
        wheel.remove(next_slot);
        // Level 2's second slot begins at 4096, past the slack.
        wheel.insert(5000, 0, held(&waker));
        assert_eq!(wheel.next_expiration(), window(100, 150));
        assert_eq!(advance(&mut wheel, 100), 1);
        assert_eq!(wheel.next_expiration(), window(5000, 5000));
        // On level 0, slots are ticks.
        wheel.insert(110, 20, held(&waker));
        assert_eq!(wheel.next_expiration(), window(110, 130));
        wheel.insert(115, 0, held(&waker));
        assert_eq!(wheel.next_expiration(), window(110, 115));
    }

    #[test]
    fn slack_puts_off_a_wake_no_later_than_a_slot_it_does_not_look_through() {
        let mut wheel = Wheel::new();
        let (_, waker) = flag();
        wheel.insert(100, 1000, held(&waker));
        // More timers in the slots that follow than the wheel looks through:
        // the slot of tick 192 is the first it does not.
        for tick in 128..128 + SCAN_LIMIT as u64 + 1 {
            wheel.insert(tick, 1000, held(&waker));
        }
        let next = wheel.next_expiration().unwrap();
        assert_eq!((next.earliest, next.latest), (100, 192));
    }

    #[test]
    fn removed_timers_never_fire() {
        let mut wheel = Wheel::new();
        let (fired, waker) = flag();
        let key = wheel.insert(100, 0, held(&waker));
        assert!(wheel.remove(key).is_some());
        assert_eq!(wheel.next_expiration(), None);
        assert_eq!(advance(&mut wheel, 1000), 0);
        assert!(!fired.0.load(Ordering::SeqCst));
        assert!(wheel.fired(key), "a removed key is no longer in the wheel");
    }

    #[test]
    fn stale_keys_do_not_touch_the_entry_that_reused_the_slot() {
        let mut wheel = Wheel::new();
        let (_, waker) = flag();
        let first = wheel.insert(10, 0, held(&waker));
        wheel.remove(first);
        let second = wheel.insert(20, 0, held(&waker));
        assert_eq!(first.index, second.index);
        assert!(wheel.remove(first).is_none());
        assert!(wheel.task_waker(first).is_none());
        assert!(!wheel.fired(second));
    }

    #[test]
    fn deadlines_beyond_reach_fire_at_the_edge() {
        let mut wheel = Wheel::new();
        let (_, waker) = flag();
        let key = wheel.insert(u64::MAX, 0, held(&waker));
        advance(&mut wheel, MAX_DISTANCE - 2);
        assert!(!wheel.fired(key));
        advance(&mut wheel, MAX_DISTANCE - 1);
        assert!(wheel.fired(key));
    }

    /// A small deterministic pseudo-random number generator.
    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, bound: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % bound
        }
    }

    /// Random inserts, removals and advances, checked against a list of
    /// timers: each fires when time reaches its deadline, and not before,
    /// and the wake for the next is never put off past any timer's slack.
    #[test]
    fn matches_a_simple_model() {
        let mut rng = Lcg(0x9e37_79b9_7f4a_7c15);
        let mut wheel = Wheel::new();
        let mut live: Vec<(Key, u64, u32, Arc<Flag>)> = Vec::new();
        let steps = if cfg!(miri) { 256 } else { 20_000 };
        for _ in 0..steps {
            match rng.below(10) {
                0..=4 => {
                    // Distances across every level, and past the wheel's reach;
                    // half the timers with a slack, across slots of level 1.
                    let digits = rng.below(7) as u32;
                    let distance = 1 + rng.below(1 << (6 * digits).min(40));
                    let deadline = wheel.elapsed() + distance;
                    let slack = rng.below(2) as u32 * rng.below(1 << 12) as u32;
                    let (fired, waker) = flag();
                    let key = wheel.insert(deadline, slack, held(&waker));
                    let due = deadline.min(wheel.elapsed() + MAX_DISTANCE - 1);
                    live.push((key, due, slack, fired));
                }
                5 | 6 if !live.is_empty() => {
                    let (key, due, _, fired) =
                        live.swap_remove(rng.below(live.len() as u64) as usize);
                    let was_fired = wheel.fired(key);
                    assert_eq!(was_fired, due <= wheel.elapsed());
                    assert_eq!(wheel.remove(key).is_none(), was_fired);
                    assert_eq!(fired.0.load(Ordering::SeqCst), was_fired);
                }
                _ => {
                    let next = wheel.next_expiration();
                    let now = match rng.below(4) {
                        0 => wheel.elapsed() + rng.below(100),
                        1 => next.map_or(wheel.elapsed(), |next| next.earliest),
                        2 => next.map_or(wheel.elapsed(), |next| next.latest),
                        _ => wheel.elapsed() + rng.below(1 << 30),
                    };
                    if let Some(next) = next {
                        assert!(next.earliest > wheel.elapsed());
                        assert!(next.latest >= next.earliest);
                        let pending: Vec<_> = live
                            .iter()
                            .filter(|(key, ..)| !wheel.fired(*key))
                            .map(|&(_, due, slack, _)| (due, due + u64::from(slack)))
                            .collect();
                        let earliest = pending.iter().map(|&(due, _)| due).min();
                        let latest = pending.iter().map(|&(_, latest)| latest).min();
                        assert!(earliest.is_some_and(|earliest| next.earliest <= earliest));
                        assert!(latest.is_some_and(|latest| next.latest <= latest));
                        // No slot can be crowded with this few timers, nor
                        // can the slots after the first hold more than the
                        // wheel looks through.
                        if pending.len() <= SCAN_LIMIT {
                            assert_eq!(Some(next.earliest), earliest);
                            assert_eq!(Some(next.latest), latest);
                        }
                    }
                    advance(&mut wheel, now);
                    for (key, due, _, fired) in &live {
                        let expected = *due <= now;
                        assert_eq!(wheel.fired(*key), expected, "timer due at {due}, now {now}");
                        assert_eq!(fired.0.load(Ordering::SeqCst), expected);
                    }
                }
            }
        }
    }
}
