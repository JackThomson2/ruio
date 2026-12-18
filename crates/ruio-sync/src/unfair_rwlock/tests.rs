use std::sync::Barrier;
use std::thread;

use super::UnfairRwLock;
use crate::test_rt::repetitions;

#[test]
fn panic_unlocks_without_poisoning() {
    static LOCK: UnfairRwLock<u32> = UnfairRwLock::new(0);

    let thread = thread::spawn(|| {
        let mut guard = LOCK.write();
        *guard = 42;
        assert!(LOCK.try_read().is_err());
        panic!("leave a partial update");
    });
    assert!(thread.join().is_err());
    assert_eq!(*LOCK.try_read().unwrap(), 42);
    assert_eq!(*LOCK.try_write().unwrap(), 42);
}

// Nothing in the lock counts its sleepers. The kernel knows which threads
// are asleep, and tells through /proc. Where there is no /proc, Loom alone
// checks these.
#[cfg(all(any(target_os = "linux", target_os = "android"), not(miri)))]
mod sleeping {
    use std::thread;

    use super::UnfairRwLock;
    use crate::test_rt::sleepers::Sleepers;

    #[test]
    fn one_release_drains_writers_and_then_readers() {
        const WRITERS: usize = 2;
        const READERS: usize = 2;

        let lock = &UnfairRwLock::new(0);
        let sleepers = &Sleepers::new(WRITERS + READERS);
        thread::scope(|s| {
            let mut owner = lock.write();
            for _ in 0..WRITERS {
                s.spawn(move || {
                    sleepers.enter();
                    *lock.write() += 1;
                });
            }
            for _ in 0..READERS {
                s.spawn(move || {
                    sleepers.enter();
                    assert!(*lock.read() >= 1);
                });
            }
            // Wait for real sleeps, not a delay that guesses whether the
            // contenders have got past their spin phase.
            sleepers.wait();
            *owner = 1;
        });
        assert_eq!(*lock.read(), 1 + WRITERS);
    }

    #[test]
    fn last_reader_out_wakes_a_sleeping_writer() {
        let lock = &UnfairRwLock::new(0);
        let sleepers = &Sleepers::new(1);
        thread::scope(|s| {
            let first = lock.read();
            let second = lock.read();
            s.spawn(move || {
                sleepers.enter();
                *lock.write() += 1;
            });
            sleepers.wait();
            // The writer goes first: no reader joins us past it.
            assert!(lock.try_read().is_err());
            drop(first);
            drop(second);
        });
        assert_eq!(*lock.read(), 1);
    }
}

#[test]
fn readers_never_see_half_a_write() {
    // Two halves that only a writer changes, and never one without the
    // other.
    let halves = UnfairRwLock::new((0_usize, 0_usize));
    let threads = repetitions(8, 3);
    let rounds = repetitions(20_000, 12);
    // Each thread writes on one round in four, and they take turns.
    let writes = |id: usize, round: usize| (id + round).is_multiple_of(4);
    let start = Barrier::new(threads);
    thread::scope(|s| {
        for id in 0..threads {
            let (halves, start) = (&halves, &start);
            s.spawn(move || {
                start.wait();
                for round in 0..rounds {
                    if writes(id, round) {
                        let mut halves = halves.write();
                        halves.0 += 1;
                        halves.1 += 1;
                    } else {
                        let halves = halves.read();
                        assert_eq!(halves.0, halves.1);
                    }
                }
            });
        }
    });
    let written = (0..threads)
        .flat_map(|id| (0..rounds).filter(move |&round| writes(id, round)))
        .count();
    assert_eq!(halves.into_inner(), (written, written));
}
