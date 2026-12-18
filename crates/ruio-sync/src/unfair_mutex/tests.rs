use std::cell::Cell;
use std::sync::Barrier;
use std::thread;

use super::UnfairMutex;
use crate::test_rt::repetitions;

#[test]
fn panic_unlocks_without_poisoning() {
    static LOCK: UnfairMutex<u32> = UnfairMutex::new(0);

    let thread = thread::spawn(|| {
        let mut guard = LOCK.lock();
        *guard = 42;
        assert!(LOCK.try_lock().is_err());
        panic!("leave a partial update");
    });
    assert!(thread.join().is_err());
    assert_eq!(*LOCK.try_lock().unwrap(), 42);
}

// Nothing in the lock counts its sleepers. The kernel knows which threads
// are asleep, and tells through /proc. Where there is no /proc, Loom alone
// checks this.
#[cfg(all(any(target_os = "linux", target_os = "android"), not(miri)))]
#[test]
fn one_release_drains_sleepers() {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::OnceLock;

    /// Whether the kernel reports the thread with this `/proc` directory
    /// asleep.
    fn asleep(task: &Path) -> bool {
        // "pid (name) state ...", where the name may hold a parenthesis too.
        fs::read_to_string(task.join("stat")).is_ok_and(|stat| {
            stat.rsplit_once(") ")
                .is_some_and(|(_, rest)| rest.starts_with('S'))
        })
    }

    let lock = &UnfairMutex::new(0);
    let tasks: [OnceLock<PathBuf>; 3] = Default::default();
    thread::scope(|s| {
        let mut owner = lock.lock();
        for task in &tasks {
            s.spawn(move || {
                let own = fs::read_link("/proc/thread-self").unwrap();
                task.set(Path::new("/proc").join(own)).unwrap();
                *lock.lock() += 1;
            });
        }
        // Wait for real sleeps, not a delay that guesses whether the
        // contenders have got past their spin phase. Once it has named
        // itself, a contender has nowhere to sleep but inside `lock`.
        while !tasks
            .iter()
            .all(|task| task.get().is_some_and(|task| asleep(task)))
        {
            thread::yield_now();
        }
        *owner = 1;
    });
    assert_eq!(*lock.lock(), 4);
}

#[test]
fn contending_threads_update_non_sync_data() {
    let count = UnfairMutex::new(Cell::new(0));
    let threads = repetitions(8, 3);
    let updates = repetitions(20_000, 10);
    let start = Barrier::new(threads);
    thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                start.wait();
                for _ in 0..updates {
                    let value = count.lock();
                    value.set(value.get() + 1);
                }
            });
        }
    });
    assert_eq!(count.into_inner().get(), threads * updates);
}
