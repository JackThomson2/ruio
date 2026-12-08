//! Logical CPU selection does not depend on Mach supporting affinity sets.
#![cfg(target_os = "macos")]

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

use ruio_executor::{Cores, core, spawn_on};

fn selections() -> io::Result<[usize; 3]> {
    let all = Cores::all()?;
    let last = all.cpu_list()[all.count() - 1];
    Ok([last, 0, last])
}

#[test]
fn hinted_workers_still_run_tasks_by_runtime_index() -> io::Result<()> {
    let cpus = selections()?;
    let seen = Cores::cpus(cpus)
        .affinity_hints(true)
        .run(|me| async move {
            let next = (me.index() + 1) % cpus.len();
            spawn_on(next, async { core().unwrap() }).await.unwrap()
        })?;
    for (i, worker) in seen.into_iter().enumerate() {
        let next = (i + 1) % cpus.len();
        assert_eq!((worker.index(), worker.cpu()), (next, cpus[next]));
    }
    Ok(())
}

#[test]
fn hints_do_not_turn_an_invalid_selection_into_a_valid_run() {
    let started = AtomicBool::new(false);
    let err = Cores::cpus([0, usize::MAX])
        .affinity_hints(true)
        .run(|_| async {
            started.store(true, Ordering::Relaxed);
        })
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert!(!started.load(Ordering::Relaxed));
}
