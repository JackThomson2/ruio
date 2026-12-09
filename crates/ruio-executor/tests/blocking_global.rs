//! The process's blocking pool, built by the program before its first use:
//! a binary of its own, so that no other test uses the pool first.

use std::io::ErrorKind;
use std::thread;
use std::time::Duration;

use ruio_executor::blocking::{self, Pool};
use ruio_executor::{Runtime, spawn_blocking};

#[test]
fn a_program_builds_the_shared_pool_before_its_first_use() {
    Pool::builder().threads(2).build_global().unwrap();
    let again = Pool::builder().build_global().unwrap_err();
    assert_eq!(again.kind(), ErrorKind::AlreadyExists, "{again}");
    // Four jobs at once take no more threads than the pool built allows.
    Runtime::new().unwrap().block_on(async {
        let jobs: Vec<_> = (0..4)
            .map(|_| spawn_blocking(|| thread::sleep(Duration::from_millis(20))))
            .collect();
        for job in jobs {
            job.await.unwrap();
        }
    });
    assert_eq!(blocking::global().threads(), 2);
}
