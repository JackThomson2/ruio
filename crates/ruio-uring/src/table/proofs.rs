//! Bounded CQE traces for the operation table, with no registered wakers.

use std::cell::Cell;

use ruio_sys::IORING_CQE_F_MORE;

use super::{Completion, Outcome, Table};

const DONE: Completion = Completion::new(0, 0);
const MORE: Completion = Completion::new(1, IORING_CQE_F_MORE);

struct Payload<'a>(&'a Cell<u32>);

impl Drop for Payload<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[kani::proof]
#[kani::unwind(3)]
fn one_shot_ownership_across_reuse() {
    let drops = Cell::new(0);
    let mut table = Table::with_capacity(2);
    let first = table.insert(None);
    let second = table.insert(None);
    assert_ne!(first as u32, second as u32);

    let (waiting, orphan) = if kani::any() {
        (first, second)
    } else {
        (second, first)
    };
    assert!(table.orphan(orphan, Payload(&drops)).is_none());
    assert_eq!(table.in_flight(), 2);
    assert_eq!(drops.get(), 0);
    assert!(matches!(table.complete(waiting, DONE), Outcome::Wake(None)));
    assert_eq!(table.in_flight(), 1);

    // Reuse the collected slot while the kernel still owns the orphan.
    assert_eq!(table.take_completed(waiting), Some(DONE));
    let replacement = table.insert(None);
    assert_eq!(waiting as u32, replacement as u32);
    assert_ne!(waiting, replacement);
    assert!(matches!(table.complete(waiting, DONE), Outcome::Ignore));
    assert_eq!(table.in_flight(), 2);

    let Outcome::Release(payload) = table.complete(orphan, DONE) else {
        panic!("the terminal completion must return the orphan");
    };
    assert!(matches!(table.complete(orphan, DONE), Outcome::Ignore));
    assert_eq!(table.in_flight(), 1);
    assert_eq!(drops.get(), 0);
    drop(payload);
    assert!(matches!(
        table.complete(replacement, DONE),
        Outcome::Wake(None)
    ));
    assert_eq!(table.take_completed(replacement), Some(DONE));
    assert_eq!(table.in_flight(), 0);
    drop(table);
    assert_eq!(drops.get(), 1);
}

#[kani::proof]
#[kani::unwind(3)]
fn live_stream_keeps_its_slot_until_last_is_collected() {
    let mut table = Table::<()>::with_capacity(1);
    let stream = table.insert_stream(None);
    if kani::any() {
        assert!(matches!(table.complete(stream, MORE), Outcome::Wake(None)));
        assert_eq!(table.take_stream(stream), Some(MORE));
    }
    assert_eq!(table.in_flight(), 1);
    assert!(matches!(table.complete(stream, DONE), Outcome::Wake(None)));
    assert_eq!(table.in_flight(), 0);
    assert_eq!(table.take_stream(stream), Some(DONE));
    assert!(matches!(table.complete(stream, DONE), Outcome::Ignore));
}
