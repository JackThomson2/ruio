use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Wake, Waker};

use loom::{future::block_on, thread};

use super::prepare;
use crate::qos::Qos;

fn race_poll(replace: bool) {
    loom::model(move || {
        let (job, mut handle) = prepare(|| 42, Qos::Default.class());
        if replace {
            // A wake of the old task cannot make block_on poll again.
            let mut cx = Context::from_waker(Waker::noop());
            assert!(Pin::new(&mut handle).poll(&mut cx).is_pending());
        }
        let worker = thread::spawn(move || job.job.run());
        // Join only after receiving the output: it is the completion word
        // that must publish the result. A lost wake deadlocks the model.
        assert_eq!(block_on(handle).unwrap(), 42);
        worker.join().unwrap();
    });
}

#[test]
fn complete_during_first_poll() {
    race_poll(false);
}

#[test]
fn complete_during_waker_replacement() {
    race_poll(true);
}

#[test]
fn complete_during_handle_drop() {
    struct Witness;
    impl Wake for Witness {
        fn wake(self: Arc<Self>) {
            // Drop can run while the worker is borrowing the waker slot.
            thread::yield_now();
        }
    }

    loom::model(|| {
        let witness = Arc::new(Witness);
        let output = witness.clone();
        let (job, mut handle) = prepare(move || output, Qos::Default.class());
        let waker = Waker::from(witness.clone());
        assert!(
            Pin::new(&mut handle)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);

        let worker = thread::spawn(move || job.job.run());
        drop(handle);
        worker.join().unwrap();
        assert_eq!(Arc::strong_count(&witness), 1, "output or waker leaked");
    });
}
