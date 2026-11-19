//! Descriptor readiness and executor timers on the macOS engine.
#![cfg(ruio_kqueue)]

use std::io::{Read, Write};
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use ruio_executor::{Runtime, spawn, time::sleep};
use ruio_kqueue::Handle;

#[test]
fn timer_driven_write_wakes_readable_socket() {
    // Bound the test independently of the engine and timer under test.
    let (done, finished) = mpsc::channel();
    let worker = thread::spawn(move || {
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            let (mut reader, mut writer) = UnixStream::pair().unwrap();
            reader.set_nonblocking(true).unwrap();
            writer.set_nonblocking(true).unwrap();
            let reg = Handle::current().unwrap().register(reader.as_fd()).unwrap();
            let task = spawn(async move {
                sleep(Duration::from_millis(10)).await;
                writer.write_all(b"x").unwrap();
            });
            reg.readable().await.unwrap();
            let mut byte = [0];
            reader.read_exact(&mut byte).unwrap();
            assert_eq!(&byte, b"x");
            task.await.unwrap();
        });
        assert!(Handle::current().is_none());
        drop(runtime);
        done.send(()).unwrap();
    });
    finished.recv_timeout(Duration::from_secs(5)).unwrap();
    worker.join().unwrap();
}
