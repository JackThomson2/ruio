//! Integration tests for the WASI Preview 1 (`poll_oneoff`) runtime and I/O
//! facade (`ruio-wasip1`).
#![cfg(ruio_wasip1)]

use std::time::Duration;

use ruio::buf::BufPool;
use ruio::fs::{self, File};
use ruio::io::AsyncWrite;

#[ruio::test]
async fn tasks_timers_and_channels_run_on_wasip1() {
    let (tx, mut rx) = ruio::sync::mpsc::channel(4);
    let task = ruio::spawn(async move {
        ruio::time::sleep(Duration::from_millis(15)).await;
        tx.send(42u32).await.unwrap();
    });
    assert_eq!(rx.recv().await, Some(42));
    task.await.unwrap();
}

#[test]
fn single_core_cores_run_works_on_wasip1() {
    let cores = ruio::Cores::all().unwrap();
    assert_eq!(cores.count(), 1);
    let out = cores
        .run(|core| async move {
            assert_eq!(ruio::core(), Some(core));
            assert_eq!(ruio::core_count(), 1);
            let task = ruio::spawn_on(0, async { 99u32 });
            task.await.unwrap()
        })
        .unwrap();
    assert_eq!(out, vec![99]);
}

#[ruio::test(cores = "all")]
async fn macro_cores_all_works_on_wasip1() {
    assert_eq!(ruio::core_count(), 1);
    let val = ruio::spawn_on(0, async { 7u32 }).await.unwrap();
    assert_eq!(val, 7);
}

#[ruio::test]
async fn file_io_and_copy_work_in_preopened_dir() {
    let dir = "/tmp";
    if fs::metadata(dir).await.is_err() {
        // Test runner did not preopen `/tmp`; skip filesystem checks.
        return;
    }
    let src_path = "/tmp/ruio_wasip1_test_src.bin";
    let dst_path = "/tmp/ruio_wasip1_test_dst.bin";
    let _ = fs::remove_file(src_path).await;
    let _ = fs::remove_file(dst_path).await;

    let file = File::create(src_path).await.unwrap();
    let (res, _) = file.write_all(b"hello from wasip1!".to_vec()).await;
    res.unwrap();
    let (res, _) = file.write_at(b"WASIP1".to_vec(), 11).await;
    assert_eq!(res.unwrap(), 6);
    file.sync_data().await.unwrap();
    drop(file);

    let reader = File::open(src_path).await.unwrap();
    let (res, buf) = reader.read_at(Vec::with_capacity(6), 11).await;
    assert_eq!(res.unwrap(), 6);
    assert_eq!(&buf, b"WASIP1");

    let writer = File::create(dst_path).await.unwrap();
    let copied = ruio::io::copy(&reader, &writer).await.unwrap();
    assert_eq!(copied, 18);
    drop(reader);
    drop(writer);

    let data = fs::read(dst_path).await.unwrap();
    assert_eq!(data, b"hello from WASIP1!");

    let pool = BufPool::new(4, 128).unwrap();
    assert_eq!(pool.count(), 4);
    assert_eq!(pool.buffer_size(), 128);

    fs::remove_file(src_path).await.unwrap();
    fs::remove_file(dst_path).await.unwrap();
}
