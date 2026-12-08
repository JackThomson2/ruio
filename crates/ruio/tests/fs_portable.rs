//! File operations that can move between threads and runtimes.

#![cfg(any(ruio_uring, ruio_iocp, ruio_kqueue))]

mod support;

use std::future::Future;
use std::future::poll_fn;
use std::io::SeekFrom;
use std::io::{self, ErrorKind};
use std::mem::MaybeUninit;
#[cfg(ruio_uring)]
use std::os::fd::AsFd;
use std::path::PathBuf;
use std::pin::Pin;
#[cfg(ruio_uring)]
use std::task::Poll;
use std::time::{Duration, Instant};

use ruio::fs::OpenOptions;
use ruio::fs::portable::File;
use ruio::io::{AsyncRead, AsyncWrite};

use support::{PATIENCE, within};

/// A directory of the test's own, removed when dropped.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("ruio-fs-portable-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|index| (index % 251) as u8).collect()
}

fn assert_send<T: Send>(_: &T) {}

fn assert_send_sync<T: Send + Sync>() {}

/// Writes through a borrowed file in a boxed future that must be `Send`, as
/// `async_trait` makes one: a `&'static str` and a `Vec<u8>`.
fn write_boxed(file: &File) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
    Box::pin(async move {
        file.write_all_at("static ", 0).await.0?;
        file.write_all_at(b"vector".to_vec(), 7).await.0?;
        Ok(())
    })
}

/// Holds the file itself across the awaits of a boxed future that must be
/// `Send`.
fn hold_boxed(file: File) -> Pin<Box<dyn Future<Output = io::Result<Vec<u8>>> + Send>> {
    Box::pin(async move {
        file.write_all_at("held", 13).await.0?;
        file.sync_data().await?;
        let (read, data) = file.read_exact_at(Vec::with_capacity(17), 0).await;
        read?;
        file.close().await?;
        Ok(data)
    })
}

#[test]
fn the_file_and_its_futures_are_send() {
    assert_send_sync::<File>();
    fn futures(file: &File) {
        assert_send(&file.read_at(Vec::with_capacity(8), 0));
        assert_send(&file.write_at("data", 0));
        assert_send(&file.read_exact_at(Vec::with_capacity(8), 0));
        assert_send(&file.write_all_at("data", 0));
        assert_send(&file.write_all_at(b"data".to_vec(), 0));
        assert_send(&file.read(Vec::with_capacity(8)));
        assert_send(&file.write("data"));
        assert_send(&file.sync_all());
        assert_send(&file.set_len(0));
        assert_send(&file.metadata());
    }
    let _ = futures;
    assert_send(&File::open("anywhere"));
    assert_send(&OpenOptions::new().read(true).open_portable("anywhere"));
}

#[ruio::test]
async fn boxed_send_futures_write_and_read_the_file() -> io::Result<()> {
    let scratch = Scratch::new("boxed");
    let path = scratch.path("file");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open_portable(&path)
        .await?;
    within(write_boxed(&file)).await?;
    let data = within(hold_boxed(file)).await?;
    assert_eq!(data, b"static vectorheld");
    Ok(())
}

#[ruio::test]
async fn files_are_written_and_read_back_at_offsets() -> io::Result<()> {
    let scratch = Scratch::new("rw");
    let path = scratch.path("file");
    let file = File::create(&path).await?;
    let data = pattern(100_000);
    within(file.write_all_at(data.clone(), 0)).await.0?;
    within(file.write_all_at(b"tail".to_vec(), 100_000))
        .await
        .0?;
    let (written, _) = within(file.write_at("!", 100_004)).await;
    assert_eq!(written?, 1);
    within(file.close()).await?;

    let file = File::open(&path).await?;
    let (read, back) = within(file.read_exact_at(Vec::with_capacity(100_005), 0)).await;
    read?;
    assert_eq!(&back[..100_000], &data[..]);
    assert_eq!(&back[100_000..], b"tail!");
    let (read, part) = within(file.read_at(Vec::with_capacity(4), 100_000)).await;
    assert_eq!(read?, 4);
    assert_eq!(part, b"tail");
    assert_eq!(std::fs::read(&path)?.len(), 100_005);
    Ok(())
}

#[ruio::test]
async fn reads_and_writes_at_the_position_advance_it() -> io::Result<()> {
    let scratch = Scratch::new("position");
    let path = scratch.path("file");
    let file = File::create(&path).await?;
    let (written, _) = within(file.write("one ")).await;
    assert_eq!(written?, 4);
    within(AsyncWrite::write_all(&file, b"two".to_vec()))
        .await
        .0?;
    within(file.close()).await?;
    assert_eq!(std::fs::read(&path)?, b"one two");

    let file = File::open(&path).await?;
    let (read, first) = within(file.read(Vec::with_capacity(4))).await;
    assert_eq!(read?, 4);
    assert_eq!(first, b"one ");
    let (read, rest) = within(AsyncRead::read_to_end(&file, Vec::new())).await;
    assert_eq!(read?, 3);
    assert_eq!(rest, b"two");
    let (read, _) = within(file.read(Vec::with_capacity(4))).await;
    assert_eq!(read?, 0);
    Ok(())
}

/// An explicit offset leaves the cursor alone; a successful timed cursor
/// operation advances it, and a failed one does not.
#[cfg(any(ruio_uring, ruio_iocp))]
#[ruio::test]
async fn timed_file_transfers_preserve_the_cursor_and_buffer() -> io::Result<()> {
    let scratch = Scratch::new("timed-position");
    let path = scratch.path("file");
    std::fs::write(&path, b"abc")?;
    let file = File::from_std(
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)?,
    );
    let ample = Duration::from_secs(30);
    let (written, _) = file.write("X").timeout(ample).await;
    assert_eq!(written?, 1);
    let (written, _) = file.write_at("Z", 2).timeout(ample).await;
    assert_eq!(written?, 1);
    let (read, buf) = file.read_at(Vec::with_capacity(1), 2).timeout(ample).await;
    assert_eq!(read?, 1);
    assert_eq!(buf, b"Z");
    let (read, buf) = file.read(buf).timeout(ample).await;
    assert_eq!(read?, 1);
    assert_eq!(buf, b"b");
    drop(file);

    let file = File::from_std(std::fs::File::open(&path)?);
    let (written, buf) = file.write(buf).timeout(ample).await;
    assert_ne!(written.unwrap_err().kind(), ErrorKind::TimedOut);
    assert_eq!(buf, b"b");
    let (read, buf) = file.read(buf).timeout(ample).await;
    assert_eq!(read?, 1);
    assert_eq!(buf, b"X");
    Ok(())
}

/// A pending portable read must wake through its port when cancelled.
/// There is no task writing to the pipe or periodically polling the read.
#[cfg(ruio_iocp)]
#[ruio::test]
async fn a_pending_file_deadline_wakes_its_reader() -> io::Result<()> {
    use ruio_iocp::pipe::NamedPipe;
    use std::os::windows::fs::OpenOptionsExt;

    let name = format!(r"\\.\pipe\ruio-fs-portable-deadline-{}", std::process::id());
    let peer = NamedPipe::create(&name)?;
    const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;
    let file = File::from_std(
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(FILE_FLAG_OVERLAPPED)
            .open(&name)?,
    );
    let buf = Vec::with_capacity(8);
    let allocation = buf.as_ptr() as usize;
    let timeout = Duration::from_millis(50);
    let task = ruio::spawn(async move {
        let (result, buf) = file.read(buf).timeout(timeout).await;
        (result, buf, file)
    });
    // Bound the join, not the read. Only the operation can wake its task.
    let (result, buf, file) = within(task).await.unwrap();
    assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
    assert_eq!(buf.as_ptr() as usize, allocation);
    assert!(buf.is_empty());
    peer.write("ping").await.0?;
    let (read, buf) = within(file.read(buf)).await;
    assert_eq!(read?, 4);
    assert_eq!(buf, b"ping");
    Ok(())
}

#[ruio::test]
async fn read_exact_at_past_the_end_is_unexpected_eof() -> io::Result<()> {
    let scratch = Scratch::new("eof");
    let path = scratch.path("file");
    std::fs::write(&path, b"short")?;
    let file = File::open(&path).await?;
    let (read, buf) = within(file.read_exact_at(Vec::with_capacity(8), 2)).await;
    assert_eq!(read.unwrap_err().kind(), ErrorKind::UnexpectedEof);
    assert_eq!(buf, b"ort");
    let (read, buf) = within(file.read_exact_at(Vec::with_capacity(8), 100)).await;
    assert_eq!(read.unwrap_err().kind(), ErrorKind::UnexpectedEof);
    assert!(buf.is_empty());
    Ok(())
}

#[ruio::test]
async fn set_len_shows_in_the_metadata_and_syncs_succeed() -> io::Result<()> {
    let scratch = Scratch::new("len");
    let path = scratch.path("file");
    let file = File::create(&path).await?;
    within(file.write_all_at(pattern(1000), 0)).await.0?;
    within(file.sync_all()).await?;
    within(file.sync_data()).await?;
    let metadata = within(file.metadata()).await?;
    assert!(metadata.is_file());
    assert_eq!(metadata.len(), 1000);
    within(file.set_len(10)).await?;
    assert_eq!(within(file.metadata()).await?.len(), 10);
    within(file.set_len(4096)).await?;
    assert_eq!(within(file.metadata()).await?.len(), 4096);
    within(file.close()).await?;
    assert_eq!(std::fs::metadata(&path)?.len(), 4096);
    Ok(())
}

#[cfg(any(ruio_uring, ruio_iocp))]
#[ruio::test]
async fn files_convert_to_and_from_the_standard_library() -> io::Result<()> {
    let scratch = Scratch::new("std");
    let path = scratch.path("file");
    std::fs::write(&path, b"from std")?;
    let file = File::from_std(std::fs::File::open(&path)?);
    let (read, data) = within(file.read_exact_at(Vec::with_capacity(8), 0)).await;
    read?;
    assert_eq!(data, b"from std");
    assert!(format!("{file:?}").starts_with("File"));
    let std = file.into_std();
    assert_eq!(std.metadata()?.len(), 8);
    Ok(())
}

/// Import an append-only handle off-runtime, with its cursor inside the
/// file. Positioned writes leave that cursor alone; sequential writes
/// leave it at the end. Export after flushing a buffered append.
#[cfg(any(ruio_uring, ruio_iocp))]
#[test]
fn an_imported_append_file_keeps_its_cursor_through_export() -> io::Result<()> {
    use std::io::Seek as _;

    let scratch = Scratch::new("std-append");
    let path = scratch.path("file");
    std::fs::write(&path, b"prefix")?;
    let mut original = std::fs::OpenOptions::new()
        .read(true)
        .append(true)
        .open(&path)?;
    original.seek(SeekFrom::Start(2))?;
    let mut file = File::from_std(original);

    ruio::Runtime::new()?.block_on(async {
        assert_eq!(within(file.write_at("!", 0)).await.0?, 1);
        let (read, byte) = within(file.read(Vec::with_capacity(1))).await;
        assert_eq!(read?, 1);
        assert_eq!(byte, b"e");

        assert_eq!(within(file.write("A")).await.0?, 1);
        let (read, _) = within(file.read(byte)).await;
        assert_eq!(read?, 0, "a sequential append leaves the reader at EOF");

        within(seek(&mut file, SeekFrom::Start(1))).await?;
        within(poll_write_all(&mut file, b"BC")).await?;
        let at = file.into_std().stream_position()?;
        assert_eq!(std::fs::read(&path)?, b"prefix!ABC");
        assert_eq!(at, 10);
        Ok(())
    })
}

/// Writes to a file opened to append go to its end, at an offset too, and
/// leave the position there, where a read at it then finds nothing.
#[cfg(any(ruio_uring, ruio_iocp))]
#[ruio::test]
async fn writes_to_a_file_opened_to_append_go_to_its_end() -> io::Result<()> {
    let scratch = Scratch::new("append");
    let path = scratch.path("file");
    std::fs::write(&path, b"hello")?;
    let mut file = OpenOptions::new()
        .read(true)
        .append(true)
        .open_portable(&path)
        .await?;
    let (written, _) = within(file.write(" world")).await;
    assert_eq!(written?, 6);
    let (written, _) = within(file.write_at("!", 0)).await;
    assert_eq!(written?, 1);
    assert_eq!(std::fs::read(&path)?, b"hello world!");
    within(poll_write_all(&mut file, b"?")).await?;
    assert_eq!(std::fs::read(&path)?, b"hello world!?");
    assert_eq!(within(poll_fn(|cx| file.poll_seek(cx))).await?, 13);
    let (read, _) = within(file.read(Vec::with_capacity(4))).await;
    assert_eq!(read?, 0);
    Ok(())
}

#[cfg(ruio_uring)]
#[ruio::test]
async fn open_portable_refuses_what_a_plain_descriptor_cannot_honour() -> io::Result<()> {
    let scratch = Scratch::new("refused");
    let path = scratch.path("file");
    std::fs::write(&path, b"")?;
    let err = OpenOptions::new()
        .read(true)
        .direct_descriptor(true)
        .open_portable(&path)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    let err = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .polled(true)
        .open_portable(&path)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    let err = OpenOptions::new().open_portable(&path).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    let err = File::open(scratch.path("missing")).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);
    Ok(())
}

/// Opening reports what the system finds: options that open the file
/// neither to read nor to write, and a file that is not there.
#[cfg(any(ruio_iocp, ruio_kqueue))]
#[ruio::test]
async fn open_portable_reports_what_opening_finds() -> io::Result<()> {
    let scratch = Scratch::new("refused");
    let path = scratch.path("file");
    std::fs::write(&path, b"")?;
    let err = OpenOptions::new().open_portable(&path).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    let err = File::open(scratch.path("missing")).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);
    Ok(())
}

/// A file opens on the blocking pool, with no runtime needed for it, and is
/// read where one runs.
#[cfg(any(ruio_iocp, ruio_kqueue))]
#[test]
fn a_file_opened_where_no_runtime_runs_is_read_in_one() -> io::Result<()> {
    let scratch = Scratch::new("no-runtime");
    let path = scratch.path("file");
    std::fs::write(&path, b"opened outside")?;
    let file = futures_executor::block_on(File::open(&path))?;
    ruio::Runtime::new()?.block_on(async move {
        let (read, data) = within(file.read_exact_at(Vec::with_capacity(14), 0)).await;
        read?;
        assert_eq!(data, b"opened outside");
        Ok(())
    })
}

#[cfg(ruio_kqueue)]
#[test]
fn an_unlinked_file_keeps_its_position_across_threads_without_a_runtime() -> io::Result<()> {
    use std::io::{Seek as _, SeekFrom};
    use std::os::fd::AsRawFd as _;

    let scratch = Scratch::new("unlinked");
    let path = scratch.path("file");
    std::fs::write(&path, b"abcdef")?;
    let mut std = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)?;
    std.seek(SeekFrom::Start(2))?;
    let fd = std.as_raw_fd();
    let file = File::from_std(std);
    std::fs::remove_file(path)?;
    std::thread::spawn(move || {
        futures_executor::block_on(async move {
            assert_eq!(file.as_raw_fd(), fd);
            file.write_all_at("XY", 4).await.0?;
            let (read, data) = file.read_exact_at(Vec::with_capacity(2), 4).await;
            read?;
            assert_eq!(data, b"XY");
            let (read, data) = file.read(Vec::with_capacity(1)).await;
            assert_eq!(read?, 1);
            assert_eq!(data, b"c");
            assert_eq!(file.as_std()?.stream_position()?, 3);
            file.close().await
        })
    })
    .join()
    .unwrap()
}

#[test]
fn a_file_written_on_one_core_is_read_on_another() {
    let all = ruio::Cores::all().unwrap();
    let cores = ruio::Cores::cpus(all.cpu_list().iter().copied().cycle().take(2));
    let scratch = Scratch::new("cores");
    let path = scratch.path("file");
    let outputs = cores
        .run(|core| {
            let path = path.clone();
            async move {
                if core.index() != 0 {
                    return None;
                }
                let run = async move {
                    let file = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .create(true)
                        .truncate(true)
                        .open_portable(&path)
                        .await?;
                    within(file.write_all_at(b"from core zero".to_vec(), 0))
                        .await
                        .0?;
                    let task = ruio::spawn_on(1, async move {
                        let (read, data) =
                            within(file.read_exact_at(Vec::with_capacity(14), 0)).await;
                        read?;
                        within(file.write_all_at(", read on one", 14)).await.0?;
                        within(file.close()).await?;
                        io::Result::Ok((data, ruio::core().unwrap().index()))
                    });
                    let (data, core) = within(task).await.map_err(io::Error::other)??;
                    io::Result::Ok((data, core, std::fs::read(&path)?))
                };
                Some(run.await)
            }
        })
        .unwrap();
    let (data, core, whole) = outputs.into_iter().next().flatten().unwrap().unwrap();
    assert_eq!((&data[..], core), (&b"from core zero"[..], 1));
    assert_eq!(whole, b"from core zero, read on one");
}

#[cfg(ruio_uring)]
/// Locks the file the descriptor of `file` is open on, with `flock(2)`,
/// which holds the lock until every descriptor of that open file is closed.
fn lock(file: &File) -> io::Result<()> {
    let dup = std::fs::File::from(file.as_fd().try_clone_to_owned()?);
    dup.try_lock().map_err(io::Error::from)
}

#[cfg(ruio_uring)]
/// Opens the file at `path` and writes `data` to it on a runtime, locked
/// with `flock(2)`, which another open of the file then cannot take.
fn written_and_locked(runtime: &ruio::Runtime, path: &PathBuf, data: &'static str) -> File {
    let file = runtime.block_on(async {
        let file = File::create(path).await?;
        within(file.write_all_at(data, 0)).await.0?;
        within(file.sync_data()).await?;
        io::Result::Ok(file)
    });
    let file = file.unwrap();
    lock(&file).unwrap();
    let other = std::fs::File::open(path).unwrap();
    assert!(other.try_lock().is_err(), "the file holds its lock");
    file
}

#[cfg(ruio_uring)]
#[test]
fn a_file_dropped_off_its_runtime_closes_at_the_rings_next_turn() {
    let scratch = Scratch::new("dropped");
    let path = scratch.path("file");
    let runtime = ruio::Runtime::new().unwrap();
    let file = written_and_locked(&runtime, &path, "complete");
    std::thread::spawn(move || drop(file)).join().unwrap();
    // The close goes to the ring the file's operations ran on, which takes
    // it at its next turn: until then the file is open.
    let other = std::fs::File::open(&path).unwrap();
    assert!(
        other.try_lock().is_err(),
        "the file closed before its ring's turn"
    );
    runtime.block_on(async {
        let deadline = Instant::now() + PATIENCE;
        while other.try_lock().is_err() {
            assert!(Instant::now() < deadline, "the file never closed");
            ruio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    assert_eq!(std::fs::read(&path).unwrap(), b"complete");
}

#[cfg(ruio_uring)]
#[test]
fn a_file_dropped_after_its_runtime_closes_at_once() {
    let scratch = Scratch::new("orphaned");
    let path = scratch.path("file");
    let runtime = ruio::Runtime::new().unwrap();
    let file = written_and_locked(&runtime, &path, "complete too");
    drop(runtime);
    std::thread::spawn(move || drop(file)).join().unwrap();
    let other = std::fs::File::open(&path).unwrap();
    other.try_lock().unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"complete too");
}

/// Writes all of `data` through the file's poll methods, and flushes.
async fn poll_write_all(file: &mut File, data: &[u8]) -> io::Result<()> {
    let mut done = 0;
    while done < data.len() {
        let written = poll_fn(|cx| file.poll_write(cx, &data[done..])).await?;
        assert!(written > 0);
        done += written;
    }
    poll_fn(|cx| file.poll_flush(cx)).await
}

/// Reads everything left through the file's poll methods, `chunk` bytes at
/// a time.
async fn poll_read_to_end(file: &mut File, chunk: usize) -> io::Result<Vec<u8>> {
    let mut data = Vec::new();
    let mut buf = vec![MaybeUninit::uninit(); chunk];
    loop {
        let read = poll_fn(|cx| file.poll_read(cx, &mut buf)).await?;
        if read == 0 {
            return Ok(data);
        }
        // SAFETY: the read initialized the first `read` bytes.
        data.extend(buf[..read].iter().map(|byte| unsafe { byte.assume_init() }));
    }
}

/// Seeks through the file's poll methods.
async fn seek(file: &mut File, pos: SeekFrom) -> io::Result<u64> {
    file.start_seek(pos)?;
    poll_fn(|cx| file.poll_seek(cx)).await
}

/// More than one write of the poll methods takes, written and read back
/// through them, in chunks as a buffered reader asks for them.
#[ruio::test]
async fn the_poll_methods_write_and_read_a_file() -> io::Result<()> {
    let scratch = Scratch::new("poll");
    let path = scratch.path("file");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open_portable(&path)
        .await?;
    let data = pattern(3 << 20);
    within(poll_write_all(&mut file, &data)).await?;
    assert!(std::fs::read(&path)? == data);
    assert_eq!(within(seek(&mut file, SeekFrom::Start(0))).await?, 0);
    assert!(within(poll_read_to_end(&mut file, 7919)).await? == data);
    within(file.close()).await
}

/// A write goes behind: done at once as far as the caller can tell, with
/// the bytes in the file once the flush, which waits for it, says so.
#[ruio::test]
async fn a_write_goes_behind_and_a_flush_waits_for_it() -> io::Result<()> {
    let scratch = Scratch::new("behind");
    let path = scratch.path("file");
    let mut file = File::create(&path).await?;
    let written = poll_fn(|cx| file.poll_write(cx, b"behind")).await?;
    assert_eq!(written, 6);
    #[cfg(ruio_uring)]
    assert_eq!(std::fs::metadata(&path)?.len(), 0, "not yet on its way");
    within(poll_fn(|cx| file.poll_flush(cx))).await?;
    assert_eq!(std::fs::read(&path)?, b"behind");
    Ok(())
}

/// Seeks move where the poll methods read and write, from the start, from
/// where the reader is and from the end; with none asked, the position is
/// where the reader is.
#[ruio::test]
async fn seeks_move_where_the_poll_methods_read_and_write() -> io::Result<()> {
    let scratch = Scratch::new("seek");
    let path = scratch.path("file");
    std::fs::write(&path, b"0123456789")?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open_portable(&path)
        .await?;
    assert_eq!(within(seek(&mut file, SeekFrom::Start(3))).await?, 3);
    let mut two = [MaybeUninit::uninit(); 2];
    assert_eq!(within(poll_fn(|cx| file.poll_read(cx, &mut two))).await?, 2);
    assert_eq!(within(seek(&mut file, SeekFrom::Current(2))).await?, 7);
    assert_eq!(within(poll_read_to_end(&mut file, 16)).await?, b"789");
    assert_eq!(within(seek(&mut file, SeekFrom::End(-4))).await?, 6);
    within(poll_write_all(&mut file, b"XY")).await?;
    assert_eq!(within(poll_fn(|cx| file.poll_seek(cx))).await?, 8);
    assert_eq!(std::fs::read(&path)?, b"012345XY89");
    let err = within(seek(&mut file, SeekFrom::Current(-100)))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    Ok(())
}

/// A read started for more than the caller then takes keeps the rest for
/// the next read; a write after it goes where the reader is, before what
/// the read took ahead.
// io_uring's read stays in flight past its first poll. Windows makes a
// read of a file in the cache at once, which leaves nothing ahead, so the
// portable file's own tests arrange a read ahead there instead.
#[cfg(ruio_uring)]
#[ruio::test]
async fn a_write_after_a_read_ahead_goes_where_the_reader_is() -> io::Result<()> {
    let scratch = Scratch::new("ahead");
    let path = scratch.path("file");
    std::fs::write(&path, b"0123456789")?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open_portable(&path)
        .await?;
    let mut ten = [MaybeUninit::uninit(); 10];
    let pending = poll_fn(|cx| Poll::Ready(file.poll_read(cx, &mut ten).is_pending())).await;
    assert!(pending, "the read is in flight");
    let mut three = [MaybeUninit::uninit(); 3];
    assert_eq!(
        within(poll_fn(|cx| file.poll_read(cx, &mut three))).await?,
        3
    );
    assert_eq!(within(poll_fn(|cx| file.poll_seek(cx))).await?, 3);
    within(poll_write_all(&mut file, b"ab")).await?;
    assert_eq!(std::fs::read(&path)?, b"012ab56789");
    assert_eq!(within(poll_read_to_end(&mut file, 4)).await?, b"56789");
    Ok(())
}

/// A file dropped with a write in flight lets it finish, and closes after
/// it; one closed waits for it.
#[ruio::test]
async fn a_write_in_flight_finishes_as_the_file_is_dropped_or_closed() -> io::Result<()> {
    let scratch = Scratch::new("dropped-write");
    let path = scratch.path("dropped");
    let mut file = File::create(&path).await?;
    assert_eq!(poll_fn(|cx| file.poll_write(cx, b"finished")).await?, 8);
    drop(file);
    let deadline = Instant::now() + PATIENCE;
    while std::fs::read(&path)? != b"finished" {
        assert!(Instant::now() < deadline, "the write never finished");
        ruio::time::sleep(Duration::from_millis(1)).await;
    }
    let path = scratch.path("closed");
    let mut file = File::create(&path).await?;
    assert_eq!(poll_fn(|cx| file.poll_write(cx, b"closed")).await?, 6);
    within(file.close()).await?;
    assert_eq!(std::fs::read(&path)?, b"closed");
    Ok(())
}

/// A write gone behind that fails reports at the next call.
#[cfg(any(ruio_uring, ruio_kqueue))]
#[ruio::test]
async fn a_write_that_fails_behind_reports_at_the_next_call() -> io::Result<()> {
    let scratch = Scratch::new("failed");
    let path = scratch.path("file");
    std::fs::write(&path, b"read only")?;
    let mut file = File::open(&path).await?;
    assert_eq!(poll_fn(|cx| file.poll_write(cx, b"no")).await?, 2);
    let err = within(poll_fn(|cx| file.poll_flush(cx))).await.unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EBADF));
    within(poll_fn(|cx| file.poll_flush(cx))).await?;
    assert_eq!(std::fs::read(&path)?, b"read only");
    Ok(())
}

/// A write to a file opened only to read fails as it starts, and says so
/// at once; the next call finds nothing held back.
#[cfg(ruio_iocp)]
#[ruio::test]
async fn a_write_to_a_file_opened_to_read_fails_at_once() -> io::Result<()> {
    let scratch = Scratch::new("failed");
    let path = scratch.path("file");
    std::fs::write(&path, b"read only")?;
    let mut file = File::open(&path).await?;
    let err = poll_fn(|cx| file.poll_write(cx, b"no")).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    within(poll_fn(|cx| file.poll_flush(cx))).await?;
    assert_eq!(std::fs::read(&path)?, b"read only");
    Ok(())
}
