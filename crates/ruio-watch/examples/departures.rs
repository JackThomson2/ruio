//! Rust static library for the watch app in `apple/Departures`. The widget
//! extension reads the snapshot and does not need to link this library.

use std::ffi::{CStr, c_char};
use std::fs::File;
use std::io::{self, Read};
use std::path::PathBuf;
use std::{ptr, sync::mpsc, thread};

use ruio_executor::{Handle, Runtime, spawn_blocking, sync::oneshot};
use ruio_watch::refresh::{self, Job, Reply};

/// The watch app's worker, stopped when its sole owner goes away.
#[derive(Debug)]
pub struct Departures {
    handle: Handle,
    _stop: oneshot::Sender<()>,
}

/// Start the example's worker. Call off the main thread: setup waits for
/// the runtime to be ready. A null result means it could not be started.
#[unsafe(no_mangle)]
pub extern "C" fn departures_open() -> *mut Departures {
    let (send, ready) = mpsc::sync_channel(1);
    let (stop, stopped) = oneshot::channel();
    let worker = thread::Builder::new()
        .name("departures".into())
        .spawn(move || {
            if let Ok(runtime) = Runtime::new()
                && send.send(runtime.handle()).is_ok()
            {
                let _ = runtime.block_on(stopped);
            }
        });
    if worker.is_ok()
        && let Ok(handle) = ready.recv()
    {
        Box::into_raw(Box::new(Departures {
            handle,
            _stop: stop,
        }))
    } else {
        ptr::null_mut()
    }
}

/// Stop this worker without blocking the caller.
///
/// # Safety
///
/// `app` is the non-null result of `departures_open`, passed here exactly
/// once. No thread may access it after this call starts.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn departures_close(app: *mut Departures) {
    // SAFETY: the caller relinquishes its sole ownership.
    drop(unsafe { Box::from_raw(app) });
}

/// Read the latest timetable deposited by the app. A refused start returns
/// null and does not consume the reply. Only the Swift publisher writes the
/// widget snapshot, after validation and the final cancellation check.
///
/// # Safety
///
/// `app` and the NUL-terminated UTF-8 `path` are borrowed for this call.
/// The host supplies the reply and disposes the token as in [`refresh::start`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn departures_start(
    app: &Departures,
    path: *const c_char,
    reply: Reply,
) -> *mut Job {
    // SAFETY: the host lends a live C string.
    let Ok(path) = unsafe { CStr::from_ptr(path) }.to_str() else {
        return ptr::null_mut();
    };
    let path = PathBuf::from(path);
    // SAFETY: reply ownership passes to start, whose token goes to the host.
    unsafe {
        refresh::start(&app.handle, reply, move || async move {
            spawn_blocking(move || timetable(path))
                .await
                .map_err(io::Error::other)?
        })
    }
}

fn timetable(path: PathBuf) -> io::Result<Vec<u8>> {
    // A complication holds a small timetable, not an unbounded transfer.
    const MAX: usize = 64 * 1024;
    let mut data = Vec::new();
    File::open(path)?
        .take(MAX as u64 + 1)
        .read_to_end(&mut data)?;
    if data.len() > MAX {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "timetable exceeds 64 KiB",
        ));
    }
    Ok(data)
}
