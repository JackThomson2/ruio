use std::ffi::{CStr, CString, OsStr, c_char, c_int, c_void};
use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::num::NonZeroU16;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::ptr::{self, NonNull};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ruio_sync::mpsc;

use super::{Inbox, Input, ReceiveError, Transport, channel, receive};

/// The app's exclusive attachment to the default `WCSession`.
///
/// Construct and use it on the app's main thread. Drop detaches the delegate
/// without waiting for callbacks already in flight or cancelling queued transfers.
#[derive(Debug)]
pub struct Session {
    native: NonNull<c_void>,
    _main_thread: PhantomData<Rc<()>>,
}

/// Why the bridge could not attach to the default session.
#[derive(Debug)]
pub enum OpenError {
    /// The app's main thread must open the session.
    WrongThread,
    /// WatchConnectivity is not supported by this device.
    Unsupported,
    /// Another delegate is already installed.
    DelegateInUse,
    /// The configured receive directory could not be resolved or used.
    ReceiveDirectory(io::Error),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongThread => f.write_str("open the companion session on the main thread"),
            Self::Unsupported => f.write_str("WatchConnectivity is not supported"),
            Self::DelegateInUse => f.write_str("the companion session already has a delegate"),
            Self::ReceiveDirectory(e) => write!(f, "unusable companion receive directory: {e}"),
        }
    }
}

impl std::error::Error for OpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ReceiveDirectory(e) => Some(e),
            _ => None,
        }
    }
}

/// Local rejection of an outbound operation.
#[derive(Debug, PartialEq, Eq)]
pub enum SubmitError {
    /// The bridge is no longer the session's delegate.
    DelegateChanged,
    /// The session is not currently activated.
    NotActivated,
    /// The peer is not currently reachable for immediate messages.
    NotReachable,
    /// The outbound file path is relative or contains a NUL byte.
    InvalidPath,
    /// `updateApplicationContext:error:` returned a `WCErrorDomain` error code.
    ContextRejected(isize),
    /// The framework raised an Objective-C exception during submission.
    FrameworkException,
}

impl fmt::Display for SubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DelegateChanged => f.write_str("the companion session delegate changed"),
            Self::NotActivated => f.write_str("the companion session is not activated"),
            Self::NotReachable => f.write_str("the companion is not currently reachable"),
            Self::InvalidPath => f.write_str("expected an absolute file path without NUL bytes"),
            Self::ContextRejected(code) => write!(f, "application context rejected: {code}"),
            Self::FrameworkException => f.write_str("WatchConnectivity rejected the submission"),
        }
    }
}

impl std::error::Error for SubmitError {}

/// A point-in-time observation, not a guarantee that a send can proceed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    /// The bridge owns the delegate and the session is activated.
    pub activated: bool,
    /// The activated session reports the peer reachable for messaging.
    pub reachable: bool,
}

/// An asynchronous Foundation error.
#[derive(Debug, PartialEq, Eq)]
pub struct PlatformError {
    /// The `NSError` domain.
    pub domain: String,
    /// The `NSError` code in that domain.
    pub code: isize,
}

/// An asynchronous framework result or local receive failure, independent
/// of the delivery FIFO.
#[derive(Debug)]
pub enum Report {
    /// Activation failed.
    Activation(PlatformError),
    /// An immediate message or user-info transfer failed in WatchConnectivity.
    Send(Transport, PlatformError),
    /// A file transfer finished in WatchConnectivity. This says nothing about
    /// whether the peer application admitted or processed the file.
    FileFinished {
        /// The file location reported by the framework's transfer object.
        path: Option<PathBuf>,
        /// `None` on framework success.
        error: Option<PlatformError>,
    },
    /// The local application did not accept an incoming item.
    Receive(Transport, ReceiveError),
}

/// Bounded, best-effort reports. Keep this receiver open and drain it
/// alongside the inbox.
#[derive(Debug)]
pub struct Reports {
    /// Results in callback publication order.
    pub receiver: mpsc::Receiver<Report>,
    unreported: Arc<AtomicUsize>,
}

impl Reports {
    /// Saturating count of reports lost to a full/closed diagnostic queue
    /// and of caught callback panics.
    pub fn unreported(&self) -> usize {
        self.unreported.load(Ordering::Relaxed)
    }
}

impl Session {
    /// Install a delegate and begin asynchronous activation. `receive_directory`
    /// must already exist and be on the same filesystem as the temporary
    /// received files. Both the delivery and report queues use `capacity`.
    pub fn open(
        receive_directory: &Path,
        capacity: NonZeroU16,
    ) -> Result<(Self, Inbox, Reports), OpenError> {
        let directory = receive_directory
            .canonicalize()
            .map_err(OpenError::ReceiveDirectory)?;
        let metadata = directory.metadata().map_err(OpenError::ReceiveDirectory)?;
        if !metadata.is_dir() {
            return Err(OpenError::ReceiveDirectory(
                io::ErrorKind::NotADirectory.into(),
            ));
        }

        let (input, inbox) = channel(capacity);
        let (reports, receiver) = mpsc::channel(usize::from(capacity.get()));
        let unreported = Arc::<AtomicUsize>::default();
        let state = Box::into_raw(Box::new(Callback {
            input,
            directory,
            reports,
            unreported: Arc::clone(&unreported),
        }));
        let mut native = ptr::null_mut();
        // SAFETY: the shim owns `state` on success and releases it only once,
        // in the ARC delegate's dealloc. On failure it has not stored `state`.
        let result = unsafe { ruio_wc_open(state.cast(), &mut native) };
        if let Some(native) = NonNull::new(native) {
            return Ok((
                Self {
                    native,
                    _main_thread: PhantomData,
                },
                inbox,
                Reports {
                    receiver,
                    unreported,
                },
            ));
        }
        // SAFETY: no delegate accepted ownership of this allocation.
        drop(unsafe { Box::from_raw(state) });
        Err(match result {
            1 => OpenError::WrongThread,
            2 => OpenError::Unsupported,
            _ => OpenError::DelegateInUse,
        })
    }

    /// Read the current activation and immediate reachability flags.
    pub fn status(&self) -> Status {
        // SAFETY: `self` owns the live native delegate and is main-thread only.
        let flags = unsafe { ruio_wc_status(self.native.as_ptr()) };
        Status {
            activated: flags & 1 != 0,
            reachable: flags & 2 != 0,
        }
    }

    /// Replace the current outbound application context. Success means the
    /// framework accepted the update, not that the peer has seen it.
    pub fn update_context(&self, data: &[u8]) -> Result<(), SubmitError> {
        self.submit(Transport::Context, Some(data), None)
    }

    /// Queue a user-info transfer. WatchConnectivity transfers these in order;
    /// success means queued locally, not delivered.
    pub fn transfer_user_info(&self, data: &[u8]) -> Result<(), SubmitError> {
        self.submit(Transport::UserInfo, Some(data), None)
    }

    /// Queue a readable file at an absolute path for background delivery.
    /// Keep the source file available and unchanged until the framework
    /// reports completion via [`Report::FileFinished`].
    pub fn transfer_file(&self, path: &Path, metadata: Option<&[u8]>) -> Result<(), SubmitError> {
        if !path.is_absolute() {
            return Err(SubmitError::InvalidPath);
        }
        let path =
            CString::new(path.as_os_str().as_bytes()).map_err(|_| SubmitError::InvalidPath)?;
        self.submit(Transport::File, metadata, Some(&path))
    }

    /// Submit a one-way message to the currently reachable peer. Reachability
    /// can change after submission; framework errors go to [`Reports`].
    pub fn send_message(&self, data: &[u8]) -> Result<(), SubmitError> {
        self.submit(Transport::Message, Some(data), None)
    }

    fn submit(
        &self,
        transport: Transport,
        data: Option<&[u8]>,
        path: Option<&CStr>,
    ) -> Result<(), SubmitError> {
        let (bytes, len) = data.map_or((ptr::null(), 0), |data| (data.as_ptr(), data.len()));
        let path = path.map_or(ptr::null(), CStr::as_ptr);
        let mut code = 0;
        // SAFETY: the live delegate is main-thread only. The shim copies any
        // borrowed data and path before returning and writes to `code` in place.
        let result = unsafe {
            ruio_wc_submit(
                self.native.as_ptr(),
                transport as c_int,
                bytes,
                len,
                path,
                &mut code,
            )
        };
        match result {
            0 => Ok(()),
            1 => Err(SubmitError::DelegateChanged),
            2 => Err(SubmitError::NotActivated),
            3 => Err(SubmitError::NotReachable),
            4 => Err(SubmitError::ContextRejected(code)),
            _ => Err(SubmitError::FrameworkException),
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // SAFETY: take back the one ARC reference returned by ruio_wc_open.
        unsafe { ruio_wc_close(self.native.as_ptr()) };
    }
}

struct Callback {
    input: Input,
    directory: PathBuf,
    reports: mpsc::Sender<Report>,
    unreported: Arc<AtomicUsize>,
}

impl Callback {
    fn report(&self, report: Report) {
        if self.reports.try_send(report).is_err() {
            self.miss();
        }
    }

    fn miss(&self) {
        let _ = self
            .unreported
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1));
    }

    fn run(&self, f: impl FnOnce(&Self)) {
        if crate::callback::run(|| f(self)).is_none() {
            self.miss();
        }
    }
}

// The shim pins its delegate during all these calls. Its Rust allocation is
// immutable after construction and the channel senders support concurrent calls.
fn transport(kind: c_int) -> Option<Transport> {
    match kind {
        0 => Some(Transport::Context),
        1 => Some(Transport::UserInfo),
        2 => Some(Transport::File),
        3 => Some(Transport::Message),
        _ => None,
    }
}

unsafe fn payload<'a>(bytes: *const u8, len: usize) -> Option<&'a [u8]> {
    if bytes.is_null() {
        None
    } else if len == 0 {
        Some(&[])
    } else {
        // SAFETY: the shim retains the NSData for this callback's duration.
        Some(unsafe { std::slice::from_raw_parts(bytes, len) })
    }
}

unsafe fn c_str<'a>(ptr: *const c_char) -> Option<&'a CStr> {
    if ptr.is_null() {
        None
    } else {
        // SAFETY: the shim retains the object backing the borrowed C string.
        Some(unsafe { CStr::from_ptr(ptr) })
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ruio_wc_receive(
    state: *const Callback,
    kind: c_int,
    bytes: *const u8,
    len: usize,
) {
    // SAFETY: the delegate owns the state for the duration of this call.
    let state = unsafe { &*state };
    // SAFETY: the shim keeps the NSData alive through this call.
    let data = unsafe { payload(bytes, len) };
    state.run(|state| {
        let Some(kind) = transport(kind) else { return };
        if let Err(error) = receive::data(&state.input, kind, data) {
            state.report(Report::Receive(kind, error));
        }
    });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ruio_wc_receive_file(
    state: *const Callback,
    path: *const c_char,
    id: *const c_char,
    bytes: *const u8,
    len: usize,
) {
    // SAFETY: the delegate owns the state for the duration of this call.
    let state = unsafe { &*state };
    // SAFETY: the shim keeps the file NSURL alive through this call.
    let path = unsafe { c_str(path) };
    // SAFETY: the shim keeps the UUID NSString alive through this call.
    let id = unsafe { c_str(id) };
    // SAFETY: the shim keeps the optional metadata NSData alive through this call.
    let metadata = unsafe { payload(bytes, len) };
    state.run(|state| {
        let result = if let (Some(path), Some(id)) = (path, id) {
            let path = Path::new(OsStr::from_bytes(path.to_bytes()));
            let id = OsStr::from_bytes(id.to_bytes());
            receive::file(&state.input, path, &state.directory, id, metadata)
        } else {
            Err(ReceiveError::InvalidPayload)
        };
        if let Err(error) = result {
            state.report(Report::Receive(Transport::File, error));
        }
    });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ruio_wc_error(
    state: *const Callback,
    kind: c_int,
    domain: *const c_char,
    code: isize,
) {
    // SAFETY: the delegate owns the state for the duration of this call.
    let state = unsafe { &*state };
    // SAFETY: the shim retains the error domain NSString through this call.
    let domain = unsafe { c_str(domain) };
    state.run(|state| {
        let Some(error) = platform_error(domain, code) else {
            return;
        };
        if let Some(kind) = transport(kind) {
            state.report(Report::Send(kind, error));
        } else {
            state.report(Report::Activation(error));
        }
    });
}

fn platform_error(domain: Option<&CStr>, code: isize) -> Option<PlatformError> {
    domain.map(|domain| PlatformError {
        domain: domain.to_string_lossy().into_owned(),
        code,
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ruio_wc_file_finished(
    state: *const Callback,
    path: *const c_char,
    domain: *const c_char,
    code: isize,
) {
    // SAFETY: the delegate owns the state for the duration of this call.
    let state = unsafe { &*state };
    // SAFETY: the shim keeps the file NSURL alive through this call.
    let path = unsafe { c_str(path) };
    // SAFETY: the shim retains the optional error domain NSString through this call.
    let domain = unsafe { c_str(domain) };
    state.run(|state| {
        let path = path.map(|path| PathBuf::from(OsStr::from_bytes(path.to_bytes())));
        let error = platform_error(domain, code);
        state.report(Report::FileFinished { path, error });
    });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ruio_wc_release(state: *mut Callback) {
    // SAFETY: ARC dealloc returns the unique owning pointer exactly once.
    let _ = crate::callback::run(|| drop(unsafe { Box::from_raw(state) }));
}

#[link(name = "Foundation", kind = "framework")]
unsafe extern "C" {}

#[link(name = "WatchConnectivity", kind = "framework")]
unsafe extern "C" {
    fn ruio_wc_open(state: *mut c_void, native: *mut *mut c_void) -> c_int;
    fn ruio_wc_close(native: *mut c_void);
    fn ruio_wc_status(native: *mut c_void) -> c_int;
    fn ruio_wc_submit(
        native: *mut c_void,
        kind: c_int,
        bytes: *const u8,
        len: usize,
        path: *const c_char,
        code: *mut isize,
    ) -> c_int;
}
