//! Quality-of-service classes, by which macOS and iOS place a thread.

use std::io;

/// A thread's quality-of-service class on macOS and iOS, most urgent first.
/// The system takes it into account in choosing the cores the thread runs
/// on, what it yields to under load, and how long it may put off the
/// thread's timers to save energy. A thread that asks for none runs as
/// [`Qos::Default`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Qos {
    /// Work the user is interacting with, as an app's main thread does.
    UserInteractive,
    /// Work the user has asked for and is waiting on.
    UserInitiated,
    /// The class of a thread that asks for none.
    Default,
    /// Long-running work the user need not watch. Its timers may fire
    /// milliseconds late, so that the thread wakes less often; see
    /// [`Builder::qos`](crate::Builder::qos).
    Utility,
    /// Work the user does not see. Its timers may fire tens of
    /// milliseconds late.
    Background,
}

impl Qos {
    /// Puts the calling thread in this class.
    pub(crate) fn apply(self) -> io::Result<()> {
        let class = match self {
            Self::UserInteractive => libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE,
            Self::UserInitiated => libc::qos_class_t::QOS_CLASS_USER_INITIATED,
            Self::Default => libc::qos_class_t::QOS_CLASS_DEFAULT,
            Self::Utility => libc::qos_class_t::QOS_CLASS_UTILITY,
            Self::Background => libc::qos_class_t::QOS_CLASS_BACKGROUND,
        };
        // SAFETY: the call takes a class and a priority within it, and
        // changes the calling thread alone.
        match unsafe { libc::pthread_set_qos_class_self_np(class, 0) } {
            0 => Ok(()),
            errno => Err(io::Error::from_raw_os_error(errno)),
        }
    }
}
