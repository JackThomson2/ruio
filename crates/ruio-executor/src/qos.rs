//! Quality-of-service classes, by which macOS, iOS and watchOS place a
//! thread.

use std::io;

/// A thread's quality-of-service class on macOS, iOS and watchOS, most
/// urgent first. The system takes it into account in choosing the cores the
/// thread runs on, what it yields to under load, and how long it may put
/// off the thread's timers to save energy. A thread that asks for none runs
/// as [`Qos::Default`].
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
        self.class().enter()
    }

    /// The class as the system names it.
    pub(crate) fn class(self) -> Class {
        Class(match self {
            Self::UserInteractive => libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE,
            Self::UserInitiated => libc::qos_class_t::QOS_CLASS_USER_INITIATED,
            Self::Default => libc::qos_class_t::QOS_CLASS_DEFAULT,
            Self::Utility => libc::qos_class_t::QOS_CLASS_UTILITY,
            Self::Background => libc::qos_class_t::QOS_CLASS_BACKGROUND,
        })
    }
}

/// A thread's class as the system reports it, for work the thread hands
/// on to run in.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Class(libc::qos_class_t);

impl PartialEq for Class {
    fn eq(&self, other: &Self) -> bool {
        self.0 as u32 == other.0 as u32
    }
}

impl Class {
    /// The calling thread's, or the default class for a thread that has
    /// none, which runs as one of the default class does.
    pub(crate) fn current() -> Self {
        use libc::qos_class_t::{QOS_CLASS_DEFAULT, QOS_CLASS_UNSPECIFIED};

        let mut class = QOS_CLASS_UNSPECIFIED;
        let mut priority = 0;
        // SAFETY: pthread_self has no preconditions.
        let thread = unsafe { libc::pthread_self() };
        // SAFETY: the thread is the caller, live, and both outputs are writable.
        let read = unsafe { libc::pthread_get_qos_class_np(thread, &mut class, &mut priority) };
        match class {
            QOS_CLASS_UNSPECIFIED => Self(QOS_CLASS_DEFAULT),
            _ if read != 0 => Self(QOS_CLASS_DEFAULT),
            class => Self(class),
        }
    }

    /// Puts the calling thread in this class.
    pub(crate) fn enter(self) -> io::Result<()> {
        // SAFETY: the call takes a class and a priority within it, and
        // changes the calling thread alone.
        match unsafe { libc::pthread_set_qos_class_self_np(self.0, 0) } {
            0 => Ok(()),
            errno => Err(io::Error::from_raw_os_error(errno)),
        }
    }
}
