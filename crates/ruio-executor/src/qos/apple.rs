//! The classes of macOS, iOS and watchOS, which the system keeps for each
//! thread.

use std::io;

use super::Qos;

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
    /// The class `qos` names, as the system does.
    pub(crate) fn of(qos: Qos) -> Self {
        Self(match qos {
            Qos::UserInteractive => libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE,
            Qos::UserInitiated => libc::qos_class_t::QOS_CLASS_USER_INITIATED,
            Qos::Default => libc::qos_class_t::QOS_CLASS_DEFAULT,
            Qos::Utility => libc::qos_class_t::QOS_CLASS_UTILITY,
            Qos::Background => libc::qos_class_t::QOS_CLASS_BACKGROUND,
        })
    }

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
