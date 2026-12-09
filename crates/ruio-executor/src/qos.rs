//! Quality-of-service classes: how urgent a thread's work is, by which the
//! system places the thread.

use std::io;

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
#[path = "qos/apple.rs"]
mod system;
#[cfg(windows)]
#[path = "qos/windows.rs"]
mod system;
#[cfg(target_os = "linux")]
#[path = "qos/linux.rs"]
mod system;

/// Where the system has no classes, putting a thread in one does nothing.
#[cfg(not(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "watchos",
    target_os = "linux",
    windows
)))]
mod system {
    use std::io;

    use super::Qos;

    pub(super) fn enter(_to: Qos, _from: Qos) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
pub(crate) use system::Class;

#[cfg(not(any(target_os = "macos", target_os = "ios", target_os = "watchos")))]
pub(crate) use remembered::Class;

/// A thread's quality-of-service class, most urgent first, which the
/// system takes into account in choosing the cores the thread runs on, how
/// fast it runs them, what it yields to under load, and how late it may
/// fire its timers to save energy. A thread that asks for none runs as
/// [`Qos::Default`].
///
/// On macOS, iOS and watchOS each is the system's own class of that name.
/// On Windows the two classes the user waits on raise the thread's priority
/// and keep Windows from throttling it, [`Qos::Default`] leaves both to
/// Windows, [`Qos::Utility`] has Windows run the thread at EcoQoS, on its
/// efficient cores at an efficient speed, and [`Qos::Background`] puts it
/// in background mode too, with the lowest priority for the processor, the
/// disk and memory. On Linux the classes the user waits on have the
/// scheduler run the thread on a fast core, fast, and utility and
/// background work on an efficient one, slowly, where the kernel can clamp
/// a thread's utilization; and give the thread a lower priority for the
/// disk, and let its timers fire later, the lower the class, as far as the
/// kernel lets each. Elsewhere a class changes nothing.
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
    /// Work the user does not see. Its timers may fire later still.
    Background,
}

impl Qos {
    /// Puts the calling thread in this class.
    pub(crate) fn apply(self) -> io::Result<()> {
        self.class().enter()
    }

    /// The class as a thread takes it on.
    pub(crate) fn class(self) -> Class {
        Class::of(self)
    }

    /// Whether Windows runs the class's work at EcoQoS, where the thread's
    /// timers may come at the ticks of Windows' timer.
    #[cfg(windows)]
    pub(crate) fn is_eco(self) -> bool {
        matches!(self, Self::Utility | Self::Background)
    }
}

/// The class ruio put a thread in, where the system cannot say which a
/// thread is in: Windows has no call that reads back whether it runs a
/// thread at EcoQoS, and a class on Linux is several settings, any of
/// which a kernel may lack, and which would take a system call each to
/// read before every job of the blocking pool.
#[cfg(not(any(target_os = "macos", target_os = "ios", target_os = "watchos")))]
mod remembered {
    use std::cell::Cell;
    use std::io;

    use super::{Qos, system};

    thread_local! {
        /// The class ruio last put the thread in.
        static CURRENT: Cell<Qos> = const { Cell::new(Qos::Default) };
    }

    /// A thread's class as ruio last put it in one, for work the thread
    /// hands on to run in. A class the program gives the thread by other
    /// means goes unseen.
    #[derive(Clone, Copy, Debug, PartialEq)]
    pub(crate) struct Class(Qos);

    impl Class {
        /// The class `qos` names.
        pub(crate) fn of(qos: Qos) -> Self {
            Self(qos)
        }

        /// The class ruio last put the calling thread in, or the default
        /// class if it has put it in none.
        pub(crate) fn current() -> Self {
            Self(CURRENT.get())
        }

        /// Puts the calling thread in this class.
        pub(crate) fn enter(self) -> io::Result<()> {
            system::enter(self.0, CURRENT.get())?;
            CURRENT.set(self.0);
            Ok(())
        }
    }
}
