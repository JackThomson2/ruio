//! Quality-of-service classes: how urgent a thread's work is, by which the
//! system places the thread.

use std::cmp::Ordering;
use std::fmt;
use std::io;
use std::marker::PhantomData;

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
#[path = "qos/apple.rs"]
mod system;
#[cfg(windows)]
#[path = "qos/windows.rs"]
mod system;
#[cfg(any(target_os = "linux", target_os = "android"))]
#[path = "qos/linux.rs"]
mod system;

/// Where the system has no classes, putting a thread in one does nothing.
#[cfg(not(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "watchos",
    target_os = "linux",
    target_os = "android",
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
/// Classes order from least to most urgent:
/// [`Background`](Self::Background) `<` [`Utility`](Self::Utility) `<`
/// [`Default`](Self::Default) `<` [`UserInitiated`](Self::UserInitiated)
/// `<` [`UserInteractive`](Self::UserInteractive).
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
    /// The number of quality-of-service classes, and the length of a table
    /// indexed by [`Self::rank`].
    const COUNT: usize = 5;

    /// The classes in order of urgency, least urgent first:
    /// `ALL[qos.rank()] == qos`.
    const ALL: [Self; Self::COUNT] = [
        Self::Background,
        Self::Utility,
        Self::Default,
        Self::UserInitiated,
        Self::UserInteractive,
    ];

    /// Urgency rank in `0..Self::COUNT`, higher for more urgent classes.
    const fn rank(self) -> usize {
        match self {
            Self::Background => 0,
            Self::Utility => 1,
            Self::Default => 2,
            Self::UserInitiated => 3,
            Self::UserInteractive => 4,
        }
    }

    /// Raises the calling thread's quality-of-service class to at least
    /// `self` until the returned guard is dropped, then puts the thread's
    /// previous class back.
    ///
    /// If the thread is already at `self` or a higher class, its class is
    /// left as it is. Guards may nest and be dropped in any order: while
    /// any guard lives, the thread runs at the highest class among its
    /// underlying class and its live guards, and returns to its underlying
    /// class once the last guard is dropped.
    ///
    /// Jobs handed to the blocking pool (`spawn_blocking`, or
    /// `blocking::Pool::spawn` on a pool without a fixed class) while the
    /// guard lives run in the raised class. Raising a thread that already runs a
    /// [`Runtime`](crate::Runtime) changes the thread's class, not the
    /// timer coalescing the runtime's engine chose when it was built.
    ///
    /// On Windows and Linux, where ruio remembers the class it last put a
    /// thread in rather than reading the system's, a class the program gave
    /// the thread by other means goes unseen. On macOS, iOS and watchOS the
    /// thread's actual class and relative priority are read and restored.
    ///
    /// ```
    /// use ruio_executor::Qos;
    ///
    /// let guard = Qos::UserInitiated.raise()?;
    /// // Urgent work runs at least at `Qos::UserInitiated`.
    /// drop(guard);
    /// # Ok::<(), std::io::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// If the system refuses to put the calling thread in `self`.
    pub fn raise(self) -> io::Result<QosGuard> {
        Class::raise(self)?;
        Ok(QosGuard {
            qos: self,
            _thread: PhantomData,
        })
    }

    /// Puts the calling thread in this class for good, as a process does
    /// that is about to exec: a child between its fork and its exec, in a
    /// `pre_exec` hook say, whose program then runs in the class, with
    /// what it starts. It gives the thread what the class gives any (see
    /// [`Qos`]) and, at [`Utility`](Self::Utility) and
    /// [`Background`](Self::Background), a nice value of 10 and 19 if its
    /// own is lower, which a thread could not take back and such a process
    /// need not. What the kernel lacks or refuses is left as it was.
    ///
    /// It makes system calls and nothing else, and leaves the class ruio
    /// remembers for the thread alone (see [`raise`](Self::raise)), so a
    /// child may call it that shares its parent's memory until it execs.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub fn enter_for_exec(self) {
        system::enter_for_exec(self);
    }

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

impl PartialOrd for Qos {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Qos {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.rank().cmp(&other.rank())
    }
}

/// Keeps the calling thread's quality-of-service class raised to at least
/// the class passed to [`Qos::raise`] until dropped, then restores the
/// previous class.
///
/// The guard belongs to the thread that created it and cannot be sent to
/// another thread:
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<ruio_executor::QosGuard>();
/// ```
///
/// ```compile_fail
/// fn assert_sync<T: Sync>() {}
/// assert_sync::<ruio_executor::QosGuard>();
/// ```
#[must_use = "the thread's class stays raised only until the guard is dropped"]
pub struct QosGuard {
    qos: Qos,
    // Raw pointer marker: `!Send` and `!Sync` with zero size so the guard
    // always drops on the thread whose class it raised.
    _thread: PhantomData<*const ()>,
}

impl Drop for QosGuard {
    fn drop(&mut self) {
        Class::release(self.qos);
    }
}

impl fmt::Debug for QosGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QosGuard").field("qos", &self.qos).finish()
    }
}

/// How many live [`QosGuard`]s on the calling thread hold each class as a
/// floor, indexed by [`Qos::rank`].
#[derive(Clone, Copy)]
struct Overrides([usize; Qos::COUNT]);

impl Overrides {
    const fn new() -> Self {
        Self([0; Qos::COUNT])
    }

    /// The most urgent class held by a live guard, if any.
    #[inline]
    fn highest(self) -> Option<Qos> {
        let mut i = Qos::COUNT;
        while i > 0 {
            i -= 1;
            if self.0[i] != 0 {
                return Some(Qos::ALL[i]);
            }
        }
        None
    }

    /// Records one more live guard at `qos`, failing without mutating if
    /// its counter would overflow.
    fn add(&mut self, qos: Qos) -> io::Result<()> {
        let count = &mut self.0[qos.rank()];
        *count = count
            .checked_add(1)
            .ok_or_else(|| io::Error::other("too many active QoS guards on this thread"))?;
        Ok(())
    }

    /// Removes one live guard at `qos`.
    fn remove(&mut self, qos: Qos) {
        let count = &mut self.0[qos.rank()];
        *count = count.saturating_sub(1);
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

    use super::{Overrides, Qos, system};

    /// Per-thread remembered classes and live guard floors.
    #[derive(Clone, Copy)]
    struct State {
        /// The class ruio last put the thread in (without temporary
        /// raises), or [`Qos::Default`] if it has put it in none.
        base: Qos,
        /// The class currently applied to the OS thread, so Windows knows
        /// whether the thread is in background mode.
        active: Qos,
        overrides: Overrides,
    }

    impl State {
        const fn new() -> Self {
            Self {
                base: Qos::Default,
                active: Qos::Default,
                overrides: Overrides::new(),
            }
        }
    }

    thread_local! {
        /// The thread's remembered base class, applied class and live guards.
        static STATE: Cell<State> = const { Cell::new(State::new()) };
    }

    /// The effective class given underlying `base` and live `overrides`.
    fn effective(base: Qos, overrides: Overrides) -> Qos {
        match overrides.highest() {
            Some(floor) if floor > base => floor,
            _ => base,
        }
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
        #[cfg(not(ruio_single_threaded))]
        pub(crate) fn current() -> Self {
            Self(STATE.get().active)
        }

        /// Puts the calling thread in this class, keeping any active
        /// [`QosGuard`](super::QosGuard) floor in effect while updating the
        /// underlying class restored when those guards drop.
        pub(crate) fn enter(self) -> io::Result<()> {
            let mut state = STATE.get();
            let next = effective(self.0, state.overrides);
            // Always apply to the system even when `next == state.active`:
            // on Linux a new thread starts with its creator's kernel
            // settings while its local state starts at `Default`.
            system::enter(next, state.active)?;
            state.base = self.0;
            state.active = next;
            STATE.set(state);
            Ok(())
        }

        /// Records a live guard at `qos`, raising the calling thread if
        /// needed.
        pub(crate) fn raise(qos: Qos) -> io::Result<()> {
            let mut state = STATE.get();
            let mut next_overrides = state.overrides;
            next_overrides.add(qos)?;
            let next = effective(state.base, next_overrides);
            if next > state.active {
                system::enter(next, state.active)?;
                state.active = next;
            }
            state.overrides = next_overrides;
            STATE.set(state);
            Ok(())
        }

        /// Releases one live guard at `qos`, lowering the calling thread
        /// back toward its underlying class if no remaining guard keeps it
        /// higher.
        pub(crate) fn release(qos: Qos) {
            let _ = STATE.try_with(|cell| {
                let mut state = cell.get();
                state.overrides.remove(qos);
                let next = effective(state.base, state.overrides);
                if next != state.active && system::enter(next, state.active).is_ok() {
                    state.active = next;
                }
                cell.set(state);
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Overrides, Qos};

    #[test]
    fn overrides_track_highest_across_out_of_order_removals() {
        let mut overrides = Overrides::new();
        assert_eq!(overrides.highest(), None);

        overrides.add(Qos::Utility).unwrap();
        overrides.add(Qos::UserInteractive).unwrap();
        overrides.add(Qos::UserInitiated).unwrap();
        overrides.add(Qos::UserInitiated).unwrap();
        assert_eq!(overrides.highest(), Some(Qos::UserInteractive));

        overrides.remove(Qos::Utility);
        assert_eq!(overrides.highest(), Some(Qos::UserInteractive));

        overrides.remove(Qos::UserInteractive);
        assert_eq!(overrides.highest(), Some(Qos::UserInitiated));

        overrides.remove(Qos::UserInitiated);
        assert_eq!(overrides.highest(), Some(Qos::UserInitiated));

        overrides.remove(Qos::UserInitiated);
        assert_eq!(overrides.highest(), None);
    }

    #[test]
    fn overrides_reject_counter_overflow() {
        let mut overrides = Overrides([usize::MAX; Qos::COUNT]);
        assert!(overrides.add(Qos::Default).is_err());
        assert_eq!(overrides.0[Qos::Default.rank()], usize::MAX);
    }
}
