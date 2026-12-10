//! The classes of macOS, iOS and watchOS, which the system keeps for each
//! thread.

use std::cell::Cell;
use std::io;

use super::{Overrides, Qos};

/// A thread's class and relative priority within it, as the system reports
/// them, for work the thread hands on to run in and for restoring a thread
/// when a [`QosGuard`](super::QosGuard) drops.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Class {
    class: libc::qos_class_t,
    priority: libc::c_int,
}

impl PartialEq for Class {
    fn eq(&self, other: &Self) -> bool {
        self.class as u32 == other.class as u32 && self.priority == other.priority
    }
}

/// The thread's underlying class and what ruio last applied to the OS
/// thread while at least one [`QosGuard`](super::QosGuard) is live.
#[derive(Clone, Copy)]
struct Active {
    /// The thread's class before the first live guard, or as updated by
    /// [`Class::enter`] while guards are live.
    base: Class,
    /// The class last applied to the OS thread while guards are live (or
    /// `base` if no live guard exceeded it).
    applied: Class,
}

/// Per-thread state while at least one [`QosGuard`](super::QosGuard) is
/// live on the thread. Empty when no guard is live, so external changes to
/// the thread's class are always seen when the next guard starts.
#[derive(Clone, Copy)]
struct State {
    active: Option<Active>,
    overrides: Overrides,
}

impl State {
    const fn new() -> Self {
        Self {
            active: None,
            overrides: Overrides::new(),
        }
    }
}

thread_local! {
    static STATE: Cell<State> = const { Cell::new(State::new()) };
}

/// The effective class given underlying `base` and live `overrides`: the
/// highest live override if its class exceeds `base`'s, otherwise `base`
/// (preserving its relative priority).
fn effective(base: Class, overrides: Overrides) -> Class {
    match overrides.highest() {
        Some(floor) => {
            let floor = Class::of(floor);
            if floor.class as u32 > base.class as u32 {
                floor
            } else {
                base
            }
        }
        None => base,
    }
}

/// Puts the calling thread in `class` directly via the system call.
fn write_os(class: Class) -> io::Result<()> {
    // SAFETY: the call takes a class and a priority within it, and
    // changes the calling thread alone.
    match unsafe { libc::pthread_set_qos_class_self_np(class.class, class.priority) } {
        0 => Ok(()),
        errno => Err(io::Error::from_raw_os_error(errno)),
    }
}

impl Class {
    /// The class `qos` names, as the system does.
    pub(crate) fn of(qos: Qos) -> Self {
        Self {
            class: match qos {
                Qos::UserInteractive => libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE,
                Qos::UserInitiated => libc::qos_class_t::QOS_CLASS_USER_INITIATED,
                Qos::Default => libc::qos_class_t::QOS_CLASS_DEFAULT,
                Qos::Utility => libc::qos_class_t::QOS_CLASS_UTILITY,
                Qos::Background => libc::qos_class_t::QOS_CLASS_BACKGROUND,
            },
            priority: 0,
        }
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
        if read != 0 || matches!(class, QOS_CLASS_UNSPECIFIED) {
            Self {
                class: QOS_CLASS_DEFAULT,
                priority: 0,
            }
        } else {
            Self { class, priority }
        }
    }

    /// Puts the calling thread in this class, keeping any active
    /// [`QosGuard`](super::QosGuard) floor in effect while updating the
    /// underlying class restored when those guards drop.
    pub(crate) fn enter(self) -> io::Result<()> {
        let mut state = STATE.get();
        if state.overrides.highest().is_none() {
            return write_os(self);
        }
        let next = effective(self, state.overrides);
        write_os(next)?;
        state.active = Some(Active {
            base: self,
            applied: next,
        });
        STATE.set(state);
        Ok(())
    }

    /// Records a live guard at `qos`, raising the calling thread if needed.
    pub(crate) fn raise(qos: Qos) -> io::Result<()> {
        let mut state = STATE.get();
        let mut next_overrides = state.overrides;
        next_overrides.add(qos)?;
        let mut active = state.active.unwrap_or_else(|| {
            let current = Self::current();
            Active {
                base: current,
                applied: current,
            }
        });
        let next = effective(active.base, next_overrides);
        if next.class as u32 > active.applied.class as u32 {
            write_os(next)?;
            active.applied = next;
        }
        state.active = Some(active);
        state.overrides = next_overrides;
        STATE.set(state);
        Ok(())
    }

    /// Releases one live guard at `qos`, lowering the calling thread back
    /// toward its underlying class if no remaining guard keeps it higher.
    pub(crate) fn release(qos: Qos) {
        let _ = STATE.try_with(|cell| {
            let mut state = cell.get();
            state.overrides.remove(qos);
            let Some(mut active) = state.active else {
                return;
            };
            let next = effective(active.base, state.overrides);
            let updated = next == active.applied || write_os(next).is_ok();
            if state.overrides.highest().is_none() {
                state.active = None;
            } else if updated {
                active.applied = next;
                state.active = Some(active);
            }
            cell.set(state);
        });
    }
}
