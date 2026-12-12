//! The kqueue syscalls. Changes never dequeue events; only the engine's
//! thread takes them. `udata` is an integer ticket, never a pointer.

use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::ptr;
use std::time::Duration;

use crate::Interest;

pub(crate) type Event = libc::kevent64_s;

pub(crate) const EMPTY: Event = Event {
    ident: 0,
    filter: 0,
    flags: 0,
    fflags: 0,
    data: 0,
    udata: 0,
    ext: [0; 2],
};

pub(crate) const USER: Event = Event {
    filter: libc::EVFILT_USER,
    ..EMPTY
};

/// The queue's own timer, which fires once a deadline set with
/// [`set_timer`] has passed.
const TIMER: Event = Event {
    filter: libc::EVFILT_TIMER,
    ..EMPTY
};

/// Builds the event that sets the queue's timer to fire once, `after` from
/// now. The kernel may put it off by `leeway`, and, unless the timer is
/// `strict`, by as long as it puts off the calling thread's own timers, if
/// that is longer. `EV_ADD` replaces the deadline of an existing timer with
/// this identity.
pub(crate) fn timer_set_event(after: Duration, leeway: Duration, strict: bool) -> Event {
    let nanos = |duration: Duration| i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX);
    // A critical timer is put off by next to nothing of the kernel's own.
    let urgency = if strict { libc::NOTE_CRITICAL } else { 0 };
    Event {
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: libc::NOTE_NSECONDS | libc::NOTE_LEEWAY | urgency,
        data: nanos(after),
        ext: [0, nanos(leeway) as u64],
        ..TIMER
    }
}

/// Builds the event that stops the queue's timer, if it is set.
pub(crate) const fn timer_stop_event() -> Event {
    Event {
        flags: libc::EV_DELETE,
        ..TIMER
    }
}

/// The change to what a queue reports of `fd` in `interest` that `flags`
/// ask for, reported with `ticket`.
#[inline]
pub(crate) fn descriptor(fd: RawFd, interest: Interest, flags: u16, ticket: u64) -> Event {
    Event {
        ident: fd as u64,
        filter: match interest {
            Interest::Readable => libc::EVFILT_READ,
            Interest::Writable => libc::EVFILT_WRITE,
        },
        flags,
        udata: ticket,
        ..EMPTY
    }
}

/// The ticket `event` was asked for with.
#[inline]
pub(crate) fn ticket(event: &Event) -> u64 {
    event.udata
}

/// The direction `event` reports, if it is a descriptor's.
#[inline]
pub(crate) fn interest(event: &Event) -> Option<Interest> {
    match event.filter {
        libc::EVFILT_READ => Some(Interest::Readable),
        libc::EVFILT_WRITE => Some(Interest::Writable),
        _ => None,
    }
}

/// Whether `event` reports the end of the stream.
#[inline]
pub(crate) fn eof(event: &Event) -> bool {
    event.flags & libc::EV_EOF != 0
}

/// The `errno` the kernel failed with in place of what `event` was asked
/// for, if it failed.
#[inline]
pub(crate) fn error(event: &Event) -> Option<i32> {
    (event.flags & libc::EV_ERROR != 0).then_some(event.data as i32)
}

pub(crate) fn trigger(queue: &OwnedFd) -> io::Result<()> {
    change(
        queue,
        Event {
            fflags: libc::NOTE_TRIGGER,
            ..USER
        },
    )
}

pub(crate) fn open() -> io::Result<OwnedFd> {
    // SAFETY: kqueue takes no arguments.
    let fd = unsafe { libc::kqueue() };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: kqueue returned a new fd owned by this caller.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    // SAFETY: fd is open; F_SETFD takes the descriptor flags as an int.
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
        return Err(io::Error::last_os_error());
    }
    change(
        &fd,
        Event {
            flags: libc::EV_ADD | libc::EV_CLEAR,
            ..USER
        },
    )?;
    Ok(fd)
}

#[cfg(test)]
thread_local! {
    pub(crate) static CHANGE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static KEVENT_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn apply(queue: &OwnedFd, changes: &[Event], out: &mut [Event]) -> io::Result<usize> {
    // SAFETY: the queue is open, the input and output slices live for this
    // call, and changes are bounded to a small batch. With output slots
    // we request registration results only, never readiness or a wait.
    let n = unsafe {
        libc::kevent64(
            queue.as_raw_fd(),
            changes.as_ptr(),
            changes.len() as i32,
            out.as_mut_ptr(),
            out.len() as i32,
            if out.is_empty() {
                0
            } else {
                libc::KEVENT_FLAG_ERROR_EVENTS
            },
            ptr::null(),
        )
    };
    if n < 0 {
        return Err(io::Error::last_os_error());
    }
    #[cfg(test)]
    {
        CHANGE_CALLS.set(CHANGE_CALLS.get() + 1);
        KEVENT_CALLS.set(KEVENT_CALLS.get() + 1);
    }
    Ok(n as usize)
}

pub(crate) fn change(queue: &OwnedFd, event: Event) -> io::Result<()> {
    loop {
        match apply(queue, std::slice::from_ref(&event), &mut []) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            result => return result.map(drop),
        }
    }
}

/// Install a list of EV_RECEIPT changes without taking any readiness events.
/// There must be room for every receipt, including successful ones. An error
/// of the syscall itself does not prove that no changes were installed.
pub(crate) fn receipts(queue: &OwnedFd, changes: &[Event], out: &mut [Event]) -> io::Result<()> {
    debug_assert_eq!(changes.len(), out.len());
    if apply(queue, changes, out)? != changes.len()
        || changes.iter().zip(out).any(|(add, receipt)| {
            receipt.flags & libc::EV_ERROR == 0
                || (receipt.ident, receipt.filter, receipt.udata)
                    != (add.ident, add.filter, add.udata)
                || !(0..=i64::from(i32::MAX)).contains(&receipt.data)
        })
    {
        return Err(io::Error::from_raw_os_error(libc::EIO));
    }
    Ok(())
}

/// Takes up to `events.len()` events, optionally applying `changes` in the
/// same system call, waiting at most `timeout` for one, and returns those
/// the kernel wrote.
pub(crate) fn wait_with_changes<'a>(
    queue: &OwnedFd,
    changes: &[Event],
    events: &'a mut [MaybeUninit<Event>],
    timeout: Option<Duration>,
) -> io::Result<&'a [Event]> {
    let flags = if timeout == Some(Duration::ZERO) {
        libc::KEVENT_FLAG_IMMEDIATE
    } else {
        0
    };
    let timeout = timeout.map(|d| libc::timespec {
        // Bound the kernel's conversion to nanoseconds. The caller recomputes
        // the time remaining if such a long wait ends short of its deadline.
        tv_sec: d.as_secs().min(i32::MAX as u64) as libc::time_t,
        // Under a billion, which a long holds where it has 32 bits too.
        tv_nsec: d.subsec_nanos() as libc::c_long,
    });
    let change_ptr = if changes.is_empty() {
        ptr::null()
    } else {
        changes.as_ptr()
    };
    // SAFETY: the queue is open, the change and output slices have the
    // indicated lengths, and a non-null timeout points at an initialized
    // timespec for the call.
    let n = unsafe {
        libc::kevent64(
            queue.as_raw_fd(),
            change_ptr,
            changes.len() as i32,
            events.as_mut_ptr().cast(),
            events.len() as i32,
            flags,
            timeout.as_ref().map_or(ptr::null(), ptr::from_ref),
        )
    };
    let n = usize::try_from(n).map_err(|_| io::Error::last_os_error())?;
    #[cfg(test)]
    {
        KEVENT_CALLS.set(KEVENT_CALLS.get() + 1);
        if !changes.is_empty() {
            CHANGE_CALLS.set(CHANGE_CALLS.get() + 1);
        }
    }
    // SAFETY: the kernel wrote the first `n` events.
    Ok(unsafe { events[..n].assume_init_ref() })
}

/// Takes up to `events.len()` events, waiting at most `timeout` for one,
/// and returns those the kernel wrote.
pub(crate) fn wait<'a>(
    queue: &OwnedFd,
    events: &'a mut [MaybeUninit<Event>],
    timeout: Option<Duration>,
) -> io::Result<&'a [Event]> {
    wait_with_changes(queue, &[], events, timeout)
}
