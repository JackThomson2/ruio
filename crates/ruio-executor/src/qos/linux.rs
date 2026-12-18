//! The classes on Linux, as near as a thread may come to them unprivileged:
//! how fast the scheduler runs the thread, and on which cores, by clamping
//! the utilization it reckons the thread to need (Linux 5.3); how late the
//! kernel may end its timed waits to end them together with others, its
//! timer slack; and its priority for the disk. Each is the thread's own,
//! and one a thread may take back, unlike a higher nice value or
//! `SCHED_IDLE`, which only a privileged thread may leave. A process about
//! to exec takes nothing back, and has the nice value too.

use std::io;
use std::ptr;

use super::Qos;

/// `struct sched_attr` with the utilization clamps of Linux 5.3
/// (`SCHED_ATTR_SIZE_VER1`), which the libc crate's lacks.
#[repr(C)]
struct SchedAttr {
    size: u32,
    policy: u32,
    flags: u64,
    nice: i32,
    priority: u32,
    runtime: u64,
    deadline: u64,
    period: u64,
    /// The least utilization the scheduler reckons the thread to need.
    util_min: u32,
    /// The most.
    util_max: u32,
}

/// The clamp that puts a bound back as the system has it, unclamped but
/// for the thread's control group.
const UNCLAMPED: u32 = u32::MAX;

/// The `sched_setattr` flags that keep the thread's policy and its
/// parameters and set its clamps, which the libc crate names on Linux, not
/// on Android.
const SCHED_FLAG_KEEP_ALL: u64 = 0x18;
const SCHED_FLAG_UTIL_CLAMP: u64 = 0x60;

/// The kernel's timer slack for a thread that asks for none, in
/// nanoseconds.
const DEFAULT_SLACK: libc::c_ulong = 50_000;

/// `IOPRIO_WHO_PROCESS`: the I/O priority of one thread, the calling one
/// if its ID is zero.
const IOPRIO_WHO_PROCESS: libc::c_int = 1;

/// `IOPRIO_PRIO_VALUE` of the classes `IOPRIO_CLASS_NONE`, which follows
/// the thread's processor priority, the lowest level of
/// `IOPRIO_CLASS_BE`, and `IOPRIO_CLASS_IDLE`, which has the disk only
/// when no one else wants it.
const IO_AS_PROCESSOR: libc::c_int = 0;
const IO_LAST: libc::c_int = 2 << 13 | 7;
const IO_IDLE: libc::c_int = 3 << 13;

/// Puts the calling thread in `to`, as far as the kernel lets it: each
/// setting a kernel lacks or refuses leaves the thread as it was there.
/// Every class sets each of them, the default class to the kernel's own,
/// as a thread starts with its maker's.
pub(super) fn enter(to: Qos, _from: Qos) -> io::Result<()> {
    settle(to);
    Ok(())
}

/// Puts the calling thread in `to` for good, as a process about to exec is
/// put: as [`enter`] puts it and, at utility and in the background, at a
/// nice value as well. It makes system calls alone, as a child must that
/// shares its parent's memory until it execs.
pub(super) fn enter_for_exec(to: Qos) {
    settle(to);
    renice(to);
}

/// Gives the calling thread each of the settings of `to`.
fn settle(to: Qos) {
    clamp(to);
    slacken(to);
    prioritize_io(to);
}

/// Clamps the utilization the scheduler reckons the calling thread to
/// need, out of the 1,024 the fastest core gives at its top speed: to a
/// half and a quarter of that at least at the classes the user waits on,
/// so that the thread runs on a fast core, fast, and at most at utility
/// and in the background, so that it runs on an efficient one, at an
/// efficient speed. A kernel built without the clamps refuses them.
fn clamp(qos: Qos) {
    let (util_min, util_max) = match qos {
        Qos::UserInteractive => (512, UNCLAMPED),
        Qos::UserInitiated => (256, UNCLAMPED),
        Qos::Default => (UNCLAMPED, UNCLAMPED),
        Qos::Utility => (UNCLAMPED, 512),
        Qos::Background => (UNCLAMPED, 256),
    };
    let attr = SchedAttr {
        size: size_of::<SchedAttr>() as u32,
        policy: 0,
        flags: SCHED_FLAG_KEEP_ALL | SCHED_FLAG_UTIL_CLAMP,
        nice: 0,
        priority: 0,
        runtime: 0,
        deadline: 0,
        period: 0,
        util_min,
        util_max,
    };
    // SAFETY: the attributes are read during the call, which keeps the
    // calling thread's policy and priority and changes its clamps alone.
    unsafe { libc::syscall(libc::SYS_sched_setattr, 0, ptr::from_ref(&attr), 0) };
}

/// Sets how late the kernel may end the calling thread's timed waits, and
/// so its runtime's timers (see the driver's `wake_between`): by as much
/// as the kernel lets a thread's that asks for none, but by 4 ms at
/// utility and 30 ms in the background, as late as macOS fires a
/// millisecond's timer at those classes.
fn slacken(qos: Qos) {
    let slack = match qos {
        Qos::UserInteractive | Qos::UserInitiated | Qos::Default => DEFAULT_SLACK,
        Qos::Utility => 4_000_000,
        Qos::Background => 30_000_000,
    };
    // SAFETY: PR_SET_TIMERSLACK sets the calling thread's slack alone.
    unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, slack) };
}

/// Sets the calling thread's priority for the disk, which its reads and
/// writes through io_uring take too: its processor priority's at the
/// classes the user waits on and the default one, the lowest it may have
/// beside others' at utility, and only when no one else wants the disk in
/// the background. Only some of the kernel's I/O schedulers heed it.
fn prioritize_io(qos: Qos) {
    // bionic lists ioprio_set for 64-bit processes alone, and a 32-bit
    // Android app's seccomp filter kills the process for a call it does not
    // list.
    if cfg!(all(target_os = "android", target_pointer_width = "32")) {
        return;
    }
    let priority = match qos {
        Qos::UserInteractive | Qos::UserInitiated | Qos::Default => IO_AS_PROCESSOR,
        Qos::Utility => IO_LAST,
        Qos::Background => IO_IDLE,
    };
    // SAFETY: ioprio_set takes no pointer, and sets the calling thread's
    // priority alone.
    unsafe { libc::syscall(libc::SYS_ioprio_set, IOPRIO_WHO_PROCESS, 0, priority) };
}

/// Raises the calling thread's nice value to 10 at utility and to 19 in the
/// background, if it is lower: less of the processor beside others' work,
/// which no thread can take back.
fn renice(qos: Qos) {
    let nice: libc::c_int = match qos {
        Qos::UserInteractive | Qos::UserInitiated | Qos::Default => return,
        Qos::Utility => 10,
        Qos::Background => 19,
    };
    // SAFETY: getpriority takes two numbers, and touches no memory. The
    // system call itself returns 20 less the nice value, so that none reads
    // as its failure, as -1 does from the C library's function.
    let rank = unsafe { libc::syscall(libc::SYS_getpriority, libc::PRIO_PROCESS, 0) };
    if rank > libc::c_long::from(20 - nice) {
        // SAFETY: setpriority takes three numbers, and touches no memory.
        unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, nice) };
    }
}
