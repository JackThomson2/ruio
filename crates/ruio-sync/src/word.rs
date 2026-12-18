//! A word to sleep on: an atomic that a thread can wait on until another,
//! having changed it, wakes a sleeper.

// The kernel waits on the word itself on Linux and Android. Everywhere
// else a gate beside the word does, and Loom models the gate.
#[cfg_attr(
    all(
        any(target_os = "linux", target_os = "android"),
        not(all(test, ruio_loom))
    ),
    path = "word/futex.rs"
)]
#[cfg_attr(
    not(all(
        any(target_os = "linux", target_os = "android"),
        not(all(test, ruio_loom))
    )),
    path = "word/gate.rs"
)]
mod imp;

pub(crate) use self::imp::Word;
