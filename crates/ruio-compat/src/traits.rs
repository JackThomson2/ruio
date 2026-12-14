//! The poll-based I/O traits of the build's `Compat`, each family behind the
//! feature of its name: compiled wherever the build script chose an adapter
//! for them to be implemented on.

#[cfg(feature = "futures-io")]
#[path = "futures_impls.rs"]
mod futures_impls;
#[cfg(feature = "hyper")]
#[path = "hyper_impls.rs"]
mod hyper_impls;
#[cfg(feature = "tokio")]
#[path = "tokio_impls.rs"]
mod tokio_impls;
