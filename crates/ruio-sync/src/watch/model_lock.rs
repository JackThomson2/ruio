//! Model the value lock's synchronization with the packed watch version,
//! not the implementation of `WaitRwLock`.

use std::sync::PoisonError;

pub(super) use loom::sync::RwLockReadGuard;
use loom::sync::RwLockWriteGuard;

#[derive(Debug)]
pub(super) struct RwLock<T>(loom::sync::RwLock<T>);

impl<T> RwLock<T> {
    pub(super) fn new(value: T) -> Self {
        Self(loom::sync::RwLock::new(value))
    }

    pub(super) fn read(&self) -> RwLockReadGuard<'_, T> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn write(&self) -> RwLockWriteGuard<'_, T> {
        self.0.write().unwrap_or_else(PoisonError::into_inner)
    }
}
