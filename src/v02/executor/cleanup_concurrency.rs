// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::sync::Arc;
use std::sync::Mutex;

use super::CleanupConcurrencyPermit;
use super::ExecutorError;
use super::lock;

/// Shared permit pool for both blocking and asynchronous cleanup work.
pub(crate) struct CleanupConcurrency {
    /// Maximum active jobs across both cleanup executors.
    pub(super) limit: usize,
    /// Current number of held cleanup permits.
    pub(super) active: Mutex<usize>,
    /// Callback that wakes the cleanup pump after capacity returns.
    pub(super) capacity_callback: Mutex<Option<Arc<dyn Fn() + Send + Sync + 'static>>>,
}

impl CleanupConcurrency {
    /// Creates a cleanup permit pool with a positive capacity limit.
    ///
    /// # Parameters
    ///
    /// - `limit`: Maximum concurrent cleanup work.
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit: limit.max(1),
            active: Mutex::new(0),
            capacity_callback: Mutex::new(None),
        })
    }

    /// Tries to reserve one cleanup slot shared by both executor paths.
    ///
    /// # Parameters
    ///
    /// - `self`: Shared cleanup concurrency pool.
    pub(crate) fn try_acquire(self: &Arc<Self>) -> Result<CleanupConcurrencyPermit, ExecutorError> {
        let mut active = lock(&self.active);
        if *active >= self.limit {
            return Err(ExecutorError::Full);
        }
        *active += 1;
        Ok(CleanupConcurrencyPermit { pool: Arc::clone(self) })
    }

    /// Installs the callback used to resume the cleanup pump after a release.
    ///
    /// # Parameters
    ///
    /// - `callback`: Callback invoked after a cleanup permit is released.
    pub(crate) fn set_capacity_callback(&self, callback: Arc<dyn Fn() + Send + Sync + 'static>) {
        *lock(&self.capacity_callback) = Some(callback);
    }
}
