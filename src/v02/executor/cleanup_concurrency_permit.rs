// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use super::CleanupConcurrency;
use super::lock;
use super::notify_capacity;

/// One active cleanup slot whose drop resumes queued cleanup work.
pub(crate) struct CleanupConcurrencyPermit {
    /// Shared permit pool decremented when this permit is released.
    pub(super) pool: std::sync::Arc<CleanupConcurrency>,
}

impl Drop for CleanupConcurrencyPermit {
    /// Returns this slot and wakes the cleanup pump.
    ///
    /// # Parameters
    ///
    /// - `self`: Active cleanup slot being released.
    fn drop(&mut self) {
        {
            let mut active = lock(&self.pool.active);
            *active -= 1;
        }
        notify_capacity(&self.pool.capacity_callback);
    }
}
