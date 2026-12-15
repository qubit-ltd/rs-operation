// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::future::Future;

use super::CleanupConcurrencyPermit;
use super::PortablePermit;

/// Pre-reserved async executor and manager-wide cleanup concurrency capacity.
pub(crate) struct CleanupAsyncPermit {
    /// Reserved slot in the portable cleanup executor.
    pub(super) executor: PortablePermit,
    /// Shared manager-level cleanup concurrency slot.
    pub(super) concurrency: Option<CleanupConcurrencyPermit>,
}

impl CleanupAsyncPermit {
    /// Submits a future and releases cleanup concurrency when it completes.
    ///
    /// # Type Parameters
    ///
    /// - `F`: Async cleanup future submitted to the executor.
    ///
    /// # Parameters
    ///
    /// - `self`: Permit retaining executor and manager cleanup capacity.
    /// - `future`: Cleanup future to drive.
    pub(crate) fn spawn<F>(mut self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let concurrency = self.concurrency.take().expect("cleanup permit is active");
        self.executor.spawn(async move {
            let _concurrency = concurrency;
            future.await;
        });
    }
}
