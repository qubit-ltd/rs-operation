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

    /// Submits a future and runs `on_complete` after cleanup capacity is
    /// released.
    ///
    /// # Type Parameters
    ///
    /// - `F`: Async cleanup future submitted to the executor.
    /// - `C`: Completion callback run after task cleanup.
    ///
    /// # Parameters
    ///
    /// - `self`: Permit retaining executor and manager cleanup capacity.
    /// - `future`: Cleanup future to drive.
    /// - `on_complete`: One-shot callback run after executor cleanup.
    pub(crate) fn spawn_with_on_complete<F, C>(mut self, future: F, on_complete: C)
    where
        F: Future<Output = ()> + Send + 'static,
        C: FnOnce() + Send + 'static,
    {
        let concurrency = self.concurrency.take().expect("cleanup permit is active");
        self.executor.spawn_with_on_complete(
            async move {
                let _concurrency = concurrency;
                future.await;
            },
            on_complete,
        );
    }
}
