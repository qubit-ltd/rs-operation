// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::panic;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use super::PoolInner;
use super::lock;
use super::notify_capacity;
use crate::v02::manager::core::dispose_panic_payload;

/// Releases pool accounting after one dequeued job exits.
pub(in crate::v02::executor) struct PoolJobCompletion(
    /// Pool state whose outstanding-job reservation this guard returns.
    Arc<PoolInner>,
);

/// Constructs the guard that returns one pool reservation.
impl PoolJobCompletion {
    /// Creates a completion guard for a job owned by `inner`.
    ///
    /// # Parameters
    ///
    /// * `inner` is the pool state whose reservation the guard returns.
    pub(in crate::v02::executor) fn new(inner: Arc<PoolInner>) -> Self {
        Self(inner)
    }
}

impl Drop for PoolJobCompletion {
    /// Returns the outstanding slot and wakes shutdown/capacity observers.
    fn drop(&mut self) {
        let mut state = lock(&self.0.state);
        state.outstanding -= 1;
        drop(state);
        self.0.changed.notify_all();
        self.0.work_available.notify_all();
        if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| notify_capacity(&self.0.capacity_callback))) {
            dispose_panic_payload(payload);
        }
    }
}
