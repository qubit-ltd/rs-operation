// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;

use qubit_atomic::Atomic;

use super::PortableInner;
use super::PortableTask;
use super::lock;
use super::notify_capacity;

/// A pre-reserved portable task slot.
pub(crate) struct PortablePermit {
    /// Executor whose bounded task capacity this permit reserves.
    pub(in crate::v02::executor) inner: Arc<PortableInner>,
    /// Whether dropping this permit must return its reserved slot.
    pub(in crate::v02::executor) active: bool,
}

impl PortablePermit {
    /// Returns an unused reservation without notifying the external capacity
    /// observer.
    pub(in crate::v02::executor) fn cancel_without_notify(mut self) {
        self.active = false;
        let mut state = lock(&self.inner.state);
        state.tasks -= 1;
        drop(state);
        self.inner.ready_available.notify_all();
    }

    /// Submits a future using the capacity held by this permit.
    ///
    /// A reservation remains valid if admission closes after it was acquired.
    ///
    /// # Type Parameters
    ///
    /// - `F`: Future submitted to the portable executor.
    ///
    /// # Parameters
    ///
    /// - `self`: Permit holding a reserved portable task slot.
    /// - `future` is polled by the portable executor until it resolves.
    pub(crate) fn spawn<F>(self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn_inner(future, None);
    }

    /// Submits a future and runs `on_complete` after its executor slot is
    /// released.
    ///
    /// # Type Parameters
    ///
    /// - `F`: Future submitted to the portable executor.
    /// - `C`: Completion callback run after task cleanup.
    ///
    /// # Parameters
    ///
    /// - `self`: Permit holding a reserved portable task slot.
    /// - `future`: Future polled by the portable executor until it resolves.
    /// - `on_complete`: One-shot callback run after the task slot is released.
    pub(crate) fn spawn_with_on_complete<F, C>(self, future: F, on_complete: C)
    where
        F: Future<Output = ()> + Send + 'static,
        C: FnOnce() + Send + 'static,
    {
        self.spawn_inner(future, Some(Box::new(on_complete)));
    }

    /// Registers a future and optional completion hook under the reserved slot.
    ///
    /// # Type Parameters
    ///
    /// - `F`: Sendable future retained by the portable executor until
    ///   completion.
    ///
    /// # Parameters
    ///
    /// - `self`: Permit owning the previously reserved task slot.
    /// - `future`: Work polled by the executor.
    /// - `on_complete`: Optional hook run after the task releases its slot.
    fn spawn_inner<F>(mut self, future: F, on_complete: Option<Box<dyn FnOnce() + Send + 'static>>)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut state = lock(&self.inner.state);
        // A reservation made before close remains valid and must be honored.
        let task = Arc::new(PortableTask {
            executor: Arc::downgrade(&self.inner),
            future: Mutex::new(Some(Box::pin(future))),
            on_complete: Mutex::new(on_complete),
            queued: Atomic::new(true),
            completed: Atomic::new(false),
        });
        state.active.push(Arc::clone(&task));
        state.ready.push_back(Arc::clone(&task));
        self.active = false;
        drop(state);
        self.inner.ready_available.notify_one();
    }
}

impl Drop for PortablePermit {
    /// Returns the reserved slot if the permit was dropped without submission.
    fn drop(&mut self) {
        if self.active {
            let mut state = lock(&self.inner.state);
            state.tasks -= 1;
            drop(state);
            self.inner.ready_available.notify_all();
            notify_capacity(&self.inner.capacity_callback);
        }
    }
}
