// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;

use super::StopState;
use super::lock;
use crate::v02::internal::notify::wake_isolated;
use crate::v02::operation::OperationCore;
use crate::v02::report::StopReason;

/// A cancellation node shared with its descendants.
pub(in crate::v02::context) struct StopNode {
    /// Stop reason, descendant references, and observers for this node.
    pub(in crate::v02::context) state: Mutex<StopState>,
    /// Operation facts updated when this node accepts the first stop.
    operation: Mutex<Option<Weak<OperationCore>>>,
}

impl StopNode {
    /// Creates a stop node with no reason, descendants, or observers.
    pub(in crate::v02::context) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(StopState {
                reason: None,
                children: Vec::new(),
                waiters: Vec::new(),
                next_waiter: 1,
            }),
            operation: Mutex::new(None),
        })
    }

    /// Binds operation facts and catches up with a stop accepted earlier.
    ///
    /// # Parameters
    ///
    /// - `operation`: The core whose lifecycle facts this node updates.
    pub(in crate::v02::context) fn bind_operation(&self, operation: &Arc<OperationCore>) {
        *lock(&self.operation) = Some(Arc::downgrade(operation));
        if let Some(reason) = self.reason() {
            self.record_operation_stop(reason);
        }
    }

    /// Records this node's accepted stop in the linked operation core.
    ///
    /// # Parameters
    ///
    /// - `reason`: The first stop reason accepted by this node.
    fn record_operation_stop(&self, reason: StopReason) {
        if let Some(operation) = lock(&self.operation).as_ref().and_then(Weak::upgrade) {
            operation.record_stop_reason(reason);
        }
    }

    /// Returns the first stop reason recorded for this node, if any.
    pub(in crate::v02::context) fn reason(&self) -> Option<StopReason> {
        lock(&self.state).reason
    }

    /// Records the first stop reason and propagates stopping to descendants.
    ///
    /// # Parameters
    ///
    /// * `reason` is stored for this node and passed to descendants as
    ///   `ParentStopped`.
    pub(in crate::v02::context) fn request_stop(&self, reason: StopReason) -> bool {
        let (children, waiters) = {
            let mut state = lock(&self.state);
            if state.reason.is_some() {
                return false;
            }
            state.reason = Some(reason);
            state.children.retain(|child| child.strong_count() != 0);
            let children = state.children.iter().filter_map(Weak::upgrade).collect::<Vec<_>>();
            let waiters = std::mem::take(&mut state.waiters);
            (children, waiters)
        };
        self.record_operation_stop(reason);
        for (_, waiter) in waiters {
            wake_isolated(waiter);
        }
        for child in children {
            child.request_stop(StopReason::ParentStopped);
        }
        true
    }
}
