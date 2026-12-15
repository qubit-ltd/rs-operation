// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::sync::Arc;
use std::sync::Mutex;

use super::super::GroupPermit;
use super::super::lock;
use super::group_lease_state::GroupLeaseState;
use crate::v02::manager::core::SubmissionLease;
use crate::v02::operation::OutcomeDelivery;

/// Tracks settlement while retaining any new group capacity until both the
/// outcome and settlement are complete.
#[must_use = "retain the lease until the operation outcome and settlement finish"]
pub(crate) struct GroupLease {
    /// Underlying lifecycle lease that receives every operation event.
    inner: Arc<dyn SubmissionLease>,
    /// Mutex-protected group permit and completion state.
    state: Mutex<GroupLeaseState>,
}

impl GroupLease {
    /// Wraps a submission lease with a permit released after both completion
    /// signals.
    ///
    /// # Parameters
    ///
    /// - `inner`: Lifecycle lease that receives operation events.
    /// - `permit`: Group capacity reservation retained through settlement and
    ///   outcome delivery.
    pub(crate) fn new(inner: Arc<dyn SubmissionLease>, permit: GroupPermit) -> Self {
        Self {
            inner,
            state: Mutex::new(GroupLeaseState {
                permit: Some(permit),
                settled: false,
                delivered: false,
            }),
        }
    }

    /// Records completion facts and takes the permit when both facts are true.
    ///
    /// # Parameters
    ///
    /// - `settled`: Whether settlement has completed.
    /// - `delivered`: Whether outcome delivery has completed.
    fn update(&self, settled: bool, delivered: bool) {
        let permit = {
            let mut state = lock(&self.state);
            state.settled |= settled;
            state.delivered |= delivered;
            if state.settled && state.delivered {
                state.permit.take()
            } else {
                None
            }
        };
        drop(permit);
    }
}

impl SubmissionLease for GroupLease {
    /// Forwards execution completion to the wrapped lifecycle lease.
    #[inline]
    fn execution_finished(&self) {
        self.inner.execution_finished();
    }

    /// Forwards settlement and releases group settlement accounting.
    #[inline]
    fn settlement_finished(&self) {
        self.inner.settlement_finished();
        if let Some(permit) = lock(&self.state).permit.as_mut() {
            permit.settlement_finished();
        }
        self.update(true, false);
    }

    /// Forwards outcome delivery and records its completion.
    ///
    /// # Parameters
    ///
    /// - `delivery`: Describes whether the outcome was consumed or discarded.
    #[inline]
    fn outcome_delivered(&self, delivery: OutcomeDelivery) {
        self.inner.outcome_delivered(delivery);
        self.update(false, true);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;

    use super::GroupLease;
    use crate::v02::manager::core::SubmissionLease;
    use crate::v02::manager::group::GroupCore;
    use crate::v02::operation::OutcomeDelivery;

    struct NoopLease;
    impl SubmissionLease for NoopLease {
        fn execution_finished(&self) {}
        fn settlement_finished(&self) {}
        fn outcome_delivered(&self, _delivery: OutcomeDelivery) {}
    }

    fn lease(group: &Arc<GroupCore>) -> Arc<GroupLease> {
        Arc::new(GroupLease::new(Arc::new(NoopLease), group.reserve(false).unwrap()))
    }

    #[test]
    fn test_group_lease_releases_permit_in_either_completion_order() {
        for settlement_first in [true, false] {
            let group = GroupCore::new(1);
            let lease = lease(&group);
            if settlement_first {
                lease.settlement_finished();
                assert_eq!(group.public_snapshot().active_operations, 1);
                lease.outcome_delivered(OutcomeDelivery::Delivered);
            } else {
                lease.outcome_delivered(OutcomeDelivery::Delivered);
                assert_eq!(group.public_snapshot().active_operations, 1);
                lease.settlement_finished();
            }
            assert_eq!(group.public_snapshot().active_operations, 0);
        }
    }

    #[test]
    fn test_group_lease_concurrent_completion_stress_releases_every_permit() {
        for _ in 0..64 {
            let group = GroupCore::new(1);
            let lease = lease(&group);
            let left = Arc::clone(&lease);
            let right = Arc::clone(&lease);
            let first = thread::spawn(move || left.settlement_finished());
            let second = thread::spawn(move || right.outcome_delivered(OutcomeDelivery::Delivered));
            first.join().unwrap();
            second.join().unwrap();
            assert_eq!(group.public_snapshot().active_operations, 0);
        }
    }
}
