// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use super::super::GroupPermit;

/// Mutex-protected state for a group submission lease.
pub(super) struct GroupLeaseState {
    /// Group capacity permit retained until both completion events arrive.
    pub(super) permit: Option<GroupPermit>,
    /// Whether resource settlement has completed.
    pub(super) settled: bool,
    /// Whether outcome delivery or discard has completed.
    pub(super) delivered: bool,
}
