// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

/// Allocates process-wide nonce values for resource transfer receipts.
///
/// The counter is incremented atomically by concurrent transfers. Relaxed
/// ordering is sufficient because it provides identifier allocation without
/// publishing or synchronizing any other state.
use qubit_atomic::Atomic;
pub(in crate::v02::resource::transfer) static NEXT_TRANSFER_NONCE: Atomic<u64> = Atomic::<u64>::const_new(1);
