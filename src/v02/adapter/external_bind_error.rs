// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

//! Errors returned when an external operation binding is claimed.

use std::error::Error;
use std::fmt;

use crate::v02::report::ExecutionFailure;

/// Error returned when an external operation cannot claim its binding.
#[derive(Clone, Debug)]
pub enum ExternalBindError {
    /// This prepared operation has already been bound to another submission.
    AlreadyBound,
    /// Binding failed after the adapter claimed this operation.
    Failed(#[doc = "Execution failure reported when the binding could not complete."] ExecutionFailure),
}

/// Formats this public error for display.
impl fmt::Display for ExternalBindError {
    /// Writes the concise diagnostic text.
    ///
    /// # Parameters
    ///
    /// - `f`: Formatter that receives the diagnostic text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyBound => f.write_str("external operation is already bound"),
            Self::Failed(_) => f.write_str("external operation binding failed"),
        }
    }
}

/// Implements the standard error trait.
impl Error for ExternalBindError {}
