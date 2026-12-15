// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::error::Error;
use std::fmt;

/// Reason a resource lookup could not produce a reference.
///
/// # Examples
///
/// A stale key cannot be reused, while a scope-ending error is a lifecycle
/// result for the existing lookup attempt:
///
/// ```
/// use qubit_operation::ResourceLookupError;
///
/// fn key_is_stale(error: ResourceLookupError) -> bool {
///     matches!(error, ResourceLookupError::StaleKey)
/// }
///
/// assert!(key_is_stale(ResourceLookupError::StaleKey));
/// assert!(!key_is_stale(ResourceLookupError::ScopeEnded));
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResourceLookupError {
    /// The owning scope has ended.
    ScopeEnded,
    /// The owning scope has been stopped.
    Stopped,
    /// The key identifies a resource owned by another scope.
    WrongScope,
    /// The key generation no longer matches the resource slot.
    StaleKey,
}

/// Formats this public error for display.
impl fmt::Display for ResourceLookupError {
    /// Writes the concise diagnostic text.
    ///
    /// # Parameters
    ///
    /// - `f`: Formatter that receives the diagnostic text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ScopeEnded => "resource scope has ended",
            Self::Stopped => "resource scope has been stopped",
            Self::WrongScope => "resource belongs to another scope",
            Self::StaleKey => "resource key is stale",
        })
    }
}

/// Implements the standard error trait.
impl Error for ResourceLookupError {}
