// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use qubit_operation::ClockDomainId;
use qubit_operation::DiagnosticSummary;
use qubit_operation::GroupBindingError;
use qubit_operation::ManagerLimits;
use qubit_operation::ManagerOptions;
use qubit_operation::OperationOptions;
use qubit_operation::RunError;
use qubit_operation::ScopeLimits;
use qubit_operation::SubmitError;

#[test]
fn test_display_identifies_each_group_binding_failure() {
    for (error, expected) in [
        (GroupBindingError::WrongManager, "WrongManager"),
        (GroupBindingError::Closed, "Closed"),
        (GroupBindingError::ScopeEnded, "ScopeEnded"),
        (GroupBindingError::CapacityExceeded, "CapacityExceeded"),
    ] {
        assert_eq!(error.to_string(), expected);
    }
}

#[test]
fn test_diagnostic_summary_truncates_only_at_utf8_boundaries() {
    let text = format!("{}é", "a".repeat(255));
    let summary = DiagnosticSummary::new(&text);

    assert_eq!(summary.as_str().len(), 255);
    assert!(summary.is_truncated());
    assert!(summary.as_str().is_char_boundary(summary.as_str().len()));
}

#[test]
fn test_clock_domain_ids_are_unique() {
    let first = ClockDomainId::new_unique();
    let second = ClockDomainId::new_unique();
    assert_ne!(first, second);
}

#[test]
fn test_default_limits_match_the_contract() {
    let manager = ManagerLimits::default();
    assert_eq!((manager.active_operations, manager.queued_operations), (4, 64));
    assert_eq!((manager.admission_waiters, manager.unconsumed_outcomes), (64, 64));
    assert_eq!((manager.cleanup_concurrency, manager.diagnostic_events), (4, 256));
    assert_eq!(
        ScopeLimits::default(),
        ScopeLimits {
            child_operations: 64,
            resources: 128,
            resource_scopes: 64,
            effect_records: 64
        }
    );
    assert_eq!(ManagerOptions::default().async_executor.task_capacity, 68);
    assert_eq!(OperationOptions::default().limits.resources, 128);
}

#[test]
fn test_submit_error_does_not_require_the_body_to_implement_debug() {
    struct NotDebug;
    fn assert_error<T: std::error::Error>() {}
    assert_error::<SubmitError<NotDebug>>();
    assert_error::<RunError<NotDebug>>();
}

#[test]
fn test_public_errors_implement_display_and_error_without_debug_payload_bounds() {
    use std::error::Error;
    use std::fmt::Display;
    use std::marker::PhantomData;

    use qubit_operation::ExternalBindError;
    use qubit_operation::ManageResourceError;
    use qubit_operation::ManageWithError;
    use qubit_operation::RecoveryStoreShutdownError;
    use qubit_operation::ResourceCommitError;
    use qubit_operation::ResourceCommitWithError;
    use qubit_operation::ResourceLookupError;

    struct NotDebug(PhantomData<()>);

    fn require_error<E: Error + Display>() {}
    require_error::<ManageResourceError<NotDebug>>();
    require_error::<ManageWithError<NotDebug, NotDebug>>();
    require_error::<ResourceCommitError<NotDebug>>();
    require_error::<ResourceCommitWithError<NotDebug, NotDebug>>();

    let lookup = ResourceLookupError::StaleKey;
    assert_eq!(lookup.to_string(), "resource key is stale");
    let lookup_error: &dyn Error = &lookup;
    assert_eq!(lookup_error.to_string(), "resource key is stale");
    assert!(lookup_error.source().is_none());
    let bind = ExternalBindError::AlreadyBound;
    assert_eq!(bind.to_string(), "external operation is already bound");
    let bind_error: &dyn Error = &bind;
    assert_eq!(bind_error.to_string(), "external operation is already bound");
    assert!(bind_error.source().is_none());
    let shutdown = RecoveryStoreShutdownError::ExecutorUnavailable;
    assert_eq!(shutdown.to_string(), "recovery store executor is unavailable");
    let shutdown_error: &dyn Error = &shutdown;
    assert_eq!(shutdown_error.to_string(), "recovery store executor is unavailable");
    assert!(shutdown_error.source().is_none());

    // The generic error implementations are usable as trait objects without
    // imposing Debug or Display on retained payloads.
    fn as_error(error: &dyn Error) -> String {
        error.to_string()
    }
    assert_eq!(as_error(&lookup), "resource key is stale");
}
