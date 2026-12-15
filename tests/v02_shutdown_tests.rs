// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
use std::future;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc;
use std::time::Duration;

use qubit_atomic::Atomic;
use qubit_operation::AdmissionError;
use qubit_operation::AsyncCleanup;
use qubit_operation::CleanupContext;
use qubit_operation::CleanupFailure;
use qubit_operation::CleanupFuture;
use qubit_operation::CleanupOutcome;
use qubit_operation::CleanupStage;
use qubit_operation::DiagnosticSummary;
use qubit_operation::GroupOptions;
use qubit_operation::ManagerLimits;
use qubit_operation::ManagerOptions;
use qubit_operation::ObservationError;
use qubit_operation::OperationHandle;
use qubit_operation::OperationManager;
use qubit_operation::OperationOptions;
use qubit_operation::OperationOutcome;
use qubit_operation::OutcomeError;
use qubit_operation::RecoveryPhase;
use qubit_operation::RecoveryStore;
use qubit_operation::RecoveryStoreOptions;
use qubit_operation::ResourceId;
use qubit_operation::ResourceScopeOptions;
use qubit_operation::ShutdownMode;
use qubit_operation::ShutdownWait;
use qubit_operation::ThreadPoolExecutorOptions;

#[test]
fn test_drain_closes_roots_and_completes_when_idle() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let shutdown = manager.request_shutdown(ShutdownMode::Drain);
    let result = manager.try_submit(OperationOptions::default(), |_| Ok::<_, ()>(()));
    assert!(matches!(result, Err(error) if error.reason() == AdmissionError::Closed));
    let report = shutdown.wait().unwrap();
    assert_eq!(report.snapshot.active_operations, 0);
    assert_eq!(shutdown.mode(), ShutdownMode::Drain);
    let _ = manager.request_shutdown(ShutdownMode::Cancel);
    assert_eq!(shutdown.mode(), ShutdownMode::Drain);
}

#[test]
fn test_async_shutdown_wait_completes_on_single_thread_executor_while_draining() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let _operation = manager
        .try_submit(OperationOptions::default(), move |_| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let shutdown = manager.request_shutdown(ShutdownMode::Drain).as_async();

    // This minimal executor keeps polling on one thread. The release action is
    // driven only after wait() reports Pending for the active operation.
    let (result_tx, result_rx) = mpsc::channel();
    let _executor = std::thread::spawn(move || {
        let mut release_tx = Some(release_tx);
        let mut waiting = Box::pin(shutdown.wait());
        let mut future = std::pin::pin!(std::future::poll_fn(|cx| match waiting.as_mut().poll(cx) {
            std::task::Poll::Ready(result) => std::task::Poll::Ready(result),
            std::task::Poll::Pending => {
                if let Some(release_tx) = release_tx.take() {
                    release_tx.send(()).unwrap();
                }
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        }));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let result = loop {
            if let std::task::Poll::Ready(result) = future.as_mut().poll(&mut context) {
                break result;
            }
        };
        result_tx.send(result).unwrap();
    });

    let result = result_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(result.is_ok());
}

#[test]
fn test_root_capacity_wait_is_interrupted_by_drain_and_cancel() {
    for mode in [ShutdownMode::Drain, ShutdownMode::Cancel] {
        let manager = OperationManager::new(ManagerOptions {
            limits: ManagerLimits {
                active_operations: 1,
                ..ManagerLimits::default()
            },
            ..ManagerOptions::default()
        })
        .unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let mut held = manager
            .try_submit(OperationOptions::default(), move |_| {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok::<_, ()>(())
            })
            .unwrap();
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let body_owner = Arc::new(());
        let body = move |_| {
            let _ = &body_owner;
            async { Ok::<_, ()>(()) }
        };
        let async_manager = manager.as_async();
        let mut waiting = std::pin::pin!(async_manager.submit(OperationOptions::default(), body));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(matches!(waiting.as_mut().poll(&mut context), std::task::Poll::Pending));

        let shutdown = manager.request_shutdown(mode);
        let error = match waiting.as_mut().poll(&mut context) {
            std::task::Poll::Ready(Err(error)) => error,
            _ => panic!("shutdown should interrupt root admission"),
        };
        let (reason, returned_body) = error.into_parts();
        assert_eq!(reason, AdmissionError::Closed);
        drop(returned_body);

        release_tx.send(()).unwrap();
        let _ = held.wait_outcome().unwrap();
        let _ = shutdown.wait().unwrap();
    }
}

#[test]
fn test_shutdown_wait_for_max_on_empty_manager_completes() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let shutdown = manager.request_shutdown(ShutdownMode::Drain);
    assert!(matches!(
        shutdown.wait_for(Duration::MAX).unwrap(),
        ShutdownWait::Completed(_)
    ));
}

#[test]
fn test_shutdown_wait_for_max_waits_for_active_manager() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |_| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let shutdown = manager.request_shutdown(ShutdownMode::Drain);
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        release_tx.send(()).unwrap();
    });
    assert!(matches!(
        shutdown.wait_for(Duration::MAX).unwrap(),
        ShutdownWait::Completed(_)
    ));
    release.join().unwrap();
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
}

#[test]
fn test_sync_manager_self_wait_returns_would_deadlock() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let inside = manager.clone();
    let (result_tx, result_rx) = mpsc::channel();
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |_| {
            let shutdown = inside.request_shutdown(ShutdownMode::Drain);
            assert!(matches!(
                shutdown.wait_for(Duration::ZERO).unwrap(),
                ShutdownWait::Pending(_)
            ));
            result_tx.send(shutdown.wait()).unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(matches!(
        result_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        Err(ObservationError::WouldDeadlock)
    ));
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
}

#[test]
fn test_single_sync_worker_self_waits_and_submit_return_would_deadlock() {
    let manager = OperationManager::new(ManagerOptions {
        limits: ManagerLimits {
            active_operations: 1,
            ..ManagerLimits::default()
        },
        sync_executor: ThreadPoolExecutorOptions {
            worker_count: 1,
            ..ThreadPoolExecutorOptions::default()
        },
        ..ManagerOptions::default()
    })
    .unwrap();
    let inside = manager.clone();
    let (handle_tx, handle_rx) = mpsc::channel::<OperationHandle<(), ()>>();
    let (result_tx, result_rx) = mpsc::channel();
    let operation = manager
        .try_submit(OperationOptions::default(), move |_| {
            let mut own_handle = handle_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let outcome_wait = own_handle.wait_outcome();
            let settlement_wait = own_handle.wait_settlement();
            let timed_settlement_wait = own_handle.wait_settlement_for(Duration::ZERO);
            let marker = Arc::new(());
            let marker_body = Arc::clone(&marker);
            let submit_error = match inside.submit(OperationOptions::default(), move |_| {
                let _marker = marker_body;
                Ok::<_, ()>(())
            }) {
                Ok(_) => panic!("full sync worker submission must be rejected"),
                Err(error) => error,
            };
            let (submit_reason, returned_body) = submit_error.into_parts();
            let body_preserved = Arc::strong_count(&marker) == 2;
            drop(returned_body);
            result_tx
                .send((
                    outcome_wait,
                    settlement_wait,
                    timed_settlement_wait,
                    submit_reason,
                    body_preserved,
                ))
                .unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    handle_tx.send(operation).unwrap();
    let (outcome_wait, settlement_wait, timed_settlement_wait, submit_reason, body_preserved) =
        result_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(matches!(outcome_wait, Err(OutcomeError::WouldDeadlock)));
    assert!(matches!(settlement_wait, Err(ObservationError::WouldDeadlock)));
    assert!(matches!(timed_settlement_wait, Err(ObservationError::WouldDeadlock)));
    assert_eq!(submit_reason, AdmissionError::WouldDeadlock);
    assert!(body_preserved);
}

#[test]
fn test_sync_operation_can_wait_for_an_independent_manager() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let observed = OperationManager::new(ManagerOptions::default()).unwrap();
    let (result_tx, result_rx) = mpsc::channel();
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |_| {
            let shutdown = observed.request_shutdown(ShutdownMode::Drain);
            result_tx.send(shutdown.wait()).unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(result_rx.recv_timeout(Duration::from_secs(5)).unwrap().is_ok());
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
}

#[test]
fn test_sync_group_self_wait_returns_would_deadlock() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let group = manager.group(GroupOptions { capacity: 1 }).unwrap();
    let inside = group.clone();
    let (result_tx, result_rx) = mpsc::channel();
    let mut operation = group
        .try_submit(OperationOptions::default(), move |_| {
            let shutdown = inside.request_shutdown(ShutdownMode::Drain);
            assert!(matches!(
                shutdown.wait_for(Duration::ZERO).unwrap(),
                ShutdownWait::Pending(_)
            ));
            result_tx.send(shutdown.wait()).unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(matches!(
        result_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        Err(ObservationError::WouldDeadlock)
    ));
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
}

#[test]
fn test_group_operation_can_wait_for_an_independent_group() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let running = manager.group(GroupOptions { capacity: 1 }).unwrap();
    let observed = manager.group(GroupOptions { capacity: 1 }).unwrap();
    let (result_tx, result_rx) = mpsc::channel();
    let mut operation = running
        .try_submit(OperationOptions::default(), move |_| {
            let shutdown = observed.request_shutdown(ShutdownMode::Drain);
            result_tx.send(shutdown.wait()).unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(result_rx.recv_timeout(Duration::from_secs(5)).unwrap().is_ok());
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
}

#[test]
fn test_async_manager_self_wait_returns_would_deadlock() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let inside = manager.as_async();
    let (result_tx, result_rx) = mpsc::channel();
    let mut operation = manager
        .as_async()
        .try_submit(OperationOptions::default(), move |_| async move {
            let shutdown = inside.request_shutdown(ShutdownMode::Drain);
            result_tx.send(shutdown.wait().await).unwrap();
            Ok::<_, ()>(())
        })
        .unwrap()
        .into_sync();
    assert!(matches!(
        result_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        Err(ObservationError::WouldDeadlock)
    ));
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
}

#[test]
fn test_async_group_self_wait_returns_would_deadlock() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let group = manager.group(GroupOptions { capacity: 1 }).unwrap().as_async();
    let inside = group.clone();
    let (result_tx, result_rx) = mpsc::channel();
    let mut operation = group
        .try_submit(OperationOptions::default(), move |_| async move {
            let shutdown = inside.request_shutdown(ShutdownMode::Drain);
            result_tx.send(shutdown.wait().await).unwrap();
            Ok::<_, ()>(())
        })
        .unwrap()
        .into_sync();
    assert!(matches!(
        result_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        Err(ObservationError::WouldDeadlock)
    ));
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
}

#[test]
fn test_drain_rejects_new_roots_but_keeps_open_descendants_admissible() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (bound_tx, bound_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let mut parent = manager
        .try_submit(OperationOptions::default(), move |scope| {
            bound_tx.send(scope.manager()).unwrap();
            release_rx.recv().unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    let bound = bound_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let shutdown = manager.request_shutdown(ShutdownMode::Drain);
    assert!(matches!(
        manager.try_submit(OperationOptions::default(), |_| Ok::<_, ()>(())),
        Err(error) if error.reason() == AdmissionError::Closed
    ));
    let mut child = bound
        .try_submit(OperationOptions::default(), |_| Ok::<_, ()>(()))
        .unwrap();
    assert!(matches!(child.wait_outcome().unwrap(), OperationOutcome::Succeeded(())));
    release_tx.send(()).unwrap();
    assert!(matches!(
        parent.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
    parent.wait_settlement().unwrap();
    assert!(matches!(
        shutdown.wait_for(Duration::from_secs(5)).unwrap(),
        ShutdownWait::Completed(_)
    ));
}

#[test]
fn test_cancel_waits_for_noninterruptible_body_to_return() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |_| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let shutdown = manager.request_shutdown(ShutdownMode::Cancel);
    assert!(matches!(
        shutdown.wait_for(Duration::ZERO).unwrap(),
        ShutdownWait::Pending(_)
    ));
    release_tx.send(()).unwrap();
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Stopped(_)
    ));
    operation.wait_settlement().unwrap();
    assert!(matches!(
        shutdown.wait_for(Duration::from_secs(5)).unwrap(),
        ShutdownWait::Completed(_)
    ));
}

struct FailingCleanup(Arc<Mutex<Option<ResourceId>>>);

struct PanickingCleanup {
    calls: Atomic<usize>,
    resource_id: Arc<Mutex<Option<ResourceId>>>,
    panic_on_retry: bool,
    retry_started: Option<mpsc::Sender<()>>,
}

impl AsyncCleanup<usize> for PanickingCleanup {
    fn cleanup(self: Arc<Self>, resource: usize, _context: CleanupContext) -> CleanupFuture<usize> {
        Box::pin(async move {
            if self.calls.seq_cst().fetch_add(1) == 0 {
                return CleanupOutcome::Failed {
                    failure: CleanupFailure {
                        resource_id: self.resource_id.lock().unwrap().unwrap(),
                        stage: CleanupStage::AsyncRelease,
                        summary: DiagnosticSummary::new("retry required"),
                        source: None,
                    },
                    resource,
                };
            }
            if self.panic_on_retry {
                std::panic::panic_any(String::from("cleanup future panicked before confirming release"));
            }
            if let Some(started) = &self.retry_started {
                let _ = started.send(());
            }
            std::future::pending::<CleanupOutcome<usize>>().await
        })
    }
}

impl AsyncCleanup<usize> for FailingCleanup {
    fn cleanup(self: Arc<Self>, resource: usize, _context: CleanupContext) -> CleanupFuture<usize> {
        Box::pin(future::ready(CleanupOutcome::Failed {
            failure: CleanupFailure {
                resource_id: self.0.lock().unwrap().unwrap(),
                stage: CleanupStage::AsyncRelease,
                summary: DiagnosticSummary::new("retry required"),
                source: None,
            },
            resource,
        }))
    }
}

#[test]
fn test_panicking_cleanup_future_is_published_as_unconfirmed_recovery() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let resource_id = Arc::new(Mutex::new(None));
    let cleanup_resource_id = Arc::clone(&resource_id);
    let completion = manager
        .run_and_settle(OperationOptions::default(), move |scope| {
            let resources = scope.resource_scope(ResourceScopeOptions { capacity: 1 }).unwrap();
            let resource = resources
                .manage_with(
                    17usize,
                    Arc::new(PanickingCleanup {
                        calls: Atomic::<usize>::new(0),
                        resource_id: Arc::clone(&cleanup_resource_id),
                        panic_on_retry: true,
                        retry_started: None,
                    }),
                )
                .unwrap();
            *cleanup_resource_id.lock().unwrap() = Some(resource.id());
            drop(resource);
            Ok::<_, ()>(())
        })
        .unwrap();

    assert_eq!(completion.settlement.recovery_count, 1);
    let recovery = &completion.settlement.recoveries[0];
    assert_eq!(recovery.snapshot().phase, RecoveryPhase::Pending);
    assert_eq!(
        recovery.try_retry().unwrap().wait().unwrap().recovery.phase,
        RecoveryPhase::Unconfirmed
    );
    assert_eq!(recovery.snapshot().phase, RecoveryPhase::Unconfirmed);
    assert!(matches!(
        recovery.try_retry(),
        Err(qubit_operation::RetryError::ExecutorUnavailable)
    ));

    let resource_id = Arc::new(Mutex::new(None));
    let cleanup_resource_id = Arc::clone(&resource_id);
    let (retry_started, retry_started_rx) = mpsc::channel();
    let completion = manager
        .run_and_settle(OperationOptions::default(), move |scope| {
            let resources = scope.resource_scope(ResourceScopeOptions { capacity: 1 }).unwrap();
            let resource = resources
                .manage_with(
                    18usize,
                    Arc::new(PanickingCleanup {
                        calls: Atomic::<usize>::new(0),
                        resource_id: Arc::clone(&cleanup_resource_id),
                        panic_on_retry: false,
                        retry_started: Some(retry_started),
                    }),
                )
                .unwrap();
            *cleanup_resource_id.lock().unwrap() = Some(resource.id());
            drop(resource);
            Ok::<_, ()>(())
        })
        .unwrap();
    let recovery = &completion.settlement.recoveries[0];
    let attempt = recovery.try_retry().unwrap();
    let async_attempt = attempt.as_async();
    let mut wait = Box::pin(async_attempt.wait());
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(std::future::Future::poll(wait.as_mut(), &mut context).is_pending());
    retry_started_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("retry cleanup should have started");
    drop(wait);
    assert_eq!(recovery.snapshot().phase, RecoveryPhase::Unconfirmed);
    assert!(matches!(
        recovery.try_retry(),
        Err(qubit_operation::RetryError::ExecutorUnavailable)
    ));
}

struct ReadyWithPanickingDrop(bool);

impl Future for ReadyWithPanickingDrop {
    type Output = CleanupOutcome<usize>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        _context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.0 = true;
        std::task::Poll::Ready(CleanupOutcome::Released)
    }
}

impl Drop for ReadyWithPanickingDrop {
    fn drop(&mut self) {
        if self.0 {
            panic!("cleanup future destructor panicked after release outcome");
        }
    }
}

struct PanickingFutureDropCleanup;

impl AsyncCleanup<usize> for PanickingFutureDropCleanup {
    fn cleanup(self: Arc<Self>, _resource: usize, _context: CleanupContext) -> CleanupFuture<usize> {
        Box::pin(ReadyWithPanickingDrop(false))
    }
}

#[test]
fn test_async_cleanup_future_drop_panic_retains_capacity_and_shutdown_completes() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let completion = manager
        .run_and_settle(OperationOptions::default(), move |scope| {
            let resources = scope.resource_scope(ResourceScopeOptions { capacity: 1 }).unwrap();
            let resource = resources
                .manage_with(23usize, Arc::new(PanickingFutureDropCleanup))
                .unwrap();
            drop(resource);
            Ok::<_, ()>(())
        })
        .unwrap();

    assert_eq!(
        completion.settlement.status,
        qubit_operation::SettlementStatus::RecoveryRequired
    );
    assert_eq!(completion.settlement.recovery_count, 1);
    let recovery = completion.settlement.recoveries[0].clone();
    assert_eq!(recovery.snapshot().phase, RecoveryPhase::Unconfirmed);
    let shutdown = manager.request_shutdown(ShutdownMode::Drain);
    assert_eq!(shutdown.snapshot().recovery_groups, 1);
    let store = RecoveryStore::new(RecoveryStoreOptions::default()).unwrap();
    recovery.transfer_to(&store).unwrap();
    let report = shutdown.wait().unwrap();
    assert_eq!(report.snapshot.recovery_groups, 0);
}

#[test]
fn test_recovery_blocks_shutdown_until_signed_transfer() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let resource_id = Arc::new(Mutex::new(None));
    let body_resource_id = Arc::clone(&resource_id);
    let completion = manager
        .run_and_settle(OperationOptions::default(), move |scope| {
            let resources = scope.resource_scope(ResourceScopeOptions { capacity: 1 }).unwrap();
            let resource = resources
                .manage_with(17usize, Arc::new(FailingCleanup(Arc::clone(&body_resource_id))))
                .unwrap();
            *body_resource_id.lock().unwrap() = Some(resource.id());
            drop(resource);
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(completion.settlement.recovery_count, 1);
    let recovery = completion.settlement.recoveries[0].clone();
    let resource_id = resource_id.lock().unwrap().expect("cleanup recorded the resource ID");
    assert_eq!(recovery.snapshot().resources.as_ref(), [resource_id]);
    let retry_report = recovery.try_retry().unwrap().wait().unwrap();
    assert_eq!(retry_report.recovery.resources.as_ref(), [resource_id]);
    assert!(!retry_report.failures.is_empty());
    assert!(
        retry_report
            .failures
            .iter()
            .all(|failure| failure.resource_id == resource_id)
    );
    let shutdown = manager.request_shutdown(ShutdownMode::Drain);
    assert_eq!(shutdown.snapshot().recovery_groups, 1);
    assert!(matches!(
        shutdown.wait_for(Duration::ZERO).unwrap(),
        ShutdownWait::Pending(snapshot) if snapshot.recovery_groups == 1
    ));

    let store = RecoveryStore::new(RecoveryStoreOptions::default()).unwrap();
    let transfer = recovery.transfer_to(&store).unwrap();
    assert_eq!(transfer.recovery, recovery.id());
    assert!(store.contains(recovery.id()));
    assert!(matches!(
        shutdown.wait_for(Duration::from_secs(2)).unwrap(),
        ShutdownWait::Completed(report) if report.snapshot.recovery_groups == 0
    ));
}

#[test]
fn test_dropped_retry_attempt_keeps_manager_and_group_recovery_until_transfer() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let group = manager.group(GroupOptions { capacity: 1 }).unwrap();
    let resource_id = Arc::new(Mutex::new(None));
    let body_resource_id = Arc::clone(&resource_id);
    let completion = group
        .run_and_settle(OperationOptions::default(), move |scope| {
            let resources = scope.resource_scope(ResourceScopeOptions { capacity: 1 }).unwrap();
            let resource = resources
                .manage_with(19usize, Arc::new(FailingCleanup(Arc::clone(&body_resource_id))))
                .unwrap();
            *body_resource_id.lock().unwrap() = Some(resource.id());
            drop(resource);
            Ok::<_, ()>(())
        })
        .unwrap();
    let recovery = completion.settlement.recoveries[0].clone();
    let attempt = recovery.try_retry().unwrap();
    drop(attempt);

    assert_eq!(recovery.snapshot().phase, RecoveryPhase::Unconfirmed);
    assert!(matches!(
        recovery.try_retry(),
        Err(qubit_operation::RetryError::ExecutorUnavailable)
    ));
    let shutdown = manager.request_shutdown(ShutdownMode::Drain);
    let manager_snapshot = shutdown.snapshot();
    assert_eq!(manager_snapshot.recovery_groups, 1);
    assert_eq!(manager_snapshot.unconfirmed_users, 1);
    assert_eq!(
        group.request_shutdown(ShutdownMode::Drain).snapshot().recovery_groups,
        1
    );
    assert!(group.recovery_handles_snapshot().contains(&recovery));

    assert!(matches!(
        shutdown.wait_for(Duration::ZERO).unwrap(),
        ShutdownWait::Pending(snapshot) if snapshot.recovery_groups == 1
    ));
    let store = RecoveryStore::new(RecoveryStoreOptions::default()).unwrap();
    recovery.transfer_to(&store).unwrap();
    assert!(matches!(
        shutdown.wait_for(Duration::from_secs(2)).unwrap(),
        ShutdownWait::Completed(report) if report.snapshot.recovery_groups == 0
    ));
}

#[test]
fn test_shutdown_can_upgrade_not_reopen() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let drain = manager.request_shutdown(ShutdownMode::Drain);
    assert_eq!(drain.mode(), ShutdownMode::Drain);
    let cancel = manager.request_shutdown(ShutdownMode::Cancel);
    assert_eq!(cancel.mode(), ShutdownMode::Cancel);
    manager.close_admission();
    assert_eq!(
        manager.request_shutdown(ShutdownMode::Drain).mode(),
        ShutdownMode::Cancel
    );
    let rejected = manager.try_submit(OperationOptions::default(), |_| Ok::<_, ()>(()));
    assert!(matches!(
        rejected,
        Err(error) if error.reason() == AdmissionError::Closed
    ));
    assert!(matches!(
        cancel.wait_for(Duration::from_secs(2)).unwrap(),
        ShutdownWait::Completed(_)
    ));
    assert_eq!(cancel.mode(), ShutdownMode::Cancel);
    let _ = manager.request_shutdown(ShutdownMode::Drain);
    assert_eq!(cancel.mode(), ShutdownMode::Cancel);
}

#[test]
fn test_bound_manager_shutdown_is_global() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (bound_tx, bound_rx) = mpsc::channel();
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |scope| {
            bound_tx.send(scope.manager()).unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    let bound = bound_rx.recv().unwrap();
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
    let shutdown = bound.request_shutdown(ShutdownMode::Drain);
    let rejected = manager.try_submit(OperationOptions::default(), |_| Ok::<_, ()>(()));
    assert!(matches!(
        rejected,
        Err(error) if error.reason() == AdmissionError::Closed
    ));
    assert!(matches!(
        shutdown.wait_for(Duration::from_secs(2)).unwrap(),
        ShutdownWait::Completed(_)
    ));
}

#[test]
fn test_drain_rejects_root_allows_open_descendants() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (bound_tx, bound_rx) = mpsc::channel();
    let (finish_tx, finish_rx) = mpsc::channel();
    let mut parent = manager
        .try_submit(OperationOptions::default(), move |scope| {
            bound_tx.send(scope.manager()).unwrap();
            finish_rx.recv().unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    let shutdown = manager.request_shutdown(ShutdownMode::Drain);
    assert!(matches!(
        manager.try_submit(OperationOptions::default(), |_| Ok::<_, ()>(())),
        Err(error) if error.reason() == AdmissionError::Closed
    ));
    let bound = bound_rx.recv().unwrap();
    let mut child = bound
        .try_submit(OperationOptions::default(), |_| Ok::<_, ()>(()))
        .unwrap();
    assert!(matches!(child.wait_outcome().unwrap(), OperationOutcome::Succeeded(())));
    finish_tx.send(()).unwrap();
    assert!(matches!(
        parent.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
    parent.wait_settlement().unwrap();
    assert!(matches!(
        shutdown.wait_for(Duration::from_secs(2)).unwrap(),
        ShutdownWait::Completed(_)
    ));
}

#[test]
fn test_cancel_blocks_commit_and_propagates() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (bound_tx, bound_rx) = mpsc::channel();
    let (finish_tx, finish_rx) = mpsc::channel();
    let mut parent = manager
        .try_submit(OperationOptions::default(), move |scope| {
            bound_tx.send(scope.manager()).unwrap();
            finish_rx.recv().unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    let bound = bound_rx.recv().unwrap();
    let shutdown = manager.request_shutdown(ShutdownMode::Cancel);
    assert!(matches!(
        bound.try_submit(OperationOptions::default(), |_| Ok::<_, ()>(())),
        Err(error) if error.reason() == AdmissionError::Stopped
    ));
    finish_tx.send(()).unwrap();
    assert!(matches!(parent.wait_outcome().unwrap(), OperationOutcome::Stopped(_)));
    parent.wait_settlement().unwrap();
    assert!(matches!(
        shutdown.wait_for(Duration::from_secs(2)).unwrap(),
        ShutdownWait::Completed(_)
    ));
}
