// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use std::any::Any;
use std::future::Future;
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::mpsc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use qubit_atomic::Atomic;
use qubit_operation::AsyncCleanup;
use qubit_operation::AsyncOperationManager;
use qubit_operation::CleanupContext;
use qubit_operation::CleanupFuture;
use qubit_operation::CleanupOutcome;
use qubit_operation::ClockDomainId;
use qubit_operation::ClockSource;
use qubit_operation::Deadline;
use qubit_operation::ManagerOptions;
use qubit_operation::MonotonicTime;
use qubit_operation::OperationManager;
use qubit_operation::OperationOptions;
use qubit_operation::OperationOutcome;
use qubit_operation::ResourceManageErrorKind;
use qubit_operation::ResourceProgress;
use qubit_operation::SettlementWait;
use qubit_operation::ShutdownMode;
use qubit_operation::ShutdownWait;
use qubit_operation::StopReason;
use qubit_operation::StopRequestStatus;
use qubit_operation::TimerRegistration;

struct FixedTestClock(MonotonicTime);

impl ClockSource for FixedTestClock {
    fn now(&self) -> MonotonicTime {
        self.0
    }

    fn register_deadline(&self, _at: MonotonicTime, _wake: Waker) -> Box<dyn TimerRegistration> {
        Box::new(NoopTestTimer)
    }
}

struct NoopTestTimer;

impl TimerRegistration for NoopTestTimer {
    fn cancel(self: Box<Self>) {}
}

#[test]
fn test_manager_clock_reaches_async_observer_and_stop_report() {
    let domain = ClockDomainId::new_unique();
    let now = MonotonicTime::new(domain, 17);
    let manager = OperationManager::new(ManagerOptions {
        clock: Some(Arc::new(FixedTestClock(now))),
        ..ManagerOptions::default()
    })
    .unwrap();
    let async_manager = manager.as_async();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let operation = async_manager
        .try_submit(OperationOptions::default(), move |_| async move {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let observer = operation.observer();
    let mut wait = std::pin::pin!(observer.wait_settlement_until(Deadline::at(MonotonicTime::new(domain, 100))));
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(wait.as_mut().poll(&mut context), Poll::Pending));
    assert_eq!(
        operation.request_stop(StopReason::UserCancelled),
        StopRequestStatus::Accepted
    );
    assert_eq!(observer.snapshot().stop.unwrap().accepted_at, Some(now));
    release_tx.send(()).unwrap();
    let result = loop {
        match wait.as_mut().poll(&mut context) {
            Poll::Ready(Ok(result)) => break result,
            Poll::Ready(Err(error)) => panic!("configured clock should be accepted: {error:?}"),
            Poll::Pending => std::thread::yield_now(),
        }
    };
    assert!(matches!(result, SettlementWait::Ready(_)));
}

struct MarkerCleanup(Arc<Atomic<bool>>);
impl AsyncCleanup<String> for MarkerCleanup {
    fn cleanup(self: Arc<Self>, resource: String, _context: CleanupContext) -> CleanupFuture<String> {
        Box::pin(async move {
            self.0.store_seq_cst(true);
            drop(resource);
            CleanupOutcome::Released
        })
    }
}

struct CountedDrop(Arc<Atomic<usize>>);

impl Drop for CountedDrop {
    fn drop(&mut self) {
        self.0.seq_cst().fetch_add(1);
    }
}

struct ProbeFuture {
    drops: Arc<Atomic<usize>>,
    panic_poll: bool,
    panic_drop: bool,
    return_error: bool,
    panic_error_drop: bool,
    _pin: PhantomPinned,
}

struct DropBomb;

impl Drop for DropBomb {
    fn drop(&mut self) {
        panic!("error value drop failed");
    }
}

impl Future for ProbeFuture {
    type Output = Result<(), Box<dyn Any + Send>>;

    fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_ref().get_ref();
        if this.panic_poll {
            panic!("future poll failed");
        }
        Poll::Ready(if this.return_error {
            Err(if this.panic_error_drop {
                Box::new(DropBomb)
            } else {
                Box::new("ready error")
            })
        } else {
            Ok(())
        })
    }
}

impl Drop for ProbeFuture {
    fn drop(&mut self) {
        self.drops.seq_cst().fetch_add(1);
        if self.panic_drop {
            panic!("future drop failed");
        }
    }
}

#[test]
fn test_real_sync_and_async_managers_run_typed_operations_and_shutdown() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let mut sync = manager
        .try_submit(OperationOptions::default(), |_| Ok::<_, ()>(17usize))
        .unwrap();
    assert!(matches!(sync.wait_outcome().unwrap(), OperationOutcome::Succeeded(17)));
    assert!(sync.wait_settlement().unwrap().all_released());
    assert!(matches!(
        manager
            .request_shutdown(ShutdownMode::Drain)
            .wait_for(Duration::from_secs(3))
            .unwrap(),
        ShutdownWait::Completed(_)
    ));

    let manager = AsyncOperationManager::new(ManagerOptions::default()).unwrap();
    let mut asynchronous = manager
        .try_submit(OperationOptions::default(), |_| async { Ok::<_, ()>(23usize) })
        .unwrap()
        .into_sync();
    assert!(matches!(
        asynchronous.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(23)
    ));
    assert!(asynchronous.wait_settlement().unwrap().all_released());
    assert!(matches!(
        manager
            .as_sync()
            .request_shutdown(ShutdownMode::Drain)
            .wait_for(Duration::from_secs(3))
            .unwrap(),
        ShutdownWait::Completed(_)
    ));
}

struct RetainedPendingOperation {
    saved_waker: Arc<Mutex<Option<Waker>>>,
    first_poll: Option<mpsc::Sender<()>>,
    drops: Arc<Atomic<usize>>,
}

impl Future for RetainedPendingOperation {
    type Output = Result<(), ()>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(first_poll) = self.first_poll.take() {
            *self.saved_waker.lock().unwrap() = Some(context.waker().clone());
            first_poll.send(()).unwrap();
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
}

impl Drop for RetainedPendingOperation {
    fn drop(&mut self) {
        self.drops.seq_cst().fetch_add(1);
    }
}

#[test]
fn test_async_manager_retains_pending_operation_until_woken() {
    let manager = AsyncOperationManager::new(ManagerOptions::default()).unwrap();
    let saved_waker = Arc::new(Mutex::new(None));
    let drops = Arc::new(Atomic::<usize>::new(0));
    let (first_poll, polled) = mpsc::channel();
    let mut operation = manager
        .try_submit(OperationOptions::default(), {
            let saved_waker = Arc::clone(&saved_waker);
            let drops = Arc::clone(&drops);
            move |_| RetainedPendingOperation {
                saved_waker,
                first_poll: Some(first_poll),
                drops,
            }
        })
        .unwrap()
        .into_sync();

    polled
        .recv_timeout(Duration::from_secs(3))
        .expect("the manager should poll the submitted async operation");
    assert_eq!(drops.load_seq_cst(), 0);

    saved_waker.lock().unwrap().take().unwrap().wake();
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
    assert!(operation.wait_settlement().unwrap().all_released());
    assert_eq!(drops.load_seq_cst(), 1);
    assert!(matches!(
        manager
            .as_sync()
            .request_shutdown(ShutdownMode::Drain)
            .wait_for(Duration::from_secs(3))
            .unwrap(),
        ShutdownWait::Completed(_)
    ));
}

#[test]
fn test_async_body_construction_panic_is_reported_and_releases_capacity() {
    let manager = AsyncOperationManager::new(ManagerOptions::default()).unwrap();
    let resource_drops = Arc::new(Atomic::<usize>::new(0));
    let resource_drops_for_body = Arc::clone(&resource_drops);
    let mut operation = manager
        .try_submit(
            OperationOptions::default(),
            move |scope| -> std::future::Ready<Result<(), ()>> {
                let _resource = scope
                    .manage(CountedDrop(resource_drops_for_body))
                    .expect("resource should be accepted before body construction panics");
                panic!("future construction failed")
            },
        )
        .unwrap()
        .into_sync();

    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        sender
            .send((operation.wait_outcome(), operation.wait_settlement()))
            .unwrap();
    });
    let (outcome, settlement) = receiver
        .recv_timeout(Duration::from_secs(3))
        .expect("accepted operation should finish after a construction panic");
    assert!(matches!(outcome.unwrap(), OperationOutcome::Panicked(_)));
    assert!(settlement.unwrap().all_released());
    assert_eq!(resource_drops.load_seq_cst(), 1);

    let mut next = manager
        .try_submit(OperationOptions::default(), |_| async { Ok::<_, ()>(()) })
        .unwrap()
        .into_sync();
    assert!(matches!(next.wait_outcome().unwrap(), OperationOutcome::Succeeded(())));
    assert!(next.wait_settlement().unwrap().all_released());
}

#[test]
fn test_async_body_poll_panic_is_reported_and_releases_capacity() {
    let manager = AsyncOperationManager::new(ManagerOptions::default()).unwrap();
    let mut operation = manager
        .try_submit(OperationOptions::default(), |_| async {
            panic!("poll failed");
            #[allow(unreachable_code)]
            Ok::<(), ()>(())
        })
        .unwrap()
        .into_sync();

    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        sender
            .send((operation.wait_outcome(), operation.wait_settlement()))
            .unwrap();
    });
    let (outcome, settlement) = receiver
        .recv_timeout(Duration::from_secs(3))
        .expect("accepted operation should finish after a poll panic");
    assert!(matches!(outcome.unwrap(), OperationOutcome::Panicked(_)));
    assert!(settlement.unwrap().all_released());

    let mut next = manager
        .try_submit(OperationOptions::default(), |_| async { Ok::<_, ()>(()) })
        .unwrap()
        .into_sync();
    assert!(matches!(next.wait_outcome().unwrap(), OperationOutcome::Succeeded(())));
    assert!(next.wait_settlement().unwrap().all_released());
}

#[test]
fn test_sync_and_async_panic_outcomes_survive_prior_stop() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let mut sync = manager
        .try_submit(OperationOptions::default(), |scope| {
            assert_eq!(
                scope.request_stop(StopReason::UserCancelled),
                StopRequestStatus::Accepted
            );
            panic!("sync panic after stop");
            #[allow(unreachable_code)]
            Ok::<(), ()>(())
        })
        .unwrap();
    assert!(matches!(sync.wait_outcome().unwrap(), OperationOutcome::Panicked(_)));
    sync.wait_settlement().unwrap();

    let async_manager = manager.as_async();
    let mut asynchronous = async_manager
        .try_submit(OperationOptions::default(), |scope| async move {
            assert_eq!(
                scope.request_stop(StopReason::UserCancelled),
                StopRequestStatus::Accepted
            );
            panic!("async panic after stop");
            #[allow(unreachable_code)]
            Ok::<(), ()>(())
        })
        .unwrap()
        .into_sync();
    assert!(matches!(
        asynchronous.wait_outcome().unwrap(),
        OperationOutcome::Panicked(_)
    ));
    asynchronous.wait_settlement().unwrap();
}

#[test]
fn test_async_body_future_drop_panic_is_reported_and_releases_capacity() {
    let manager = AsyncOperationManager::new(ManagerOptions::default()).unwrap();
    let drops = Arc::new(Atomic::<usize>::new(0));
    let drops_for_body = Arc::clone(&drops);
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |_| ProbeFuture {
            drops: drops_for_body,
            panic_poll: false,
            panic_drop: true,
            return_error: false,
            panic_error_drop: false,
            _pin: PhantomPinned,
        })
        .unwrap()
        .into_sync();

    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        sender
            .send((operation.wait_outcome(), operation.wait_settlement()))
            .unwrap();
    });
    let (outcome, settlement) = receiver
        .recv_timeout(Duration::from_secs(3))
        .expect("accepted operation should finish after a future drop panic");
    assert!(matches!(outcome.unwrap(), OperationOutcome::Panicked(_)));
    assert!(settlement.unwrap().all_released());
    assert_eq!(drops.load_seq_cst(), 1);

    let mut next = manager
        .try_submit(OperationOptions::default(), |_| async { Ok::<_, ()>(()) })
        .unwrap()
        .into_sync();
    assert!(matches!(next.wait_outcome().unwrap(), OperationOutcome::Succeeded(())));
    assert!(next.wait_settlement().unwrap().all_released());
}

#[test]
fn test_async_body_poll_and_drop_panics_preserve_poll_panic() {
    let manager = AsyncOperationManager::new(ManagerOptions::default()).unwrap();
    let drops = Arc::new(Atomic::<usize>::new(0));
    let drops_for_body = Arc::clone(&drops);
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |_| ProbeFuture {
            drops: drops_for_body,
            panic_poll: true,
            panic_drop: true,
            return_error: false,
            panic_error_drop: false,
            _pin: PhantomPinned,
        })
        .unwrap()
        .into_sync();
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        sender
            .send((operation.wait_outcome(), operation.wait_settlement()))
            .unwrap()
    });
    let (outcome, settlement) = receiver
        .recv_timeout(Duration::from_secs(3))
        .expect("poll and final drop panics should be contained");
    let OperationOutcome::Panicked(panic) = outcome.unwrap() else {
        panic!("poll panic should be reported")
    };
    assert!(panic.summary.as_str().contains("future poll failed"));
    assert!(settlement.unwrap().all_released());
    assert_eq!(drops.load_seq_cst(), 1);
}

#[test]
fn test_async_body_ready_error_drops_future_once() {
    let manager = AsyncOperationManager::new(ManagerOptions::default()).unwrap();
    let drops = Arc::new(Atomic::<usize>::new(0));
    let drops_for_body = Arc::clone(&drops);
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |_| ProbeFuture {
            drops: drops_for_body,
            panic_poll: false,
            panic_drop: false,
            return_error: true,
            panic_error_drop: false,
            _pin: PhantomPinned,
        })
        .unwrap()
        .into_sync();
    assert!(matches!(operation.wait_outcome().unwrap(), OperationOutcome::Failed(_)));
    assert!(operation.wait_settlement().unwrap().all_released());
    assert_eq!(drops.load_seq_cst(), 1);
}

#[test]
fn test_async_body_drop_panic_safely_discards_error_with_panicking_drop() {
    let manager = AsyncOperationManager::new(ManagerOptions::default()).unwrap();
    let drops = Arc::new(Atomic::<usize>::new(0));
    let drops_for_body = Arc::clone(&drops);
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |_| ProbeFuture {
            drops: drops_for_body,
            panic_poll: false,
            panic_drop: true,
            return_error: true,
            panic_error_drop: true,
            _pin: PhantomPinned,
        })
        .unwrap()
        .into_sync();
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        sender
            .send((operation.wait_outcome(), operation.wait_settlement()))
            .unwrap()
    });
    let (outcome, settlement) = receiver
        .recv_timeout(Duration::from_secs(3))
        .expect("discarding an error with a panicking destructor should stay contained");
    assert!(matches!(outcome.unwrap(), OperationOutcome::Panicked(_)));
    assert!(settlement.unwrap().all_released());
    assert_eq!(drops.load_seq_cst(), 1);
}

#[test]
fn test_operation_scope_resource_scope_uses_requested_local_capacity() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let completion = manager
        .run_and_settle(OperationOptions::default(), |scope| {
            let resources = scope
                .resource_scope(qubit_operation::ResourceScopeOptions { capacity: 1 })
                .unwrap();
            let first = resources.manage(11usize).unwrap();
            let rejected = resources.manage(12usize);
            assert!(rejected.is_err());
            assert_eq!(*first, 11);
            drop(first);
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(matches!(completion.outcome, OperationOutcome::Succeeded(())));
    assert!(completion.settlement.all_released());
}

#[test]
fn test_operation_scope_reservation_tracks_progress_and_can_be_retained_after_end() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (sender, receiver) = mpsc::channel();
    let gate = Arc::new(Barrier::new(2));
    let body_gate = Arc::clone(&gate);
    let cleanup_ran = Arc::new(Atomic::<bool>::new(false));
    let cleanup_for_task = Arc::clone(&cleanup_ran);
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |scope| {
            let reservation = scope.reserve_resource().unwrap();
            sender.send(reservation).unwrap();
            body_gate.wait();
            Ok::<_, ()>(())
        })
        .unwrap();

    let reservation = receiver.recv().unwrap();
    assert_eq!(operation.snapshot().resources, Some(ResourceProgress::ScopeOpen));
    gate.wait();
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
    assert_eq!(operation.snapshot().resources, Some(ResourceProgress::WaitingForUsers));

    let error = match reservation.commit_with(String::from("retained input"), MarkerCleanup(cleanup_for_task)) {
        Ok(_) => panic!("ended operation scope accepted a resource commit"),
        Err(error) => error,
    };
    let (reason, resource, cleanup, reservation) = error.into_parts();
    assert_eq!(reason, ResourceManageErrorKind::ScopeEnded);
    assert_eq!(resource, "retained input");
    let resource_id = reservation.retain_with_for_cleanup(resource, cleanup);
    let settlement = operation.wait_settlement().unwrap();
    assert!(settlement.all_released());
    assert!(cleanup_ran.load_seq_cst());
    assert!(
        settlement
            .resource_reports
            .iter()
            .any(|report| { report.resource_id == resource_id })
    );
    assert_eq!(operation.snapshot().resources, None);
}

#[test]
fn test_accepted_stop_rejects_reserved_resource_commit_and_cleanup_settles_once() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (sender, receiver) = mpsc::channel();
    let (id_sender, id_receiver) = mpsc::channel();
    let gate = Arc::new(Barrier::new(2));
    let body_gate = Arc::clone(&gate);
    let cleanup_ran = Arc::new(Atomic::<bool>::new(false));
    let cleanup_for_task = Arc::clone(&cleanup_ran);
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |scope| {
            let reservation = scope.reserve_resource().unwrap();
            sender.send(()).unwrap();
            body_gate.wait();
            let error = match reservation.commit_with(String::from("stopped owner"), MarkerCleanup(cleanup_for_task)) {
                Ok(resource) => {
                    drop(resource);
                    return Ok::<_, ()>(None);
                }
                Err(error) => error,
            };
            let (reason, resource, cleanup, reservation) = error.into_parts();
            assert_eq!(reason, ResourceManageErrorKind::Stopped);
            let resource_id = reservation.retain_with_for_cleanup(resource, cleanup);
            id_sender.send(resource_id).unwrap();
            Ok(Some(resource_id))
        })
        .unwrap();

    receiver.recv().unwrap();
    assert_eq!(
        operation.request_stop(StopReason::UserCancelled),
        StopRequestStatus::Accepted
    );
    gate.wait();
    let outcome = operation.wait_outcome().unwrap();
    assert!(matches!(outcome, OperationOutcome::Stopped(_)));
    let settlement = operation.wait_settlement().unwrap();
    assert!(settlement.all_released());
    assert_eq!(settlement.resource_reports.len(), 1);
    let resource_id = id_receiver.recv().unwrap();
    assert!(cleanup_ran.load_seq_cst());
    assert_eq!(settlement.resource_reports[0].resource_id, resource_id);
}

#[test]
fn test_ended_operation_rejected_commit_retains_value_for_cleanup() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let (sender, receiver) = mpsc::channel();
    let mut operation = manager
        .try_submit(OperationOptions::default(), move |scope| {
            sender.send(scope.reserve_resource().unwrap()).unwrap();
            Ok::<_, ()>(())
        })
        .unwrap();
    let reservation = receiver.recv().unwrap();
    assert!(matches!(
        operation.wait_outcome().unwrap(),
        OperationOutcome::Succeeded(())
    ));
    let drops = Arc::new(Atomic::<usize>::new(0));
    let error = match reservation.commit(CountedDrop(Arc::clone(&drops))) {
        Ok(_) => panic!("ended scope accepted commit"),
        Err(error) => error,
    };
    assert_eq!(error.reason(), ResourceManageErrorKind::ScopeEnded);
    let (reason, value, reservation) = error.into_parts();
    assert_eq!(reason, ResourceManageErrorKind::ScopeEnded);
    assert_eq!(drops.load_seq_cst(), 0);
    let id = reservation.retain_for_cleanup(value);
    let settlement = operation.wait_settlement().unwrap();
    assert!(settlement.all_released());
    assert_eq!(drops.load_seq_cst(), 1);
    assert!(
        settlement
            .resource_reports
            .iter()
            .any(|report| report.resource_id == id)
    );
}

#[test]
fn test_operation_reservation_commits_custom_cleanup_while_open() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let cleaned = Arc::new(Atomic::<bool>::new(false));
    let cleaned_in_body = Arc::clone(&cleaned);
    let completion = manager
        .run_and_settle(OperationOptions::default(), move |scope| {
            let resource = scope
                .reserve_resource()
                .unwrap()
                .commit_with(String::from("managed"), MarkerCleanup(cleaned_in_body))
                .unwrap_or_else(|_| panic!("open operation rejected commit"));
            assert_eq!(&*resource, "managed");
            drop(resource);
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(matches!(completion.outcome, OperationOutcome::Succeeded(())));
    assert!(completion.settlement.all_released());
    assert!(cleaned.load_seq_cst());
}
