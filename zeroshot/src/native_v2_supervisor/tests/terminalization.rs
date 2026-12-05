use super::*;

#[tokio::test]
async fn terminalizing_cancelled_writer_requires_confirmed_cleanup() {
    for reason in ["force_stopped", "runtime_lost"] {
        for cleanup_failed in [false, true] {
            let error = if cleanup_failed {
                NodeRunnerError::CleanupUnconfirmed
            } else {
                NodeRunnerError::Cancelled
            };
            let (harness, mut active) = start_cancellable_writer(error).await;
            let terminalize = async {
                if reason == "force_stopped" {
                    harness
                        .supervisor
                        .terminalize_force(&mut active.tasks)
                        .await
                } else {
                    harness.supervisor.terminalize_lost(&mut active.tasks).await
                }
            };
            let result = tokio::time::timeout(Duration::from_secs(1), terminalize)
                .await
                .assert_value_with("terminalization drains cancellation");
            let snapshot = stored_run(&harness.ledger).await.snapshot;
            if cleanup_failed {
                assert!(matches!(
                    result,
                    Err(NativeV2SupervisorError::CleanupUnconfirmed)
                ));
                assert!(snapshot.terminal.is_none());
                assert_eq!(snapshot.active_executions().count(), 1);
                let tail = harness
                    .ledger
                    .snapshot_and_tail(&harness.supervisor.run_id, None)
                    .await
                    .assert_value();
                assert!(tail.events.iter().any(|stored| matches!(&stored.event,
                    RunEvent::SafeLog { execution: Some(_), stream: SafeLogStream::Error, line, .. }
                        if line.as_str().contains("provider process cleanup could not be confirmed"))));
            } else {
                let expected = TerminalResult::Failed {
                    context: None,
                    reason: EnumLabel::new(reason).assert_value(),
                };
                assert_eq!(result.assert_value(), expected);
                assert_eq!(snapshot.terminal, Some(expected));
                assert!(snapshot.active_executions().next().is_none());
            }
            assert!(active.tasks.is_empty());
            assert_eq!(harness.driver.cancellations("worker"), 1);
            assert_eq!(harness.driver.starts("never"), 0);
            assert_eq!(harness.driver.state().active, 0);
        }
    }
}

async fn start_cancellable_writer(error: NodeRunnerError) -> (Harness, ActiveDispatches) {
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let harness = harness(
        graph(
            sequence(
                vec![
                    step("worker", 10_000),
                    step("never", 1_000),
                    succeed("done"),
                ],
                null_type(),
            ),
            null_type(),
        ),
        Value::Null,
        FakeDriver::scripted([(
            "worker",
            vec![Behavior::CancelAfterStart(barrier.clone(), error)],
        )]),
    )
    .await;
    let active = dispatch_initial(&harness).await;
    tokio::time::timeout(Duration::from_secs(1), barrier.wait())
        .await
        .assert_value_with("writer entered driver");
    (harness, active)
}

struct RejectedRuntimeCleanup;

#[async_trait]
impl RunRuntimeCleanup for RejectedRuntimeCleanup {
    async fn cleanup(&self, _exit: RunRuntimeExit) -> Result<(), RuntimeCleanupUnavailable> {
        Err(RuntimeCleanupUnavailable)
    }
}

#[tokio::test]
async fn runtime_failure_cause_stays_public_when_cleanup_is_unconfirmed() {
    let mut harness = harness(
        graph(
            sequence(vec![step("worker", 1_000), succeed("done")], null_type()),
            null_type(),
        ),
        Value::Null,
        FakeDriver::default(),
    )
    .await;
    harness.supervisor.runtime_cleanup = Some(Arc::new(RejectedRuntimeCleanup));
    let stopped = AtomicBool::new(false);
    let result = harness
        .supervisor
        .fail_runtime(
            "durable run state is inconsistent with the active supervisor",
            || {
                stopped.store(true, Ordering::SeqCst);
            },
        )
        .await;
    assert!(matches!(
        result,
        Err(NativeV2SupervisorError::RuntimeCleanup(_))
    ));
    assert!(!stopped.load(Ordering::SeqCst));
    assert!(
        stored_run(&harness.ledger)
            .await
            .snapshot
            .terminal
            .is_none()
    );
    let mut logs = super::failure_logs::public_subscription(&harness).await;
    let records = logs.read_available().await.assert_value();
    assert_eq!(
        records
            .iter()
            .map(|record| record.record.message.as_str())
            .collect::<Vec<_>>(),
        ["Runtime failed: durable run state is inconsistent with the active supervisor"]
    );
}

#[tokio::test]
async fn runtime_cleanup_failure_retains_actual_node_errors_without_settling_them() {
    for force in [false, true] {
        let (mut harness, mut active) =
            start_cancellable_writer(NodeRunnerError::SessionLost).await;
        harness.supervisor.runtime_cleanup = Some(Arc::new(RejectedRuntimeCleanup));
        let result = if force {
            harness
                .supervisor
                .terminalize_force(&mut active.tasks)
                .await
        } else {
            harness.supervisor.terminalize_lost(&mut active.tasks).await
        };
        assert!(matches!(
            result,
            Err(NativeV2SupervisorError::RuntimeCleanup(_))
        ));
        let snapshot = stored_run(&harness.ledger).await.snapshot;
        assert!(snapshot.terminal.is_none());
        assert_eq!(snapshot.active_executions().count(), 1);
        let mut logs = super::failure_logs::public_subscription(&harness).await;
        let records = logs.read_available().await.assert_value();
        assert!(records.iter().any(|record| {
            record
                .record
                .message
                .as_str()
                .contains("a reusable node session was lost")
        }));
    }
}

struct SalvagingCleanup {
    order: Arc<StdMutex<Vec<&'static str>>>,
}

#[async_trait]
impl RunRuntimeCleanup for SalvagingCleanup {
    async fn salvage(&self) -> Result<Option<String>, String> {
        self.order.lock().assert_value().push("salvage");
        Ok(Some("refs/zeroshot/runs/run-supervisor-test".to_owned()))
    }

    async fn cleanup(&self, _exit: RunRuntimeExit) -> Result<(), RuntimeCleanupUnavailable> {
        self.order.lock().assert_value().push("cleanup");
        Ok(())
    }
}

#[tokio::test]
async fn retention_ref_is_recorded_before_cleanup_destroys_the_workspace() {
    let mut harness = harness(
        graph(
            sequence(vec![step("worker", 1_000), succeed("done")], null_type()),
            null_type(),
        ),
        Value::Null,
        FakeDriver::default(),
    )
    .await;
    let order = Arc::new(StdMutex::new(Vec::new()));
    harness.supervisor.runtime_cleanup = Some(Arc::new(SalvagingCleanup {
        order: order.clone(),
    }));
    harness
        .supervisor
        .fail_runtime("run ledger SQLite storage failed: disk is full", || {})
        .await
        .assert_value();
    assert_eq!(*order.lock().assert_value(), vec!["salvage", "cleanup"]);
    let stored = stored_run(&harness.ledger).await;
    assert_eq!(
        stored.snapshot.salvaged_ref.as_deref(),
        Some("refs/zeroshot/runs/run-supervisor-test")
    );
    assert!(matches!(
        stored.snapshot.terminal,
        Some(TerminalResult::Failed { ref reason, .. }) if reason.as_str() == "storage_failed"
    ));
}

struct RejectingSalvageLedger {
    inner: Arc<FakeRunLedger>,
    rejected: Arc<StdMutex<usize>>,
}

#[async_trait]
impl crate::v2_run_ledger::RunLedger for RejectingSalvageLedger {
    async fn create_or_get(
        &self,
        request: crate::v2_run_ledger::CreateRun,
    ) -> Result<crate::v2_run_ledger::CreateRunOutcome, crate::v2_run_ledger::RunLedgerError> {
        self.inner.create_or_get(request).await
    }

    async fn get(
        &self,
        run_id: &RunId,
    ) -> Result<Option<crate::v2_run_ledger::StoredRun>, crate::v2_run_ledger::RunLedgerError> {
        self.inner.get(run_id).await
    }

    async fn get_by_submission_key(
        &self,
        submission_key: &openengine_cluster_protocol::IdempotencyKey,
    ) -> Result<Option<crate::v2_run_ledger::StoredRun>, crate::v2_run_ledger::RunLedgerError> {
        self.inner.get_by_submission_key(submission_key).await
    }

    async fn list(
        &self,
    ) -> Result<Vec<crate::v2_run_ledger::RunSummary>, crate::v2_run_ledger::RunLedgerError> {
        self.inner.list().await
    }

    async fn append(
        &self,
        run_id: &RunId,
        events: Vec<RunEvent>,
    ) -> Result<crate::v2_run_ledger::AppendResult, crate::v2_run_ledger::RunLedgerError> {
        if events
            .iter()
            .any(|event| matches!(event, RunEvent::WorkspaceSalvaged { .. }))
        {
            *self
                .rejected
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
            return Err(crate::v2_run_ledger::RunLedgerError::InvalidEvent(
                "salvage append rejected",
            ));
        }
        self.inner.append(run_id, events).await
    }

    async fn request_force_stop(
        &self,
        run_id: &RunId,
    ) -> Result<crate::v2_run_ledger::AppendResult, crate::v2_run_ledger::RunLedgerError> {
        self.inner.request_force_stop(run_id).await
    }

    async fn request_suspend(
        &self,
        run_id: &RunId,
    ) -> Result<crate::v2_run_ledger::AppendResult, crate::v2_run_ledger::RunLedgerError> {
        self.inner.request_suspend(run_id).await
    }

    async fn vector_cursor(
        &self,
        run_id: &RunId,
        id: &openengine_cluster_protocol::VectorId,
    ) -> Result<openengine_cluster_protocol::Cursor, crate::v2_run_ledger::RunLedgerError> {
        self.inner.vector_cursor(run_id, id).await
    }

    async fn snapshot_and_tail(
        &self,
        run_id: &RunId,
        after: Option<&openengine_cluster_protocol::Cursor>,
    ) -> Result<crate::v2_run_ledger::SnapshotAndTail, crate::v2_run_ledger::RunLedgerError> {
        self.inner.snapshot_and_tail(run_id, after).await
    }
}

#[tokio::test]
async fn rejected_salvage_append_is_reported_without_changing_the_terminal_cause() {
    let mut harness = harness(
        graph(
            sequence(vec![step("worker", 1_000), succeed("done")], null_type()),
            null_type(),
        ),
        Value::Null,
        FakeDriver::default(),
    )
    .await;
    let inner = harness.ledger.clone();
    let rejected = Arc::new(StdMutex::new(0));
    harness.supervisor.ledger = Arc::new(RejectingSalvageLedger {
        inner: inner.clone(),
        rejected: rejected.clone(),
    });
    let order = Arc::new(StdMutex::new(Vec::new()));
    harness.supervisor.runtime_cleanup = Some(Arc::new(SalvagingCleanup {
        order: order.clone(),
    }));
    harness
        .supervisor
        .fail_runtime("run ledger SQLite storage failed: disk is full", || {})
        .await
        .assert_value();
    assert_eq!(*order.lock().assert_value(), vec!["salvage", "cleanup"]);
    assert_eq!(*rejected.lock().assert_value(), 1);
    let stored = stored_run(&inner).await;
    assert!(matches!(
        stored.snapshot.terminal,
        Some(TerminalResult::Failed { ref reason, .. }) if reason.as_str() == "storage_failed"
    ));
    let tail = inner
        .snapshot_and_tail(&stored.snapshot.run_id, None)
        .await
        .assert_value();
    assert!(tail.events.iter().any(|stored| matches!(
        &stored.event,
        RunEvent::SafeLog { stream: SafeLogStream::Error, line, .. }
            if line.as_str().contains("refs/zeroshot/runs/run-supervisor-test")
                && line.as_str().contains("was not recorded")
    )));
}
