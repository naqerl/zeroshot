//! Current runtime failure is observation metadata, never a replacement for retained history.
#[cfg(feature = "ui")]
use std::path::PathBuf;
use std::time::Duration;

use openengine_cluster_protocol::{
    Cursor, FailureContext, RunId, RunStatus, RunStatusParams, RunStatusResult, TerminalResult,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::native_v2_observability::NativeV2Observability;
use crate::v2_run_ledger::{cursor_for, cursor_sequence, RunSnapshot};

const STATUS_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub(crate) enum RuntimeStatusReader {
    #[cfg(feature = "ui")]
    Local(PathBuf),
    Target(NativeV2Observability),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeFailure {
    pub at_cursor: Cursor,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Box<FailureContext>>,
}

impl RuntimeFailure {
    pub(crate) fn apply(&self, value: &mut Value) {
        value["phase"] = json!("finished");
        value["terminal"] = json!({"status":"failed", "reason":self.reason});
        if let Some(context) = &self.context {
            value["terminal"]["context"] = json!(context);
        }
        value["runtimeFailure"] = json!(self);
    }
}

pub(crate) async fn runtime_observation(
    reader: Option<&RuntimeStatusReader>,
    snapshot: &RunSnapshot,
) -> Result<Option<RuntimeFailure>, ()> {
    match reader {
        Some(reader) => reader.failure(snapshot).await,
        None => Ok(None),
    }
}

impl RuntimeStatusReader {
    pub(crate) async fn failure(
        &self,
        snapshot: &RunSnapshot,
    ) -> Result<Option<RuntimeFailure>, ()> {
        if snapshot.terminal.is_some() || snapshot.suspension.is_some() {
            return Ok(None);
        }
        #[cfg(feature = "ui")]
        if let Self::Local(root) = self {
            use crate::native_v2_portable_controller::availability::{
                check_controller, ControllerAvailability,
            };
            let paths = crate::native_v2_portable_controller::PortableControllerPaths::new(
                root.join("runs").join(snapshot.run_id.as_str()),
            );
            return match check_controller(&paths, &snapshot.run_id).await {
                ControllerAvailability::Responding(_, status)
                    if valid_status(snapshot, &status) =>
                {
                    Ok(confirmed_failure(snapshot, *status))
                }
                ControllerAvailability::Embedded(_) => Ok(None),
                _ => Err(()),
            };
        }
        let status = tokio::time::timeout(STATUS_TIMEOUT, self.status(&snapshot.run_id))
            .await
            .map_err(|_| ())?
            .ok_or(())?;
        if !valid_status(snapshot, &status) {
            return Err(());
        }
        Ok(confirmed_failure(snapshot, status))
    }

    pub(crate) async fn status(&self, id: &RunId) -> Option<RunStatusResult> {
        match self {
            Self::Target(observability) => {
                let mut status = observability
                    .status(RunStatusParams {
                        run_id: id.clone(),
                        part_id: Some(id.clone()),
                    })
                    .await
                    .ok()?;
                if let Some(allocator) = &observability.recovery {
                    // Control status can expose a provisional reservation. Archive readers
                    // need the same committed edge that live run history follows.
                    let committed = allocator.committed_recovery(id).await;
                    status.workspace_recovery.resumed_from = committed.resumed_from;
                    status.workspace_recovery.successor_run_id = committed.successor_run_id;
                }
                Some(status)
            }
            #[cfg(feature = "ui")]
            Self::Local(root) => {
                let backend = crate::native_v2_cli::local::LocalCliBackend::new(
                    root.clone(),
                    PathBuf::new(),
                    PathBuf::new(),
                    PathBuf::new(),
                );
                backend
                    .status_local(RunStatusParams::new(id.clone()))
                    .await
                    .ok()
            }
        }
    }
}

pub(crate) fn confirmed_failure(
    snapshot: &RunSnapshot,
    status: RunStatusResult,
) -> Option<RuntimeFailure> {
    if !valid_status(snapshot, &status) || snapshot.terminal.is_some() {
        return None;
    }
    let at = cursor_sequence(&status.at_cursor).ok()?;
    let head = cursor_sequence(&snapshot.cursor).ok()?;
    if at > head {
        return None;
    }
    match status.status {
        RunStatus::Finished {
            terminal_result: TerminalResult::Failed { reason, context },
            ..
        } if matches!(
            reason.as_str(),
            "runtime_failed" | "runtime_lost" | "storage_failed"
        ) =>
        {
            Some(RuntimeFailure {
                at_cursor: status.at_cursor,
                reason: reason.as_str().to_owned(),
                context,
            })
        }
        _ => None,
    }
}

fn valid_status(snapshot: &RunSnapshot, status: &RunStatusResult) -> bool {
    status.run_id == snapshot.run_id
        && cursor_sequence(&status.at_cursor)
            .is_ok_and(|at| at <= i64::MAX as u64 && cursor_for(at) == status.at_cursor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use openengine_cluster_protocol::{EnumLabel, RunStatus, TerminalResult};

    fn snapshot() -> RunSnapshot {
        let admitted = crate::native_v2_runner::test_support::admitted();
        RunSnapshot::admitted(RunId::new("run-history-storage-failure"), &admitted)
            .expect("admitted test snapshot")
    }

    fn finished(snapshot: &RunSnapshot, reason: &str) -> RunStatusResult {
        RunStatusResult {
            steering: Default::default(),
            part_id: snapshot.run_id.clone(),
            current_part_id: snapshot.run_id.clone(),
            run_id: snapshot.run_id.clone(),
            title: snapshot.title.clone(),
            source: snapshot.source.clone(),
            workspace: snapshot.workspace.clone(),
            context_sources: snapshot.context_sources.clone(),
            size: snapshot.size.clone(),
            at_cursor: snapshot.cursor.clone(),
            status: RunStatus::Finished {
                terminal_result: TerminalResult::Failed {
                    context: None,
                    reason: EnumLabel::new(reason).expect("test reason"),
                },
                metadata: Default::default(),
            },
            controller: None,
            workspace_recovery: Default::default(),
        }
    }

    #[test]
    fn confirmed_failure_preserves_the_storage_terminal_reason() {
        let snapshot = snapshot();
        let failure = confirmed_failure(&snapshot, finished(&snapshot, "storage_failed"))
            .expect("storage failure is observable before its terminal append");
        assert_eq!(failure.reason, "storage_failed");
        assert_eq!(failure.at_cursor, snapshot.cursor);
        assert!(confirmed_failure(&snapshot, finished(&snapshot, "unrelated")).is_none());
    }

    #[tokio::test]
    async fn history_definition_observes_an_unpersisted_storage_failure() {
        use std::sync::Arc;
        use openengine_cluster_protocol::{IdempotencyKey, Sha256Digest};
        use openengine_cluster_testkit::assertions::AssertValue;
        use crate::v2_run_ledger::fake::FakeRunLedger;
        use crate::v2_run_ledger::{CreateRun, RunLedger};

        let admitted = crate::native_v2_runner::test_support::admitted();
        let run_id = RunId::new(uuid::Uuid::now_v7().to_string());
        let ledger = Arc::new(FakeRunLedger::new());
        ledger
            .create_or_get(CreateRun {
                run_id: run_id.clone(),
                submission_key: IdempotencyKey::new("history-storage-status").assert_value(),
                submission_digest: Sha256Digest::new("b".repeat(64)).assert_value(),
                admitted,
            })
            .await
            .assert_value();
        let stored = ledger.get(&run_id).await.assert_value().assert_value();
        let observability = crate::native_v2_observability::NativeV2Observability::new(ledger);
        observability.track_runtime(&stored.snapshot).assert_value();
        observability.runtime_failed_with_cause(
            &run_id,
            "run ledger SQLite storage failed: Error code 14: Unable to open the database file",
        );
        let observed = observability
            .status(openengine_cluster_protocol::RunStatusParams::new(
                run_id.clone(),
            ))
            .await
            .assert_value();
        assert!(
            matches!(
                observed.status,
                RunStatus::Finished { ref terminal_result, .. }
                    if matches!(terminal_result, TerminalResult::Failed { reason, .. } if reason.as_str() == "storage_failed")
            ),
            "{observed:?}"
        );
        let definition = observability
            .history()
            .definition(&run_id)
            .await
            .assert_value();
        assert!(
            matches!(
                definition.terminal,
                Some(TerminalResult::Failed { ref reason, .. })
                    if reason.as_str() == "storage_failed"
            ),
            "{definition:?}"
        );
        assert_eq!(
            definition
                .runtime_failure
                .assert_value_with("history runtime failure")
                .reason,
            "storage_failed"
        );
    }
}
