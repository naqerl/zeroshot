//! A real Git push proves the run-scoped ref survives workspace cleanup without touching a branch.
use super::*;
use crate::native_v2_candidate::test_support::{TestGitRepository, commit_all, git_output};
use crate::native_v2_delivery::transport::{GitTransport, GitTransportConfig};
use crate::source_code_provider::adapters::core::GitDeliveryAuthority;
use crate::v2_run_ledger::RunLedger;

#[tokio::test]
async fn worker_commit_survives_cleanup_on_a_run_scoped_ref_only() {
    let repository = TestGitRepository::candidate();
    std::fs::write(repository.workspace.join("worker.txt"), "worker change\n")
        .expect("write worker change");
    commit_all(&repository.workspace, "worker change");
    let run_id = RunId::new("run-retention-test");
    let transport = GitTransport::new(
        GitTransportConfig {
            git_program: "git".into(),
            workspace: repository.workspace.clone(),
            home_directory: repository.root.path().to_owned(),
            private_directory: repository.root.path().to_owned(),
            identity: None,
            local_environment: None,
            deadline: Duration::from_secs(30),
        },
        &repository.remote,
    );
    let retention = WorkspaceRetention {
        run_id: run_id.clone(),
        workspace: repository.workspace.clone(),
        target: crate::source_code_provider::DeliveryTarget::new(
            "example/repository",
            "main",
            repository.base.clone(),
        )
        .expect("valid target"),
        git_program: "git".into(),
        git_identity: None,
        authority: Arc::new(GitDeliveryAuthority::new(transport)),
        token: String::new(),
        git_credentials: None,
        base_revision: Some(repository.base.clone()),
    };
    let worker_commit = git_output(&repository.workspace, &["rev-parse", "HEAD"]);
    let reference = retention
        .publish()
        .await
        .expect("retention publishes")
        .expect("the worker commit is retained");
    assert_eq!(reference, format!("refs/zeroshot/runs/{}", run_id.as_str()));
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &reference]),
        worker_commit
    );
    let anchor = format!("{reference}-{}", &worker_commit[..12]);
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &anchor]),
        worker_commit,
        "the immutable per-commit anchor resolves to the same worker commit"
    );
    // The retention path never creates the delivered branch.
    assert_eq!(
        git_output(
            &repository.remote,
            &["for-each-ref", "--format=%(refname)", "refs/heads"]
        ),
        "refs/heads/main"
    );

    std::fs::remove_dir_all(&repository.workspace).expect("cleanup destroys the workspace");
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &reference]),
        worker_commit,
        "the retained commit remains reachable after workspace cleanup"
    );
}

#[tokio::test]
async fn a_second_salvage_moves_the_run_level_ref_and_keeps_the_old_anchor() {
    let repository = TestGitRepository::candidate();
    std::fs::write(repository.workspace.join("first.txt"), "first change\n")
        .expect("write first change");
    commit_all(&repository.workspace, "first change");
    let first = git_output(&repository.workspace, &["rev-parse", "HEAD"]);
    let run_id = RunId::new("run-retention-move");
    let transport = GitTransport::new(
        GitTransportConfig {
            git_program: "git".into(),
            workspace: repository.workspace.clone(),
            home_directory: repository.root.path().to_owned(),
            private_directory: repository.root.path().to_owned(),
            identity: None,
            local_environment: None,
            deadline: Duration::from_secs(30),
        },
        &repository.remote,
    );
    let retention = WorkspaceRetention {
        run_id: run_id.clone(),
        workspace: repository.workspace.clone(),
        target: crate::source_code_provider::DeliveryTarget::new(
            "example/repository",
            "main",
            repository.base.clone(),
        )
        .expect("valid target"),
        git_program: "git".into(),
        git_identity: None,
        authority: Arc::new(GitDeliveryAuthority::new(transport)),
        token: String::new(),
        git_credentials: None,
        base_revision: Some(repository.base.clone()),
    };
    let reference = retention
        .publish()
        .await
        .expect("first retention publishes")
        .expect("the first worker commit is retained");
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &reference]),
        first
    );

    // Diverged head: rewrite the same path with a different commit that does not descend from it.
    git_output(
        &repository.workspace,
        &["checkout", "--detach", &repository.base],
    );
    std::fs::write(repository.workspace.join("second.txt"), "second change\n")
        .expect("write second change");
    commit_all(&repository.workspace, "second change");
    let second = git_output(&repository.workspace, &["rev-parse", "HEAD"]);
    assert_ne!(first, second);
    let reference = retention
        .publish()
        .await
        .expect("second retention publishes")
        .expect("the second worker commit is retained");
    assert_eq!(reference, format!("refs/zeroshot/runs/{}", run_id.as_str()));
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &reference]),
        second
    );
    assert_eq!(
        git_output(
            &repository.remote,
            &["rev-parse", &format!("{reference}-{}", &first[..12])]
        ),
        first,
        "the earlier commit stays reachable from its own immutable anchor"
    );
}

#[tokio::test]
async fn two_resume_parts_keep_their_own_run_level_refs() {
    let repository = TestGitRepository::candidate();
    std::fs::write(repository.workspace.join("first.txt"), "first part\n")
        .expect("write first part");
    commit_all(&repository.workspace, "first part");
    let first = git_output(&repository.workspace, &["rev-parse", "HEAD"]);
    let first_run = RunId::new("run-retention-part-one");
    let transport = GitTransport::new(
        GitTransportConfig {
            git_program: "git".into(),
            workspace: repository.workspace.clone(),
            home_directory: repository.root.path().to_owned(),
            private_directory: repository.root.path().to_owned(),
            identity: None,
            local_environment: None,
            deadline: Duration::from_secs(30),
        },
        &repository.remote,
    );
    let authority: Arc<dyn crate::source_code_provider::SourceDeliveryAuthority> =
        Arc::new(GitDeliveryAuthority::new(transport));
    let retention = WorkspaceRetention {
        run_id: first_run.clone(),
        workspace: repository.workspace.clone(),
        target: crate::source_code_provider::DeliveryTarget::new(
            "example/repository",
            "main",
            repository.base.clone(),
        )
        .expect("valid target"),
        git_program: "git".into(),
        git_identity: None,
        authority: authority.clone(),
        token: String::new(),
        git_credentials: None,
        base_revision: Some(repository.base.clone()),
    };
    let first_reference = retention
        .publish()
        .await
        .expect("first part publishes")
        .expect("the first part is retained");
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &first_reference]),
        first
    );

    // A successor part is a distinct RunId and its head need not descend from the first part.
    git_output(
        &repository.workspace,
        &["checkout", "--detach", &repository.base],
    );
    std::fs::write(repository.workspace.join("second.txt"), "second part\n")
        .expect("write second part");
    commit_all(&repository.workspace, "second part");
    let second = git_output(&repository.workspace, &["rev-parse", "HEAD"]);
    let second_run = RunId::new("run-retention-part-two");
    let retention = WorkspaceRetention {
        run_id: second_run.clone(),
        workspace: repository.workspace.clone(),
        target: crate::source_code_provider::DeliveryTarget::new(
            "example/repository",
            "main",
            repository.base.clone(),
        )
        .expect("valid target"),
        git_program: "git".into(),
        git_identity: None,
        authority,
        token: String::new(),
        git_credentials: None,
        base_revision: Some(repository.base.clone()),
    };
    let second_reference = retention
        .publish()
        .await
        .expect("second part publishes")
        .expect("the second part is retained");
    assert_eq!(
        first_reference,
        format!("refs/zeroshot/runs/{}", first_run.as_str())
    );
    assert_eq!(
        second_reference,
        format!("refs/zeroshot/runs/{}", second_run.as_str())
    );
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &first_reference]),
        first,
        "the first part's name still points at its own commit"
    );
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &second_reference]),
        second,
        "the second part's name points at its own commit"
    );
    assert_eq!(
        git_output(
            &repository.remote,
            &["for-each-ref", "--format=%(refname)", "refs/heads"]
        ),
        "refs/heads/main"
    );
}

#[tokio::test]
async fn production_salvage_workspace_recovers_a_worker_commit_after_a_restart() {
    let storage = tempfile::tempdir().expect("storage root");
    let repository = TestGitRepository::candidate();
    std::fs::write(repository.workspace.join("worker.txt"), "worker change\n")
        .expect("write worker change");
    commit_all(&repository.workspace, "worker change");
    let worker_commit = git_output(&repository.workspace, &["rev-parse", "HEAD"]);
    let run_id = RunId::new("run-recovered-retention");
    let run_root = run_directory(storage.path(), &run_id);
    std::fs::create_dir_all(&run_root).expect("run root");
    std::fs::rename(&repository.workspace, run_root.join("workspace"))
        .expect("retains the workspace under allocator storage");
    let allocator = crate::native_v2_hosting::tests::fixtures::capsule_allocator(
        crate::native_v2_hosting::tests::fixtures::capsule_config(storage.path().to_owned()),
    )
    .expect("allocator");
    let reference = allocator
        .salvage_workspace(&run_id)
        .await
        .expect("salvage succeeds")
        .expect("the worker commit is retained");
    assert_eq!(reference, format!("refs/zeroshot/runs/{}", run_id.as_str()));
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &reference]),
        worker_commit
    );
    assert_eq!(
        git_output(
            &repository.remote,
            &["for-each-ref", "--format=%(refname)", "refs/heads"]
        ),
        "refs/heads/main"
    );
    std::fs::remove_dir_all(run_root.join("workspace")).expect("workspace cleanup");
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &reference]),
        worker_commit,
        "the retained commit remains reachable after the workspace is deleted"
    );
}

async fn create_nonterminal_run(
    ledger: &crate::v2_run_ledger::sqlite::SqliteRunLedger,
    run_id: &RunId,
    key: &str,
) {
    use openengine_cluster_protocol::{IdempotencyKey, Sha256Digest};
    use openengine_cluster_testkit::assertions::AssertValue;
    let admitted = crate::native_v2_runner::test_support::admitted();
    ledger
        .create_or_get(crate::v2_run_ledger::CreateRun {
            run_id: run_id.clone(),
            submission_key: IdempotencyKey::new(key).assert_value(),
            submission_digest: Sha256Digest::new("d".repeat(64)).assert_value(),
            admitted,
        })
        .await
        .assert_value();
    ledger
        .append(run_id, vec![crate::v2_run_ledger::RunEvent::RunStarted])
        .await
        .assert_value();
}

async fn retained_production_workspace(
    storage: &std::path::Path,
    repository: &TestGitRepository,
    run_id: &RunId,
) -> std::path::PathBuf {
    let run_root = run_directory(storage, run_id);
    std::fs::create_dir_all(&run_root).expect("run root");
    std::fs::rename(&repository.workspace, run_root.join("workspace"))
        .expect("retains the workspace under allocator storage");
    run_root
}

#[tokio::test]
async fn production_reconciliation_salvages_before_destroying_a_lost_runtime() {
    use crate::v2_run_ledger::{RunLedger, sqlite::SqliteRunLedger};
    let storage = tempfile::tempdir().expect("storage root");
    let repository = TestGitRepository::candidate();
    std::fs::write(repository.workspace.join("worker.txt"), "worker change\n")
        .expect("write worker change");
    commit_all(&repository.workspace, "worker change");
    let worker_commit = git_output(&repository.workspace, &["rev-parse", "HEAD"]);
    let run_id = RunId::new("run-reconcile-retention");
    let _run_root = retained_production_workspace(storage.path(), &repository, &run_id).await;
    let ledger = SqliteRunLedger::open(storage.path().join("ledger.sqlite3")).expect("ledger");
    create_nonterminal_run(&ledger, &run_id, "reconcile-retention").await;
    let allocator = crate::native_v2_hosting::tests::fixtures::capsule_allocator(
        crate::native_v2_hosting::tests::fixtures::capsule_config(storage.path().to_owned()),
    )
    .expect("allocator");
    let _controller = crate::native_v2_platform::NativeV2PlatformController::new(
        Arc::new(ledger.clone()),
        Arc::new(allocator),
    )
    .await
    .expect("reconciliation");
    let stored = ledger.get(&run_id).await.expect("read run").expect("run");
    assert_eq!(
        stored.snapshot.salvaged_ref.as_deref(),
        Some(format!("refs/zeroshot/runs/{}", run_id.as_str()).as_str())
    );
    assert!(stored.snapshot.terminal.is_some());
    assert_eq!(
        git_output(
            &repository.remote,
            &[
                "rev-parse",
                &format!("refs/zeroshot/runs/{}", run_id.as_str())
            ]
        ),
        worker_commit
    );
    assert_eq!(
        git_output(
            &repository.remote,
            &["for-each-ref", "--format=%(refname)", "refs/heads"]
        ),
        "refs/heads/main"
    );
}

#[tokio::test]
async fn production_reconstructed_force_salvages_before_destroying_the_workspace() {
    use crate::v2_run_ledger::{RunLedger, sqlite::SqliteRunLedger};
    let storage = tempfile::tempdir().expect("storage root");
    let ledger = SqliteRunLedger::open(storage.path().join("ledger.sqlite3")).expect("ledger");
    let allocator = crate::native_v2_hosting::tests::fixtures::capsule_allocator(
        crate::native_v2_hosting::tests::fixtures::capsule_config(storage.path().to_owned()),
    )
    .expect("allocator");
    let controller = crate::native_v2_platform::NativeV2PlatformController::new(
        Arc::new(ledger.clone()),
        Arc::new(allocator),
    )
    .await
    .expect("empty controller");
    let repository = TestGitRepository::candidate();
    std::fs::write(repository.workspace.join("worker.txt"), "worker change\n")
        .expect("write worker change");
    commit_all(&repository.workspace, "worker change");
    let worker_commit = git_output(&repository.workspace, &["rev-parse", "HEAD"]);
    let run_id = RunId::new("run-force-retention");
    let _run_root = retained_production_workspace(storage.path(), &repository, &run_id).await;
    create_nonterminal_run(&ledger, &run_id, "force-retention").await;
    controller
        .force(openengine_cluster_protocol::RunForceParams::new(
            run_id.clone(),
        ))
        .await
        .expect("force settles");
    let stored = ledger.get(&run_id).await.expect("read run").expect("run");
    assert_eq!(
        stored.snapshot.salvaged_ref.as_deref(),
        Some(format!("refs/zeroshot/runs/{}", run_id.as_str()).as_str())
    );
    assert!(matches!(
        stored.snapshot.terminal,
        Some(openengine_cluster_protocol::TerminalResult::Failed { ref reason, .. })
            if reason.as_str() == "force_stopped"
    ));
    assert_eq!(
        git_output(
            &repository.remote,
            &[
                "rev-parse",
                &format!("refs/zeroshot/runs/{}", run_id.as_str())
            ]
        ),
        worker_commit
    );
}

#[tokio::test]
async fn unchanged_base_is_not_mistaken_for_a_worker_commit() {
    let repository = TestGitRepository::candidate();
    let run_id = RunId::new("run-retention-base");
    let transport = GitTransport::new(
        GitTransportConfig {
            git_program: "git".into(),
            workspace: repository.workspace.clone(),
            home_directory: repository.root.path().to_owned(),
            private_directory: repository.root.path().to_owned(),
            identity: None,
            local_environment: None,
            deadline: Duration::from_secs(30),
        },
        &repository.remote,
    );
    let retention = WorkspaceRetention {
        run_id,
        workspace: repository.workspace.clone(),
        target: crate::source_code_provider::DeliveryTarget::new(
            "example/repository",
            "main",
            repository.base.clone(),
        )
        .expect("valid target"),
        git_program: "git".into(),
        git_identity: None,
        authority: Arc::new(GitDeliveryAuthority::new(transport)),
        token: String::new(),
        git_credentials: None,
        base_revision: Some(repository.base.clone()),
    };
    assert_eq!(retention.publish().await.expect("retention succeeds"), None);
}

#[cfg(target_os = "linux")]
struct FullVolume {
    path: std::path::PathBuf,
}

#[cfg(target_os = "linux")]
impl Drop for FullVolume {
    fn drop(&mut self) {
        // SAFETY: the path is owned by this test and was mounted below.
        unsafe {
            libc::umount2(
                std::ffi::CString::new(self.path.as_os_str().as_encoded_bytes())
                    .expect("mount path")
                    .as_ptr(),
                libc::MNT_DETACH,
            );
        }
    }
}

#[cfg(target_os = "linux")]
fn fill_tmpfs(path: &std::path::Path) -> Option<FullVolume> {
    // SAFETY: geteuid only observes process identity.
    if unsafe { libc::geteuid() } != 0 {
        return None;
    }
    let source = std::ffi::CString::new("tmpfs").expect("source");
    let target = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).expect("target");
    let kind = std::ffi::CString::new("tmpfs").expect("kind");
    let options = std::ffi::CString::new("size=1m,mode=0700").expect("options");
    // SAFETY: all pointers are live NUL-terminated strings for the duration of the call.
    if unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            kind.as_ptr(),
            0,
            options.as_ptr().cast(),
        )
    } != 0
    {
        return None;
    }
    Some(FullVolume {
        path: path.to_owned(),
    })
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn root_a_commit_survives_a_real_full_ledger_volume_and_workspace_cleanup() {
    use openengine_cluster_protocol::{IdempotencyKey, Sha256Digest};
    use openengine_cluster_testkit::assertions::AssertValue;
    use crate::v2_run_ledger::sqlite::SqliteRunLedger;
    use crate::v2_run_ledger::{CreateRun, RunEvent, RunLedger, SafeLogLine, SafeLogStream};

    let root = tempfile::tempdir().assert_value();
    let volume = root.path().join("ledger-volume");
    std::fs::create_dir(&volume).assert_value();
    let Some(_mounted) = fill_tmpfs(&volume) else {
        eprintln!(
            "full-volume retention regression skipped: mounting a test volume is unavailable"
        );
        return;
    };
    // A real ledger volume also holds build output; keep that non-private occupant visible.
    std::fs::write(volume.join("build-output"), vec![0_u8; 1024]).assert_value();
    let admitted = crate::native_v2_runner::test_support::admitted();
    let ledger_run_id = RunId::new(uuid::Uuid::now_v7().to_string());
    let ledger = SqliteRunLedger::open(volume.join("ledger.sqlite3")).assert_value();
    ledger
        .create_or_get(CreateRun {
            run_id: ledger_run_id.clone(),
            submission_key: IdempotencyKey::new("retention-full-volume").assert_value(),
            submission_digest: Sha256Digest::new("c".repeat(64)).assert_value(),
            admitted,
        })
        .await
        .assert_value();
    let line = SafeLogLine::new("x".repeat(15_000)).assert_value();
    let mut failure = None;
    for _ in 0..256 {
        match ledger
            .append(
                &ledger_run_id,
                vec![RunEvent::SafeLog {
                    execution: None,
                    timestamp: crate::native_v2_runner::current_timestamp(),
                    stream: SafeLogStream::Output,
                    line: line.clone(),
                    diagnostic: None,
                }],
            )
            .await
        {
            Ok(_) => {}
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    let full = failure.expect("the tiny ledger volume fills").to_string();
    assert!(full.contains("run ledger SQLite storage failed"), "{full}");
    assert!(
        full.contains("Largest occupants of the storage volume"),
        "{full}"
    );

    let repository = TestGitRepository::candidate();
    std::fs::write(repository.workspace.join("worker.txt"), "worker change\n")
        .expect("write worker change");
    commit_all(&repository.workspace, "worker change");
    let worker_commit = git_output(&repository.workspace, &["rev-parse", "HEAD"]);
    let run_id = RunId::new("run-full-volume-retention");
    let transport = GitTransport::new(
        GitTransportConfig {
            git_program: "git".into(),
            workspace: repository.workspace.clone(),
            home_directory: repository.root.path().to_owned(),
            private_directory: repository.root.path().to_owned(),
            identity: None,
            local_environment: None,
            deadline: Duration::from_secs(30),
        },
        &repository.remote,
    );
    let retention = WorkspaceRetention {
        run_id: run_id.clone(),
        workspace: repository.workspace.clone(),
        target: crate::source_code_provider::DeliveryTarget::new(
            "example/repository",
            "main",
            repository.base.clone(),
        )
        .expect("valid target"),
        git_program: "git".into(),
        git_identity: None,
        authority: Arc::new(GitDeliveryAuthority::new(transport)),
        token: String::new(),
        git_credentials: None,
        base_revision: Some(repository.base.clone()),
    };
    let reference = retention
        .publish()
        .await
        .expect("retention publishes")
        .expect("the worker commit is retained");
    std::fs::remove_dir_all(&repository.workspace).expect("cleanup destroys the workspace");
    assert_eq!(
        git_output(&repository.remote, &["rev-parse", &reference]),
        worker_commit
    );
    assert_eq!(
        git_output(
            &repository.remote,
            &["for-each-ref", "--format=%(refname)", "refs/heads"]
        ),
        "refs/heads/main"
    );
}
