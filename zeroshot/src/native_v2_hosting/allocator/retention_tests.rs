//! A real Git push proves the run-scoped ref survives workspace cleanup without touching a branch.
use super::*;
use crate::native_v2_candidate::test_support::{TestGitRepository, commit_all, git_output};
use crate::native_v2_delivery::transport::{GitTransport, GitTransportConfig};
use crate::source_code_provider::adapters::core::GitDeliveryAuthority;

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
