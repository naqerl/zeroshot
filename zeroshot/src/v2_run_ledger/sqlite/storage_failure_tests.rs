use super::*;
use openengine_cluster_testkit::assertions::AssertValue;

#[path = "migration_failure_tests.rs"]
mod migration;

fn assert_native_cause(failure: &crate::v2_run_ledger::SqliteStorageError) {
    if failure.code.extended_code == rusqlite::ffi::SQLITE_CANTOPEN_ISDIR {
        assert_eq!(
            failure.system_error, None,
            "SQLite detected a directory without a failed OS call"
        );
    } else {
        #[cfg(unix)]
        assert!(
            failure.system_error.is_some(),
            "native journal I/O cause retained"
        );
    }
}

#[tokio::test]
async fn journal_open_failure_reports_ledger_volume_without_claiming_exhaustion() {
    let root = tempfile::tempdir().assert_value();
    let path = root.path().join("private-ledger.sqlite3");
    let ledger = SqliteRunLedger::open(&path).assert_value();
    // A directory in place of the rollback journal forces a storage failure without filling a disk.
    std::fs::create_dir(root.path().join("private-ledger.sqlite3-journal")).assert_value();
    let error = ledger
        .with_connection(|connection| {
            connection
                .execute_batch("CREATE TABLE injected_failure (value TEXT)")
                .map_err(sqlite_error)
        })
        .await
        .expect_err("journal access fails");
    let message = error.to_string();
    assert!(message.contains("Error code "), "{message}");
    assert!(
        message.contains("Available space on the storage volume:"),
        "{message}"
    );
    assert!(!message.contains("Free space or select a larger run size"));
    assert!(!message.contains("private-ledger"));
    let RunLedgerError::SqliteStorage(failure) = error else {
        panic!("expected SQLite failure");
    };
    assert_native_cause(&failure);
    assert!(failure.available_bytes.is_some_and(|bytes| bytes > 0));
}

#[tokio::test]
async fn transaction_failure_retains_native_cause_before_rollback() {
    let root = tempfile::tempdir().assert_value();
    let path = root.path().join("ledger.sqlite3");
    let ledger = SqliteRunLedger::open(&path).assert_value();
    std::fs::create_dir(root.path().join("ledger.sqlite3-journal")).assert_value();
    let error = ledger
        .with_transaction(|transaction| {
            transaction
                .execute_batch("CREATE TABLE injected_failure (value TEXT)")
                .map_err(sqlite_error)
        })
        .await
        .expect_err("journal access fails");
    let RunLedgerError::SqliteStorage(failure) = error else {
        panic!("expected SQLite failure");
    };
    assert!(matches!(
        failure.code.code,
        rusqlite::ffi::ErrorCode::CannotOpen | rusqlite::ffi::ErrorCode::SystemIoFailure
    ));
    assert_native_cause(&failure);
    assert!(failure.available_bytes.is_some_and(|bytes| bytes > 0));
    // The rollback settled: repairing the journal path allows the same connection to write.
    std::fs::remove_dir(root.path().join("ledger.sqlite3-journal")).assert_value();
    ledger
        .with_transaction(|transaction| {
            transaction
                .execute_batch("CREATE TABLE recovered (value TEXT)")
                .map_err(sqlite_error)
        })
        .await
        .assert_value();
}

#[test]
fn unavailable_space_query_preserves_the_original_failure_and_runs_once() {
    let original = sqlite_error(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
        Some("private database payload".to_owned()),
    ));
    let mut queries = 0;
    let error = storage_context(original.clone(), None, || {
        queries += 1;
        crate::v2_run_ledger::StorageEvidence::default()
    });
    assert_eq!(queries, 1);
    assert_eq!(error, original);
    assert!(!error.to_string().contains("private"));
    assert!(!error.to_string().contains("Available space"));
    assert!(
        !error
            .to_string()
            .contains("Free space or select a larger run size")
    );
}

#[test]
fn open_failure_includes_space_without_exposing_the_path() {
    let root = tempfile::tempdir().assert_value();
    // Opening a directory as SQLite fails even for an elevated test user.
    let error = match SqliteRunLedger::open(root.path()) {
        Err(error) => error,
        Ok(_) => panic!("opening a directory must fail"),
    };
    let message = error.to_string();
    let RunLedgerError::SqliteStorage(failure) = &error else {
        panic!("expected SQLite failure");
    };
    assert_eq!(failure.code.code, rusqlite::ffi::ErrorCode::CannotOpen);
    assert!(
        message.contains(&format!("Error code {}", failure.code.extended_code)),
        "{message}"
    );
    assert!(message.contains("Available space on the storage volume:"));
    assert!(!message.contains(&*root.path().to_string_lossy()));
    assert!(!message.contains("Free space or select a larger run size"));
}

#[test]
fn guidance_requires_exhaustion_evidence() {
    use crate::v2_run_ledger::SqliteStorageError;
    use rusqlite::ffi::{Error, SQLITE_CANTOPEN, SQLITE_FULL};

    #[cfg(unix)]
    let no_space = libc::ENOSPC;
    #[cfg(windows)]
    let no_space = windows_sys::Win32::Foundation::ERROR_DISK_FULL as i32;
    for (code, system_error, available_bytes, guidance) in [
        (SQLITE_CANTOPEN, None, None, false),
        (SQLITE_CANTOPEN, None, Some(12345), false),
        (SQLITE_CANTOPEN, None, Some(0), true),
        (SQLITE_CANTOPEN, Some(no_space), Some(12345), true),
        (SQLITE_FULL, None, Some(12345), false),
        (SQLITE_FULL, None, None, true),
    ] {
        let error = RunLedgerError::SqliteStorage(SqliteStorageError {
            code: Error::new(code),
            system_error,
            available_bytes,
            volume_mount_point: None,
            volume_total_bytes: None,
            occupants: Vec::new(),
        });
        let message = error.to_string();
        assert_eq!(
            message.contains("Free space or select a larger run size before resuming"),
            guidance,
            "{message}"
        );
        let refused = code == SQLITE_FULL && available_bytes == Some(12345);
        assert_eq!(
            message.contains("The write was refused (SQLITE_FULL, code 13)"),
            refused,
            "{message}"
        );
        if refused {
            assert!(
                message.contains("the storage volume reports 12345 B free"),
                "{message}"
            );
        }
        if let Some(bytes) = available_bytes {
            assert!(message.contains(&format!("Available space on the storage volume: {bytes} B")));
        }
        if let Some(code) = system_error {
            assert!(message.contains(&std::io::Error::from_raw_os_error(code).to_string()));
        }
    }
}

#[test]
fn a_full_sqlite_database_retains_its_machine_error() {
    let connection = Connection::open_in_memory().assert_value();
    connection
        .pragma_update(None, "max_page_count", 1)
        .assert_value();
    let result = SqliteRunLedger::from_connection(connection, None);
    let Err(RunLedgerError::SqliteStorage(code)) = result else {
        panic!("expected SQLite capacity failure");
    };
    assert_eq!(code.code.extended_code, rusqlite::ffi::SQLITE_FULL);
    assert_eq!(code.system_error, None);
    assert_eq!(code.available_bytes, None);
    assert!(
        RunLedgerError::SqliteStorage(code)
            .to_string()
            .contains("database is full")
    );
}

#[test]
fn schema_failure_measures_space_on_the_database_volume() {
    let root = tempfile::tempdir().assert_value();
    let path = root.path().join("ledger.sqlite3");
    let connection = Connection::open(&path).assert_value();
    connection
        .pragma_update(None, "max_page_count", 1)
        .assert_value();
    let Err(RunLedgerError::SqliteStorage(failure)) =
        SqliteRunLedger::from_connection(connection, Some(path))
    else {
        panic!("expected SQLite capacity failure");
    };
    assert_eq!(failure.code.extended_code, rusqlite::ffi::SQLITE_FULL);
    assert!(failure.available_bytes.is_some_and(|bytes| bytes > 0));
}

#[test]
fn sqlite_diagnostics_exclude_arbitrary_input_text() {
    let error = sqlite_error(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_WRITE),
        Some("secret trigger input".to_owned()),
    ));
    let message = error.to_string();
    assert!(message.contains(&rusqlite::ffi::SQLITE_IOERR_WRITE.to_string()));
    assert!(!message.contains("secret"));
    assert!(matches!(error, RunLedgerError::SqliteStorage(code)
        if code.code.extended_code == rusqlite::ffi::SQLITE_IOERR_WRITE));
}

#[test]
fn volume_evidence_names_the_mount_and_three_largest_occupants() {
    let root = tempfile::tempdir().assert_value();
    let ledger = root.path().join("nested/ledger.sqlite3");
    std::fs::create_dir_all(ledger.parent().assert_value()).assert_value();
    for (name, size) in [("small", 8_u64), ("largest", 4096), ("middle", 512)] {
        std::fs::write(root.path().join(name), vec![0_u8; size as usize]).assert_value();
    }
    let evidence = storage_evidence(Some(&ledger));
    let mount = evidence
        .volume_mount_point
        .as_deref()
        .assert_value_with("volume mount point");
    assert!(mount.is_absolute());
    assert!(root.path().starts_with(mount));
    assert!(!mount.to_string_lossy().contains("ledger.sqlite3"));
    assert!(evidence.available_bytes.is_some_and(|bytes| bytes > 0));
    assert!(evidence.occupants.len() <= 3);
    // The helper itself is deterministic even on a busy shared volume.
    let occupants = largest_occupants(root.path(), &ledger);
    assert_eq!(occupants.len(), 3);
    assert_eq!(occupants[0].name, "largest");
    assert!(occupants[0].bytes >= occupants[1].bytes);
    assert!(occupants[1].bytes >= occupants[2].bytes);
}

#[test]
fn occupants_never_name_the_ledger_or_its_sidecars() {
    let root = tempfile::tempdir().assert_value();
    let ledger = root.path().join("private-ledger.sqlite3");
    for (name, size) in [
        ("private-ledger.sqlite3", 8192_u64),
        ("private-ledger.sqlite3-journal", 4096),
        ("private-ledger.sqlite3-wal", 2048),
        ("private-ledger.sqlite3-shm", 1024),
        ("build-output", 16384),
    ] {
        std::fs::write(root.path().join(name), vec![0_u8; size as usize]).assert_value();
    }
    let occupants = largest_occupants(root.path(), &ledger);
    assert_eq!(
        occupants
            .iter()
            .map(|occupant| occupant.name.as_str())
            .collect::<Vec<_>>(),
        vec!["build-output"]
    );
    assert!(
        !occupants
            .iter()
            .any(|occupant| occupant.name.contains("ledger"))
    );
}

#[test]
fn exhaustion_reports_the_volume_occupants_and_the_next_catalog_size() {
    use crate::v2_run_ledger::{SqliteStorageError, StorageEvidence};
    let root = tempfile::tempdir().assert_value();
    let ledger = root.path().join("ledger.sqlite3");
    std::fs::write(root.path().join("occupant"), vec![0_u8; 1024]).assert_value();
    let mut failure = SqliteStorageError {
        code: rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
        system_error: None,
        available_bytes: Some(0),
        volume_mount_point: None,
        volume_total_bytes: None,
        occupants: Vec::new(),
    };
    failure.apply(storage_evidence(Some(&ledger)));
    failure.available_bytes = Some(0);
    let message = failure.to_string();
    assert!(
        message.contains("Available space on the storage volume: 0 B"),
        "{message}"
    );
    assert!(message.contains("Ledger storage volume: "), "{message}");
    assert!(
        message.contains("Largest occupants of the storage volume: "),
        "{message}"
    );
    let total = failure.volume_total_bytes.assert_value_with("volume total");
    let occupied = failure
        .occupants
        .iter()
        .map(|occupant| occupant.bytes)
        .sum::<u64>();
    let need = occupied.max(total).saturating_mul(2);
    let (expected_size, expected_disk) = [
        ("medium", 64_u64),
        ("large", 128),
        ("xl", 256),
        ("xxl", 512),
        ("xxxl", 1024),
    ]
    .into_iter()
    .find(|(_, disk_gib)| disk_gib.saturating_mul(1024 * 1024 * 1024) >= need)
    .unwrap_or(("xxxl", 1024));
    assert!(
        message.contains(&format!(
            "Recommended run size: `{expected_size}` ({expected_disk} GiB disk)"
        )),
        "{message}"
    );
    assert!(!message.contains("ledger.sqlite3"), "{message}");
    // A permissions/open failure keeps the same evidence but never claims exhaustion.
    failure.code = rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN);
    failure.available_bytes = Some(12345);
    failure.system_error = None;
    let message = failure.to_string();
    assert!(!message.contains("Recommended run size"), "{message}");
    assert!(!message.contains("Free space or select"), "{message}");
    assert!(matches!(
        StorageEvidence::default(),
        StorageEvidence {
            available_bytes: None,
            volume_total_bytes: None,
            volume_mount_point: None,
            ..
        }
    ));
}

#[cfg(target_os = "linux")]
struct TmpfsVolume {
    path: std::path::PathBuf,
}

#[cfg(target_os = "linux")]
impl Drop for TmpfsVolume {
    fn drop(&mut self) {
        // SAFETY: the path is owned by this test and was mounted by the constructor below.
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
fn mount_small_tmpfs(path: &std::path::Path) -> Option<TmpfsVolume> {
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
    Some(TmpfsVolume {
        path: path.to_owned(),
    })
}

#[test]
fn size_advice_derives_from_the_measured_volume() {
    use crate::v2_run_ledger::SqliteStorageError;
    let mut failure = SqliteStorageError {
        code: rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
        system_error: None,
        available_bytes: Some(0),
        volume_mount_point: None,
        volume_total_bytes: Some(64 * 1024 * 1024),
        occupants: Vec::new(),
    };
    let message = failure.to_string();
    assert!(
        message.contains("Recommended run size: `medium` (64 GiB disk)"),
        "{message}"
    );
    assert!(!message.contains("`xl`"), "{message}");

    failure.volume_total_bytes = Some(300 * 1024 * 1024 * 1024);
    let message = failure.to_string();
    assert!(
        message.contains("Recommended run size: `xxxl` (1024 GiB disk)"),
        "{message}"
    );
    assert!(
        !message.contains("no documented size is larger"),
        "{message}"
    );

    failure.volume_total_bytes = Some(600 * 1024 * 1024 * 1024);
    let message = failure.to_string();
    assert!(
        message.contains("Recommended run size: `xxxl` (1024 GiB disk)"),
        "{message}"
    );
    assert!(
        message.contains("no documented size is larger"),
        "{message}"
    );

    failure.volume_total_bytes = None;
    let message = failure.to_string();
    assert!(!message.contains("Recommended run size"), "{message}");
}

#[test]
fn a_refused_write_on_a_volume_with_free_space_is_not_exhaustion() {
    use crate::v2_run_ledger::SqliteStorageError;
    let failure = SqliteStorageError {
        code: rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
        system_error: None,
        available_bytes: Some(147_456),
        volume_mount_point: Some(std::path::PathBuf::from("/tmp")),
        volume_total_bytes: Some(64 * 1024 * 1024),
        occupants: Vec::new(),
    };
    let message = failure.to_string();
    assert!(
        message.contains("Ledger storage volume: /tmp (67108864 B total)"),
        "{message}"
    );
    assert!(
        message.contains("The write was refused (SQLITE_FULL, code 13)"),
        "{message}"
    );
    assert!(
        message.contains("the storage volume reports 147456 B free"),
        "{message}"
    );
    assert!(
        !message.contains("Free space or select a larger run size"),
        "{message}"
    );
    assert!(
        message.contains("Recommended run size: `medium` (64 GiB disk)"),
        "{message}"
    );
    for forbidden in ["Rust", "cargo", "codex", "claude", "pi "] {
        assert!(!message.contains(forbidden), "{message}");
    }
}

#[test]
fn occupant_scan_stops_at_an_explicit_entry_budget() {
    let root = tempfile::tempdir().assert_value();
    let ledger = root.path().join("ledger.sqlite3");
    for index in 0..12_u64 {
        std::fs::write(root.path().join(format!("entry-{index}")), vec![0_u8; 8]).assert_value();
    }
    let occupants = largest_occupants_with_budget(root.path(), &ledger, 1);
    assert_eq!(occupants.len(), 1, "{occupants:?}");
    assert!(occupants[0].name.starts_with("entry-"), "{occupants:?}");
    assert!(
        largest_occupants_with_budget(root.path(), &ledger, 0).is_empty(),
        "an exhausted entry budget scans nothing"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn root_full_temporary_ledger_volume_reports_named_cause_occupants_and_remedy() {
    let root = tempfile::tempdir().assert_value();
    let volume = root.path().join("ledger-volume");
    std::fs::create_dir(&volume).assert_value();
    let Some(_mounted) = mount_small_tmpfs(&volume) else {
        eprintln!("full tmpfs storage regression skipped: mounting a test volume is unavailable");
        return;
    };
    // A real ledger volume also holds build output; keep that non-private occupant visible.
    std::fs::write(volume.join("build-output"), vec![0_u8; 1024]).assert_value();
    let path = volume.join("private-ledger.sqlite3");
    let ledger = SqliteRunLedger::open(&path).assert_value();
    ledger
        .with_connection(|connection| {
            connection
                .execute_batch("CREATE TABLE fill (value BLOB)")
                .map_err(sqlite_error)
        })
        .await
        .assert_value();
    let mut failure = None;
    for _ in 0..256 {
        match ledger
            .with_connection(|connection| {
                connection
                    .execute("INSERT INTO fill VALUES (zeroblob(65536))", [])
                    .map_err(sqlite_error)
            })
            .await
        {
            Ok(_) => {}
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    let error = failure.expect("the tiny volume fills");
    let RunLedgerError::SqliteStorage(storage) = &error else {
        panic!("expected SQLite storage failure: {error}");
    };
    assert!(
        storage.code.code == rusqlite::ffi::ErrorCode::DiskFull
            || storage
                .system_error
                .is_some_and(|code| std::io::Error::from_raw_os_error(code).kind()
                    == std::io::ErrorKind::StorageFull),
        "{storage:?}"
    );
    let message = error.to_string();
    assert!(
        message.contains("run ledger SQLite storage failed"),
        "{message}"
    );
    assert!(message.contains("Ledger storage volume: "), "{message}");
    assert!(
        message.contains("Largest occupants of the storage volume: "),
        "{message}"
    );
    assert!(
        message.contains("Recommended run size: `medium` (64 GiB disk)"),
        "{message}"
    );
    assert!(!message.contains("private-ledger.sqlite3"), "{message}");
    let mount = storage
        .volume_mount_point
        .as_deref()
        .assert_value_with("mount point");
    assert_eq!(mount, volume);
    assert!(!storage.occupants.is_empty());
}
