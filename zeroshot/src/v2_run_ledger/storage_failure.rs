//! Machine-owned evidence only: SQLite messages can contain SQL, triggers and payloads.

use std::{fmt, io, path::PathBuf};

/// One bounded, named occupant of the ledger's storage volume.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageOccupant {
    pub name: String,
    pub bytes: u64,
}

/// Evidence measured from the ledger's storage volume after a failed operation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StorageEvidence {
    pub available_bytes: Option<u64>,
    pub volume_total_bytes: Option<u64>,
    pub volume_mount_point: Option<PathBuf>,
    pub occupants: Vec<StorageOccupant>,
}

/// The smallest documented platform size for a workspace-wide Rust build.
const MINIMUM_RUST_RUN_SIZE: (&str, u64) = ("xl", 256);
const RUN_SIZES: [(&str, u64); 5] = [
    ("medium", 64),
    ("large", 128),
    ("xl", 256),
    ("xxl", 512),
    ("xxxl", 1_024),
];

/// Safe evidence from one failed ledger operation, independent of its recovery attempts.
#[derive(Clone, Debug, PartialEq)]
pub struct SqliteStorageError {
    pub code: rusqlite::ffi::Error,
    /// SQLite's native OS error, when still attributable to the failed operation.
    pub system_error: Option<i32>,
    /// Available bytes on the ledger's filesystem, measured only after failure.
    pub available_bytes: Option<u64>,
    /// Mount point of the volume, never the run's private ledger path.
    pub volume_mount_point: Option<PathBuf>,
    /// Total bytes of that volume, used to select a larger documented run size.
    pub volume_total_bytes: Option<u64>,
    /// At most three largest direct occupants of the volume, with bounded sizes.
    pub occupants: Vec<StorageOccupant>,
}

impl From<rusqlite::ffi::Error> for SqliteStorageError {
    fn from(code: rusqlite::ffi::Error) -> Self {
        Self {
            code,
            system_error: None,
            available_bytes: None,
            volume_mount_point: None,
            volume_total_bytes: None,
            occupants: Vec::new(),
        }
    }
}

impl SqliteStorageError {
    pub(crate) fn apply(&mut self, evidence: StorageEvidence) {
        self.available_bytes = evidence.available_bytes;
        self.volume_mount_point = evidence.volume_mount_point;
        self.volume_total_bytes = evidence.volume_total_bytes;
        self.occupants = evidence.occupants;
    }

    fn exhausted(&self) -> bool {
        self.code.code == rusqlite::ffi::ErrorCode::DiskFull
            || self.available_bytes == Some(0)
            || self.system_error.is_some_and(|code| {
                io::Error::from_raw_os_error(code).kind() == io::ErrorKind::StorageFull
            })
    }

    /// The next documented catalog size that offers more disk than this volume.
    fn remedy(&self) -> Option<(&'static str, u64)> {
        let total = self.volume_total_bytes.unwrap_or(0);
        let minimum = RUN_SIZES
            .iter()
            .position(|(id, _)| *id == MINIMUM_RUST_RUN_SIZE.0)
            .unwrap_or(0);
        RUN_SIZES
            .iter()
            .skip(minimum)
            .copied()
            .find(|(_, disk_gib)| disk_gib.saturating_mul(1024 * 1024 * 1024) > total)
            .or_else(|| RUN_SIZES.last().copied())
    }
}

impl fmt::Display for SqliteStorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.code)?;
        if let Some(code) = self.system_error {
            write!(
                formatter,
                ". Native OS cause: {}",
                io::Error::from_raw_os_error(code)
            )?;
        }
        if let Some(bytes) = self.available_bytes {
            write!(
                formatter,
                ". Available space on the storage volume: {bytes} B"
            )?;
        }
        if let Some(volume) = &self.volume_mount_point {
            write!(formatter, ". Ledger storage volume: {}", volume.display())?;
            if let Some(total) = self.volume_total_bytes {
                write!(formatter, " ({total} B total)")?;
            }
        }
        if !self.occupants.is_empty() {
            formatter.write_str(". Largest occupants of the storage volume: ")?;
            for (index, occupant) in self.occupants.iter().enumerate() {
                if index > 0 {
                    formatter.write_str(", ")?;
                }
                write!(formatter, "{} ({} B)", occupant.name, occupant.bytes)?;
            }
        }
        if self.exhausted() {
            write!(
                formatter,
                ". Free space or select a larger run size before resuming"
            )?;
            if let Some((id, disk_gib)) = self.remedy() {
                write!(
                    formatter,
                    ". Recommended run size: `{id}` ({disk_gib} GiB disk)"
                )?;
            }
        }
        Ok(())
    }
}
