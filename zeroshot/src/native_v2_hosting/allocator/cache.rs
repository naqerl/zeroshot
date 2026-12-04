//! One run-scoped build cache shared by every node; it never enters the delivered workspace.
use super::*;

pub(super) const CARGO_HOME: &str = "CARGO_HOME";
pub(super) const CARGO_TARGET_DIR: &str = "CARGO_TARGET_DIR";

pub(super) fn directory(run_root: &Path) -> PathBuf {
    run_root.join("cache")
}

pub(super) fn process_environment(run_root: &Path) -> [(String, String); 2] {
    let cache = directory(run_root);
    [
        (
            CARGO_HOME.to_owned(),
            cache.join("cargo").to_string_lossy().into_owned(),
        ),
        (
            CARGO_TARGET_DIR.to_owned(),
            cache.join("target").to_string_lossy().into_owned(),
        ),
    ]
}

pub(super) fn prepare(run_root: &Path, identity: HostedProcessIdentity) -> std::io::Result<()> {
    let cache = directory(run_root);
    ensure_directory(&cache)?;
    for path in [cache.join("cargo"), cache.join("target")] {
        ensure_directory(&path)?;
    }
    set_owner(&cache, identity)?;
    Ok(())
}

fn ensure_directory(path: &Path) -> std::io::Result<()> {
    match crate::execution::platform::create_private_directory(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let metadata = std::fs::symlink_metadata(path)?;
            if metadata.is_dir() && !metadata.file_type().is_symlink() {
                Ok(())
            } else {
                Err(std::io::Error::other(
                    "build cache path is not a private directory",
                ))
            }
        }
        Err(error) => Err(error),
    }
}

fn set_owner(path: &Path, identity: HostedProcessIdentity) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{chown, MetadataExt};
        // Only a privileged allocation can hand these bytes to a disjoint writer UID. An
        // unprivileged allocator already runs as that writer and must not require chown.
        if unsafe { libc::geteuid() } == 0 {
            chown(path, Some(identity.uid()), Some(identity.gid()))?;
            for entry in std::fs::read_dir(path)? {
                chown(entry?.path(), Some(identity.uid()), Some(identity.gid()))?;
            }
        } else {
            let metadata = std::fs::symlink_metadata(path)?;
            if metadata.uid() != unsafe { libc::geteuid() } {
                return Err(std::io::Error::other(
                    "build cache is not owned by the current writer",
                ));
            }
        }
    }
    #[cfg(not(unix))]
    let _ = (path, identity);
    Ok(())
}
