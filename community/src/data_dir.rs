//! The folder that holds everything the server keeps.

use std::fs::{self, DirBuilder, File, OpenOptions, Permissions, TryLockError};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use crate::Result;

/// What makes a folder a data folder.
const NETWORK_FILE: &str = "network.json";

/// A folder that only its owner can read, held by one server at a time.
pub struct DataDir {
    path: PathBuf,
    _lock: File,
}

impl DataDir {
    /// Opens the folder at `path`, which is made if it isn't there.
    pub fn open(path: &Path) -> Result<Self> {
        let failed = |e: io::Error| format!("can't use the data folder {}: {e}", path.display());
        private_folder(path).map_err(failed)?;
        let path = path.canonicalize().map_err(failed)?;
        // It is about to be closed to everyone else, which would do harm to a
        // folder that others use, such as /var/lib.
        if !path.join(NETWORK_FILE).exists() && holds_files(&path).map_err(failed)? {
            return Err(format!(
                "{} holds other files: give --data a new or an empty folder",
                path.display()
            )
            .into());
        }
        fs::set_permissions(&path, Permissions::from_mode(0o700)).map_err(failed)?;
        let lock = File::open(&path).map_err(failed)?;
        match lock.try_lock() {
            Ok(()) => Ok(Self { path, _lock: lock }),
            Err(TryLockError::WouldBlock) => {
                Err(format!("another server is using {}", path.display()).into())
            }
            Err(TryLockError::Error(e)) => Err(failed(e).into()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn network_file(&self) -> PathBuf {
        self.path.join(NETWORK_FILE)
    }
}

/// Whether the folder holds anything but what a first start that was cut short
/// leaves behind.
fn holds_files(path: &Path) -> io::Result<bool> {
    let leftover = unfinished(Path::new(NETWORK_FILE));
    for entry in fs::read_dir(path)? {
        if entry?.file_name() != leftover.as_os_str() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Makes the folder at `path`, for its owner only, unless it is there.
pub fn private_folder(path: &Path) -> io::Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(path)
}

/// Writes the file at `path`, for its owner only. A reader, and a server that
/// stops halfway, finds the old content or the new, never a part of it.
pub fn write(path: &Path, content: &[u8]) -> io::Result<()> {
    let new = unfinished(path);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&new)?;
    file.write_all(content)?;
    file.sync_all()?;
    fs::rename(&new, path)?;
    match path.parent() {
        Some(folder) => File::open(folder)?.sync_all(),
        None => Ok(()),
    }
}

fn unfinished(path: &Path) -> PathBuf {
    path.with_extension("tmp")
}
