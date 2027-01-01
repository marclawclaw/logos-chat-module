//! An account in a file: its key, its conversations and their messages.
//!
//! A backup is a copy of `chat.db` that SQLCipher encrypts under a passphrase. It
//! leaves out `identity.db`: libchat's ratchets move on with every message, and two
//! installations that run from one copy of them break each other's conversations. So
//! whoever opens a backup runs as a new installation of the account, which the others
//! in its conversations invite back in, and reads what was said before in the copy.

use std::fs;
use std::path::Path;

use logos_account::AccountAddr;
use rusqlite::{Connection, ErrorCode};

use crate::actions::CoreError;
use crate::persistence;

/// The shortest passphrase a backup is made under. Whoever gets hold of the file can
/// try one after the other for as long as they like.
const MIN_PASSPHRASE: usize = 12;

/// Writes `chat_db`, the open `chat.db` of an account on the network `network` (see
/// [`crate::network::Network::id`]), to the new file `to`, encrypted under
/// `passphrase`. Leaves no file when it fails.
pub(crate) fn write(
    chat_db: &Connection,
    network: &str,
    to: &Path,
    passphrase: &str,
) -> Result<(), CoreError> {
    if passphrase.trim().chars().count() < MIN_PASSPHRASE {
        return Err(CoreError::BadArgument(format!(
            "the passphrase needs at least {MIN_PASSPHRASE} characters"
        )));
    }
    if !to.is_absolute() {
        return Err(CoreError::BadArgument(
            "the backup needs an absolute path".into(),
        ));
    }
    if to.exists() {
        return Err(CoreError::BadArgument(format!(
            "{} exists already",
            to.display()
        )));
    }
    let mut unfinished = to.as_os_str().to_owned();
    unfinished.push(".part");
    let unfinished = Path::new(&unfinished);
    let failed = |e: std::io::Error| {
        CoreError::BadArgument(format!(
            "the backup can't be written to {}: {e}",
            to.display()
        ))
    };
    create_private(unfinished).map_err(failed)?;
    let written = persistence::copy_for_new_installation(chat_db, unfinished, passphrase)
        .and_then(|()| note_network(unfinished, passphrase, network))
        .map_err(CoreError::from)
        .and_then(|()| {
            fs::File::open(unfinished)
                .and_then(|file| file.sync_all())
                .and_then(|()| fs::rename(unfinished, to))
                .map_err(failed)
        });
    if written.is_err() {
        let _ = fs::remove_file(unfinished);
    }
    written
}

/// An account must not reach a network it wasn't made on, so its backup names it.
fn note_network(backup: &Path, passphrase: &str, network: &str) -> rusqlite::Result<()> {
    let conn = Connection::open(backup)?;
    conn.pragma_update(None, "key", passphrase)?;
    conn.execute_batch("CREATE TABLE backup (network TEXT NOT NULL)")?;
    conn.execute("INSERT INTO backup VALUES (?1)", [network])?;
    conn.close().map_err(|(_, e)| e)
}

/// An empty file that only its owner can read, in place of what an earlier backup
/// that was cut short left.
pub(crate) fn create_private(path: &Path) -> std::io::Result<()> {
    if let Err(e) = fs::remove_file(path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            return Err(e);
        }
    }
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path).map(drop)
}

/// Copies the backup `from` to `to`, where it is a `chat.db` keyed with what `key`
/// says for its account. Returns that account. Fails for one from another network than
/// `network`.
pub(crate) fn read(
    from: &Path,
    network: &str,
    passphrase: &str,
    to: &Path,
    key: impl FnOnce(&AccountAddr) -> String,
) -> Result<AccountAddr, CoreError> {
    let unreadable = |e: std::io::Error| {
        CoreError::BadArgument(format!("{} can't be read: {e}", from.display()))
    };
    create_private(to).map_err(unreadable)?;
    fs::copy(from, to).map_err(unreadable)?;
    let conn = Connection::open(to)?;
    conn.pragma_update(None, "key", passphrase)?;
    let version = conn
        .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
        .map_err(|e| match e.sqlite_error_code() {
            Some(ErrorCode::NotADatabase) => CoreError::BadArgument(
                "the passphrase is wrong, or this file is not a backup".into(),
            ),
            _ => e.into(),
        })?;
    if persistence::is_from_newer(version) {
        return Err(CoreError::BadArgument(
            "this backup was made by a newer version of the app; update this one first".into(),
        ));
    }
    let address = persistence::account_address(&conn)
        .ok()
        .flatten()
        .ok_or_else(|| CoreError::BadArgument("this file holds no account".into()))?;
    let of: String = conn.query_row("SELECT network FROM backup", [], |row| row.get(0))?;
    if of != network {
        return Err(CoreError::BadArgument(
            "this backup is from another network; switch to that one first".into(),
        ));
    }
    conn.execute_batch("DROP TABLE backup")?;
    conn.pragma_update(None, "rekey", key(&address))?;
    conn.close().map_err(|(_, e)| e)?;
    Ok(address)
}
