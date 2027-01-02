//! The key of the databases in an instance directory: random, and kept in the
//! system keyring, or else in a file beside them, which protects little.
//!
//! Before 0.7.0 the key was made from the directory's name, so anyone could make it.
//! [`adopt`] gives the databases from then the real one.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use rusqlite::{Connection, ErrorCode};
use serde::{Deserialize, Serialize};

const NOTE: &str = "store-key.json";
const FILE: &str = "store.key";
const KEY_LEN: usize = 32;

/// Where the key is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum KeyIn {
    Keyring,
    File,
}

impl KeyIn {
    /// The contract wire string (`"keyring"` / `"file"`).
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            KeyIn::Keyring => "keyring",
            KeyIn::File => "file",
        }
    }
}

/// What [`NOTE`] says: what the keyring calls the key, and whether it is there.
#[derive(Serialize, Deserialize)]
struct Note {
    id: String,
    key_in: KeyIn,
}

/// What keeps the key outside the directory.
pub(crate) trait Keyring {
    /// Answers `false` if there is none here.
    fn keep(&self, id: &str, key: &[u8]) -> Result<bool, String>;
    fn find(&self, id: &str) -> Result<Vec<u8>, String>;
}

#[derive(Clone)]
pub(crate) struct StoreKey {
    passphrase: String,
    pub key_in: KeyIn,
}

impl StoreKey {
    /// The key of the instance directory `dir`, made if it has none. One that is in a
    /// file moves to the keyring once there is one. Fails if the keyring that has it
    /// doesn't give it: another key would not open the databases.
    pub(crate) fn open(dir: &Path, keyring: &dyn Keyring) -> Result<Self, String> {
        let note_path = dir.join(NOTE);
        let (note, key) = match fs::read(&note_path) {
            Ok(bytes) => {
                let note: Note = serde_json::from_slice(&bytes)
                    .map_err(|e| format!("{} is damaged: {e}", note_path.display()))?;
                let key = match note.key_in {
                    KeyIn::Keyring => keyring.find(&note.id)?,
                    KeyIn::File => fs::read(dir.join(FILE))
                        .map_err(|e| format!("the file with the store's key can't be read: {e}"))?,
                };
                (note, key)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let (id, key) = (random::<16>()?, random::<KEY_LEN>()?);
                write_private(&dir.join(FILE), &key).map_err(text)?;
                let note = Note {
                    id: hex::encode(id),
                    key_in: KeyIn::File,
                };
                write_private(&note_path, &serde_json::to_vec(&note).map_err(text)?)
                    .map_err(text)?;
                (note, key.to_vec())
            }
            Err(e) => return Err(format!("{} can't be read: {e}", note_path.display())),
        };
        if key.len() != KEY_LEN {
            return Err("the store's key is damaged".into());
        }
        let key_in = match note.key_in {
            KeyIn::File => move_to(keyring, &note.id, &key, &note_path),
            KeyIn::Keyring => KeyIn::Keyring,
        };
        if key_in == KeyIn::Keyring {
            // May be left from a move that was cut short, too.
            match fs::remove_file(dir.join(FILE)) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => {
                    tracing::error!("erasing the store's key from its file failed: {e}");
                }
                _ => {}
            }
        }
        Ok(Self {
            passphrase: hex::encode(key),
            key_in,
        })
    }

    /// Never asks this computer's keyring.
    #[cfg(test)]
    pub(crate) fn in_file(dir: &Path) -> Self {
        Self::open(dir, &tests::Fake::missing()).unwrap()
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.passphrase
    }
}

/// Answers where the key is then.
fn move_to(keyring: &dyn Keyring, id: &str, key: &[u8], note_path: &Path) -> KeyIn {
    let moved = || -> Result<bool, String> {
        if !keyring.keep(id, key)? {
            return Ok(false);
        }
        if keyring.find(id)? != key {
            return Err("the system keyring answers another key".into());
        }
        let note = Note {
            id: id.to_owned(),
            key_in: KeyIn::Keyring,
        };
        write_private(note_path, &serde_json::to_vec(&note).map_err(text)?).map_err(text)?;
        Ok(true)
    };
    match moved() {
        Ok(true) => KeyIn::Keyring,
        Ok(false) => {
            tracing::warn!("no system keyring: the store's key lies in a file beside it");
            KeyIn::File
        }
        Err(e) => {
            tracing::warn!("the store's key stays in a file beside it: {e}");
            KeyIn::File
        }
    }
}

/// The key that the databases in `dir` had before 0.7.0.
pub(crate) fn guessable(dir: &Path) -> String {
    format!("rust-chat-{}", dir.display().to_string().replace('/', "_"))
}

/// Encrypts the database at `path` with `key` if it still has the key `old`. One that
/// opens with neither is left for whoever opens it to report.
pub(crate) fn adopt(path: &Path, old: &str, key: &StoreKey) -> rusqlite::Result<()> {
    if !path.exists() || opens(path, key.as_str())?.is_some() {
        return Ok(());
    }
    let Some(conn) = opens(path, old)? else {
        return Ok(());
    };
    // One transaction, so a crash leaves it with one key or the other. SQLCipher
    // can't do it in WAL mode, which whoever opens the database sets again.
    conn.query_row("PRAGMA journal_mode = DELETE", [], |_| Ok(()))?;
    conn.pragma_update(None, "rekey", key.as_str())?;
    tracing::info!("encrypted {} with a key of its own", path.display());
    Ok(())
}

fn opens(path: &Path, key: &str) -> rusqlite::Result<Option<Connection>> {
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "key", key)?;
    match conn.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(())) {
        Ok(()) => Ok(Some(conn)),
        Err(e) if e.sqlite_error_code() == Some(ErrorCode::NotADatabase) => Ok(None),
        Err(e) => Err(e),
    }
}

fn random<const N: usize>() -> Result<[u8; N], String> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(text)?;
    Ok(bytes)
}

/// Written whole or not at all, and readable by this user only.
fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let new: PathBuf = path.with_extension("new");
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&new)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(new, path)
}

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// The desktop's: GNOME Keyring, KWallet or another with the Secret Service.
pub(crate) struct SystemKeyring;

#[cfg(target_os = "linux")]
mod secret_service_keyring {
    use std::collections::HashMap;
    use std::sync::mpsc;
    use std::time::Duration;

    use secret_service::blocking::{Collection, SecretService};
    use secret_service::{EncryptionType, Error};

    use super::{Keyring, SystemKeyring};

    /// A keyring that runs answers this fast, if it doesn't have to ask the person.
    const NO_ANSWER: Duration = Duration::from_secs(5);
    const PROMPT: Duration = Duration::from_secs(120);

    impl Keyring for SystemKeyring {
        fn keep(&self, id: &str, key: &[u8]) -> Result<bool, String> {
            let there = || SecretService::connect(EncryptionType::Dh).map(drop);
            if within(NO_ANSWER, there).is_err() {
                return Ok(false);
            }
            let (id, key) = (id.to_owned(), key.to_owned());
            within(PROMPT, move || {
                let keyring = SecretService::connect(EncryptionType::Dh)?;
                // One that was never used would ask for a new password.
                let Some(place) = collection(&keyring)? else {
                    return Ok(false);
                };
                place.ensure_unlocked().or_else(|_| place.unlock())?;
                let label = "Logos Chat: key of the messages on this computer";
                place.create_item(label, named(&id), &key, true, "application/octet-stream")?;
                Ok(true)
            })
        }

        fn find(&self, id: &str) -> Result<Vec<u8>, String> {
            let id = id.to_owned();
            within(PROMPT, move || {
                let keyring = SecretService::connect(EncryptionType::Dh)?;
                let found = keyring.search_items(named(&id))?;
                if let Some(item) = found.unlocked.first() {
                    return item.get_secret().map(Some);
                }
                let Some(item) = found.locked.first() else {
                    return Ok(None);
                };
                item.unlock()?;
                item.get_secret().map(Some)
            })?
            .ok_or_else(|| "the system keyring no longer has the store's key".into())
        }
    }

    fn named(id: &str) -> HashMap<&str, &str> {
        HashMap::from([("application", "phi-chat-module"), ("store", id)])
    }

    /// A keyring may have collections and call none the default: KWallet does until
    /// the person chooses one.
    fn collection<'a>(keyring: &'a SecretService<'a>) -> Result<Option<Collection<'a>>, Error> {
        match keyring.get_default_collection() {
            Err(Error::NoResult) => {}
            found => return found.map(Some),
        }
        // That one is forgotten when the person logs out.
        let lasts = |c: &Collection| !c.collection_path.as_str().ends_with("/session");
        Ok(keyring.get_all_collections()?.into_iter().find(lasts))
    }

    /// On a thread of its own, as a keyring may never answer.
    fn within<T: Send + 'static>(
        limit: Duration,
        work: impl FnOnce() -> Result<T, Error> + Send + 'static,
    ) -> Result<T, String> {
        let (done, answer) = mpsc::channel();
        std::thread::spawn(move || done.send(work()));
        match answer.recv_timeout(limit) {
            Ok(Ok(t)) => Ok(t),
            Ok(Err(Error::Prompt | Error::Locked)) => Err("the system keyring is locked".into()),
            Ok(Err(e)) => Err(format!("the system keyring failed: {e}")),
            Err(_) => Err("the system keyring didn't answer".into()),
        }
    }
}

#[cfg(not(target_os = "linux"))]
impl Keyring for SystemKeyring {
    fn keep(&self, _: &str, _: &[u8]) -> Result<bool, String> {
        Ok(false)
    }

    fn find(&self, _: &str) -> Result<Vec<u8>, String> {
        Err("there is no system keyring here".into())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::HashMap;

    use super::*;

    /// `None` is a computer without one.
    pub(super) struct Fake(RefCell<Option<HashMap<String, Vec<u8>>>>);

    impl Fake {
        fn there() -> Self {
            Self(RefCell::new(Some(HashMap::new())))
        }

        pub(super) fn missing() -> Self {
            Self(RefCell::new(None))
        }
    }

    impl Keyring for Fake {
        fn keep(&self, id: &str, key: &[u8]) -> Result<bool, String> {
            let mut kept = self.0.borrow_mut();
            let Some(kept) = kept.as_mut() else {
                return Ok(false);
            };
            kept.insert(id.into(), key.into());
            Ok(true)
        }

        fn find(&self, id: &str) -> Result<Vec<u8>, String> {
            let kept = self.0.borrow();
            kept.as_ref()
                .and_then(|k| k.get(id).cloned())
                .ok_or_else(|| "locked".into())
        }
    }

    #[test]
    fn a_key_moves_to_the_keyring_once_there_is_one_and_is_never_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let made = StoreKey::open(dir.path(), &Fake::missing()).unwrap();
        assert_eq!(made.key_in, KeyIn::File);
        assert!(dir.path().join(FILE).exists());

        let keyring = Fake::there();
        for _ in 0..2 {
            let moved = StoreKey::open(dir.path(), &keyring).unwrap();
            assert_eq!(moved.key_in, KeyIn::Keyring);
            assert_eq!(moved.as_str(), made.as_str());
            assert!(!dir.path().join(FILE).exists());
        }
        assert!(StoreKey::open(dir.path(), &Fake::missing()).is_err());
        assert!(StoreKey::open(dir.path(), &keyring).is_ok());
    }

    #[test]
    fn two_directories_have_different_keys() {
        let keys = [(); 2].map(|()| {
            let dir = tempfile::tempdir().unwrap();
            let key = StoreKey::open(dir.path(), &Fake::there()).unwrap();
            assert!(!dir.path().join(FILE).exists());
            key.as_str().to_owned()
        });
        assert_ne!(keys[0], keys[1]);
    }

    #[test]
    fn a_database_from_before_gets_the_key_and_keeps_what_it_has() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        let old = guessable(dir.path());
        let live = tempfile::tempdir().unwrap();
        let conn = Connection::open(live.path().join("chat.db")).unwrap();
        conn.pragma_update(None, "key", &old).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.execute_batch("CREATE TABLE t (x); INSERT INTO t VALUES ('meow')")
            .unwrap();
        // As after a crash, with what it wrote still in the log.
        for file in ["chat.db", "chat.db-wal"] {
            fs::copy(live.path().join(file), dir.path().join(file)).unwrap();
        }
        drop(conn);

        let key = StoreKey::open(dir.path(), &Fake::missing()).unwrap();
        for _ in 0..2 {
            adopt(&path, &old, &key).unwrap();
            assert!(opens(&path, &old).unwrap().is_none());
            let conn = opens(&path, key.as_str()).unwrap().unwrap();
            let x: String = conn.query_row("SELECT x FROM t", [], |r| r.get(0)).unwrap();
            assert_eq!(x, "meow");
        }
        adopt(&dir.path().join("missing.db"), &old, &key).unwrap();
        assert!(!dir.path().join("missing.db").exists());
    }

    /// With a real one only under hurdling-cats' `keyring.sh`, which sets KEYRING.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_systems_keyring_gives_the_key_back() {
        if std::env::var_os("KEYRING").is_none() {
            return println!("skipped: no KEYRING");
        }
        let dir = tempfile::tempdir().unwrap();
        let made = StoreKey::open(dir.path(), &SystemKeyring).unwrap();
        assert_eq!(made.key_in, KeyIn::Keyring);
        let again = StoreKey::open(dir.path(), &SystemKeyring).unwrap();
        assert_eq!(again.as_str(), made.as_str());
        assert!(SystemKeyring.find("another").is_err());
    }
}
