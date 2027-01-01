//! On-disk persistence for chat module state (`chat.db`).
//!
//! ## File
//!
//! Lives at `chat.db` inside the instance persistence path the host assigns
//! (`RustModuleContext::instance_persistence_path`): a SQLCipher database in
//! WAL mode. It holds the module's own tables, versioned by [`MIGRATIONS`]
//! through `PRAGMA user_version`, and the `message_store_*` tables of the
//! `message_store` crate, which keep the messages. Each account has its own: the
//! primary's is there, and `accounts` says where the others' are. A temporary
//! account's is in memory ([`open_in_memory`]).
//!
//! ## Writes
//!
//! Each mutation writes its rows before it returns, so shutdown has nothing
//! left to write. A message goes in one transaction with its chat's row when it
//! opens or names the chat, and a deleted chat's row, messages and tombstone
//! change together.
//!
//! ## Privacy
//!
//! The key is derived from the instance persistence path, so the file is
//! obfuscated, not protected. That includes the account key it keeps: whoever
//! can read the instance directory can run as the account.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;

use account_log::{AccountAddr, Ed25519SigningKey};
use message_store::{Direction, Message, MessageStore, StoredMessage};
use message_types::Timer;
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use crate::content::{self, Text};
use crate::group::Membership;
use crate::module::now_ms;
use crate::reaction::Reaction;
use crate::revision::Edit;

/// The module's own tables. A change to them is a new migration appended here.
/// A database's `user_version` is how many of them it has run.
const MIGRATIONS: &[&str] = &[
    include_str!("migrations/001_app_state.sql"),
    include_str!("migrations/002_protocol.sql"),
    include_str!("migrations/003_drop_settings.sql"),
    include_str!("migrations/004_account.sql"),
    include_str!("migrations/005_typed_messages.sql"),
    include_str!("migrations/006_listened.sql"),
    include_str!("migrations/007_delivery_status.sql"),
    include_str!("migrations/008_reactions.sql"),
    include_str!("migrations/009_revisions.sql"),
    include_str!("migrations/010_installation.sql"),
];

/// Why `chat.db` did not open.
#[derive(Debug, thiserror::Error)]
pub(crate) enum OpenError {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error("schema version {0} is newer than this module's {latest}", latest = MIGRATIONS.len())]
    TooNew(u32),
}

/// How many of a chat's newest messages [`load_state`] reads back.
const LOADED_PER_CHAT: usize = 500;

/// A single rendered message in a conversation's local history view.
#[derive(Debug, Clone)]
pub(crate) struct DisplayMessage {
    /// Its `seq` in the message store.
    pub seq: i64,
    /// `true` if this installation produced the message; `false` for inbound.
    pub from_self: bool,
    /// UTF-8 message body as the user typed (or as decrypted).
    pub content: String,
    /// Milliseconds since the Unix epoch when the message was recorded
    /// locally — not authoritative across peers.
    pub timestamp_ms: u64,
    /// Sender's account address; `None` on messages this installation sent.
    pub sender: Option<String>,
    /// libchat's id for the message.
    pub message_id: Option<String>,
    /// Another member received this sent message.
    pub delivered: bool,
    /// The id of the message this one answers.
    pub in_reply_to: Option<String>,
}

/// Whether a conversation is pairwise or a group; drives the members-panel
/// affordance in the UI. Stored as the contract's `"direct"`/`"group"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ConversationKind {
    #[default]
    Direct,
    Group,
}

impl ConversationKind {
    /// The contract wire string (`"direct"` / `"group"`).
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ConversationKind::Direct => "direct",
            ConversationKind::Group => "group",
        }
    }
}

impl ToSql for ConversationKind {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(self.as_str()))
    }
}

impl FromSql for ConversationKind {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value.as_str()? {
            "direct" => Ok(ConversationKind::Direct),
            "group" => Ok(ConversationKind::Group),
            other => Err(FromSqlError::Other(
                format!("unknown conversation kind {other:?}").into(),
            )),
        }
    }
}

/// Per-conversation state held alongside libchat's cryptographic state.
#[derive(Debug, Clone)]
pub(crate) struct ChatSession {
    /// libchat conversation ID.
    pub chat_id: String,
    /// User-set display label. `None` falls back to `module::short_label`.
    pub nickname: Option<String>,
    /// Pairwise vs group.
    pub kind: ConversationKind,
    /// Group's shared name, `None` for a direct conversation or unnamed group.
    pub name: Option<String>,
    /// Group's shared description, `None` when unset.
    pub description: Option<String>,
    /// The protocol the conversation runs, as libchat names it.
    pub protocol: Option<String>,
    /// A direct conversation's other side: the address it was opened with, or
    /// the account of its first inbound message. `None` for a group.
    pub peer: Option<String>,
    /// Append-only render log of messages exchanged in this conversation. Kept
    /// in the message store, which fills it at init.
    pub messages: Vec<DisplayMessage>,
    /// Messages the message store holds for this conversation before
    /// `messages`, which init did not load.
    pub older_messages: usize,
    /// The client holds no conversation for it, as for one from before libchat's
    /// state was kept, so it is kept for its history only.
    pub history_only: bool,
    /// How long its messages stay, once anybody chose that.
    pub timer: Option<Timer>,
    /// What the account is in it. libchat keeps it, so it is read from there at init.
    pub membership: Membership,
}

impl ChatSession {
    /// One that nothing is known of yet but its kind.
    pub(crate) fn new(chat_id: &str, kind: ConversationKind) -> Self {
        Self {
            chat_id: chat_id.to_owned(),
            nickname: None,
            kind,
            name: None,
            description: None,
            protocol: None,
            peer: None,
            messages: Vec::new(),
            older_messages: 0,
            history_only: false,
            timer: None,
            membership: Membership::default(),
        }
    }
}

/// Everything the module persists, as read back at init.
#[derive(Debug, Default)]
pub(crate) struct AppState {
    pub chats: HashMap<String, ChatSession>,
    /// Locally-deleted convo IDs. Inbound messages for these are
    /// dropped — libchat retains the crypto state regardless.
    pub deleted: HashSet<String>,
}

/// Open `chat.db`, keyed with `key`, with every table at its latest version.
pub(crate) fn open(path: &Path, key: &str) -> Result<Connection, OpenError> {
    let mut conn = Connection::open(path)?;
    conn.pragma_update(None, "key", key)?;
    set_up(&mut conn)?;
    Ok(conn)
}

fn set_up(conn: &mut Connection) -> Result<(), OpenError> {
    conn.pragma_update(None, "journal_mode", "WAL")?;
    // What is deleted, or disappears, is overwritten in the file.
    conn.pragma_update(None, "secure_delete", "ON")?;
    migrate(conn)?;
    MessageStore::migrate(conn)?;
    Ok(())
}

/// A `chat.db` for a temporary account, which no file holds: gone once the
/// connection closes.
pub(crate) fn open_in_memory() -> Result<Connection, OpenError> {
    let mut conn = Connection::open_in_memory()?;
    // Sorts and temporary tables would otherwise be free to use files.
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    migrate(&mut conn)?;
    MessageStore::migrate(&mut conn)?;
    Ok(conn)
}

/// Runs the [`MIGRATIONS`] `conn` has not run yet, in one transaction. A
/// database a newer module wrote is refused, as this one does not know its
/// tables.
fn migrate(conn: &mut Connection) -> Result<(), OpenError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let version: u32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let pending = MIGRATIONS
        .get(version as usize..)
        .ok_or(OpenError::TooNew(version))?;
    for sql in pending {
        tx.execute_batch(sql)?;
    }
    tx.pragma_update(None, "user_version", MIGRATIONS.len() as u32)?;
    tx.commit()?;
    Ok(())
}

/// The persisted state, each chat with its newest [`LOADED_PER_CHAT`] messages.
pub(crate) fn load_state(conn: &Connection) -> rusqlite::Result<AppState> {
    let mut chats = HashMap::new();
    let mut stmt = conn
        .prepare("SELECT chat_id, kind, nickname, name, description, peer, protocol FROM chats")?;
    let rows = stmt.query_map([], |row| {
        let chat_id: String = row.get(0)?;
        Ok(ChatSession {
            nickname: row.get(2)?,
            name: row.get(3)?,
            description: row.get(4)?,
            peer: row.get(5)?,
            protocol: row.get(6)?,
            ..ChatSession::new(&chat_id, row.get(1)?)
        })
    })?;
    for session in rows {
        let mut session = session?;
        session.timer = chosen_timer(conn, &session.chat_id)?;
        load_messages(conn, &mut session, LOADED_PER_CHAT)?;
        chats.insert(session.chat_id.clone(), session);
    }

    let deleted = conn
        .prepare("SELECT chat_id FROM deleted_chats")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<HashSet<String>>>()?;
    Ok(AppState { chats, deleted })
}

fn load_messages(
    conn: &Connection,
    session: &mut ChatSession,
    limit: usize,
) -> rusqlite::Result<()> {
    let store = MessageStore::new(conn);
    session.messages = store
        .messages(&session.chat_id, None, limit)?
        .into_iter()
        .map(|stored| display_message(stored.seq, stored.message, stored.delivered))
        .collect();
    session.older_messages = store.count(&session.chat_id)? - session.messages.len();
    Ok(())
}

/// Read a chat's messages anew, after some of them changed or went.
pub(crate) fn reload_messages(
    conn: &Connection,
    session: &mut ChatSession,
) -> rusqlite::Result<()> {
    let limit = session.messages.len().max(LOADED_PER_CHAT);
    load_messages(conn, session, limit)
}

/// Write a chat's row, inserting it or replacing what it held.
pub(crate) fn save_chat(conn: &Connection, session: &ChatSession) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO chats (chat_id, kind, nickname, name, description, peer, protocol)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT (chat_id) DO UPDATE SET
             kind = excluded.kind,
             nickname = excluded.nickname,
             name = excluded.name,
             description = excluded.description,
             peer = excluded.peer,
             protocol = excluded.protocol",
        params![
            session.chat_id,
            session.kind,
            session.nickname,
            session.name,
            session.description,
            session.peer,
            session.protocol,
        ],
    )?;
    Ok(())
}

/// Record a message, and write its chat's row when `session` is given, in one
/// transaction. Returns its `seq`.
pub(crate) fn record_message(
    conn: &mut Connection,
    session: Option<&ChatSession>,
    message: &Message,
) -> rusqlite::Result<i64> {
    let tx = conn.transaction()?;
    if let Some(session) = session {
        save_chat(&tx, session)?;
    }
    let seq = MessageStore::new(&tx).record(message)?;
    record_timer(&tx, Kind::Text, seq, message)?;
    tx.commit()?;
    Ok(seq)
}

/// Record a typed message, and write its chat's row when `session` is given, in
/// one transaction. Returns its `seq`.
pub(crate) fn record_typed(
    conn: &mut Connection,
    session: Option<&ChatSession>,
    message: &Message,
) -> rusqlite::Result<i64> {
    let tx = conn.transaction()?;
    if let Some(session) = session {
        save_chat(&tx, session)?;
    }
    tx.execute(
        "INSERT INTO typed_messages (chat_id, convo_id, from_self, sender_account,
             sender_installation, message_id, timestamp_ms, content)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            message.chat_id,
            message.convo_id,
            message.direction == Direction::Sent,
            message.sender_account,
            message.sender_installation,
            message.message_id,
            message.timestamp_ms,
            message.content,
        ],
    )?;
    let seq = tx.last_insert_rowid();
    record_timer(&tx, Kind::Typed, seq, message)?;
    tx.commit()?;
    Ok(seq)
}

/// Up to `limit` typed messages of a chat whose `seq` is above `after`, oldest
/// first.
pub(crate) fn typed_messages(
    conn: &Connection,
    chat_id: &str,
    after: i64,
    limit: usize,
) -> rusqlite::Result<Vec<StoredMessage>> {
    conn.prepare(
        "SELECT seq, chat_id, convo_id, from_self, sender_account, sender_installation,
                message_id, timestamp_ms, content, delivered
         FROM typed_messages WHERE chat_id = ?1 AND seq > ?2 ORDER BY seq LIMIT ?3",
    )?
    .query_map(params![chat_id, after, limit], |row| {
        Ok(StoredMessage {
            seq: row.get(0)?,
            message: Message {
                chat_id: row.get(1)?,
                convo_id: row.get(2)?,
                direction: if row.get(3)? {
                    Direction::Sent
                } else {
                    Direction::Received
                },
                sender_account: row.get(4)?,
                sender_installation: row.get(5)?,
                message_id: row.get(6)?,
                timestamp_ms: row.get(7)?,
                content: row.get(8)?,
            },
            delivered: row.get(9)?,
        })
    })?
    .collect()
}

/// Delete a chat and its messages, and keep its tombstone unless an invite may
/// open it again, in one transaction.
pub(crate) fn delete_chat(
    conn: &mut Connection,
    chat_id: &str,
    may_reopen: bool,
) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    MessageStore::new(&tx).delete_chat(chat_id)?;
    tx.execute("DELETE FROM typed_messages WHERE chat_id = ?1", [chat_id])?;
    // A chat is one conversation under the same id (`actions::chat_message`).
    tx.execute("DELETE FROM unsent WHERE convo_id = ?1", [chat_id])?;
    tx.execute("DELETE FROM deliveries WHERE convo_id = ?1", [chat_id])?;
    tx.execute("DELETE FROM reactions WHERE convo_id = ?1", [chat_id])?;
    tx.execute("DELETE FROM revisions WHERE convo_id = ?1", [chat_id])?;
    tx.execute("DELETE FROM timers WHERE convo_id = ?1", [chat_id])?;
    tx.execute("DELETE FROM disappearing WHERE convo_id = ?1", [chat_id])?;
    tx.execute("DELETE FROM chats WHERE chat_id = ?1", [chat_id])?;
    if !may_reopen {
        tx.execute(
            "INSERT OR IGNORE INTO deleted_chats (chat_id) VALUES (?1)",
            [chat_id],
        )?;
    }
    tx.commit()
}

/// The seed of this module's account key, `None` before the first start keeps one.
pub(crate) fn account_seed(conn: &Connection) -> rusqlite::Result<Option<[u8; 32]>> {
    conn.query_row("SELECT seed FROM account", [], |row| row.get(0))
        .optional()
}

/// Keep the seed of this module's account key. Fails when one is kept already,
/// since the account it names would be lost.
pub(crate) fn save_account_seed(conn: &Connection, seed: &[u8; 32]) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO account (id, seed) VALUES (0, ?1)", [seed])?;
    Ok(())
}

/// The address of the account whose key `conn` keeps, `None` before it keeps one.
pub(crate) fn account_address(conn: &Connection) -> rusqlite::Result<Option<AccountAddr>> {
    let seed = account_seed(conn)?;
    Ok(seed.map(|seed| AccountAddr::from(&Ed25519SigningKey::from_seed(&seed).verifying_key())))
}

/// What `chat.db` says of the installation its account last ran as here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LastInstallation {
    /// A profile from before this was kept.
    Unrecorded,
    /// None yet, in a profile made from a backup.
    None,
    Known([u8; 32]),
}

pub(crate) fn last_installation(conn: &Connection) -> rusqlite::Result<LastInstallation> {
    let kept = conn.query_row("SELECT installation FROM account", [], |row| {
        row.get::<_, Option<Vec<u8>>>(0)
    })?;
    Ok(match kept {
        None => LastInstallation::Unrecorded,
        Some(key) => match key.try_into() {
            Ok(key) => LastInstallation::Known(key),
            Err(_) => LastInstallation::None,
        },
    })
}

pub(crate) fn save_installation(conn: &Connection, key: &[u8; 32]) -> rusqlite::Result<()> {
    conn.execute("UPDATE account SET installation = ?1", [key])?;
    Ok(())
}

/// Whether a `chat.db` at schema `version` is from a newer module than this.
pub(crate) fn is_from_newer(version: u32) -> bool {
    version as usize > MIGRATIONS.len()
}

/// Copies the whole `chat.db` that `conn` has open to the empty file `to`, keyed with
/// `key`, for another installation of the account to run from.
pub(crate) fn copy_for_new_installation(
    conn: &Connection,
    to: &Path,
    key: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "ATTACH DATABASE ?1 AS copy KEY ?2",
        params![to.to_string_lossy(), key],
    )?;
    let copied = || {
        // One transaction, so the copy is of one moment.
        let tx = conn.unchecked_transaction()?;
        tx.query_row("SELECT sqlcipher_export('copy')", [], |_| Ok(()))?;
        tx.pragma_update(Some("copy"), "user_version", MIGRATIONS.len() as u32)?;
        tx.execute("UPDATE copy.account SET installation = x''", [])?;
        // The new installation has addresses of its own, and heard nothing on them.
        tx.execute("DELETE FROM copy.listened", [])?;
        tx.commit()
    };
    let copied = copied();
    let detached = conn.execute_batch("DETACH DATABASE copy");
    copied.and(detached)
}

/// The name the account's log gave it when it was last read, empty for none.
pub(crate) fn account_name(conn: &Connection) -> rusqlite::Result<String> {
    conn.query_row("SELECT display_name FROM account", [], |row| row.get(0))
}

pub(crate) fn save_account_name(conn: &Connection, name: &str) -> rusqlite::Result<()> {
    conn.execute("UPDATE account SET display_name = ?1", [name])?;
    Ok(())
}

/// Until when the account heard everything published for it, in milliseconds
/// since the Unix epoch. `None` before it ever listened.
pub(crate) fn listened_until(conn: &Connection) -> rusqlite::Result<Option<u64>> {
    conn.query_row("SELECT until_ms FROM listened", [], |row| {
        row.get::<_, i64>(0)
    })
    .optional()
    .map(|until| until.and_then(|ms| u64::try_from(ms).ok()))
}

pub(crate) fn save_listened_until(conn: &Connection, until_ms: u64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO listened (id, until_ms) VALUES (0, ?1)
         ON CONFLICT (id) DO UPDATE SET until_ms = excluded.until_ms",
        [until_ms as i64],
    )?;
    Ok(())
}

/// What is known of the messages of a conversation beside what they say.
#[derive(Debug, Default)]
pub(crate) struct MessageStates {
    /// Whether each message that the network has not taken failed.
    unsent: HashMap<String, bool>,
    delivered_to: HashMap<String, Vec<String>>,
    /// The emoji on each message with the account that set it, oldest first.
    reactions: HashMap<String, Vec<(String, String)>>,
    /// By message, which accounts edited or deleted it. Only its author's counts.
    revisions: HashMap<String, Vec<(String, Revised)>>,
    /// By message, the ids of the messages of this installation that carried its
    /// last revision, with whether each was delivered.
    carriers: HashMap<String, Vec<(String, bool)>>,
    timers: HashMap<(Kind, i64), Disappears>,
}

/// What became of a message's content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Revised {
    Edited,
    Deleted,
}

/// When a message goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Disappears {
    /// After it was read, or sent.
    pub seconds: u32,
    /// `None` until then.
    pub at_ms: Option<i64>,
}

/// Which of the two tables of messages a `seq` is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Kind {
    Text,
    Typed,
}

impl ToSql for Kind {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(*self == Kind::Typed))
    }
}

impl FromSql for Kind {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        Ok(match bool::column_result(value)? {
            true => Kind::Typed,
            false => Kind::Text,
        })
    }
}

/// What became of a sent message, as the contract words it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SendState {
    pub status: &'static str,
    pub delivered_to: Vec<String>,
}

impl MessageStates {
    /// What became of the sent message `message_id`: as it is now, so of its last
    /// edit or its deletion where there is one. `delivered` is the message's own.
    pub(crate) fn sent(&self, message_id: Option<&str>, delivered: bool) -> SendState {
        let carriers = self.carriers(message_id);
        // As far as the one that is the least far.
        let steps = ["failed", "sending", "sent", "delivered"];
        let statuses = carriers.iter().map(|(_, status)| *status);
        let status = statuses.min_by_key(|s| steps.iter().position(|step| step == s));
        SendState {
            status: status.unwrap_or_else(|| self.status(message_id, delivered)),
            delivered_to: match carriers.first() {
                Some((id, _)) => self.delivered_to(Some(id)),
                None => self.delivered_to(message_id),
            },
        }
    }

    /// The messages of this installation that carried the last edit of
    /// `message_id`, or its deletion, by id, and the status of each.
    pub(crate) fn carriers(&self, message_id: Option<&str>) -> Vec<(&str, &'static str)> {
        let of = message_id.and_then(|id| self.carriers.get(id));
        of.into_iter()
            .flatten()
            .map(|(id, delivered)| (id.as_str(), self.status(Some(id), *delivered)))
            .collect()
    }

    /// The `status` of the message that went out as `message_id`.
    fn status(&self, message_id: Option<&str>, delivered: bool) -> &'static str {
        match message_id.and_then(|id| self.unsent.get(id)) {
            _ if delivered => "delivered",
            Some(true) => "failed",
            Some(false) => "sending",
            None => "sent",
        }
    }

    /// What its author at `address` made of a message.
    pub(crate) fn revised(&self, message_id: Option<&str>, address: &str) -> Option<Revised> {
        let known = self.revisions.get(message_id?)?;
        known.iter().find(|(by, _)| by == address).map(|(_, r)| *r)
    }

    /// Whether anybody deleted a message of theirs under this id.
    pub(crate) fn is_deleted(&self, message_id: &str) -> bool {
        let known = self.revisions.get(message_id);
        known.is_some_and(|known| known.iter().any(|(_, r)| *r == Revised::Deleted))
    }

    pub(crate) fn disappears(&self, kind: Kind, seq: i64) -> Option<Disappears> {
        self.timers.get(&(kind, seq)).copied()
    }

    pub(crate) fn reactions(&self, message_id: Option<&str>) -> &[(String, String)] {
        let known = message_id.and_then(|id| self.reactions.get(id));
        known.map_or(&[], Vec::as_slice)
    }

    fn delivered_to(&self, message_id: Option<&str>) -> Vec<String> {
        let known = message_id.and_then(|id| self.delivered_to.get(id));
        known.cloned().unwrap_or_default()
    }
}

pub(crate) fn message_states(conn: &Connection, convo_id: &str) -> rusqlite::Result<MessageStates> {
    let unsent = conn
        .prepare("SELECT message_id, failed FROM unsent WHERE convo_id = ?1")?
        .query_map([convo_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut delivered_to: HashMap<String, Vec<String>> = HashMap::new();
    let mut stmt =
        conn.prepare("SELECT message_id, address FROM deliveries WHERE convo_id = ?1")?;
    for row in stmt.query_map([convo_id], |row| Ok((row.get(0)?, row.get(1)?)))? {
        let (message_id, address) = row?;
        delivered_to.entry(message_id).or_default().push(address);
    }
    let mut reactions: HashMap<String, Vec<(String, String)>> = HashMap::new();
    let mut stmt = conn.prepare(
        "SELECT message_id, emoji, address FROM reactions
         WHERE convo_id = ?1 AND is_on = 1 ORDER BY at_ms, address, emoji",
    )?;
    for row in stmt.query_map([convo_id], |row| {
        Ok((row.get(0)?, (row.get(1)?, row.get(2)?)))
    })? {
        let (message_id, reaction) = row?;
        reactions.entry(message_id).or_default().push(reaction);
    }
    let mut revisions: HashMap<String, Vec<(String, Revised)>> = HashMap::new();
    let mut carriers: HashMap<String, Vec<(String, bool)>> = HashMap::new();
    let mut stmt = conn.prepare(
        "SELECT message_id, address, is_deleted, stand_in, sent_as, delivered FROM revisions
         WHERE convo_id = ?1",
    )?;
    let mut rows = stmt.query([convo_id])?;
    while let Some(row) = rows.next()? {
        let revised = match row.get(2)? {
            true => Revised::Deleted,
            false => Revised::Edited,
        };
        let by = (row.get(1)?, revised);
        revisions.entry(row.get(0)?).or_default().push(by);
        if let Some(sent_as) = row.get(4)? {
            let of = carriers.entry(row.get(3)?).or_default();
            let carrier = (sent_as, row.get(5)?);
            if !of.contains(&carrier) {
                of.push(carrier);
            }
        }
    }
    let timers = conn
        .prepare("SELECT is_typed, seq, seconds, at_ms FROM disappearing WHERE convo_id = ?1")?
        .query_map([convo_id], |row| {
            let disappears = Disappears {
                seconds: row.get(2)?,
                at_ms: row.get(3)?,
            };
            Ok(((row.get(0)?, row.get(1)?), disappears))
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(MessageStates {
        unsent,
        delivered_to,
        reactions,
        revisions,
        carriers,
        timers,
    })
}

/// Record a reaction of the account at `address`, unless a later one of it on the
/// same message with the same emoji is known. Returns whether what shows changed.
pub(crate) fn record_reaction(
    conn: &Connection,
    convo_id: &str,
    address: &str,
    reaction: &Reaction,
) -> rusqlite::Result<bool> {
    let Reaction {
        message_id,
        payload,
    } = reaction;
    let was_on = conn
        .query_row(
            "SELECT is_on FROM reactions
             WHERE convo_id = ?1 AND message_id = ?2 AND address = ?3 AND emoji = ?4",
            [convo_id, message_id, address, &payload.emoji],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(false);
    let recorded = conn.execute(
        "INSERT INTO reactions (convo_id, message_id, address, emoji, is_on, at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT (convo_id, message_id, address, emoji) DO UPDATE SET
             is_on = excluded.is_on, at_ms = excluded.at_ms
         WHERE excluded.at_ms > at_ms",
        params![
            convo_id,
            message_id,
            address,
            payload.emoji,
            payload.on,
            i64::try_from(payload.at).unwrap_or(i64::MAX),
        ],
    )?;
    Ok(recorded > 0 && was_on != payload.on)
}

/// Note that the message `message_id` is on its way to the network.
pub(crate) fn mark_sending(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO unsent (convo_id, message_id, failed) VALUES (?1, ?2, 0)",
        [convo_id, message_id],
    )?;
    Ok(())
}

/// Note that the network took a message, which starts its timer. `false` for one
/// that is not being sent.
pub(crate) fn mark_sent(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
) -> rusqlite::Result<bool> {
    let marked = conn.execute(
        "DELETE FROM unsent WHERE convo_id = ?1 AND message_id = ?2",
        [convo_id, message_id],
    )?;
    start_timers(conn, convo_id, message_id, true)?;
    Ok(marked > 0)
}

/// Note that delivery gave up on a message. `false` for one that is not being
/// sent, or has failed already.
pub(crate) fn mark_failed(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
) -> rusqlite::Result<bool> {
    let marked = conn.execute(
        "UPDATE unsent SET failed = 1 WHERE convo_id = ?1 AND message_id = ?2 AND failed = 0",
        [convo_id, message_id],
    )?;
    Ok(marked > 0)
}

/// Gives up on the messages that were being sent when the module ended, which
/// nothing will report any more.
pub(crate) fn fail_interrupted_sends(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute("UPDATE unsent SET failed = 1", [])?;
    Ok(())
}

/// Mark the message `message_id` of `convo_id` delivered, to `address` where that
/// is known. `false` when no message has that id, or all of it was known.
pub(crate) fn mark_delivered(
    conn: &mut Connection,
    convo_id: &str,
    message_id: &str,
    address: Option<&str>,
) -> rusqlite::Result<bool> {
    let tx = conn.transaction()?;
    let typed = tx.execute(
        "UPDATE typed_messages SET delivered = 1
         WHERE convo_id = ?1 AND message_id = ?2 AND from_self = 1 AND delivered = 0",
        [convo_id, message_id],
    )?;
    let text = MessageStore::new(&tx).mark_delivered(convo_id, message_id)?;
    let revision = tx.execute(
        "UPDATE revisions SET delivered = 1
         WHERE convo_id = ?1 AND sent_as = ?2 AND delivered = 0",
        [convo_id, message_id],
    )?;
    let was_new = text || typed + revision > 0;
    if was_new {
        mark_sent(&tx, convo_id, message_id)?;
        if let Some(address) = address {
            tx.execute(
                "INSERT OR IGNORE INTO deliveries (convo_id, message_id, address)
                 VALUES (?1, ?2, ?3)",
                [convo_id, message_id, address],
            )?;
        }
    }
    tx.commit()?;
    Ok(was_new)
}

/// Whether a typed message of `convo_id` has the id `message_id`.
pub(crate) fn has_typed(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM typed_messages WHERE convo_id = ?1 AND message_id = ?2)",
        [convo_id, message_id],
        |row| row.get(0),
    )
}

/// How many typed messages of `convo_id` that this installation sent have the
/// id `message_id`.
pub(crate) fn sent_typed(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
) -> rusqlite::Result<usize> {
    conn.query_row(
        "SELECT count(*) FROM typed_messages
         WHERE convo_id = ?1 AND message_id = ?2 AND from_self = 1",
        [convo_id, message_id],
        |row| row.get(0),
    )
}

// ── Edited and deleted ───────────────────────────────────────────────────────

/// Whoever a revision is from. It is only good for messages of their own.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Author<'a> {
    pub address: &'a str,
    /// The account here. Messages that this installation sent name no sender.
    pub is_own: bool,
}

impl Author<'_> {
    pub(crate) fn wrote(&self, sender: Option<&str>) -> bool {
        sender.map_or(self.is_own, |sender| sender == self.address)
    }
}

/// The texts that `author` wrote under `message_id`.
fn texts_by(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
    author: Author<'_>,
) -> rusqlite::Result<Vec<StoredMessage>> {
    let mut found = MessageStore::new(conn).find(convo_id, message_id)?;
    found.retain(|m| author.wrote(m.message.sender_account.as_deref()));
    Ok(found)
}

/// Same for typed messages: the `seq` and content of each.
fn typed_by(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
    author: Author<'_>,
) -> rusqlite::Result<Vec<(i64, Vec<u8>)>> {
    conn.prepare(
        "SELECT seq, content FROM typed_messages WHERE convo_id = ?1 AND message_id = ?2
         AND (sender_account = ?3 OR sender_account IS NULL AND ?4)",
    )?
    .query_map(
        params![convo_id, message_id, author.address, author.is_own],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?
    .collect()
}

/// Who sent each message of a conversation that has the id, `None` for this
/// installation.
pub(crate) fn senders(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
) -> rusqlite::Result<Vec<Option<String>>> {
    let texts = MessageStore::new(conn).find(convo_id, message_id)?;
    let mut senders: Vec<_> = texts
        .into_iter()
        .map(|t| t.message.sender_account)
        .collect();
    let mut typed = conn.prepare(
        "SELECT sender_account FROM typed_messages WHERE convo_id = ?1 AND message_id = ?2",
    )?;
    for sender in typed.query_map([convo_id, message_id], |row| row.get(0))? {
        senders.push(sender?);
    }
    Ok(senders)
}

/// Whether the message was deleted by `address`, and when they last edited it.
fn last_revision(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
    address: &str,
) -> rusqlite::Result<Option<(bool, i64)>> {
    conn.query_row(
        "SELECT is_deleted, at_ms FROM revisions
         WHERE convo_id = ?1 AND message_id = ?2 AND address = ?3",
        [convo_id, message_id, address],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
}

/// A time later than that of every edit `address` made of the message, and not
/// before `now_ms`.
pub(crate) fn next_edit_at(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
    address: &str,
) -> rusqlite::Result<u64> {
    let last = last_revision(conn, convo_id, message_id, address)?;
    Ok(now_ms().max(last.map_or(0, |(_, at)| at as u64 + 1)))
}

/// Forgets what became of a revision that another one replaces.
fn drop_carrier(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
    address: &str,
) -> rusqlite::Result<()> {
    for table in ["unsent", "deliveries"] {
        conn.execute(
            &format!(
                "DELETE FROM {table} WHERE convo_id = ?1 AND message_id =
                 (SELECT sent_as FROM revisions
                  WHERE convo_id = ?1 AND message_id = ?2 AND address = ?3)"
            ),
            [convo_id, message_id, address],
        )?;
    }
    Ok(())
}

/// Give a text of `author` the words of `edit`, unless a later edit of it, or its
/// deletion, is known. `sent_as` is the message of this installation that carried
/// it. Until the text is here the edit waits for it, for `wait_ms` at most if the
/// text is to disappear. Returns whether a message here changed.
pub(crate) fn record_edit(
    conn: &mut Connection,
    convo_id: &str,
    message_id: &str,
    author: Author<'_>,
    edit: &Edit,
    sent_as: Option<&str>,
    wait_ms: Option<u64>,
) -> rusqlite::Result<bool> {
    let tx = conn.transaction()?;
    let at = i64::try_from(edit.at).unwrap_or(i64::MAX - 1);
    let last = last_revision(&tx, convo_id, message_id, author.address)?;
    if last.is_some_and(|(is_deleted, last)| is_deleted || at <= last)
        || !typed_by(&tx, convo_id, message_id, author)?.is_empty()
    {
        return Ok(false);
    }
    let texts = texts_by(&tx, convo_id, message_id, author)?;
    for stored in &texts {
        let new = content::reworded(&stored.message.content, &edit.text);
        MessageStore::new(&tx).set_content(stored.seq, &new)?;
    }
    drop_carrier(&tx, convo_id, message_id, author.address)?;
    let waits = texts.is_empty();
    tx.execute(
        "INSERT OR REPLACE INTO revisions (convo_id, message_id, address, is_deleted, at_ms,
             pending_text, wait_until_ms, stand_in, sent_as)
         VALUES (?1, ?2, ?3, 0, ?4, ?5, ?6, ?2, ?7)",
        params![
            convo_id,
            message_id,
            author.address,
            at,
            waits.then_some(&edit.text),
            wait_ms.filter(|_| waits).map(|ms| (now_ms() + ms) as i64),
            sent_as,
        ],
    )?;
    tx.commit()?;
    Ok(!waits)
}

/// Erase the messages of `author` under `stand_in` and the ids in `also`. The first
/// stays listed, empty, and the others don't. One that isn't here yet is erased
/// when it comes. `sent_as` is as in [`record_edit`]. Returns the ids of the
/// messages here that changed.
pub(crate) fn record_deletion(
    conn: &mut Connection,
    convo_id: &str,
    stand_in: &str,
    also: &[String],
    author: Author<'_>,
    sent_as: Option<&str>,
) -> rusqlite::Result<Vec<String>> {
    let tx = conn.transaction()?;
    let mut changed = Vec::new();
    for id in std::iter::once(stand_in).chain(also.iter().map(String::as_str)) {
        let last = last_revision(&tx, convo_id, id, author.address)?;
        if last.is_some_and(|(is_deleted, _)| is_deleted) {
            continue;
        }
        drop_carrier(&tx, convo_id, id, author.address)?;
        tx.execute(
            "INSERT OR REPLACE INTO revisions (convo_id, message_id, address, is_deleted, at_ms,
                 stand_in, sent_as)
             VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6)",
            params![
                convo_id,
                id,
                author.address,
                now_ms() as i64,
                stand_in,
                sent_as
            ],
        )?;
        let texts = texts_by(&tx, convo_id, id, author)?;
        let typed = typed_by(&tx, convo_id, id, author)?;
        if texts.is_empty() && typed.is_empty() {
            continue;
        }
        for stored in &texts {
            if id == stand_in {
                let left = content::emptied(&stored.message.content);
                MessageStore::new(&tx).set_content(stored.seq, &left)?;
                start_timer(&tx, Kind::Text, stored.seq)?;
            } else {
                erase(&tx, Kind::Text, stored.seq)?;
            }
        }
        for (seq, old) in &typed {
            if id == stand_in {
                tx.execute(
                    "UPDATE typed_messages SET content = ?2 WHERE seq = ?1",
                    params![seq, content::emptied(old)],
                )?;
                start_timer(&tx, Kind::Typed, *seq)?;
            } else {
                erase(&tx, Kind::Typed, *seq)?;
            }
        }
        for table in ["reactions", "unsent", "deliveries"] {
            tx.execute(
                &format!("DELETE FROM {table} WHERE convo_id = ?1 AND message_id = ?2"),
                [convo_id, id],
            )?;
        }
        changed.push(id.to_owned());
    }
    tx.commit()?;
    scrub(conn)?;
    Ok(changed)
}

/// What a message that arrives only now is, as its author revised it before.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Waiting {
    Edit(String),
    /// Whether it is listed all the same, as the one that stands for the others.
    Deletion {
        is_listed: bool,
    },
}

pub(crate) fn waiting_revision(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
    address: &str,
) -> rusqlite::Result<Option<Waiting>> {
    let found = conn
        .query_row(
            "SELECT is_deleted, pending_text, stand_in = message_id FROM revisions
             WHERE convo_id = ?1 AND message_id = ?2 AND address = ?3",
            [convo_id, message_id, address],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    Ok(match found {
        Some((true, _, is_listed)) => Some(Waiting::Deletion { is_listed }),
        Some((false, Some(text), _)) => Some(Waiting::Edit(text)),
        _ => None,
    })
}

/// Note that the edit that waited for a message is in it.
pub(crate) fn settle_edit(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
    address: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE revisions SET pending_text = NULL, wait_until_ms = NULL
         WHERE convo_id = ?1 AND message_id = ?2 AND address = ?3",
        [convo_id, message_id, address],
    )?;
    Ok(())
}

/// The message whose edit or deletion went out as `sent_as`.
pub(crate) fn revised_by(
    conn: &Connection,
    convo_id: &str,
    sent_as: &str,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT stand_in FROM revisions WHERE convo_id = ?1 AND sent_as = ?2 LIMIT 1",
        [convo_id, sent_as],
        |row| row.get(0),
    )
    .optional()
}

// ── Disappearing ─────────────────────────────────────────────────────────────

/// The timer that was last chosen for a conversation.
fn chosen_timer(conn: &Connection, convo_id: &str) -> rusqlite::Result<Option<Timer>> {
    conn.query_row(
        "SELECT seconds, set_at_ms FROM timers WHERE convo_id = ?1",
        [convo_id],
        |row| {
            Ok(Timer {
                seconds: row.get(0)?,
                set_at: row.get::<_, i64>(1)? as u64,
            })
        },
    )
    .optional()
}

pub(crate) fn save_timer(conn: &Connection, convo_id: &str, timer: Timer) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO timers (convo_id, seconds, set_at_ms) VALUES (?1, ?2, ?3)",
        params![convo_id, timer.seconds, timer.set_at as i64],
    )?;
    Ok(())
}

/// Note when the message recorded as `seq` goes, if its content says that it does.
fn record_timer(
    conn: &Connection,
    kind: Kind,
    seq: i64,
    message: &Message,
) -> rusqlite::Result<()> {
    let Some(timer) = content::timer(&message.content) else {
        return Ok(());
    };
    conn.execute(
        "INSERT INTO disappearing (is_typed, seq, convo_id, message_id, from_self, seconds)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            kind,
            seq,
            message.convo_id,
            message.message_id,
            message.direction == Direction::Sent,
            timer.seconds,
        ],
    )?;
    Ok(())
}

/// Starts the timer of the message `message_id`, which was read, or sent if it is
/// `from_self`.
pub(crate) fn start_timers(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
    from_self: bool,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE disappearing SET at_ms = ?4 + seconds * 1000
         WHERE convo_id = ?1 AND message_id = ?2 AND from_self = ?3 AND at_ms IS NULL",
        params![convo_id, message_id, from_self, now_ms() as i64],
    )?;
    Ok(())
}

/// Starts the timer of the one message at `seq`, for what is left of it once it
/// was deleted: that goes in its time, whether or not anybody read it.
pub(crate) fn start_timer(conn: &Connection, kind: Kind, seq: i64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE disappearing SET at_ms = ?3 + seconds * 1000
         WHERE is_typed = ?1 AND seq = ?2 AND at_ms IS NULL",
        params![kind, seq, now_ms() as i64],
    )?;
    Ok(())
}

/// Leaves nothing of what was erased in the database's write-ahead log either.
fn scrub(conn: &Connection) -> rusqlite::Result<()> {
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
}

/// Erases the row of a message, and its timer's.
fn erase(conn: &Connection, kind: Kind, seq: i64) -> rusqlite::Result<()> {
    match kind {
        Kind::Text => drop(MessageStore::new(conn).delete(seq)?),
        Kind::Typed => drop(conn.execute("DELETE FROM typed_messages WHERE seq = ?1", [seq])?),
    }
    conn.execute(
        "DELETE FROM disappearing WHERE is_typed = ?1 AND seq = ?2",
        params![kind, seq],
    )?;
    Ok(())
}

/// Erases the messages whose time is up, with all that is known of them. Returns
/// the conversations they were in.
pub(crate) fn erase_due(conn: &mut Connection, now_ms: u64) -> rusqlite::Result<BTreeSet<String>> {
    let now = now_ms as i64;
    let tx = conn.transaction()?;
    let waited = tx.execute("DELETE FROM revisions WHERE wait_until_ms <= ?1", [now])?;
    let due: Vec<(String, Kind, i64, Option<String>)> = tx
        .prepare(
            "SELECT convo_id, is_typed, seq, message_id FROM disappearing
             WHERE at_ms IS NOT NULL AND at_ms <= ?1",
        )?
        .query_map([now], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    for (convo_id, kind, seq, message_id) in &due {
        erase(&tx, *kind, *seq)?;
        let Some(id) = message_id else { continue };
        for table in ["unsent", "deliveries"] {
            tx.execute(
                &format!(
                    "DELETE FROM {table} WHERE convo_id = ?1 AND (message_id = ?2 OR message_id IN
                     (SELECT sent_as FROM revisions WHERE convo_id = ?1 AND stand_in = ?2))"
                ),
                [convo_id, id],
            )?;
        }
        tx.execute(
            "DELETE FROM reactions WHERE convo_id = ?1 AND message_id = ?2",
            [convo_id, id],
        )?;
        tx.execute(
            "DELETE FROM revisions WHERE convo_id = ?1 AND stand_in = ?2",
            [convo_id, id],
        )?;
    }
    tx.commit()?;
    if waited > 0 || !due.is_empty() {
        scrub(conn)?;
    }
    Ok(due.into_iter().map(|(convo_id, ..)| convo_id).collect())
}

/// A stored message as `get_messages` shows it, its sender named by account.
pub(crate) fn display_message(seq: i64, message: Message, delivered: bool) -> DisplayMessage {
    let Text { text, in_reply_to } = content::read_text(&message.content);
    DisplayMessage {
        seq,
        from_self: message.direction == Direction::Sent,
        content: text,
        in_reply_to,
        timestamp_ms: message.timestamp_ms as u64,
        sender: message.sender_account,
        message_id: message.message_id,
        delivered,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "rust-chat-test";

    fn chat(chat_id: &str, kind: ConversationKind) -> ChatSession {
        ChatSession::new(chat_id, kind)
    }

    fn message(chat_id: &str, content: &str) -> Message {
        Message {
            chat_id: chat_id.into(),
            convo_id: chat_id.into(),
            direction: Direction::Received,
            sender_account: Some("raya-account".into()),
            sender_installation: Some("raya-device".into()),
            message_id: None,
            timestamp_ms: 42,
            content: content.as_bytes().to_vec(),
        }
    }

    fn user_version(conn: &Connection) -> u32 {
        conn.pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn a_new_database_runs_every_migration_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        let conn = open(&path, KEY).unwrap();
        let tables: u32 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type = 'table'
                 AND name IN ('chats', 'deleted_chats')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tables, 2);
        drop(conn);

        let conn = open(&path, KEY).unwrap();
        assert_eq!(user_version(&conn), MIGRATIONS.len() as u32);
    }

    #[test]
    fn a_database_a_newer_module_wrote_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        let newer = MIGRATIONS.len() as u32 + 1;
        open(&path, KEY)
            .unwrap()
            .pragma_update(None, "user_version", newer)
            .unwrap();

        assert!(matches!(open(&path, KEY), Err(OpenError::TooNew(v)) if v == newer));
    }

    #[test]
    fn chat_db_is_encrypted_under_its_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        drop(open(&path, KEY).unwrap());

        let header = std::fs::read(&path).unwrap();
        assert!(!header.starts_with(b"SQLite format 3"));
        assert!(open(&path, "rust-chat-other").is_err());
        assert!(open(&path, KEY).is_ok());
    }

    #[test]
    fn the_account_seed_is_kept_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        let seed = [7; 32];
        {
            let conn = open(&path, KEY).unwrap();
            assert_eq!(account_seed(&conn).unwrap(), None);
            save_account_seed(&conn, &seed).unwrap();
        }

        let conn = open(&path, KEY).unwrap();
        assert_eq!(account_seed(&conn).unwrap(), Some(seed));
        assert!(save_account_seed(&conn, &[8; 32]).is_err());
        assert_eq!(account_seed(&conn).unwrap(), Some(seed));
    }

    #[test]
    fn state_reads_back_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        {
            let mut conn = open(&path, KEY).unwrap();
            let group = ChatSession {
                nickname: Some("club".into()),
                name: Some("Book Club".into()),
                description: Some("Weekly reads".into()),
                protocol: Some("GroupV3".into()),
                ..chat("group", ConversationKind::Group)
            };
            save_chat(&conn, &group).unwrap();
            let direct = ChatSession {
                peer: Some("raya-account".into()),
                ..chat("direct", ConversationKind::Direct)
            };
            record_message(&mut conn, Some(&direct), &message("direct", "hi saro")).unwrap();
        }

        let state = load_state(&open(&path, KEY).unwrap()).unwrap();

        let group = &state.chats["group"];
        assert_eq!(group.kind, ConversationKind::Group);
        assert_eq!(group.nickname.as_deref(), Some("club"));
        assert_eq!(group.name.as_deref(), Some("Book Club"));
        assert_eq!(group.description.as_deref(), Some("Weekly reads"));
        assert_eq!(group.protocol.as_deref(), Some("GroupV3"));
        assert!(group.messages.is_empty());
        let direct = &state.chats["direct"];
        assert_eq!(direct.kind, ConversationKind::Direct);
        assert_eq!(direct.peer.as_deref(), Some("raya-account"));
        let read_back: Vec<_> = direct
            .messages
            .iter()
            .map(|m| (m.from_self, m.content.as_str(), m.sender.as_deref()))
            .collect();
        assert_eq!(read_back, [(false, "hi saro", Some("raya-account"))]);
    }

    #[test]
    fn a_long_chat_loads_its_newest_page_and_counts_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = open(&dir.path().join("chat.db"), KEY).unwrap();
        let tx = conn.transaction().unwrap();
        save_chat(&tx, &chat("direct", ConversationKind::Direct)).unwrap();
        for i in 0..=LOADED_PER_CHAT {
            MessageStore::new(&tx)
                .record(&message("direct", &format!("m{i}")))
                .unwrap();
        }
        tx.commit().unwrap();

        let state = load_state(&conn).unwrap();

        let direct = &state.chats["direct"];
        assert_eq!(direct.messages.len(), LOADED_PER_CHAT);
        assert_eq!(direct.messages[0].content, "m1");
        assert_eq!(direct.older_messages, 1);
    }

    #[test]
    fn a_deleted_chat_leaves_only_its_tombstone() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = open(&dir.path().join("chat.db"), KEY).unwrap();
        let direct = chat("direct", ConversationKind::Direct);
        record_message(&mut conn, Some(&direct), &message("direct", "hi saro")).unwrap();

        delete_chat(&mut conn, "direct", false).unwrap();

        let state = load_state(&conn).unwrap();
        assert!(state.chats.is_empty());
        assert!(state.deleted.contains("direct"));
        assert!(MessageStore::new(&conn)
            .messages("direct", None, 10)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn typed_messages_read_back_apart_from_the_text() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        let direct = chat("direct", ConversationKind::Direct);
        {
            let mut conn = open(&path, KEY).unwrap();
            record_message(&mut conn, Some(&direct), &message("direct", "hi saro")).unwrap();
            let sent = Message {
                direction: Direction::Sent,
                message_id: Some("m1".into()),
                ..message("direct", "one")
            };
            record_typed(&mut conn, None, &sent).unwrap();
            record_typed(&mut conn, None, &message("direct", "two")).unwrap();
            record_typed(&mut conn, None, &message("other", "elsewhere")).unwrap();
            assert!(mark_delivered(&mut conn, "direct", "m1", Some("raya")).unwrap());
            assert!(!mark_delivered(&mut conn, "direct", "m1", Some("raya")).unwrap());
        }

        let mut conn = open(&path, KEY).unwrap();
        let page = |conn: &Connection, after, limit| -> Vec<(i64, Vec<u8>, bool)> {
            typed_messages(conn, "direct", after, limit)
                .unwrap()
                .into_iter()
                .map(|m| (m.seq, m.message.content, m.delivered))
                .collect()
        };
        let first = page(&conn, 0, 1);
        assert_eq!(first, [(1, b"one".to_vec(), true)]);
        assert_eq!(page(&conn, 1, 10), [(2, b"two".to_vec(), false)]);
        assert_eq!(load_state(&conn).unwrap().chats["direct"].messages.len(), 1);

        delete_chat(&mut conn, "direct", false).unwrap();
        assert!(page(&conn, 0, 10).is_empty());
        assert_eq!(typed_messages(&conn, "other", 0, 10).unwrap().len(), 1);
    }

    #[test]
    fn conversation_kind_uses_contract_strings() {
        assert_eq!(ConversationKind::Direct.as_str(), "direct");
        assert_eq!(ConversationKind::Group.as_str(), "group");
    }

    #[test]
    fn a_send_cut_off_by_the_end_reads_back_as_failed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        let status = |conn: &Connection, id: &str| {
            let states = message_states(conn, "convo-1").unwrap();
            states.status(Some(id), false)
        };
        {
            let conn = open(&path, KEY).unwrap();
            for id in ["taken", "cut off"] {
                mark_sending(&conn, "convo-1", id).unwrap();
                assert_eq!(status(&conn, id), "sending");
            }
            assert!(mark_sent(&conn, "convo-1", "taken").unwrap());
            assert!(!mark_sent(&conn, "convo-1", "a-commit").unwrap());
        }

        let conn = open(&path, KEY).unwrap();
        fail_interrupted_sends(&conn).unwrap();

        assert_eq!(status(&conn, "taken"), "sent");
        assert_eq!(status(&conn, "cut off"), "failed");
        // Its failure is no news, and the network may still turn out to have it.
        assert!(!mark_failed(&conn, "convo-1", "cut off").unwrap());
        assert!(mark_sent(&conn, "convo-1", "cut off").unwrap());
    }

    #[test]
    fn the_last_word_on_a_reaction_counts_in_any_order() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open(&dir.path().join("chat.db"), KEY).unwrap();
        let react = |address: &str, emoji: &str, on: bool, at: u64| {
            let reaction = Reaction {
                message_id: "m1".into(),
                payload: crate::reaction::Payload {
                    emoji: emoji.into(),
                    on,
                    at,
                },
            };
            record_reaction(&conn, "convo-1", address, &reaction).unwrap()
        };
        let shown = || {
            let states = message_states(&conn, "convo-1").unwrap();
            let reactions = states.reactions(Some("m1")).to_vec();
            reactions.into_iter().map(|(emoji, who)| who + &emoji)
        };

        assert!(react("raya", "+1", true, 10));
        assert!(!react("raya", "+1", true, 11), "it is set already");
        assert!(react("pax", "+1", true, 5));
        assert!(react("raya", "-1", true, 12));
        assert_eq!(shown().collect::<Vec<_>>(), ["pax+1", "raya+1", "raya-1"]);

        assert!(react("raya", "+1", false, 20));
        assert!(!react("raya", "+1", true, 15), "sent before the last one");
        assert_eq!(shown().collect::<Vec<_>>(), ["pax+1", "raya-1"]);
    }

    const RAYA: Author<'_> = Author {
        address: "raya",
        is_own: false,
    };

    fn from(sender: &str, id: &str, content: &[u8]) -> Message {
        Message {
            sender_account: Some(sender.into()),
            message_id: Some(id.into()),
            content: content.to_vec(),
            ..message("convo-1", "")
        }
    }

    fn words(text: &str, at: u64) -> Edit {
        Edit {
            text: text.into(),
            at,
        }
    }

    fn contents(conn: &Connection) -> Vec<String> {
        let messages = MessageStore::new(conn)
            .messages("convo-1", None, 10)
            .unwrap();
        messages
            .into_iter()
            .map(|m| content::read_text(&m.message.content).text)
            .collect()
    }

    #[test]
    fn the_last_edit_of_its_author_counts_until_the_deletion() {
        let mut conn = open_in_memory().unwrap();
        record_message(&mut conn, None, &from("raya", "m", b"one")).unwrap();
        let mut edit = |author: Author<'_>, text: &str, at| {
            record_edit(
                &mut conn,
                "convo-1",
                "m",
                author,
                &words(text, at),
                None,
                None,
            )
            .unwrap()
        };

        assert!(edit(RAYA, "three", 3));
        assert!(!edit(RAYA, "two", 2));
        let mira = Author {
            address: "mira",
            ..RAYA
        };
        assert!(!edit(mira, "forged", 4));

        assert_eq!(contents(&conn), ["three"]);
        let forged = record_deletion(&mut conn, "convo-1", "m", &[], mira, None).unwrap();
        assert!(forged.is_empty());
        assert_eq!(contents(&conn), ["three"]);
        let states = message_states(&conn, "convo-1").unwrap();
        assert_eq!(states.revised(Some("m"), "raya"), Some(Revised::Edited));

        let gone = record_deletion(&mut conn, "convo-1", "m", &[], RAYA, None).unwrap();
        assert_eq!(gone, ["m"]);
        let late = words("four", 9);
        assert!(!record_edit(&mut conn, "convo-1", "m", RAYA, &late, None, None).unwrap());
        assert_eq!(contents(&conn), [""]);
    }

    #[test]
    fn what_comes_before_its_message_waits_for_it() {
        let mut conn = open_in_memory().unwrap();
        let waiting = |conn: &Connection, id: &str, address: &str| {
            waiting_revision(conn, "convo-1", id, address).unwrap()
        };
        let edit = words("new", 1);
        assert!(!record_edit(&mut conn, "convo-1", "m", RAYA, &edit, None, None).unwrap());
        assert_eq!(
            waiting(&conn, "m", "raya"),
            Some(Waiting::Edit("new".into()))
        );
        assert_eq!(waiting(&conn, "m", "mira"), None);
        settle_edit(&conn, "convo-1", "m", "raya").unwrap();
        assert_eq!(waiting(&conn, "m", "raya"), None);

        let also = ["b".to_owned()];
        let gone = record_deletion(&mut conn, "convo-1", "a", &also, RAYA, None).unwrap();
        assert!(gone.is_empty());
        for (id, is_listed) in [("a", true), ("b", false)] {
            let expected = Some(Waiting::Deletion { is_listed });
            assert_eq!(waiting(&conn, id, "raya"), expected);
        }

        // Of a message that is to disappear, the new words wait no longer than it
        // would have stayed.
        assert!(!record_edit(&mut conn, "convo-1", "t", RAYA, &edit, None, Some(5_000)).unwrap());
        erase_due(&mut conn, now_ms()).unwrap();
        assert!(waiting(&conn, "t", "raya").is_some());
        erase_due(&mut conn, now_ms() + 5_000).unwrap();
        assert!(waiting(&conn, "t", "raya").is_none());
    }

    #[test]
    fn what_was_deleted_or_disappeared_is_not_in_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        let mut conn = Connection::open(&path).unwrap();
        set_up(&mut conn).unwrap();
        let timer = Timer {
            seconds: 1,
            set_at: 1,
        };
        let timed = content::encode_text("vanishing words", None, Some(timer)).unwrap();
        record_message(&mut conn, None, &from("raya", "a", b"regretted words")).unwrap();
        record_message(&mut conn, None, &from("raya", "b", &timed)).unwrap();
        let holds = |words: &[u8]| {
            ["chat.db", "chat.db-wal"].iter().any(|name| {
                let bytes = std::fs::read(dir.path().join(name)).unwrap_or_default();
                bytes.windows(words.len()).any(|w| w == words)
            })
        };
        assert!(holds(b"regretted words") && holds(b"vanishing words"));

        record_deletion(&mut conn, "convo-1", "a", &[], RAYA, None).unwrap();
        start_timers(&conn, "convo-1", "b", false).unwrap();
        assert!(erase_due(&mut conn, now_ms()).unwrap().is_empty());
        assert_eq!(erase_due(&mut conn, now_ms() + 1_000).unwrap().len(), 1);

        assert!(!holds(b"regretted words") && !holds(b"vanishing words"));
        assert_eq!(contents(&conn), [""]);
    }
}
