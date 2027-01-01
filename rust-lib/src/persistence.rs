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

use std::collections::{HashMap, HashSet};
use std::path::Path;

use account_log::{AccountAddr, Ed25519SigningKey};
use message_store::{Direction, Message, MessageStore, StoredMessage};
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use crate::content::{self, Text};
use crate::group::Membership;
use crate::reaction::Reaction;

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
    include_str!("migrations/009_installation.sql"),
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
    conn.pragma_update(None, "journal_mode", "WAL")?;
    migrate(&mut conn)?;
    MessageStore::migrate(&mut conn)?;
    Ok(conn)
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
    let store = MessageStore::new(conn);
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
        session.messages = store
            .messages(&session.chat_id, None, LOADED_PER_CHAT)?
            .into_iter()
            .map(|stored| display_message(stored.message, stored.delivered))
            .collect();
        session.older_messages = store.count(&session.chat_id)? - session.messages.len();
        chats.insert(session.chat_id.clone(), session);
    }

    let deleted = conn
        .prepare("SELECT chat_id FROM deleted_chats")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<HashSet<String>>>()?;
    Ok(AppState { chats, deleted })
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
/// transaction.
pub(crate) fn record_message(
    conn: &mut Connection,
    session: Option<&ChatSession>,
    message: &Message,
) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    if let Some(session) = session {
        save_chat(&tx, session)?;
    }
    MessageStore::new(&tx).record(message)?;
    tx.commit()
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
}

impl MessageStates {
    /// A sent message's `status`, as the contract words it.
    pub(crate) fn status(&self, message_id: Option<&str>, delivered: bool) -> &'static str {
        match message_id.and_then(|id| self.unsent.get(id)) {
            _ if delivered => "delivered",
            Some(true) => "failed",
            Some(false) => "sending",
            None => "sent",
        }
    }

    pub(crate) fn reactions(&self, message_id: Option<&str>) -> &[(String, String)] {
        let known = message_id.and_then(|id| self.reactions.get(id));
        known.map_or(&[], Vec::as_slice)
    }

    pub(crate) fn delivered_to(&self, message_id: Option<&str>) -> Vec<String> {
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
    Ok(MessageStates {
        unsent,
        delivered_to,
        reactions,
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

/// Note that the network took a message. `false` for one that is not being sent.
pub(crate) fn mark_sent(
    conn: &Connection,
    convo_id: &str,
    message_id: &str,
) -> rusqlite::Result<bool> {
    let marked = conn.execute(
        "DELETE FROM unsent WHERE convo_id = ?1 AND message_id = ?2",
        [convo_id, message_id],
    )?;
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
    let was_new = text || typed > 0;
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

/// A stored message as `get_messages` shows it, its sender named by account.
pub(crate) fn display_message(message: Message, delivered: bool) -> DisplayMessage {
    let Text { text, in_reply_to } = content::read_text(&message.content);
    DisplayMessage {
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
}
